package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.DelegationWorkerView;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequestOrBuilder;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.RequestBinding;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The coordinator's mutable in-memory projection: worker sessions, task runtimes, the
 * deduplicated worker-frame payloads, the recorded transcript entries, and the
 * cursor-addressable event feed derived from them, plus the closed and
 * publication-failed latches.
 *
 * <p>This class owns no synchronization of its own. Every read and write must happen
 * while holding the owning {@link InProcessDelegationCoordinator}'s monitor, so the
 * coordinator remains a single-monitor state machine across live operation and replay.
 * The wire transcript stays the source of truth; this projection is rebuilt from it by
 * {@link DelegationReplay} and checked by {@link DelegationReducer} after every accepted
 * frame.
 */
final class DelegationCoordinatorState {

    final Map<String, Session> sessions = new LinkedHashMap<>();
    final Map<String, TaskRuntime> tasks = new LinkedHashMap<>();
    final Map<String, ByteString> workerFrames = new HashMap<>();
    final List<TranscriptEntry> entries = new ArrayList<>();
    final List<InProcessDelegationCoordinator.Event> events = new ArrayList<>();
    /**
     * The committed entries of each keyed catalog request, by {@link DelegationIdempotency#key}. Built from
     * {@link TranscriptEntry#getRequestBinding()} as entries are recorded, so a restored
     * coordinator answers a retried request from the same transcript that committed it.
     */
    final Map<RequestBinding, BoundCommit> boundCommits = new HashMap<>();
    UnknownFieldSet transcriptUnknownFields = UnknownFieldSet.getDefaultInstance();
    long cursor;
    boolean closed;
    /** Why transcript publication is fenced, or {@code null} while it is available. */
    Throwable publicationFailure;
    /**
     * When the last save or load began that worked. These entries hold everything that was stored
     * before that: a load shows it, and a save is refused when something is missing.
     */
    Instant currentAsOf = Instant.MIN;

    /**
     * Monotonic version of {@link #entries}, bumped by every {@link #record} call. Readers
     * that derive a projection from the full transcript (such as the review runtime's
     * reduction cache) compare versions instead of re-deriving when nothing was appended.
     */
    long transcriptVersion;

    /** How often {@link #adoptReloaded} replaced this projection. */
    long reloads;

    /**
     * The last reduction of {@link #entries} and the {@link #transcriptVersion} it belongs to. The
     * entries only grow through {@link #record}, so with the same version it is still exact.
     */
    DelegationReducer.Result reduced;
    long reducedVersion = -1;

    Transcript.Builder transcriptBuilder() {
        return Transcript.newBuilder().setUnknownFields(transcriptUnknownFields).addAllEntries(entries);
    }

    /**
     * Records one committed entry and its cursor-addressable event. Call only after the
     * transcript carrying the entry has been validated, reduced clean, and persisted.
     */
    void record(TranscriptEntry entry) {
        entries.add(entry);
        transcriptVersion++;
        events.add(new InProcessDelegationCoordinator.Event(++cursor, DelegationWorkerView.entry(entry)));
        if (entry.hasRequestBinding()) {
            RequestBinding binding = entry.getRequestBinding();
            boundCommits.computeIfAbsent(DelegationIdempotency.key(binding),
                    ignored -> new BoundCommit(binding, new ArrayList<>())).entries().add(entry);
        }
    }

    /**
     * Replaces this projection with {@code rebuilt}, a projection replayed from the
     * authoritative transcript, keeping every live worker stream that the transcript still
     * admits. A kept stream keeps its own {@link Session} object, because the stream's request
     * observer checks that it is still the worker's current session; the rebuilt placeholder
     * contributes its coordinator sequences. A live stream the transcript does not admit is
     * ended with {@code UNAVAILABLE} so its worker reconnects and is admitted again.
     *
     * @return the live sessions carried across, so the caller can re-arm their leases
     */
    List<Session> adoptReloaded(DelegationCoordinatorState rebuilt) {
        List<Session> carried = new ArrayList<>();
        for (Session live : sessions.values()) {
            if (!live.connected) {
                continue;
            }
            Session restored = rebuilt.sessions.get(live.workerId);
            if (restored != null && restored.admitted && live.admitted) {
                restored.coordinatorSequences.forEach((scope, seq) ->
                        live.coordinatorSequences.merge(scope, seq, Math::max));
                rebuilt.sessions.put(live.workerId, live);
                carried.add(live);
                continue;
            }
            live.connected = false;
            try {
                live.responses.onError(Status.UNAVAILABLE
                        .withDescription("the coordinator reloaded its transcript, which does not"
                                + " admit this stream; reconnect to be admitted again")
                        .asRuntimeException());
            } catch (RuntimeException alreadyClosed) {
                // The stream is gone either way; the worker reconnects to continue.
            }
        }
        sessions.clear();
        sessions.putAll(rebuilt.sessions);
        // The transcript does not hold what was already logged.
        rebuilt.tasks.forEach((taskId, restored) -> {
            TaskRuntime live = tasks.get(taskId);
            if (live != null) {
                restored.warnedReofferAttempt = live.warnedReofferAttempt;
                restored.warnedReofferReasons = live.warnedReofferReasons;
            }
        });
        tasks.clear();
        tasks.putAll(rebuilt.tasks);
        workerFrames.clear();
        workerFrames.putAll(rebuilt.workerFrames);
        entries.clear();
        entries.addAll(rebuilt.entries);
        events.clear();
        events.addAll(rebuilt.events);
        boundCommits.clear();
        boundCommits.putAll(rebuilt.boundCommits);
        transcriptUnknownFields = rebuilt.transcriptUnknownFields;
        currentAsOf = rebuilt.currentAsOf;
        cursor = rebuilt.cursor;
        transcriptVersion++;
        reloads++;
        publicationFailure = null;
        return carried;
    }

    /** Fails when the coordinator is closed or its transcript publication has failed. */
    void requireOpen() {
        if (closed) {
            throw new IllegalStateException("coordinator is closed");
        }
        if (publicationFenced()) {
            throw new IllegalStateException(
                    "transcript publication is unavailable", publicationFailure);
        }
    }

    /** Whether a failed save or reload has fenced transcript publication. */
    boolean publicationFenced() {
        return publicationFailure != null;
    }

    /**
     * The session of the task's worker, whether or not its stream is live and whether or not it
     * is still admitted. Coordinator frames that settle an attempt (verdicts, cancellations,
     * expiries) are recorded and sequenced against this session; a worker whose stream is down
     * reads them from the durable event feed when it reconnects, so a review does not wait on
     * the worker's connection. A worker that was refused when it came back must not hold up its
     * task.
     */
    Session workerOf(TaskRuntime task) {
        Session session = sessions.get(task.workerId);
        if (session == null) {
            throw new IllegalStateException("worker never said hello: " + task.workerId);
        }
        return session;
    }

    /** The session of an admitted worker whether or not its stream is live. */
    Session requireAdmittedWorker(String workerId) {
        Session session = sessions.get(workerId);
        if (session == null || !session.admitted) {
            throw new IllegalStateException("worker is not admitted: " + workerId);
        }
        return session;
    }

    /** The session of an admitted worker whose stream must also be live. */
    Session requireAdmittedSession(String workerId) {
        Session session = requireAdmittedWorker(workerId);
        if (!session.connected) {
            throw new IllegalStateException(
                    "worker is not admitted and connected: " + workerId);
        }
        return session;
    }

    /** The named task's runtime, or {@link NotRecordedException} when unknown. */
    TaskRuntime requireTask(String taskId) {
        TaskRuntime task = tasks.get(taskId);
        if (task == null) {
            throw new NotRecordedException("unknown task: " + taskId);
        }
        return task;
    }

    /** Refuses an offer that resumes from a checkpoint the task never recorded. */
    void requireRecorded(String taskId, CheckpointReference checkpoint) {
        for (TranscriptEntry entry : entries) {
            Checkpoint recorded = entry.getWorkerFrame().getCheckpoint();
            if (entry.getWorkerFrame().hasCheckpoint()
                    && entry.getWorkerFrame().getTaskId().equals(taskId)
                    && recorded.getAttempt() == checkpoint.getAttempt()
                    && recorded.getCheckpointSeq() == checkpoint.getCheckpointSeq()
                    && recorded.getResumeToken().equals(checkpoint.getResumeToken())) {
                return;
            }
        }
        throw new NotRecordedException("task " + taskId + " has no checkpoint "
                + checkpoint.getCheckpointSeq() + " of attempt " + checkpoint.getAttempt()
                + " with this resume token");
    }

    /** During replay, the named task must already exist and belong to this worker. */
    TaskRuntime requireRestoredTask(String taskId, String workerId, String frameId) {
        TaskRuntime task = tasks.get(taskId);
        if (task == null || !workerId.equals(task.workerId)) {
            throw new IllegalArgumentException("stored transcript frame " + frameId
                    + " of worker '" + workerId + "' names task " + taskId + ", which "
                    + (task == null ? "was not offered yet"
                            : "is assigned to worker '" + task.workerId + "'"));
        }
        return task;
    }

    /** The binding of one keyed catalog request and the entries its commit recorded. */
    record BoundCommit(RequestBinding binding, List<TranscriptEntry> entries) {
    }

    /** One worker stream's registration and sender-side coordinator sequence state. */
    static final class Session {
        final String workerId;
        final WorkerHello hello;
        final StreamObserver<DelegateResponse> responses;
        final Map<String, Long> coordinatorSequences = new HashMap<>();
        boolean admitted;
        /** Whether the stored answer to this hello is a refusal. A hello can also have no answer yet. */
        boolean refused;
        boolean connected = true;

        Session(WorkerHello hello, StreamObserver<DelegateResponse> responses) {
            this.workerId = hello.getWorkerId();
            this.hello = hello;
            this.responses = responses;
        }

        /** Takes over the stored answer to this hello. */
        void answered(boolean admission) {
            admitted = admission;
            refused = !admission;
        }

        long peekNextCoordinatorSeq(String taskId, int attempt) {
            String key = taskId + "\n" + attempt;
            return coordinatorSequences.getOrDefault(key, 0L) + 1L;
        }

        void commitCoordinatorSeq(String taskId, int attempt, long seq) {
            String key = taskId + "\n" + attempt;
            coordinatorSequences.put(key, seq);
        }

        void restoreCoordinatorSeq(String taskId, int attempt, long seq) {
            String key = taskId + "\n" + attempt;
            coordinatorSequences.merge(key, seq, Math::max);
        }
    }

    /** One task's live attempt projection: owner, offer, phase, lease, and candidate. */
    static final class TaskRuntime {
        final String taskId;
        String workerId;
        int attempt;
        TaskOffer offer;
        DelegationReducer.Phase phase;
        Instant expiry;
        long leaseGeneration;
        CompletionCandidate candidate;
        CheckpointReference latestCheckpoint;
        /** The attempt whose refused automatic re-offer was already warned about. */
        int warnedReofferAttempt;
        /** The reasons already logged for {@link #warnedReofferAttempt}. */
        Set<String> warnedReofferReasons = Set.of();
        String acceptedProfileId = "";
        String latestModelUsed = "";

        TaskRuntime(String taskId) {
            this.taskId = taskId;
        }

        /**
         * Refuses a frame that worker {@code sender} sends, or is sent, about this task when the
         * task belongs to another worker. Call it before the frame is stored, because
         * {@link DelegationReplay} does not apply such a frame.
         */
        void requireAssignedTo(String sender) {
            if (!workerId.equals(sender)) {
                throw new TaskNotAssignedException("task is assigned to another worker: task "
                        + taskId + " belongs to '" + workerId + "', not to '" + sender + "'");
            }
        }

        /**
         * Refuses a frame of this task's worker that no later moment can make valid: its attempt
         * is over, its offer is decided or has run out, or its candidate was submitted already. A
         * frame that is only early, such as progress while a candidate is under review, passes.
         */
        void requireStillOpenFor(DelegateRequestOrBuilder frame, Instant now) {
            switch (frame.getPayloadCase()) {
                case ACCEPT -> requireOpenOffer("accept", frame.getAccept().getAttempt(),
                        expiry.isAfter(now));
                case REJECT -> requireOpenOffer("reject", frame.getReject().getAttempt(), true);
                case PROGRESS -> requireOpenAttempt("progress", frame.getProgress().getAttempt(), now);
                case CHECKPOINT -> requireOpenAttempt(
                        "checkpoint", frame.getCheckpoint().getAttempt(), now);
                case COMPLETION -> {
                    CompletionCandidate submitted = frame.getCompletion();
                    requireOpenAttempt("completion candidate", submitted.getAttempt(), now);
                    if (submitted.getRevision() <= lastRevision()) {
                        throw new TaskMovedOnException("completion candidate revision "
                                + submitted.getRevision() + " but attempt " + attempt
                                + " already has revision " + lastRevision());
                    }
                }
                // No other frame can come too late: a message never moves the task.
                default -> { }
            }
        }

        private void requireOpenOffer(String what, int named, boolean inTime) {
            if (named != attempt || phase != DelegationReducer.Phase.OFFERED) {
                throw new TaskMovedOnException(movedOn(what, named));
            }
            if (!inTime) {
                throw new TaskMovedOnException("task lease has expired: " + what + " of attempt " + named
                        + ", but its offer ran out");
            }
        }

        private void requireOpenAttempt(String what, int named, Instant now) {
            if (named != attempt || attemptTerminal() || phase == DelegationReducer.Phase.ACCEPTED) {
                throw new TaskMovedOnException(movedOn(what, named));
            }
            if (phase == DelegationReducer.Phase.OFFERED && !expiry.isAfter(now)) {
                throw new TaskMovedOnException("task lease has expired: " + what + " of attempt " + named
                        + ", but nobody accepted its offer in time");
            }
        }

        private String movedOn(String what, int named) {
            return what + " of attempt " + named + " but the task is " + phase + " on attempt " + attempt;
        }

        /** The latest revision submitted on this attempt, or 0. */
        int lastRevision() {
            return candidate != null && candidate.getAttempt() == attempt ? candidate.getRevision() : 0;
        }

        boolean attemptTerminal() {
            return phase == DelegationReducer.Phase.REJECTED
                    || phase == DelegationReducer.Phase.BLOCKED
                    || phase == DelegationReducer.Phase.FAILED
                    || phase == DelegationReducer.Phase.CANCELLED
                    || phase == DelegationReducer.Phase.EXPIRED;
        }
    }
}
