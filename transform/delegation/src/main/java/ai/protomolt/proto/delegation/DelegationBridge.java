package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.DelegationValidation;

import ai.protomolt.proto.delegation.v1.AdmissionDecision;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.ProgressEvent;
import ai.protomolt.proto.delegation.v1.RequestBinding;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.TaskAccept;
import ai.protomolt.proto.delegation.v1.TaskReject;
import ai.protomolt.proto.delegation.v1.TaskMessage;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSettlement;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import ai.protomolt.proto.grpc.workflow.v1.ArtifactReference;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import io.grpc.stub.StreamObserver;
import io.grpc.Status;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The session-owning adapter between MCP-style request/response callers and one
 * {@link InProcessDelegationCoordinator}. Coordinator-side operations (offer, review,
 * cancel, message, watch, transcript) pass straight through to the coordinator.
 * Worker-side operations are carried on real delegation streams the bridge opens and
 * keeps: a worker registered here stays admitted regardless of how many MCP sessions
 * come and go, and every worker frame is validated before it touches the stream so a
 * malformed tool call cannot tear the session down.
 *
 * <p>The bridge holds no lifecycle logic. Sequencing mirrors the wire contract (one
 * counter per (task, attempt) scope, task messages in the attempt-0 scope) and every
 * admission, transition, and review decision remains the coordinator's and the
 * reducer's. When a worker's stream fails or the server restarts over a durable
 * transcript, a replacement registration seeds its counters from the recorded
 * transcript's high-water marks, so the re-hello resumes the worker's sequence
 * scopes instead of rewinding them.</p>
 */
public final class DelegationBridge implements AutoCloseable {

    /** The outcome of one worker registration. */
    public record WorkerRegistration(String workerId, boolean admitted, String sessionId,
                                     String reason) {
        public WorkerRegistration {
            Objects.requireNonNull(workerId, "workerId");
            Objects.requireNonNull(sessionId, "sessionId");
            Objects.requireNonNull(reason, "reason");
        }
    }

    /** A live registration opened by a keyed request, with the binding it was opened under. */
    record KeyedRegistration(RequestBinding binding, WorkerRegistration registration) {
        KeyedRegistration {
            Objects.requireNonNull(binding, "binding");
            Objects.requireNonNull(registration, "registration");
        }
    }

    private final ReentrantLock lock = new ReentrantLock();
    private final InProcessDelegationCoordinator coordinator;
    private final Map<String, WorkerStream> streams = new LinkedHashMap<>();
    private boolean closed;

    /**
     * Creates a bridge over one coordinator. Keyed catalog requests record their idempotency
     * binding in the coordinator's transcript, so the bridge keeps no ledger of its own.
     */
    public DelegationBridge(InProcessDelegationCoordinator coordinator) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
    }

    /** The coordinator this bridge adapts; lifecycle decisions live there. */
    public InProcessDelegationCoordinator coordinator() {
        return coordinator;
    }

    /**
     * Returns the reentrant lock guarding worker-stream registrations and compound
     * bridge mutations without pinning virtual threads on intrinsic monitors.
     *
     * @return the bridge's reentrant mutation lock
     */
    public ReentrantLock mutationLock() {
        return lock;
    }

    /**
     * Opens a worker session: a real delegation stream, a validated hello, and the
     * coordinator's admission decision. One live stream per worker id: a second
     * registration while an admitted stream is still open fails fast, because two
     * live senders would race the transcript's sequence scopes. A worker that was
     * refused may register again. The answer to a refused hello is the refusal with its
     * reason, also when the coordinator does not record it.
     *
     * <p>A worker whose previous stream failed or completed re-registers as a
     * replacement: the new stream seeds its per-scope frame, progress, and
     * checkpoint counters from {@link InProcessDelegationCoordinator#workerResumption},
     * the high-water marks of the recorded transcript, so the coordinator admits the
     * re-hello as a continuation instead of rejecting a rewind. A worker the
     * transcript has never seen starts every scope at 1.</p>
     */
    public WorkerRegistration registerWorker(WorkerHello hello) {
        return registerWorker(hello, null);
    }

    /**
     * Registers like {@link #registerWorker(WorkerHello)}, remembering the keyed request's
     * {@code binding} on the stream it opens so a retry can find that stream while it lives.
     */
    WorkerRegistration registerWorker(WorkerHello hello, RequestBinding binding) {
        Objects.requireNonNull(hello, "hello");
        DelegationValidation.validate(hello);
        lock.lock();
        try {
            requireOpen();
            WorkerStream previous = streams.get(hello.getWorkerId());
            if (previous != null && previous.holdsWorkerId()) {
                throw new IllegalStateException(
                        "worker is already registered: " + hello.getWorkerId());
            }
            if (previous != null) {
                previous.complete();
            }
            streams.remove(hello.getWorkerId());
            return openWorker(hello, false, binding);
        } finally {
            lock.unlock();
        }
    }

    /**
     * The keyed registration of {@code workerId} when its stream is still this worker's
     * current, admitted, connected coordinator session; empty otherwise.
     */
    Optional<KeyedRegistration> liveKeyedRegistration(String workerId) {
        Objects.requireNonNull(workerId, "workerId");
        lock.lock();
        try {
            requireOpen();
            WorkerStream stream = streams.get(workerId);
            if (stream == null || stream.registrationBinding == null || !stream.holdsWorkerId()
                    || !coordinator.ownsCurrentSession(workerId, stream.responses)) {
                return Optional.empty();
            }
            return Optional.of(new KeyedRegistration(stream.registrationBinding,
                    registration(stream)));
        } finally {
            lock.unlock();
        }
    }

    /** Replays only this bridge's exact, admitted current stream; otherwise opens conditionally. */
    public WorkerRegistration ensureWorker(WorkerHello hello) {
        Objects.requireNonNull(hello, "hello");
        DelegationValidation.validate(hello);
        lock.lock();
        try {
            requireOpen();
            WorkerStream previous = streams.get(hello.getWorkerId());
            boolean held = previous != null && previous.holdsWorkerId();
            if (held && !previous.hello.equals(hello)) {
                throw new WorkerRegistrationConflictException();
            }
            if (held && coordinator.ownsCurrentSession(
                    hello.getWorkerId(), previous.responses)) {
                return registration(previous);
            }
            if (previous != null) previous.complete();
            streams.remove(hello.getWorkerId());
            return openWorker(hello, true, null);
        } finally {
            lock.unlock();
        }
    }

    /** Caller holds the bridge lock through the admission decision. */
    private WorkerRegistration openWorker(WorkerHello hello, boolean conditional, RequestBinding binding) {
        WorkerStream stream = new WorkerStream(hello, coordinator.publicationLock());
        stream.registrationBinding = binding;
        stream.seed();
        CountDownLatch admission = new CountDownLatch(1);
        stream.responses = new StreamObserver<>() {
            @Override
            public void onNext(DelegateResponse frame) {
                if (frame.hasAdmission()) {
                    AdmissionDecision decision = frame.getAdmission();
                    stream.admitted = decision.getAdmitted();
                    stream.sessionId = decision.getSessionId();
                    stream.admissionReason = decision.getReason();
                    admission.countDown();
                }
                // Every other coordinator frame is already on the coordinator's
                // cursor-addressable event feed; watch reads it from there.
            }

            @Override
            public void onError(Throwable throwable) {
                stream.failure = throwable;
                stream.open = false;
                admission.countDown();
            }

            @Override
            public void onCompleted() {
                stream.open = false;
                admission.countDown();
            }
        };
        stream.requests = conditional
                ? coordinator.delegateIfNoConnectedSession(stream.responses)
                : coordinator.delegate(stream.responses);
        try {
            try {
                stream.send("", 0, DelegateRequest.newBuilder().setHello(hello));
            } catch (RuntimeException failure) {
                Status.Code code = stream.failure == null
                        ? Status.Code.UNKNOWN : Status.fromThrowable(stream.failure).getCode();
                if (code == Status.Code.ALREADY_EXISTS) {
                    throw new WorkerRegistrationConflictException();
                }
                if (code == Status.Code.PERMISSION_DENIED) {
                    // Refused and not recorded. The stream has ended, so there is nothing to keep.
                    return new WorkerRegistration(hello.getWorkerId(), false, "",
                            Status.fromThrowable(stream.failure).getDescription());
                }
                throw failure;
            }
            try {
                if (!admission.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(
                            "admission did not arrive for worker " + hello.getWorkerId());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                        "interrupted awaiting admission for worker " + hello.getWorkerId(), e);
            }
            if (stream.failure != null) {
                if (Status.fromThrowable(stream.failure).getCode() == Status.Code.ALREADY_EXISTS) {
                    throw new WorkerRegistrationConflictException();
                }
                throw new IllegalStateException(
                        "worker stream failed during admission: " + failureMessage(stream.failure));
            }
            if (stream.admitted) {
                streams.put(hello.getWorkerId(), stream);
            } else {
                // The coordinator leaves a refused stream open, and it is of no use.
                stream.complete();
            }
            return registration(stream);
        } catch (RuntimeException | Error failure) {
            // A failed or ambiguous admission must not strand a connected session
            // that this bridge cannot subsequently recognize as its own.
            try {
                stream.complete();
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private static WorkerRegistration registration(WorkerStream stream) {
        return new WorkerRegistration(stream.workerId, stream.admitted,
                stream.sessionId, stream.admissionReason);
    }

    /** The worker takes the open offer for the task's current attempt. */
    public void accept(String workerId, String taskId, int attempt) {
        accept(workerId, taskId, attempt, "");
    }

    /** The worker takes the open offer under a selected {@code profileId}. */
    public void accept(String workerId, String taskId, int attempt, String profileId) {
        TaskAccept.Builder accept = TaskAccept.newBuilder().setAttempt(attempt);
        if (profileId != null && !profileId.isEmpty()) {
            accept.setProfileId(profileId);
        }
        sendFrame(workerId, taskId, attempt, DelegateRequest.newBuilder().setAccept(accept));
    }

    /** Declines only the addressed open offer, recording a terminal rejected attempt. */
    public void reject(String workerId, String taskId, int attempt, String reason,
                       boolean retryable) {
        Objects.requireNonNull(reason, "reason");
        sendFrame(workerId, taskId, attempt, DelegateRequest.newBuilder()
                .setReject(TaskReject.newBuilder().setAttempt(attempt)
                        .setReason(reason).setRetryable(retryable)));
    }

    /**
     * One monotonic progress note from the worker.
     *
     * @return the assigned progress sequence inside the attempt
     */
    public int progress(String workerId, String taskId, int attempt, String message) {
        Objects.requireNonNull(message, "message");
        return coordinator.confirmRefusal(
                () -> requireStream(workerId).sendProgress(taskId, attempt, message));
    }

    /**
     * One resumable checkpoint of worker state.
     *
     * @return the assigned checkpoint sequence inside the attempt
     */
    public int checkpoint(String workerId, String taskId, int attempt, String resumeToken,
                          String note, ArtifactReference state) {
        Objects.requireNonNull(resumeToken, "resumeToken");
        return coordinator.confirmRefusal(() -> requireStream(workerId)
                .sendCheckpoint(taskId, attempt, resumeToken, note, state));
    }

    /** Submits one revision of completion evidence for review. */
    public void submitCandidate(String workerId, String taskId, CompletionCandidate candidate) {
        submitCandidate(workerId, taskId, candidate, null);
    }

    /** Submits one revision of completion evidence with optional host execution metadata. */
    public void submitCandidate(String workerId, String taskId, CompletionCandidate candidate,
                                TaskSettlement settlement) {
        Objects.requireNonNull(candidate, "candidate");
        DelegateRequest.Builder builder = DelegateRequest.newBuilder().setCompletion(candidate);
        if (settlement != null) {
            builder.setSettlement(settlement);
        }
        sendFrame(workerId, taskId, candidate.getAttempt(), builder);
    }

    /** Payload of a non-transitioning worker-to-coordinator message with optional settlement. */
    public record WorkerMessageDraft(String taskId, TaskMessageKind kind, String text,
                                     String replyTo, List<ArtifactReference> artifacts) {
        public WorkerMessageDraft {
            Objects.requireNonNull(taskId, "taskId");
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(text, "text");
            Objects.requireNonNull(artifacts, "artifacts");
        }
    }

    /**
     * Sends a non-transitioning task message from the worker to the coordinator.
     *
     * @return the emitted message, with its generated id and timestamp
     */
    public TaskMessage sendWorkerMessage(String workerId, String taskId,
                                         TaskMessageKind kind, String text, String replyTo,
                                         List<ArtifactReference> artifacts) {
        return sendWorkerMessage(workerId,
                new WorkerMessageDraft(taskId, kind, text, replyTo, artifacts), null);
    }

    /** Sends a worker task message carrying optional structured settlement evidence. */
    public TaskMessage sendWorkerMessage(String workerId, WorkerMessageDraft draft,
                                         TaskSettlement settlement) {
        Objects.requireNonNull(draft, "draft");
        TaskMessage.Builder builder = TaskMessage.newBuilder()
                .setMessageId(UUID.randomUUID().toString())
                .setSender(workerId)
                .setRecipient(DelegationValidation.COORDINATOR)
                .setTaskId(draft.taskId())
                .setKind(draft.kind())
                .setReplyTo(draft.replyTo() == null ? "" : draft.replyTo())
                .setText(draft.text())
                .addAllArtifacts(draft.artifacts())
                .setSentAt(nowTimestamp());
        if (settlement != null) {
            builder.setSettlement(settlement);
        }
        TaskMessage message = builder.build();
        // Messages sequence in the task's attempt-0 scope on both lanes.
        sendFrame(workerId, draft.taskId(), 0, DelegateRequest.newBuilder().setTaskMessage(message));
        return message;
    }

    /** Sends one frame on the worker's stream, after a refusal once more on what is stored then. */
    private void sendFrame(String workerId, String taskId, int attempt, DelegateRequest.Builder payload) {
        coordinator.confirmRefusal(() -> {
            requireStream(workerId).sendChecked(taskId, attempt, payload);
            return null;
        });
    }

    /** Offers a new task attempt to an admitted worker; see the coordinator. */
    public TaskOffer offer(String workerId, String taskId, TaskSpec spec,
                           Duration leaseDuration, CheckpointReference resumeFrom) {
        return coordinator.offer(workerId, taskId, spec, leaseDuration, resumeFrom);
    }

    /** Offers a task attempt binding {@code startBindingSha256} inside the authoritative offer. */
    public TaskOffer offerIdempotent(String workerId, String taskId, TaskSpec spec,
                                     Duration leaseDuration, CheckpointReference resumeFrom,
                                     String startBindingSha256) {
        return coordinator.offerIdempotent(workerId, taskId, spec, leaseDuration,
                resumeFrom, startBindingSha256);
    }

    /** Routes a task attempt across connected workers using the poster's routing policy. */
    public InProcessDelegationCoordinator.RoutedOffer routeOffer(
            String taskId, TaskSpec spec, Duration leaseDuration,
            CheckpointReference resumeFrom, RoutingPolicy policyOverride) {
        return coordinator.routeOffer(taskId, spec, leaseDuration, resumeFrom, policyOverride);
    }

    /** Routes a task attempt binding {@code startBindingSha256} inside the authoritative offer. */
    public InProcessDelegationCoordinator.RoutedOffer routeOffer(
            String taskId, TaskSpec spec, Duration leaseDuration,
            CheckpointReference resumeFrom, RoutingPolicy policyOverride,
            String startBindingSha256) {
        return coordinator.routeOffer(taskId, spec, leaseDuration, resumeFrom,
                policyOverride, startBindingSha256);
    }

    /** Atomically create or replay the first bound offer for a task UUID. */
    public TaskOffer offerOnce(String workerId, String taskId,
            Predicate<TaskOffer> matchesCommitted,
            Supplier<InProcessDelegationCoordinator.InitialOffer> newOffer) {
        return coordinator.offerOnce(workerId, taskId, matchesCommitted, newOffer);
    }

    /**
     * The deliverable types the coordinator's tasks declare; see the coordinator.
     *
     * @return the registry that resolves a packed deliverable on the JSON path
     */
    public com.google.protobuf.util.JsonFormat.TypeRegistry deliverableTypes() {
        return coordinator.deliverableTypes();
    }

    /** Applies an external review decision to its identified candidate; see the coordinator. */
    public void review(String taskId, int attempt, int revision,
                       CandidateReviewer.ReviewDecision decision) {
        coordinator.review(taskId, attempt, revision, decision);
    }

    /** Retries the identified failed review, preserving committed retry-key replay. */
    public ai.protomolt.proto.delegation.v1.RetryCandidateReviewResponse retryCandidateReview(
            ai.protomolt.proto.delegation.v1.RetryCandidateReviewRequest request) {
        return coordinator.retryCandidateReview(request);
    }

    /** Cancels the current offer or lease; see the coordinator. */
    public void cancel(String taskId, String reason) {
        coordinator.cancel(taskId, reason);
    }

    /** Sends a coordinator task message to one worker; see the coordinator. */
    public TaskMessage sendCoordinatorMessage(String workerId, String taskId,
                                              TaskMessageKind kind, String text,
                                              String replyTo,
                                              List<ArtifactReference> artifacts) {
        return coordinator.sendMessage(workerId, taskId, kind, text, replyTo, artifacts);
    }

    @Override
    public void close() {
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            streams.values().forEach(WorkerStream::complete);
            streams.clear();
        } finally {
            lock.unlock();
        }
    }

    private WorkerStream requireStream(String workerId) {
        Objects.requireNonNull(workerId, "workerId");
        lock.lock();
        try {
            WorkerStream stream = streams.get(workerId);
            if (stream == null) {
                throw new IllegalArgumentException(
                        "worker is not registered on this bridge: " + workerId);
            }
            return stream;
        } finally {
            lock.unlock();
        }
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("delegation bridge is closed");
        }
    }

    private static String failureMessage(Throwable failure) {
        String message = failure.getMessage();
        return message == null ? failure.getClass().getSimpleName() : message;
    }

    private static Timestamp nowTimestamp() {
        return Timestamps.fromMillis(Instant.now().toEpochMilli());
    }

    /** One open worker stream plus its per-scope sequence counters. */
    private final class WorkerStream {
        /**
         * The coordinator's publication lock. A keyed request already holds it when it sends, so
         * a lock of the stream's own would be taken in the opposite order by an unkeyed one.
         */
        private final ReentrantLock streamLock;
        private final String workerId;
        private final WorkerHello hello;
        private final Map<String, Long> sequences = new HashMap<>();
        private final Map<String, Integer> progressSequences = new HashMap<>();
        private final Map<String, Integer> checkpointSequences = new HashMap<>();
        private volatile StreamObserver<DelegateRequest> requests;
        private volatile StreamObserver<DelegateResponse> responses;
        private volatile boolean admitted;
        private volatile String sessionId = "";
        private volatile String admissionReason = "";
        private volatile Throwable failure;
        private volatile boolean open = true;
        /** The keyed registration request that opened this stream, if any. */
        private volatile RequestBinding registrationBinding;
        /** The coordinator's {@code reloads()} that the counters come from. */
        private long seededAt;

        private WorkerStream(WorkerHello hello, ReentrantLock publicationLock) {
            this.streamLock = publicationLock;
            this.workerId = hello.getWorkerId();
            this.hello = hello;
        }

        /**
         * Seeds the per-scope counters from the transcript's high-water marks before
         * the stream sends its first frame, so a replacement stream continues the
         * recorded scopes instead of rewinding them.
         */
        private void seed() {
            streamLock.lock();
            try {
                seededAt = coordinator.reloads();
                var resumption = coordinator.workerResumption(workerId);
                resumption.sequences().forEach((scope, last) ->
                        sequences.put(scope(scope.taskId(), scope.attempt()), last));
                resumption.progressSequences().forEach((scope, last) ->
                        progressSequences.put(scope(scope.taskId(), scope.attempt()), last));
                resumption.checkpointSequences().forEach((scope, last) ->
                        checkpointSequences.put(scope(scope.taskId(), scope.attempt()), last));
            } finally {
                streamLock.unlock();
            }
        }

        /**
         * Another coordinator can have recorded frames of this worker. They are in the transcript
         * that this coordinator took over, so the counters go on behind them. Callers hold the lock.
         */
        private void seedAfterReload() {
            if (seededAt != coordinator.reloads() && !coordinator.isPublicationFenced()) {
                seed();
            }
        }

        /** Whether the stream is still open. Only an admitted one is kept, so it holds its worker id. */
        private boolean holdsWorkerId() {
            return open && failure == null;
        }

        private int sendProgress(String taskId, int attempt, String message) {
            streamLock.lock();
            try {
                seedAfterReload();
                int progressSeq = progressSequences.getOrDefault(scope(taskId, attempt), 0) + 1;
                send(taskId, attempt, DelegateRequest.newBuilder()
                        .setProgress(ProgressEvent.newBuilder()
                                .setAttempt(attempt)
                                .setProgressSeq(progressSeq)
                                .setMessage(message)));
                progressSequences.put(scope(taskId, attempt), progressSeq);
                return progressSeq;
            } finally {
                streamLock.unlock();
            }
        }

        private int sendCheckpoint(String taskId, int attempt, String resumeToken,
                                   String note, ArtifactReference state) {
            streamLock.lock();
            try {
                seedAfterReload();
                int checkpointSeq = checkpointSequences.getOrDefault(scope(taskId, attempt), 0) + 1;
                Checkpoint.Builder checkpoint = Checkpoint.newBuilder()
                        .setAttempt(attempt)
                        .setCheckpointSeq(checkpointSeq)
                        .setResumeToken(resumeToken)
                        .setNote(note == null ? "" : note);
                if (state != null) {
                    checkpoint.setState(state);
                }
                send(taskId, attempt, DelegateRequest.newBuilder().setCheckpoint(checkpoint));
                checkpointSequences.put(scope(taskId, attempt), checkpointSeq);
                return checkpointSeq;
            } finally {
                streamLock.unlock();
            }
        }

        private void sendChecked(String taskId, int attempt,
                                 DelegateRequest.Builder payload) {
            streamLock.lock();
            try {
                seedAfterReload();
                send(taskId, attempt, payload);
            } finally {
                streamLock.unlock();
            }
        }

        private void send(String taskId, int attempt,
                          DelegateRequest.Builder payload) {
            streamLock.lock();
            try {
                if (!open) {
                    throw new IllegalStateException("worker stream is closed: " + workerId);
                }
                if (failure != null) {
                    throw new IllegalStateException("worker stream failed for " + workerId
                            + ": " + failureMessage(failure));
                }
                if (!payload.hasHello()) {
                    coordinator.requireStillOpenFor(workerId, responses, taskId, payload);
                }
                // Validation runs before the sequence commits: a malformed tool call fails
                // the call and leaves the scope's next sequence untouched.
                long seq = sequences.getOrDefault(scope(taskId, attempt), 0L) + 1;
                DelegateRequest frame = payload
                        .setFrameId(UUID.randomUUID().toString())
                        .setTaskId(taskId)
                        .setSeq(seq)
                        .setSentAt(nowTimestamp())
                        .build();
                InvalidContentsException.check(() -> DelegationValidation.validate(frame));
                sequences.put(scope(taskId, attempt), seq);
                requests.onNext(frame);
                if (failure != null) {
                    throw new IllegalStateException("worker stream failed for " + workerId
                            + ": " + failureMessage(failure));
                }
                if (!open) {
                    throw new IllegalStateException("worker stream is closed: " + workerId);
                }
            } finally {
                streamLock.unlock();
            }
        }

        private void complete() {
            streamLock.lock();
            try {
                open = false;
                if (requests != null) {
                    requests.onCompleted();
                }
            } finally {
                streamLock.unlock();
            }
        }

        private static String scope(String taskId, int attempt) {
            return taskId + "\n" + attempt;
        }
    }
}
