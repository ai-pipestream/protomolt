package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.contract.DeliverableContracts;
import ai.protomolt.proto.delegation.lifecycle.DelegationReductionState.TaskTrack;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.DeliverableContract;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.ReviewFailureCode;
import ai.protomolt.proto.delegation.v1.ReviewStarted;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import com.google.protobuf.ByteString;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The offline delegation lifecycle checker: a pure, in-process state reducer over a
 * recorded {@link Transcript}. It performs no I/O, trusts no clock, and never repairs
 * input: every frame is validated, deduplicated, sequenced, and applied to the task
 * state machine in recorded order, and every deviation is reported as a
 * {@link Finding} that names the task, the frame, the kind of problem, and the precise
 * detail.
 *
 * <p>The lifecycle it enforces, per task:</p>
 *
 * <pre>
 *   (new) --offer(attempt n)--&gt; OFFERED --accept--&gt; LEASED
 *     OFFERED --reject / cancel--&gt; REJECTED / CANCELLED (attempt terminal)
 *     LEASED  --heartbeat, renewal, progress, checkpoint (loops, monotonic)
 *     LEASED  --blocked / failed / expired / cancel--&gt; attempt terminal
 *     LEASED  --completion candidate(revision r)--&gt; CANDIDATE
 *     CANDIDATE --revision requested(r)--&gt; LEASED (next candidate must be r+1)
 *     CANDIDATE --expired / cancel--&gt; attempt terminal
 *     CANDIDATE --accepted(r)--&gt; ACCEPTED (task terminal: only task messages
 *                                        may follow, for settlement notes)
 *   Any attempt-terminal phase --offer(attempt n+1)--&gt; OFFERED (re-offer or
 *   reassignment; resume_from must name a checkpoint the task actually recorded)
 * </pre>
 *
 * <p>Idempotency and ordering: a frame redelivered with identical bytes replays
 * silently; the same frame id with changed bytes is a conflicting duplicate. Each
 * (worker stream, lane, task, attempt) scope sequences from 1; a gap or rewind is a
 * finding (the reducer still advances its expectation past a gap so one hole does not
 * cascade into noise, but the finding stands). Cancellation is terminal the moment the
 * coordinator emits it: a completion candidate that arrives afterwards races the
 * cancellation and loses.</p>
 *
 * <p>Evidence: a completion candidate must prove every required acceptance check of the
 * current offer's spec ran, with a passing verdict, exactly once per check. Missing,
 * unknown, duplicated, or failed-check evidence is a finding; a candidate with no
 * commit or artifact reference does not pass structural validation at all.</p>
 *
 * <p>When the offer's spec declares a {@link DeliverableContract}, the candidate is also
 * judged on the typed deliverable it carries: the result must name the contract's type and
 * must satisfy every rule the contract's own descriptor set declares. Each violation is a
 * {@code contract} finding, so a deliverable that does not hold is refused before a reviewer
 * reads the summary. See {@link DeliverableContracts}.</p>
 */
public final class DelegationReducer {

    private static final String SEQ_SCOPE_SEPARATOR = "\n";

    /** Creates a stateless offline delegation reducer. */
    public DelegationReducer() {
    }

    /**
     * One problem found in the transcript. {@code taskId} is empty for session-scope
     * findings; {@code kind} is one of {@code envelope}, {@code session},
     * {@code sequence}, {@code duplicate}, {@code transition}, {@code lease},
     * {@code progress}, {@code checkpoint}, {@code revision}, {@code evidence},
     * {@code contract}, {@code review}, or {@code terminal}.
     *
     * @param taskId task identifier, or empty for session-scope findings
     * @param frameId frame identifier reporting the finding
     * @param kind finding category
     * @param error detailed human-readable explanation
     */
    public record Finding(String taskId, String frameId, String kind, String error) {
    }

    /** The lifecycle phase of one task after the frames seen so far. */
    public enum Phase {
        /** An offer is open; no lease yet. */
        OFFERED,
        /** The worker declined the open offer. */
        REJECTED,
        /** One worker holds the attempt's lease. */
        LEASED,
        /** A completion candidate is under review. */
        CANDIDATE,
        /** The worker reported it cannot proceed. */
        BLOCKED,
        /** The worker gave up. */
        FAILED,
        /** The coordinator cancelled the attempt. */
        CANCELLED,
        /** The coordinator declared the lease expired. */
        EXPIRED,
        /** The coordinator accepted a candidate; terminal for the task. */
        ACCEPTED
    }

    /**
     * An immutable snapshot of one task's reduced state.
     *
     * @param taskId task identifier
     * @param phase reduced lifecycle phase
     * @param attempt active or latest attempt number
     * @param holder worker holding the lease, or empty when unleased
     * @param candidateRevision latest accepted or pending candidate revision
     * @param lastProgressSeq highest progress sequence number recorded on the attempt
     * @param lastCheckpointSeq highest checkpoint sequence number recorded on the attempt
     * @param review status of the latest candidate review
     */
    public record TaskState(String taskId, Phase phase, int attempt, String holder,
                            int candidateRevision, int lastProgressSeq,
                            int lastCheckpointSeq, ReviewState review) {

        /**
         * Creates a task snapshot with {@link ReviewState#none()}.
         *
         * @param taskId task identifier
         * @param phase reduced lifecycle phase
         * @param attempt active or latest attempt number
         * @param holder worker holding the lease, or empty when unleased
         * @param candidateRevision latest accepted or pending candidate revision
         * @param lastProgressSeq highest progress sequence number recorded on the attempt
         * @param lastCheckpointSeq highest checkpoint sequence number recorded on the attempt
         */
        public TaskState(String taskId, Phase phase, int attempt, String holder,
                int candidateRevision, int lastProgressSeq, int lastCheckpointSeq) {
            this(taskId, phase, attempt, holder, candidateRevision, lastProgressSeq,
                    lastCheckpointSeq, ReviewState.none());
        }
    }

    /** Status of the latest candidate review, independent of task phase. */
    public enum ReviewStatus {
        /** No candidate review has been opened. */
        NONE,
        /** A candidate awaits review without an explicit {@link ReviewStarted} frame. */
        LEGACY_PENDING,
        /** A reviewer invocation is actively running. */
        RUNNING,
        /** The latest reviewer invocation failed before producing a verdict. */
        FAILED,
        /** The latest reviewer invocation deferred its verdict before its deadline. */
        DEFERRED,
        /** The candidate was accepted. */
        ACCEPTED,
        /** The coordinator requested a candidate revision. */
        REVISION_REQUESTED,
        /** An attempt transition superseded the open or completed review state. */
        SUPERSEDED
    }

    /**
     * Reduced state of the latest candidate review for a task.
     *
     * @param status review lifecycle status
     * @param started latest {@link ReviewStarted} payload, or its default instance
     * @param failureCode failure reason when {@code status} is {@link ReviewStatus#FAILED}
     */
    public record ReviewState(ReviewStatus status, ReviewStarted started,
            ReviewFailureCode failureCode) {

        /** Validates non-null components for a review state snapshot. */
        public ReviewState {
            Objects.requireNonNull(status, "status");
            Objects.requireNonNull(started, "started");
            Objects.requireNonNull(failureCode, "failureCode");
        }

        /**
         * Returns the empty review state before any candidate review begins.
         *
         * @return idle {@link ReviewState}
         */
        public static ReviewState none() {
            return new ReviewState(ReviewStatus.NONE, ReviewStarted.getDefaultInstance(),
                    ReviewFailureCode.REVIEW_FAILURE_CODE_UNSPECIFIED);
        }
    }

    /**
     * The reduction outcome: every finding, plus the final state of every task.
     *
     * @param findings findings recorded in transcript order
     * @param tasks final reduced state keyed by task id
     */
    public record Result(List<Finding> findings, Map<String, TaskState> tasks) {

        /**
         * Returns whether the transcript reduced without a single finding.
         *
         * @return true when the transcript is a legal delegation recording
         */
        public boolean clean() {
            return findings.isEmpty();
        }
    }

    /**
     * Reduces {@code transcript} in recorded order.
     *
     * @param transcript the recorded frames; never reordered or filtered
     * @return every finding in transcript order plus the final task states
     */
    public Result reduce(Transcript transcript) {
        Objects.requireNonNull(transcript, "transcript");
        DelegationReductionState state = new DelegationReductionState();
        for (TranscriptEntry entry : transcript.getEntriesList()) {
            reduceEntry(entry, state);
            state.previous = entry;
        }
        return state.toResult();
    }

    private static void reduceEntry(TranscriptEntry entry, DelegationReductionState state) {
        // Structural validation first: a malformed frame cannot drive state.
        try {
            DelegationValidation.validate(entry);
        } catch (IllegalArgumentException e) {
            state.addFinding(frameTaskId(entry), frameId(entry),
                    DelegationReductionState.KIND_ENVELOPE, e.getMessage());
            return;
        }
        String frameId = frameId(entry);
        ByteString bytes = entry.toByteString();

        // Idempotent redelivery: identical bytes under a known frame id replay
        // silently; changed bytes under a known id are a conflicting duplicate and
        // never drive state.
        ByteString priorFrame = state.seen.get(frameId);
        if (priorFrame != null) {
            if (!priorFrame.equals(bytes)) {
                state.addFinding(frameTaskId(entry), frameId,
                        DelegationReductionState.KIND_DUPLICATE,
                        "frame id was already recorded with a different payload; the"
                                + " conflicting duplicate is ignored");
            }
            return;
        }
        state.seen.put(frameId, bytes);

        boolean workerLane = entry.getLane() == Lane.LANE_WORKER;
        DelegateRequest request = workerLane ? entry.getWorkerFrame() : null;
        DelegateResponse response = workerLane ? null : entry.getCoordinatorFrame();
        String taskId = frameTaskId(entry);
        TaskTrack task = taskId.isEmpty() ? null : state.tasks.get(taskId);
        int attempt = attemptOf(request, response);

        recordSequence(entry, taskId, frameId, attempt, state);

        int transitionFindingsBefore = state.findings.size();
        if (workerLane) {
            WorkerTransitionReducer.reduceWorker(entry.getWorkerId(), request, task, state);
        } else {
            CoordinatorTransitionReducer.reduceCoordinator(
                    entry.getWorkerId(), response, task, state);
        }
        if (state.findings.size() == transitionFindingsBefore) {
            recordPostTransitionEntries(entry, taskId, task, state);
        }
    }

    private static void recordSequence(TranscriptEntry entry, String taskId, String frameId,
                                       int attempt, DelegationReductionState state) {
        // Replay-safe ordering inside the worker stream's (lane, task, attempt) scope.
        String seqKey = entry.getWorkerId() + SEQ_SCOPE_SEPARATOR + entry.getLane()
                + SEQ_SCOPE_SEPARATOR + taskId + SEQ_SCOPE_SEPARATOR + attempt;
        long seq = entry.getLane() == Lane.LANE_WORKER
                ? entry.getWorkerFrame().getSeq()
                : entry.getCoordinatorFrame().getSeq();
        long expected = state.expectedSeq.getOrDefault(seqKey, 1L);
        if (seq < expected) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_SEQUENCE,
                    "frame seq " + seq + " rewinds the scope's next expected seq "
                            + expected + "; replayed or reordered delivery");
        } else if (seq > expected) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_SEQUENCE,
                    "frame seq " + seq + " skips expected seq " + expected
                            + "; the intervening frames were lost or never sent");
        }
        state.expectedSeq.put(seqKey, Math.max(expected, seq) + 1);
    }

    private static void recordPostTransitionEntries(TranscriptEntry entry, String taskId,
                                                    TaskTrack priorTask,
                                                    DelegationReductionState state) {
        if (entry.getLane() == Lane.LANE_WORKER) {
            if (entry.getWorkerFrame().hasCompletion()) {
                TaskTrack current = state.tasks.get(taskId);
                if (current != null && current.phase == Phase.CANDIDATE) {
                    current.candidateEntry = entry;
                    current.review = new ReviewState(ReviewStatus.LEGACY_PENDING,
                            ReviewStarted.getDefaultInstance(),
                            ReviewFailureCode.REVIEW_FAILURE_CODE_UNSPECIFIED);
                }
            }
            if (priorTask != null && priorTask.attemptTerminal()) {
                priorTask.supersedeReview();
            }
        } else if (entry.getCoordinatorFrame().hasOffer()) {
            state.tasks.get(taskId).offerEntry = entry;
        }
    }

    private static String frameId(TranscriptEntry entry) {
        return entry.getLane() == Lane.LANE_WORKER
                ? entry.getWorkerFrame().getFrameId()
                : entry.getCoordinatorFrame().getFrameId();
    }

    private static String frameTaskId(TranscriptEntry entry) {
        if (entry.getLane() == Lane.LANE_WORKER) {
            return entry.hasWorkerFrame() ? entry.getWorkerFrame().getTaskId() : "";
        }
        return entry.hasCoordinatorFrame()
                ? entry.getCoordinatorFrame().getTaskId() : "";
    }

    /** The attempt a frame belongs to, for sequencing; 0 on the session scope. */
    private static int attemptOf(DelegateRequest request, DelegateResponse response) {
        if (request != null) {
            return switch (request.getPayloadCase()) {
                case HELLO -> 0;
                case ACCEPT -> request.getAccept().getAttempt();
                case REJECT -> request.getReject().getAttempt();
                case HEARTBEAT -> request.getHeartbeat().getAttempt();
                case PROGRESS -> request.getProgress().getAttempt();
                case CHECKPOINT -> request.getCheckpoint().getAttempt();
                case BLOCKED -> request.getBlocked().getAttempt();
                case FAILED -> request.getFailed().getAttempt();
                case CANCELLED -> request.getCancelled().getAttempt();
                case COMPLETION -> request.getCompletion().getAttempt();
                // Task messages carry no attempt; they sequence in the task's
                // attempt-0 scope.
                case TASK_MESSAGE -> 0;
                default -> 0;
            };
        }
        return switch (response.getPayloadCase()) {
            case ADMISSION -> 0;
            case OFFER -> response.getOffer().getAttempt();
            case RENEWAL -> response.getRenewal().getAttempt();
            case EXPIRED -> response.getExpired().getAttempt();
            case CANCELLATION -> response.getCancellation().getAttempt();
            case REVISION_REQUESTED -> response.getRevisionRequested().getAttempt();
            case ACCEPTED -> response.getAccepted().getAttempt();
            case REVIEW_STARTED -> response.getReviewStarted().getIdentity().getAttempt();
            case REVIEW_FAILED -> response.getReviewFailed().getIdentity().getAttempt();
            case REVIEW_DEFERRED -> response.getReviewDeferred().getIdentity().getAttempt();
            case TASK_MESSAGE -> 0;
            default -> 0;
        };
    }
}
