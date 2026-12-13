package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Finding;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Phase;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Result;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.ReviewState;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.ReviewStatus;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.TaskState;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Mutable per-transcript state and task-level invariants used during a single
 * {@link DelegationReducer#reduce} invocation.
 */
final class DelegationReductionState {

    static final String KIND_ENVELOPE = "envelope";
    static final String KIND_SESSION = "session";
    static final String KIND_SEQUENCE = "sequence";
    static final String KIND_DUPLICATE = "duplicate";
    static final String KIND_TRANSITION = "transition";
    static final String KIND_LEASE = "lease";
    static final String KIND_PROGRESS = "progress";
    static final String KIND_CHECKPOINT = "checkpoint";
    static final String KIND_REVISION = "revision";
    static final String KIND_EVIDENCE = "evidence";
    static final String KIND_CONTRACT = "contract";
    static final String KIND_REVIEW = "review";
    static final String KIND_TERMINAL = "terminal";

    private static final String CHECKPOINT_KEY_SEPARATOR = ":";

    final List<Finding> findings = new ArrayList<>();
    final Map<String, Session> sessions = new HashMap<>();
    final Map<String, TaskTrack> tasks = new LinkedHashMap<>();
    final Map<String, ByteString> seen = new HashMap<>();
    final Map<String, Long> expectedSeq = new HashMap<>();
    final Set<String> invocationIds = new LinkedHashSet<>();
    final Set<String> retryIds = new LinkedHashSet<>();
    TranscriptEntry previous;

    /** One worker session's admission state. */
    static final class Session {
        boolean admitted;
    }

    /** Mutable per-task reduction state. */
    static final class TaskTrack {
        final String taskId;
        Phase phase;
        int lastOfferedAttempt;
        int attempt;
        String offeree = "";
        String holder = "";
        TaskSpec spec;
        TranscriptEntry offerEntry;
        TranscriptEntry candidateEntry;
        Timestamp leaseExpiry;
        int candidateRevision;
        int expectedRevision = 1;
        int lastProgressSeq;
        int lastCheckpointSeq;
        final Map<String, String> checkpoints = new HashMap<>();
        ReviewState review = ReviewState.none();

        TaskTrack(String taskId) {
            this.taskId = taskId;
        }

        boolean attemptTerminal() {
            return phase == Phase.REJECTED || phase == Phase.BLOCKED
                    || phase == Phase.FAILED || phase == Phase.CANCELLED
                    || phase == Phase.EXPIRED;
        }

        /** Whether the worker currently holds the lease for the given attempt. */
        boolean leasedTo(String workerId, int targetAttempt) {
            return (phase == Phase.LEASED || phase == Phase.CANDIDATE)
                    && targetAttempt == attempt && workerId.equals(holder);
        }

        String leaseProblem(String workerId, int targetAttempt, String payload) {
            if (phase == Phase.CANCELLED) {
                return payload + " for attempt " + targetAttempt
                        + " arrived after the coordinator cancelled it";
            }
            if (attemptTerminal()) {
                return payload + " for attempt " + targetAttempt + " but that attempt is "
                        + phase;
            }
            if (targetAttempt != attempt) {
                return payload + " for stale attempt " + targetAttempt
                        + "; the current attempt is " + attempt;
            }
            return payload + " from worker '" + workerId
                    + "' but the lease is held by '" + holder + "'";
        }

        void supersedeReview() {
            if (review.status() != ReviewStatus.NONE
                    && review.status() != ReviewStatus.SUPERSEDED) {
                review = new ReviewState(ReviewStatus.SUPERSEDED, review.started(),
                        review.failureCode());
            }
        }

        void recordCheckpoint(int checkpointAttempt, int checkpointSeq, String resumeToken) {
            checkpoints.put(checkpointKey(checkpointAttempt, checkpointSeq), resumeToken);
        }

        String checkpointToken(int checkpointAttempt, int checkpointSeq) {
            return checkpoints.get(checkpointKey(checkpointAttempt, checkpointSeq));
        }

        static String checkpointKey(int checkpointAttempt, int checkpointSeq) {
            return checkpointAttempt + CHECKPOINT_KEY_SEPARATOR + checkpointSeq;
        }

        TaskState snapshot() {
            return new TaskState(taskId, phase, attempt, holder, candidateRevision,
                    lastProgressSeq, lastCheckpointSeq, review);
        }
    }

    void addFinding(String taskId, String frameId, String kind, String error) {
        findings.add(new Finding(taskId, frameId, kind, error));
    }

    boolean isAdmitted(String workerId) {
        Session session = sessions.get(workerId);
        return session != null && session.admitted;
    }

    Result toResult() {
        Map<String, TaskState> states = new LinkedHashMap<>();
        tasks.forEach((taskId, track) -> states.put(taskId, track.snapshot()));
        return new Result(List.copyOf(findings), Map.copyOf(states));
    }
}
