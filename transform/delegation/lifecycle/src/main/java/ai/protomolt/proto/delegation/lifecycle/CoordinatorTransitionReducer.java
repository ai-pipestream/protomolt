package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Phase;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.ReviewState;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.ReviewStatus;
import ai.protomolt.proto.delegation.lifecycle.DelegationReductionState.Session;
import ai.protomolt.proto.delegation.lifecycle.DelegationReductionState.TaskTrack;
import ai.protomolt.proto.delegation.v1.CandidateReviewIdentity;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.ReviewFailureCode;
import ai.protomolt.proto.delegation.v1.ReviewStarted;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;

/**
 * Applies coordinator-lane admission, offer, lease lifecycle, candidate review, and
 * settlement frames to {@link DelegationReductionState}.
 */
final class CoordinatorTransitionReducer {

    private CoordinatorTransitionReducer() {
    }

    static void reduceCoordinator(String workerId, DelegateResponse frame, TaskTrack task,
                                  DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        switch (frame.getPayloadCase()) {
            case ADMISSION -> reduceAdmission(workerId, frame, state);
            case OFFER -> reduceOffer(workerId, frame, task, state);
            default -> {
                if (task == null) {
                    state.addFinding(taskId, frameId,
                            DelegationReductionState.KIND_TRANSITION,
                            "frame names a task that was never offered");
                    return;
                }
                if (task.phase == Phase.ACCEPTED && !frame.hasTaskMessage()) {
                    state.addFinding(taskId, frameId,
                            DelegationReductionState.KIND_TERMINAL,
                            "the task is accepted; no coordinator frame may follow");
                    return;
                }
                reduceCoordinatorTask(workerId, frame, task, state);
            }
        }
    }

    private static void reduceAdmission(String workerId, DelegateResponse frame,
                                        DelegationReductionState state) {
        Session session = state.sessions.get(workerId);
        if (session == null) {
            state.addFinding("", frame.getFrameId(), DelegationReductionState.KIND_SESSION,
                    "admission for worker '" + workerId
                            + "' that never said hello");
            return;
        }
        session.admitted = frame.getAdmission().getAdmitted();
    }

    private static void reduceOffer(String workerId, DelegateResponse frame, TaskTrack task,
                                    DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        TaskOffer offer = frame.getOffer();
        if (!state.isAdmitted(workerId)) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_SESSION,
                    "offer addressed to worker '" + workerId
                            + "' that was never admitted");
            return;
        }
        TaskTrack current = task;
        if (current == null) {
            current = new TaskTrack(taskId);
            state.tasks.put(taskId, current);
        }
        if (current.phase == Phase.ACCEPTED) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TERMINAL,
                    "the task is accepted; re-offering it is meaningless");
            return;
        }
        if (current.phase != null && !current.attemptTerminal()) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TRANSITION,
                    "offer while the task is " + current.phase + " on attempt "
                            + current.attempt
                            + "; end the open attempt before re-offering");
            return;
        }
        if (offer.getAttempt() != current.lastOfferedAttempt + 1) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TRANSITION,
                    "offer attempt " + offer.getAttempt() + " but the last offer was"
                            + " attempt " + current.lastOfferedAttempt
                            + "; attempts increment by exactly one");
            return;
        }
        if (offer.hasResumeFrom() && !resolvesTo(current, frame, state)) {
            return;
        }
        current.phase = Phase.OFFERED;
        current.attempt = offer.getAttempt();
        current.lastOfferedAttempt = offer.getAttempt();
        current.offeree = workerId;
        current.holder = "";
        current.spec = offer.getSpec();
        current.leaseExpiry = offer.getExpiresAt();
        current.candidateEntry = null;
        current.supersedeReview();
    }

    private static boolean resolvesTo(TaskTrack task, DelegateResponse frame,
                                      DelegationReductionState state) {
        TaskOffer offer = frame.getOffer();
        CheckpointReference reference = offer.getResumeFrom();
        String frameId = frame.getFrameId();
        int offerAttempt = offer.getAttempt();
        if (reference.getAttempt() >= offerAttempt) {
            state.addFinding(task.taskId, frameId, DelegationReductionState.KIND_CHECKPOINT,
                    "resume_from points at attempt " + reference.getAttempt()
                            + " which is not before the offered attempt "
                            + offerAttempt);
            return false;
        }
        String checkpointKey = TaskTrack.checkpointKey(
                reference.getAttempt(), reference.getCheckpointSeq());
        String token = task.checkpointToken(
                reference.getAttempt(), reference.getCheckpointSeq());
        if (token == null) {
            state.addFinding(task.taskId, frameId, DelegationReductionState.KIND_CHECKPOINT,
                    "resume_from names checkpoint " + checkpointKey
                            + " which the task never recorded");
            return false;
        }
        if (!token.equals(reference.getResumeToken())) {
            state.addFinding(task.taskId, frameId, DelegationReductionState.KIND_CHECKPOINT,
                    "resume_from token does not match the recorded checkpoint "
                            + checkpointKey);
            return false;
        }
        return true;
    }

    private static void reduceCoordinatorTask(String workerId, DelegateResponse frame,
                                              TaskTrack task,
                                              DelegationReductionState state) {
        switch (frame.getPayloadCase()) {
            case RENEWAL -> reduceRenewal(frame, task, state);
            case EXPIRED -> reduceExpired(frame, task, state);
            case CANCELLATION -> reduceCancellation(frame, task, state);
            case REVISION_REQUESTED -> reduceRevisionRequested(frame, task, state);
            case ACCEPTED -> reduceAccepted(frame, task, state);
            case REVIEW_STARTED -> reduceReviewStarted(workerId, frame, task, state);
            case REVIEW_FAILED -> reduceReviewFailed(workerId, frame, task, state);
            case REVIEW_DEFERRED -> reduceReviewDeferred(workerId, frame, task, state);
            case TASK_MESSAGE -> reduceTaskMessage(workerId, frame, state);
            default -> state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_TRANSITION,
                    "unexpected coordinator payload " + frame.getPayloadCase());
        }
    }

    private static void reduceRenewal(DelegateResponse frame, TaskTrack task,
                                      DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        int attempt = frame.getRenewal().getAttempt();
        if ((task.phase != Phase.LEASED && task.phase != Phase.CANDIDATE)
                || attempt != task.attempt) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_LEASE,
                    "renewal of attempt " + attempt + " but the task is "
                            + task.phase + " on attempt " + task.attempt);
            return;
        }
        Timestamp expiry = frame.getRenewal().getExpiresAt();
        if (task.leaseExpiry != null
                && Timestamps.compare(expiry, task.leaseExpiry) <= 0) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_LEASE,
                    "renewal expires_at " + Timestamps.toString(expiry)
                            + " does not advance past the declared expiry "
                            + Timestamps.toString(task.leaseExpiry));
            return;
        }
        task.leaseExpiry = expiry;
    }

    private static void reduceExpired(DelegateResponse frame, TaskTrack task,
                                      DelegationReductionState state) {
        int attempt = frame.getExpired().getAttempt();
        if ((task.phase != Phase.LEASED && task.phase != Phase.CANDIDATE)
                || attempt != task.attempt) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_LEASE,
                    "expiry of attempt " + attempt + " but the task is "
                            + task.phase + " on attempt " + task.attempt
                            + "; there is no live lease to expire");
            return;
        }
        task.phase = Phase.EXPIRED;
        task.supersedeReview();
    }

    private static void reduceCancellation(DelegateResponse frame, TaskTrack task,
                                           DelegationReductionState state) {
        String taskId = frame.getTaskId();
        String frameId = frame.getFrameId();
        int attempt = frame.getCancellation().getAttempt();
        if (task.phase != Phase.OFFERED && task.phase != Phase.LEASED
                && task.phase != Phase.CANDIDATE && task.phase != Phase.EXPIRED) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TRANSITION,
                    "cancellation but the task is " + task.phase
                            + "; there is no open attempt to cancel");
            return;
        }
        if (attempt != task.attempt) {
            state.addFinding(taskId, frameId, DelegationReductionState.KIND_TRANSITION,
                    "cancellation of attempt " + attempt
                            + " but the open attempt is " + task.attempt);
            return;
        }
        task.phase = Phase.CANCELLED;
        task.supersedeReview();
    }

    private static void reduceRevisionRequested(DelegateResponse frame, TaskTrack task,
                                                DelegationReductionState state) {
        int attempt = frame.getRevisionRequested().getAttempt();
        int revision = frame.getRevisionRequested().getRevision();
        if (attempt != task.attempt || task.phase != Phase.CANDIDATE
                || revision != task.candidateRevision) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_REVISION,
                    "revision request for attempt " + attempt
                            + " revision " + revision
                            + " but the task is " + task.phase
                            + " on attempt " + task.attempt
                            + " with open candidate revision "
                            + task.candidateRevision);
            return;
        }
        String invocationId = frame.getRevisionRequested().getReviewInvocationId();
        if (!validVerdictInvocation(task, invocationId, frame, state)) {
            return;
        }
        task.phase = Phase.LEASED;
        task.expectedRevision = revision + 1;
        task.review = new ReviewState(ReviewStatus.REVISION_REQUESTED,
                task.review.started(), ReviewFailureCode.REVIEW_FAILURE_CODE_UNSPECIFIED);
    }

    private static void reduceAccepted(DelegateResponse frame, TaskTrack task,
                                       DelegationReductionState state) {
        int attempt = frame.getAccepted().getAttempt();
        int revision = frame.getAccepted().getRevision();
        if (attempt != task.attempt || task.phase != Phase.CANDIDATE
                || revision != task.candidateRevision) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_REVISION,
                    "acceptance of attempt " + attempt + " revision " + revision
                            + " but the task is " + task.phase
                            + " on attempt " + task.attempt
                            + " with open candidate revision " + task.candidateRevision);
            return;
        }
        String invocationId = frame.getAccepted().getReviewInvocationId();
        if (!validVerdictInvocation(task, invocationId, frame, state)) {
            return;
        }
        task.phase = Phase.ACCEPTED;
        task.review = new ReviewState(ReviewStatus.ACCEPTED, task.review.started(),
                ReviewFailureCode.REVIEW_FAILURE_CODE_UNSPECIFIED);
    }

    private static void reduceReviewStarted(String workerId, DelegateResponse frame,
                                            TaskTrack task,
                                            DelegationReductionState state) {
        ReviewStarted started = frame.getReviewStarted();
        CandidateReviewIdentity identity = started.getIdentity();
        String frameId = frame.getFrameId();
        if (task.phase != Phase.CANDIDATE || task.offerEntry == null
                || task.candidateEntry == null || !workerId.equals(task.holder)) {
            state.addFinding(task.taskId, frameId, DelegationReductionState.KIND_REVIEW,
                    "review start has no current candidate and selected offer");
            return;
        }
        CandidateReviewIdentity expected = DelegationReviewBindings.identity(
                task.offerEntry, task.candidateEntry, identity.getInvocationId());
        if (!identity.equals(expected)) {
            state.addFinding(task.taskId, frameId, DelegationReductionState.KIND_REVIEW,
                    "review identity differs from the current offer or candidate entry");
            return;
        }
        if (state.invocationIds.contains(identity.getInvocationId())) {
            state.addFinding(task.taskId, frameId, DelegationReductionState.KIND_DUPLICATE,
                    "review invocation id was already recorded");
            return;
        }
        if (started.getRetryId().isEmpty()) {
            if (task.review.status() != ReviewStatus.LEGACY_PENDING
                    || !task.candidateEntry.equals(state.previous)) {
                state.addFinding(task.taskId, frameId, DelegationReductionState.KIND_REVIEW,
                        "initial review must immediately follow a new candidate");
                return;
            }
        } else {
            if (state.retryIds.contains(started.getRetryId())) {
                state.addFinding(task.taskId, frameId,
                        DelegationReductionState.KIND_DUPLICATE,
                        "review retry id was already recorded");
                return;
            }
            if (task.review.status() != ReviewStatus.FAILED
                    || !started.getPreviousInvocationId().equals(
                            task.review.started().getIdentity().getInvocationId())) {
                state.addFinding(task.taskId, frameId, DelegationReductionState.KIND_REVIEW,
                        "retry must name the latest failed invocation");
                return;
            }
        }
        state.invocationIds.add(identity.getInvocationId());
        if (!started.getRetryId().isEmpty()) {
            state.retryIds.add(started.getRetryId());
        }
        task.review = new ReviewState(ReviewStatus.RUNNING, started,
                ReviewFailureCode.REVIEW_FAILURE_CODE_UNSPECIFIED);
    }

    private static void reduceReviewFailed(String workerId, DelegateResponse frame,
                                           TaskTrack task,
                                           DelegationReductionState state) {
        if (!validTerminalReview(workerId, frame, task, state)) {
            return;
        }
        if (frame.getReviewFailed().getCode()
                == ReviewFailureCode.REVIEW_FAILURE_CODE_DEADLINE
                && Timestamps.compare(frame.getSentAt(),
                        task.review.started().getDeadline()) < 0) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_REVIEW,
                    "deadline failure precedes the review deadline");
            return;
        }
        task.review = new ReviewState(ReviewStatus.FAILED, task.review.started(),
                frame.getReviewFailed().getCode());
    }

    private static void reduceReviewDeferred(String workerId, DelegateResponse frame,
                                             TaskTrack task,
                                             DelegationReductionState state) {
        if (!validTerminalReview(workerId, frame, task, state)) {
            return;
        }
        if (Timestamps.compare(frame.getSentAt(),
                task.review.started().getDeadline()) >= 0) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_REVIEW,
                    "deferred review reached the deadline and must fail instead");
            return;
        }
        task.review = new ReviewState(ReviewStatus.DEFERRED, task.review.started(),
                ReviewFailureCode.REVIEW_FAILURE_CODE_UNSPECIFIED);
    }

    private static void reduceTaskMessage(String workerId, DelegateResponse frame,
                                          DelegationReductionState state) {
        // Non-transitioning by contract: recorded and sequenced like any
        // frame, but it never moves the lifecycle. The coordinator is the
        // only sender on this lane, and the message must address the
        // worker whose stream carried it.
        if (!frame.getTaskMessage().getSender().equals(DelegationValidation.COORDINATOR)
                || !frame.getTaskMessage().getRecipient().equals(workerId)) {
            state.addFinding(frame.getTaskId(), frame.getFrameId(),
                    DelegationReductionState.KIND_SESSION,
                    "coordinator task message must name sender 'coordinator'"
                            + " and recipient '" + workerId + "'");
        }
    }

    private static boolean validTerminalReview(String workerId, DelegateResponse frame,
                                               TaskTrack task,
                                               DelegationReductionState state) {
        CandidateReviewIdentity identity = frame.hasReviewFailed()
                ? frame.getReviewFailed().getIdentity()
                : frame.getReviewDeferred().getIdentity();
        if (task.phase == Phase.CANDIDATE && workerId.equals(task.holder)
                && task.review.status() == ReviewStatus.RUNNING
                && identity.equals(task.review.started().getIdentity())
                && Timestamps.compare(
                        frame.getSentAt(), task.review.started().getStartedAt()) >= 0) {
            return true;
        }
        state.addFinding(task.taskId, frame.getFrameId(),
                DelegationReductionState.KIND_REVIEW,
                "review outcome does not end the current started invocation");
        return false;
    }

    private static boolean validVerdictInvocation(TaskTrack task, String invocationId,
                                                  DelegateResponse frame,
                                                  DelegationReductionState state) {
        boolean valid = switch (task.review.status()) {
            case RUNNING -> invocationId.equals(
                    task.review.started().getIdentity().getInvocationId());
            case LEGACY_PENDING, FAILED, DEFERRED -> invocationId.isEmpty();
            default -> false;
        };
        if (valid && task.review.status() == ReviewStatus.RUNNING) {
            ReviewStarted started = task.review.started();
            Timestamp sentAt = frame.getSentAt();
            valid = Timestamps.compare(sentAt, started.getStartedAt()) >= 0
                    && Timestamps.compare(sentAt, started.getDeadline()) < 0;
        }
        if (!valid) {
            state.addFinding(task.taskId, frame.getFrameId(),
                    DelegationReductionState.KIND_REVIEW,
                    "verdict invocation or time does not match the open review");
        }
        return valid;
    }
}
