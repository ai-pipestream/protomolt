package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.CandidateReviewer.ReviewDecision;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.DelegationReviewBindings;
import ai.protomolt.proto.delegation.v1.CandidateReviewIdentity;
import ai.protomolt.proto.delegation.v1.CompletionAccepted;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.RetryCandidateReviewRequest;
import ai.protomolt.proto.delegation.v1.RetryCandidateReviewResponse;
import ai.protomolt.proto.delegation.v1.ReviewStarted;
import ai.protomolt.proto.delegation.v1.RevisionRequested;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.validate.ProtoValidator;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Candidate review verdict settlement and review-retry dispatch: external {@code review}
 * decisions, idempotent failed-review retries, acceptance and revision frame emission, and
 * native protobuf message validation.
 */
final class CoordinatorReviewSettlement {

    private static final ProtoValidator VALIDATOR = ProtoValidator.create();

    private final CoordinatorPublication publication;
    private final CoordinatorReviewRuntime reviewRuntime;
    private final CoordinatorLeaseSchedule leaseSchedule;

    CoordinatorReviewSettlement(CoordinatorPublication publication,
            CoordinatorReviewRuntime reviewRuntime,
            CoordinatorLeaseSchedule leaseSchedule) {
        this.publication = Objects.requireNonNull(publication, "publication");
        this.reviewRuntime = Objects.requireNonNull(reviewRuntime, "reviewRuntime");
        this.leaseSchedule = Objects.requireNonNull(leaseSchedule, "leaseSchedule");
    }

    /** Applies an external review decision to its identified completion candidate. */
    void review(String taskId, int attempt, int revision, ReviewDecision decision) {
        if (attempt < 1 || revision < 1) {
            throw new IllegalArgumentException("review attempt and revision must be positive");
        }
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            TaskRuntime task = state.requireTask(taskId);
            requireUnderReview(task, attempt, revision);
            reviewRuntime.settleExpiredReview(task);
            String invocation = reviewRuntime.currentReview(task).status()
                    == DelegationReducer.ReviewStatus.RUNNING
                    ? reviewRuntime.currentReview(task).started().getIdentity().getInvocationId()
                    : "";
            applyReview(task, Objects.requireNonNull(decision, "decision"), invocation);
        } finally {
            publication.lock().unlock();
        }
    }

    /**
     * A verdict is about the candidate that its author has read. So a review of any other candidate
     * does not wait until that one is there, also when nobody submitted it yet.
     */
    private static void requireUnderReview(TaskRuntime task, int attempt, int revision) {
        boolean open = task.phase == DelegationReducer.Phase.CANDIDATE;
        if (!open || task.attempt != attempt || task.lastRevision() != revision) {
            throw new TaskMovedOnException((open ? "review does not match the open candidate"
                    : "task has no candidate under review") + ": revision " + revision + " of attempt "
                    + attempt + ", but the task is " + task.phase + " on attempt " + task.attempt
                    + " with revision " + task.lastRevision());
        }
    }

    /** Retries only the latest failed invocation of the current candidate. */
    RetryCandidateReviewResponse retryCandidateReview(RetryCandidateReviewRequest request) {
        requireNative(request, "invalid review retry request");
        CoordinatorReviewRuntime.ReviewDispatch dispatch;
        RetryCandidateReviewResponse response;
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            Optional<RetryCandidateReviewResponse> replayed = findExistingRetry(state, request);
            if (replayed.isPresent()) {
                return replayed.get();
            }
            TaskRuntime task = state.requireTask(request.getTaskId());
            if (task.phase == DelegationReducer.Phase.CANDIDATE) {
                reviewRuntime.settleExpiredReview(task);
            }
            DelegationReducer.ReviewState review = reviewRuntime.currentReview(task);
            if (task.phase != DelegationReducer.Phase.CANDIDATE
                    || task.attempt != request.getAttempt()
                    || task.candidate.getRevision() != request.getRevision()
                    || review.status() != DelegationReducer.ReviewStatus.FAILED
                    || !review.started().getIdentity().getInvocationId().equals(
                            request.getExpectedInvocationId())) {
                throw new IllegalArgumentException(
                        "review retry does not match the latest failed candidate");
            }
            var previous = review.started().getIdentity();
            var identity = DelegationReviewBindings.identity(
                    reviewRuntime.selectedOfferEntry(task),
                    reviewRuntime.selectedCandidateEntry(task),
                    UUID.randomUUID().toString());
            if (!identity.toBuilder().setInvocationId(previous.getInvocationId()).build()
                    .equals(previous)) {
                throw new IllegalStateException("current review identity is inconsistent");
            }
            ReviewStarted started = reviewRuntime.newReviewStart(identity,
                    request.getExpectedInvocationId(), request.getRetryId());
            Session session = state.requireAdmittedWorker(task.workerId);
            long seq = session.peekNextCoordinatorSeq(task.taskId, task.attempt);
            DelegateResponse frame = reviewRuntime.reviewStartFrame(task, seq, started);
            publication.append(TranscriptEntry.newBuilder()
                    .setWorkerId(task.workerId)
                    .setLane(Lane.LANE_COORDINATOR)
                    .setCoordinatorFrame(frame)
                    .build());
            session.commitCoordinatorSeq(task.taskId, task.attempt, seq);
            leaseSchedule.scheduleReviewDeadline(task.taskId, started);
            publication.deliver(session, frame);
            response = retryResponse(request, identity);
            dispatch = new CoordinatorReviewRuntime.ReviewDispatch(task.taskId, started);
        } finally {
            publication.lock().unlock();
        }
        reviewRuntime.dispatchReview(dispatch);
        return response;
    }

    /**
     * Emits the coordinator verdict or revision request for {@code decision}, re-arming the
     * worker lease when a revision hands the task back. Callers hold the coordinator monitor.
     */
    void applyReview(TaskRuntime task, ReviewDecision decision, String invocationId) {
        Session session = publication.state().requireAdmittedWorker(task.workerId);
        switch (decision) {
            case ReviewDecision.Accept(String verdict) -> {
                CompletionAccepted.Builder accepted = CompletionAccepted.newBuilder()
                        .setAttempt(task.attempt)
                        .setRevision(task.candidate.getRevision())
                        .setVerdict(verdict)
                        .setReviewInvocationId(invocationId);
                if (!task.acceptedProfileId.isEmpty()) {
                    accepted.setProfileId(task.acceptedProfileId);
                }
                if (!task.latestModelUsed.isEmpty()) {
                    accepted.setModelUsed(task.latestModelUsed);
                }
                CompletionAccepted payload = accepted.build();
                publication.emit(session, task.taskId, task.attempt,
                        DelegateResponse.newBuilder().setAccepted(payload), () -> {
                            task.phase = DelegationReducer.Phase.ACCEPTED;
                            task.leaseGeneration++;
                        });
            }
            case ReviewDecision.Revise(String feedback, List<String> failedChecks) -> {
                RevisionRequested payload = RevisionRequested.newBuilder()
                        .setAttempt(task.attempt)
                        .setRevision(task.candidate.getRevision())
                        .setFeedback(feedback)
                        .addAllFailedChecks(failedChecks)
                        .setReviewInvocationId(invocationId)
                        .build();
                publication.emit(session, task.taskId, task.attempt,
                        DelegateResponse.newBuilder().setRevisionRequested(payload),
                        () -> task.phase = DelegationReducer.Phase.LEASED);
                leaseSchedule.rearmLease(task, session);
            }
            // The candidate stays open for an explicit review action; the
            // lifecycle does not move.
            case ReviewDecision.Pending _ -> {
            }
        }
        leaseSchedule.wakeTimers(); // The verdict has ended the review.
    }

    private Optional<RetryCandidateReviewResponse> findExistingRetry(
            DelegationCoordinatorState state, RetryCandidateReviewRequest request) {
        for (TranscriptEntry entry : state.entries) {
            if (!entry.hasCoordinatorFrame()
                    || !entry.getCoordinatorFrame().hasReviewStarted()) {
                continue;
            }
            ReviewStarted existing = entry.getCoordinatorFrame().getReviewStarted();
            if (!existing.getRetryId().equals(request.getRetryId())) {
                continue;
            }
            var identity = existing.getIdentity();
            if (!publication.matchesRequest(entry)
                    || !identity.getTaskId().equals(request.getTaskId())
                    || identity.getAttempt() != request.getAttempt()
                    || identity.getRevision() != request.getRevision()
                    || !existing.getPreviousInvocationId().equals(
                            request.getExpectedInvocationId())) {
                throw new IllegalArgumentException(
                        "review retry id was used for another request");
            }
            return Optional.of(retryResponse(request, identity));
        }
        return Optional.empty();
    }

    private static RetryCandidateReviewResponse retryResponse(
            RetryCandidateReviewRequest request, CandidateReviewIdentity identity) {
        RetryCandidateReviewResponse response = RetryCandidateReviewResponse.newBuilder()
                .setRequest(request)
                .setIdentity(identity)
                .build();
        requireNative(response, "invalid review retry response");
        return response;
    }

    private static void requireNative(Message value, String description) {
        if (value == null || !nativeValid(value)) {
            throw new IllegalArgumentException(description);
        }
    }

    private static boolean nativeValid(Message value) {
        if (!value.getUnknownFields().asMap().isEmpty()
                || !VALIDATOR.validate(value).valid()) {
            return false;
        }
        for (var field : value.getAllFields().entrySet()) {
            if (field.getKey().getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            if (field.getKey().isRepeated()) {
                for (Object nested : (List<?>) field.getValue()) {
                    if (!nativeValid((Message) nested)) {
                        return false;
                    }
                }
            } else if (!nativeValid((Message) field.getValue())) {
                return false;
            }
        }
        return true;
    }
}
