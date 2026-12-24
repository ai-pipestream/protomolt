package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.delegation.v1.ReviewCandidateRequest;
import ai.protomolt.proto.delegation.v1.ReviewCandidateResponse;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

/** Applies an external review decision to the open completion candidate. */
final class DelegationReviewAction extends DelegationAction {

    DelegationReviewAction(DelegationBridge bridge) {
        super(bridge);
    }

    @Override
    public String name() {
        return "delegation-review";
    }

    @Override
    public String description() {
        return "Applies the review verdict for a task's open completion candidate: "
                + "REVIEW_DECISION_ACCEPT with a verdict line, or REVIEW_DECISION_REVISE "
                + "with feedback and the failed checks. The candidate must be under review "
                + "(submitted, not yet decided). Supply the attempt and revision of the "
                + "candidate you inspected; a decision for a different candidate is refused.";
    }

    @Override
    public Descriptor requestType() {
        return ReviewCandidateRequest.getDescriptor();
    }

    @Override
    public Descriptor responseType() {
        return ReviewCandidateResponse.getDescriptor();
    }

    @Override
    public Message execute(Message input, ActionContext context, Caller caller)
            throws ActionException {
        ReviewCandidateRequest request = CatalogContract.as(
                input, ReviewCandidateRequest.getDefaultInstance(), name());
        return executeIdempotent(request.getTaskId(), request.getIdempotencyKey(), request, caller,
                committed -> {
                    committedFrame(committed,
                            entry -> entry.getCoordinatorFrame().hasAccepted()
                                    || entry.getCoordinatorFrame().hasRevisionRequested(),
                            "review verdict");
                    return ReviewCandidateResponse.newBuilder()
                            .setOk(true)
                            .setTaskId(request.getTaskId())
                            .setDecision(request.getDecision())
                            .build();
                },
                ignored -> executeReview(request));
    }

    private ReviewCandidateResponse executeReview(ReviewCandidateRequest request)
            throws ActionException {
        try {
            CandidateReviewer.ReviewDecision review = switch (request.getDecision()) {
                case REVIEW_DECISION_ACCEPT -> InvalidContentsException.build(() ->
                        CandidateReviewer.ReviewDecision.accept(request.getVerdict()));
                case REVIEW_DECISION_REVISE -> InvalidContentsException.build(() ->
                        CandidateReviewer.ReviewDecision.revise(request.getFeedback(),
                                request.getFailedChecksList()));
                default -> throw DelegationFailures.rejected(
                        "delegation-review needs a decision the contract defines");
            };
            bridge.review(request.getTaskId(), request.getAttempt(), request.getRevision(), review);
        } catch (RuntimeException e) {
            throw failure(e);
        }
        return ReviewCandidateResponse.newBuilder()
                .setOk(true)
                .setTaskId(request.getTaskId())
                .setDecision(request.getDecision())
                .build();
    }
}
