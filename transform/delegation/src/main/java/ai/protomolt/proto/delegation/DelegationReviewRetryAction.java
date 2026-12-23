package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.delegation.v1.RetryCandidateReviewRequest;
import ai.protomolt.proto.delegation.v1.RetryCandidateReviewResponse;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

/** Restarts a failed review through the coordinator's durable retry boundary. */
final class DelegationReviewRetryAction extends DelegationAction {
    static final String NAME = "delegation-review-retry";

    DelegationReviewRetryAction(DelegationBridge bridge) {
        super(bridge);
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public String description() {
        return "Retries the identified failed review of the current candidate. "
                + "Reuse the same retry UUID and request after a lost reply. "
                + "A committed retry returns its recorded invocation without dispatching again. "
                + "Deferred manual reviews cannot retry.";
    }

    @Override
    public Descriptor requestType() {
        return RetryCandidateReviewRequest.getDescriptor();
    }

    @Override
    public Descriptor responseType() {
        return RetryCandidateReviewResponse.getDescriptor();
    }

    @Override
    public Message execute(Message input, ActionContext context, Caller caller) throws ActionException {
        RetryCandidateReviewRequest request = CatalogContract.as(
                input, RetryCandidateReviewRequest.getDefaultInstance(), name());
        // Retry UUIDs are unique across tasks. Only the owner may reconstruct the reply.
        return executeIdempotent("global", request.getRetryId(), request, caller,
                committed -> {
                    var start = committedFrame(committed,
                            entry -> entry.getCoordinatorFrame().hasReviewStarted(), "review start");
                    return RetryCandidateReviewResponse.newBuilder().setRequest(request)
                            .setIdentity(start.getCoordinatorFrame().getReviewStarted().getIdentity()).build();
                }, ignored -> retry(request));
    }

    private RetryCandidateReviewResponse retry(RetryCandidateReviewRequest request) throws ActionException {
        try {
            return bridge.retryCandidateReview(request);
        } catch (RuntimeException failure) {
            throw failure(failure);
        }
    }
}
