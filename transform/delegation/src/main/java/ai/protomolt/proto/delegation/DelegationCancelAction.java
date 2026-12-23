package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.delegation.v1.CancelTaskRequest;
import ai.protomolt.proto.delegation.v1.CancelTaskResponse;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

/** Cancels a task's open offer, lease, or candidate review, or holds an expired task. */
final class DelegationCancelAction extends DelegationAction {

    DelegationCancelAction(DelegationBridge bridge) {
        super(bridge);
    }

    @Override
    public String name() {
        return "delegation-cancel";
    }

    @Override
    public String description() {
        return "Cancels a task's open attempt with a bounded reason; cancelling an "
                + "expired task holds it so no automatic re-offer resumes it. "
                + "Cancellation is terminal the moment the coordinator emits it; a "
                + "completion candidate that arrives afterwards races the "
                + "cancellation and loses.";
    }

    @Override
    public Descriptor requestType() {
        return CancelTaskRequest.getDescriptor();
    }

    @Override
    public Descriptor responseType() {
        return CancelTaskResponse.getDescriptor();
    }

    @Override
    public Message execute(Message input, ActionContext context, Caller caller)
            throws ActionException {
        CancelTaskRequest request = CatalogContract.as(
                input, CancelTaskRequest.getDefaultInstance(), name());
        return executeIdempotent(request.getTaskId(), request.getIdempotencyKey(), request, caller,
                committed -> {
                    committedFrame(committed,
                            entry -> entry.getCoordinatorFrame().hasCancellation(),
                            "cancellation");
                    return CancelTaskResponse.newBuilder()
                            .setOk(true)
                            .setTaskId(request.getTaskId())
                            .build();
                },
                ignored -> {
                    try {
                        bridge.cancel(request.getTaskId(), request.getReason());
                    } catch (RuntimeException e) {
                        throw failure(e);
                    }
                    return CancelTaskResponse.newBuilder()
                            .setOk(true)
                            .setTaskId(request.getTaskId())
                            .build();
                });
    }
}
