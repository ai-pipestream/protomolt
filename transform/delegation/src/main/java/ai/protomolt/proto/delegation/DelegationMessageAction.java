package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.DelegationValidation;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.SendTaskMessageRequest;
import ai.protomolt.proto.delegation.v1.SendTaskMessageResponse;
import ai.protomolt.proto.delegation.v1.TaskMessage;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

/** Sends one non-transitioning structured task message in either direction. */
final class DelegationMessageAction extends DelegationAction {

    DelegationMessageAction(DelegationBridge bridge) {
        super(bridge);
    }

    @Override
    public String name() {
        return "delegation-message";
    }

    @Override
    public String description() {
        return "Sends a non-transitioning task message: a worker's question or note to the "
                + "coordinator, or the coordinator's answer or guidance to a worker. The "
                + "message is recorded and sequenced like any frame but never moves the "
                + "lifecycle. 'sender' is 'coordinator' or a registered worker id; kind is a "
                + "TaskMessageKind name (QUESTION, ANSWER, GUIDANCE, NOTE with the "
                + "TASK_MESSAGE_KIND_ prefix).";
    }

    @Override
    public Descriptor requestType() {
        return SendTaskMessageRequest.getDescriptor();
    }

    @Override
    public Descriptor responseType() {
        return SendTaskMessageResponse.getDescriptor();
    }

    @Override
    public Message execute(Message input, ActionContext context, Caller caller)
            throws ActionException {
        SendTaskMessageRequest request = CatalogContract.as(
                input, SendTaskMessageRequest.getDefaultInstance(), name());
        return executeIdempotent(request.getTaskId(), request.getIdempotencyKey(), request, caller,
                committed -> {
                    TranscriptEntry sent = committedFrame(committed,
                            entry -> entry.getWorkerFrame().hasTaskMessage()
                                    || entry.getCoordinatorFrame().hasTaskMessage(),
                            "task message");
                    return SendTaskMessageResponse.newBuilder()
                            .setOk(true)
                            .setMessage(sent.hasWorkerFrame()
                                    ? sent.getWorkerFrame().getTaskMessage()
                                    : sent.getCoordinatorFrame().getTaskMessage())
                            .build();
                },
                ignored -> executeSend(request));
    }

    private SendTaskMessageResponse executeSend(SendTaskMessageRequest request)
            throws ActionException {
        String sender = request.getSender();
        TaskMessage message;
        try {
            if (DelegationValidation.COORDINATOR.equals(sender)) {
                message = bridge.sendCoordinatorMessage(request.getRecipient(),
                        request.getTaskId(), request.getKind(), request.getText(),
                        request.getReplyTo(), request.getArtifactsList());
            } else {
                message = bridge.sendWorkerMessage(sender,
                        new DelegationBridge.WorkerMessageDraft(
                                request.getTaskId(),
                                request.getKind(),
                                request.getText(),
                                request.getReplyTo(),
                                request.getArtifactsList()),
                        request.hasSettlement() ? request.getSettlement() : null);
            }
        } catch (RuntimeException e) {
            throw failure(sender, e);
        }
        return SendTaskMessageResponse.newBuilder()
                .setOk(true)
                .setMessage(message)
                .build();
    }
}
