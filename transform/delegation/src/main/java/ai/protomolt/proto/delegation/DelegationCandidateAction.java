package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.DeliverableContracts;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.SubmitCandidateRequest;
import ai.protomolt.proto.delegation.v1.SubmitCandidateResponse;
import ai.protomolt.proto.delegation.v1.TaskSettlement;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.util.JsonFormat;

/** Submits one revision of completion evidence for coordinator review. */
final class DelegationCandidateAction extends DelegationAction {

    DelegationCandidateAction(DelegationBridge bridge) {
        super(bridge);
    }

    @Override
    public String name() {
        return "delegation-candidate";
    }

    @Override
    public String description() {
        return "Submits a completion candidate for review: the CompletionCandidate as proto3 "
                + "JSON with the attempt, the expected revision, a summary, passing evidence "
                + "for every required check of the offer's spec, and at least one commit or "
                + "artifact reference. When the offer's spec declared a deliverable "
                + "contract, the candidate must also carry result as {\"@type\": "
                + "\"type.googleapis.com/<typeName>\", ...} matching the contract's "
                + "rendered jsonSchema; the coordinator checks it against the contract's "
                + "declared rules and refuses the candidate before review if it does not "
                + "hold. The coordinator answers with acceptance or a revision "
                + "request on the event feed; a worker can never mark its own task done.";
    }

    @Override
    public Descriptor requestType() {
        return SubmitCandidateRequest.getDescriptor();
    }

    @Override
    public Descriptor responseType() {
        return SubmitCandidateResponse.getDescriptor();
    }

    /**
     * The types that the task's offer declares. Without the type of the result the request cannot be
     * read, and that refusal is for good as well. So when the type is not among those that this
     * coordinator knows, it looks for a newer offer first.
     */
    @Override
    public JsonFormat.TypeRegistry typeRegistry(ObjectNode input) throws ActionException {
        String taskId = input.path("taskId").asText();
        String type = input.path("candidate").path("result").path("@type").asText();
        try {
            return bridge.coordinator().confirmRefusal(() -> declaredTypes(taskId, type));
        } catch (NotRecordedException unknown) {
            return declaredTypes(taskId, "");
        } catch (RefusalNotConfirmedException unread) {
            throw failure(unread);
        }
    }

    private JsonFormat.TypeRegistry declaredTypes(String taskId, String type) {
        JsonFormat.TypeRegistry declared = bridge.coordinator().deliverableContract(taskId)
                .map(DeliverableContracts::typeRegistry)
                .orElseGet(JsonFormat.TypeRegistry::getEmptyTypeRegistry);
        if (!type.isEmpty() && declared.find(type.substring(type.lastIndexOf('/') + 1)) == null) {
            throw new NotRecordedException("no offer of task " + taskId + " declares the type " + type);
        }
        return declared;
    }

    @Override
    public Message execute(Message input, ActionContext context, Caller caller)
            throws ActionException {
        SubmitCandidateRequest request = CatalogContract.as(
                input, SubmitCandidateRequest.getDefaultInstance(), name());
        return executeIdempotent(request.getTaskId(), request.getIdempotencyKey(), request, caller,
                committed -> {
                    committedFrame(committed, entry -> entry.getWorkerFrame().hasCompletion(),
                            "completion");
                    return SubmitCandidateResponse.newBuilder()
                            .setOk(true)
                            .setTaskId(request.getTaskId())
                            .setAttempt(request.getCandidate().getAttempt())
                            .setRevision(request.getCandidate().getRevision())
                            .build();
                },
                ignored -> executeSubmit(request));
    }

    private SubmitCandidateResponse executeSubmit(SubmitCandidateRequest request)
            throws ActionException {
        CompletionCandidate candidate = request.getCandidate();
        TaskSettlement settlement = null;
        if (!request.getModelUsed().isEmpty()
                || request.getInputTokens() > 0
                || request.getOutputTokens() > 0) {
            settlement = TaskSettlement.newBuilder()
                    .setModelUsed(request.getModelUsed())
                    .setInputTokens(request.getInputTokens())
                    .setOutputTokens(request.getOutputTokens())
                    .build();
        }
        try {
            bridge.submitCandidate(
                    request.getWorkerId(), request.getTaskId(), candidate, settlement);
        } catch (RuntimeException e) {
            throw failure(request.getWorkerId(), e);
        }
        return SubmitCandidateResponse.newBuilder()
                .setOk(true)
                .setTaskId(request.getTaskId())
                .setAttempt(candidate.getAttempt())
                .setRevision(candidate.getRevision())
                .build();
    }
}
