package ai.protomolt.proto.workflow;

import static ai.protomolt.proto.workflow.ReplayFixtures.mask;
import static ai.protomolt.proto.workflow.ReplayFixtures.parse;
import static ai.protomolt.proto.workflow.ReplayFixtures.valid;
import static ai.protomolt.proto.workflow.WorkflowReplay.fail;
import static ai.protomolt.proto.workflow.WorkflowReplay.terminalTail;

import ai.protomolt.proto.grpc.workflow.ArtifactRepository;
import ai.protomolt.proto.grpc.workflow.v1.EdgeEvidence;
import ai.protomolt.proto.grpc.workflow.v1.RunEvidence;
import ai.protomolt.proto.grpc.workflow.v1.StepEvidence;
import ai.protomolt.proto.grpc.workflow.v1.StepStatus;
import ai.protomolt.proto.grpc.workflow.v1.Workflow;
import ai.protomolt.proto.grpc.workflow.v1.WorkflowStep;
import ai.protomolt.proto.projection.MessageProjection;
import ai.protomolt.proto.projection.ProjectionException;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Message;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Offline replay of one fanned-out edge step. */
final class WorkflowFanOutReplay {

    private WorkflowFanOutReplay() {
    }

    /**
     * The recorded item count must equal the re-derived items cardinality and the branch
     * count; every branch id must be its stable identity; a branch whose item fails
     * re-validation must be recorded FAILED; each recorded branch output re-parses and
     * re-validates; and the collected message rebuilt from the successful outputs in index
     * order must equal the recorded response artifact.
     *
     * @return null when the step verified; the terminal result otherwise
     */
    static WorkflowReplay.ReplayResult replayFanOut(
            Workflow workflow, RunEvidence evidence, int index,
            WorkflowStep step, StepEvidence recorded,
            List<FileDescriptor> schema, ArtifactRepository artifacts,
            Map<String, Message> scope, List<WorkflowReplay.StepReplay> steps, Message produced,
            MessageProjection projection,
            EdgeEvidence edgeEvidence)
            throws IOException {
        String name = step.getName();
        var fanOut = step.getFanOut();
        List<Message> items;
        try {
            items = EdgeFlow.items(produced, fanOut.getItems());
        } catch (IllegalArgumentException e) {
            return fail(steps, name, recorded.getStatus(),
                    "fan-out items path rejected: " + e.getMessage());
        }
        if (edgeEvidence.getItemCount() != items.size()) {
            return fail(steps, name, recorded.getStatus(),
                    "recorded item count " + edgeEvidence.getItemCount()
                            + " differs from the produced message's items cardinality "
                            + items.size());
        }
        if (edgeEvidence.getBranchesCount() != items.size()) {
            return fail(steps, name, recorded.getStatus(),
                    "recorded branch count " + edgeEvidence.getBranchesCount()
                            + " differs from the item count " + items.size());
        }
        Descriptor branchOutputType = step.hasStructured()
                ? ReplaySchema.findMessage(schema, step.getStructured().getTargetType())
                : CompiledWorkflow.resolveMethod(schema, step.getMethod()).getOutputType();
        if (branchOutputType == null) {
            return fail(steps, name, recorded.getStatus(),
                    "branch output type not in the replay schema");
        }
        Descriptor collectType = ReplaySchema.findMessage(schema, fanOut.getCollectType());
        if (collectType == null) {
            return fail(steps, name, recorded.getStatus(),
                    "collect type " + fanOut.getCollectType()
                            + " not in the replay schema");
        }
        boolean allValid = true;
        List<Message> outputs = new ArrayList<>(items.size());
        for (int i = 0; i < items.size(); i++) {
            var branch = edgeEvidence.getBranches(i);
            if (!branch.getBranchId().equals(FanOutBranches.branchId(name, i))) {
                return fail(steps, name, recorded.getStatus(),
                        "recorded branch " + i + " is '" + branch.getBranchId()
                                + "' but its stable identity is '" + FanOutBranches.branchId(name, i) + "'");
            }
            // Re-run the per-item projection and validation: an item that fails here
            // never executed, so its branch must be recorded FAILED.
            Message value = items.get(i);
            boolean itemValid = true;
            if (projection != null) {
                try {
                    value = projection.project(value);
                } catch (ProjectionException e) {
                    itemValid = false;
                }
            }
            if (itemValid && (step.getEdge().getValidate() || workflow.getValidateContract())) {
                itemValid = ProtoValidator.forMessageType(value.getDescriptorForType())
                        .validate(value).valid();
            }
            if (!itemValid) {
                allValid = false;
            }
            if (branch.getStatus() == StepStatus.STEP_STATUS_SUCCEEDED) {
                if (!itemValid) {
                    return fail(steps, name, recorded.getStatus(),
                            "recorded branch '" + branch.getBranchId()
                                    + "' succeeded but its item fails validation");
                }
                if (!branch.hasResponseArtifact()) {
                    return fail(steps, name, recorded.getStatus(),
                            "succeeded branch '" + branch.getBranchId()
                                    + "' records no response artifact");
                }
                Message output = parse(artifacts, branch.getResponseArtifact(),
                        branchOutputType, "response of branch " + branch.getBranchId());
                if (step.hasStructured() || step.getValidateResponse() || workflow.getValidateContract()) {
                    ValidationResult result = ProtoValidator
                            .forMessageType(branchOutputType).validate(output);
                    if (!result.valid()) {
                        return fail(steps, name, recorded.getStatus(),
                                "recorded branch '" + branch.getBranchId()
                                        + "' response fails validation: "
                                        + result.violations());
                    }
                }
                outputs.add(output);
            } else if (branch.hasResponseArtifact()) {
                return fail(steps, name, recorded.getStatus(),
                        "failed branch '" + branch.getBranchId()
                                + "' records a response artifact");
            }
        }
        if (allValid != edgeEvidence.getValidationPassed()) {
            return fail(steps, name, recorded.getStatus(),
                    "recorded edge verdict " + edgeEvidence.getValidationPassed()
                            + " but the re-derived items validate to " + allValid);
        }
        if (recorded.getStatus() != StepStatus.STEP_STATUS_SUCCEEDED) {
            // A failed fan-out step ends the run; nothing after it can be replayed.
            steps.add(new WorkflowReplay.StepReplay(name, recorded.getStatus(), true, ""));
            return terminalTail(workflow, evidence, index, steps);
        }
        if (!recorded.hasResponseArtifact()) {
            return fail(steps, name, recorded.getStatus(),
                    "succeeded fan-out step records no response artifact");
        }
        Message collected = parse(artifacts, recorded.getResponseArtifact(), collectType,
                "collected message of step " + name);
        if (workflow.getValidateContract() && !valid(collected)) {
            return fail(steps, name, recorded.getStatus(), "collected response fails contract validation");
        }
        Message expected;
        try {
            expected = mask(EdgeFlow.collect(collectType, fanOut.getCollectInto(),
                    outputs));
        } catch (IllegalArgumentException e) {
            return fail(steps, name, recorded.getStatus(),
                    "fan-out collect could not be rebuilt: " + e.getMessage());
        }
        if (!collected.equals(expected)) {
            return fail(steps, name, recorded.getStatus(),
                    "recorded collected message differs from the branch outputs in "
                            + "index order");
        }
        scope.put(name, collected);
        steps.add(new WorkflowReplay.StepReplay(name, recorded.getStatus(), true, ""));
        return null;
    }
}
