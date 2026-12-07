package ai.protomolt.proto.workflow;

import static ai.protomolt.proto.workflow.ReplayFixtures.mask;
import static ai.protomolt.proto.workflow.ReplayFixtures.parse;
import static ai.protomolt.proto.workflow.ReplayFixtures.valid;

import ai.protomolt.proto.grpc.workflow.v1.BranchEvidence;
import ai.protomolt.proto.grpc.workflow.v1.BranchFailurePolicy;
import ai.protomolt.proto.grpc.workflow.v1.EdgeEvidence;
import ai.protomolt.proto.grpc.workflow.v1.StepEvidence;
import ai.protomolt.proto.grpc.workflow.v1.StepStatus;
import ai.protomolt.proto.grpc.workflow.v1.WorkflowStep;
import ai.protomolt.proto.projection.MessageProjection;
import ai.protomolt.proto.projection.ProjectionException;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Offline replay of one fanned-out edge step. */
final class WorkflowFanOutReplay {

    private final WorkflowReplay replay;
    private final int index;
    private final WorkflowStep step;
    private final StepEvidence recorded;
    private final MessageProjection projection;

    private WorkflowFanOutReplay(WorkflowReplay replay, int index, MessageProjection projection) {
        this.replay = replay;
        this.index = index;
        this.step = replay.workflow().getSteps(index);
        this.recorded = replay.evidence().getSteps(index);
        this.projection = projection;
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
            WorkflowReplay replay, int index, Message produced, MessageProjection projection)
            throws IOException {
        return new WorkflowFanOutReplay(replay, index, projection).run(produced);
    }

    private WorkflowReplay.ReplayResult run(Message produced) throws IOException {
        String name = step.getName();
        var fanOut = step.getFanOut();
        List<Message> items;
        try {
            items = EdgeFlow.items(produced, fanOut.getItems());
        } catch (IllegalArgumentException e) {
            return replay.failStep(name, recorded.getStatus(),
                    "fan-out items path rejected: " + e.getMessage());
        }
        if (items.size() > fanOut.getMaxItems()) {
            return replay.failStep(name, recorded.getStatus(),
                    "fan-out produced " + items.size() + " items, over the max_items "
                            + "cap of " + fanOut.getMaxItems());
        }
        EdgeEvidence edgeEvidence = recorded.getEdge();
        if (edgeEvidence.getItemCount() != items.size()) {
            return replay.failStep(name, recorded.getStatus(),
                    "recorded item count " + edgeEvidence.getItemCount()
                            + " differs from the produced message's items cardinality "
                            + items.size());
        }
        if (edgeEvidence.getBranchesCount() != items.size()) {
            return replay.failStep(name, recorded.getStatus(),
                    "recorded branch count " + edgeEvidence.getBranchesCount()
                            + " differs from the item count " + items.size());
        }
        Descriptor branchOutputType = step.hasStructured()
                ? ReplaySchema.findMessage(replay.schema(), step.getStructured().getTargetType())
                : CompiledWorkflow.resolveMethod(replay.schema(), step.getMethod()).getOutputType();
        if (branchOutputType == null) {
            return replay.failStep(name, recorded.getStatus(),
                    "branch output type not in the replay schema");
        }
        Descriptor collectType = ReplaySchema.findMessage(
                replay.schema(), fanOut.getCollectType());
        if (collectType == null) {
            return replay.failStep(name, recorded.getStatus(),
                    "collect type " + fanOut.getCollectType()
                            + " not in the replay schema");
        }
        List<Message> outputs = new ArrayList<>(items.size());
        WorkflowReplay.ReplayResult branchFailure =
                verifyBranches(items, branchOutputType, outputs);
        if (branchFailure != null) {
            return branchFailure;
        }
        if (recorded.getStatus() != StepStatus.STEP_STATUS_SUCCEEDED) {
            // A failed fan-out step ends the run; nothing after it can be replayed.
            replay.addVerifiedStep(name, recorded.getStatus());
            return replay.terminalTail(index);
        }
        if (recorded.getGrpcStatusCode() != 0) {
            return replay.failStep(name, recorded.getStatus(),
                    "succeeded step records gRPC status " + recorded.getGrpcStatusCode());
        }
        if (fanOut.getFailurePolicy() == BranchFailurePolicy.BRANCH_FAILURE_POLICY_FAIL_FAST) {
            for (var branch : recorded.getEdge().getBranchesList()) {
                if (branch.getStatus() != StepStatus.STEP_STATUS_SUCCEEDED) {
                    return replay.failStep(name, recorded.getStatus(),
                            "succeeded FAIL_FAST step records failed branch '"
                                    + branch.getBranchId() + "'");
                }
            }
        }
        return verifyCollectedOutput(collectType, outputs);
    }

    private WorkflowReplay.ReplayResult verifyBranches(
            List<Message> items, Descriptor branchOutputType, List<Message> outputs)
            throws IOException {
        String name = step.getName();
        EdgeEvidence edgeEvidence = recorded.getEdge();
        boolean allValid = true;
        for (int i = 0; i < items.size(); i++) {
            BranchEvidence branch = edgeEvidence.getBranches(i);
            String expectedBranchId = FanOutBranches.branchId(name, i);
            if (!branch.getBranchId().equals(expectedBranchId)) {
                return replay.failStep(name, recorded.getStatus(),
                        "recorded branch " + i + " is '" + branch.getBranchId()
                                + "' but its stable identity is '" + expectedBranchId + "'");
            }
            boolean itemValid = isItemValid(items.get(i));
            if (!itemValid) {
                allValid = false;
            }
            WorkflowReplay.ReplayResult branchFailure =
                    verifyBranchOutcome(branch, itemValid, branchOutputType, outputs);
            if (branchFailure != null) {
                return branchFailure;
            }
        }
        if (allValid != edgeEvidence.getValidationPassed()) {
            return replay.failStep(name, recorded.getStatus(),
                    "recorded edge verdict " + edgeEvidence.getValidationPassed()
                            + " but the re-derived items validate to " + allValid);
        }
        return null;
    }

    // Re-run the per-item projection and validation: an item that fails here never executed,
    // so its branch must be recorded FAILED.
    private boolean isItemValid(Message item) {
        Message value = item;
        if (projection != null) {
            try {
                value = projection.project(value);
            } catch (ProjectionException e) {
                return false;
            }
        }
        if (step.getEdge().getValidate() || replay.workflow().getValidateContract()) {
            return ProtoValidator.forMessageType(value.getDescriptorForType())
                    .validate(value).valid();
        }
        return true;
    }

    private WorkflowReplay.ReplayResult verifyBranchOutcome(
            BranchEvidence branch, boolean itemValid,
            Descriptor branchOutputType, List<Message> outputs) throws IOException {
        String name = step.getName();
        if (branch.getStatus() == StepStatus.STEP_STATUS_SUCCEEDED) {
            if (!itemValid) {
                return replay.failStep(name, recorded.getStatus(),
                        "recorded branch '" + branch.getBranchId()
                                + "' succeeded but its item fails validation");
            }
            if (!branch.hasResponseArtifact()) {
                return replay.failStep(name, recorded.getStatus(),
                        "succeeded branch '" + branch.getBranchId()
                                + "' records no response artifact");
            }
            Message output = parse(replay.artifacts(), branch.getResponseArtifact(),
                    branchOutputType, "response of branch " + branch.getBranchId());
            if (step.hasStructured()
                    || step.getValidateResponse()
                    || replay.workflow().getValidateContract()) {
                ValidationResult result = ProtoValidator
                        .forMessageType(branchOutputType).validate(output);
                if (!result.valid()) {
                    return replay.failStep(name, recorded.getStatus(),
                            "recorded branch '" + branch.getBranchId()
                                    + "' response fails validation: "
                                    + result.violations());
                }
            }
            outputs.add(output);
        } else if (branch.hasResponseArtifact()) {
            return replay.failStep(name, recorded.getStatus(),
                    "failed branch '" + branch.getBranchId()
                            + "' records a response artifact");
        }
        return null;
    }

    private WorkflowReplay.ReplayResult verifyCollectedOutput(
            Descriptor collectType, List<Message> outputs) throws IOException {
        String name = step.getName();
        if (!recorded.hasResponseArtifact()) {
            return replay.failStep(name, recorded.getStatus(),
                    "succeeded fan-out step records no response artifact");
        }
        Message collected = parse(replay.artifacts(), recorded.getResponseArtifact(), collectType,
                "collected message of step " + name);
        if (replay.workflow().getValidateContract() && !valid(collected)) {
            return replay.failStep(name, recorded.getStatus(),
                    "collected response fails contract validation");
        }
        Message expected;
        try {
            expected = mask(EdgeFlow.collect(
                    collectType, step.getFanOut().getCollectInto(), outputs));
        } catch (IllegalArgumentException e) {
            return replay.failStep(name, recorded.getStatus(),
                    "fan-out collect could not be rebuilt: " + e.getMessage());
        }
        if (!collected.equals(expected)) {
            return replay.failStep(name, recorded.getStatus(),
                    "recorded collected message differs from the branch outputs in "
                            + "index order");
        }
        replay.bindStepOutput(name, recorded.getStatus(), collected);
        return null;
    }
}
