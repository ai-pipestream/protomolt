package ai.protomolt.proto.workflow;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.grpc.workflow.ArtifactRepository;
import ai.protomolt.proto.grpc.workflow.WorkflowValidation;
import ai.protomolt.proto.grpc.workflow.v1.EdgeEvidence;
import ai.protomolt.proto.grpc.workflow.v1.RunEvidence;
import ai.protomolt.proto.grpc.workflow.v1.StepCompletion;
import ai.protomolt.proto.grpc.workflow.v1.StepEvidence;
import ai.protomolt.proto.grpc.workflow.v1.StepStatus;
import ai.protomolt.proto.grpc.workflow.v1.StructuredGenerationEvidence;
import ai.protomolt.proto.grpc.workflow.v1.StructuredGenerationSpec;
import ai.protomolt.proto.grpc.workflow.v1.Workflow;
import ai.protomolt.proto.grpc.workflow.v1.WorkflowStep;
import ai.protomolt.proto.inference.v1.GenerateStructuredRequest;
import ai.protomolt.proto.projection.MessageProjection;
import ai.protomolt.proto.projection.ProjectionException;
import ai.protomolt.proto.shapes.ScopedProtoMapper;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat.TypeRegistry;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

import static ai.protomolt.proto.workflow.ReplayFixtures.buildMessage;
import static ai.protomolt.proto.workflow.ReplayFixtures.mask;
import static ai.protomolt.proto.workflow.ReplayFixtures.parse;
import static ai.protomolt.proto.workflow.ReplayFixtures.structuredIdentityMismatch;
import static ai.protomolt.proto.workflow.ReplayFixtures.structuredRequest;
import static ai.protomolt.proto.workflow.ReplayFixtures.valid;
import static ai.protomolt.proto.workflow.ReplayFixtures.verifySkip;
import static ai.protomolt.proto.workflow.ReplaySchema.collectType;
import static ai.protomolt.proto.workflow.ReplaySchema.findMessage;
import static ai.protomolt.proto.workflow.ReplaySchema.outputType;

/**
 * Offline replay of a recorded workflow run: given the workflow, its {@link RunEvidence}, the
 * schema the run was checked against, and the artifact store holding the fixtures, verify
 * that the recording is exactly what the workflow produces - with no server and no network.
 *
 * <p>Replay re-derives every step request from the recorded scope (the input fixture plus
 * every prior step's recorded response) using the same scoped mapper the live runner uses,
 * and compares it against the recorded request. Gates are re-evaluated against the recorded
 * scope, recorded responses are re-validated when the step declares validation, and the
 * evidence's workflow and descriptor fingerprints must match what is being replayed. Any
 * alteration - request, response, gate verdict, schema, or workflow content - fails with the
 * step and the mismatch named.</p>
 *
 * <p>The verdict is data, not an exception: expected mismatches return a failed
 * {@link ReplayResult}. Only store and parse failures throw.</p>
 */
public final class WorkflowReplay {

    private final Workflow workflow;
    private final RunEvidence evidence;
    private final List<FileDescriptor> schema;
    private final ArtifactRepository artifacts;
    private final DescriptorRegistry registry;
    private final ScopedProtoMapper mapper;
    private final Supplier<TypeRegistry> typeRegistry;
    private final Map<String, Message> scope = new LinkedHashMap<>();
    private final List<StepReplay> steps = new ArrayList<>();
    private Message last;

    private WorkflowReplay(Workflow workflow, RunEvidence evidence,
                           List<FileDescriptor> schema, ArtifactRepository artifacts) {
        this.workflow = workflow;
        this.evidence = evidence;
        this.schema = schema;
        this.artifacts = artifacts;
        this.registry = DescriptorRegistry.create();
        for (FileDescriptor file : schema) {
            this.registry.registerFile(file);
        }
        this.mapper = new ScopedProtoMapper(this.registry);
        this.typeRegistry = ReplaySchema.lazyTypeRegistry(schema);
    }

    /** One step's replay verdict; {@code detail} names the mismatch when not ok. */
    public record StepReplay(String stepName, StepStatus recordedStatus, boolean ok,
                             String detail) {
    }

    /** The run's replay verdict: ok only when every check passed, else the first failure. */
    public record ReplayResult(boolean ok, String failure, List<StepReplay> steps) {

        static ReplayResult failed(String failure, List<StepReplay> steps) {
            return new ReplayResult(false, failure, List.copyOf(steps));
        }

        static ReplayResult ok(List<StepReplay> steps) {
            return new ReplayResult(true, "", List.copyOf(steps));
        }
    }

    /**
     * Replays {@code evidence} against {@code workflow}.
     *
     * @param schema    the descriptors the run was checked against; every method and type
     *                  reference in the workflow must resolve here, and its fingerprint must
     *                  match the evidence's dependency fingerprints
     * @param artifacts the store holding the recorded fixtures
     * @throws IOException when a referenced artifact is missing or unreadable
     */
    public static ReplayResult replay(Workflow workflow, RunEvidence evidence,
                                      List<FileDescriptor> schema,
                                      ArtifactRepository artifacts) throws IOException {
        Objects.requireNonNull(workflow, "workflow");
        Objects.requireNonNull(evidence, "evidence");
        Objects.requireNonNull(artifacts, "artifacts");
        // Both sides answer to the contract before any comparison happens.
        WorkflowValidation.validate(workflow);
        WorkflowValidation.validate(evidence);

        ReplayResult identityMismatch = verifyRunIdentity(workflow, evidence, schema);
        if (identityMismatch != null) {
            return identityMismatch;
        }
        return new WorkflowReplay(workflow, evidence, schema, artifacts).run();
    }

    private static ReplayResult verifyRunIdentity(Workflow workflow, RunEvidence evidence,
                                                  List<FileDescriptor> schema) {
        if (!evidence.getWorkflowName().equals(workflow.getName())
                || !evidence.getWorkflowFingerprint()
                        .equals(WorkflowValidation.fingerprint(workflow))) {
            return ReplayResult.failed(
                    "evidence was recorded for different workflow content", List.of());
        }
        String schemaFingerprint = WorkflowCompiler.descriptorFingerprint(schema);
        for (var dependency : evidence.getDependenciesList()) {
            if (!dependency.getDescriptorFingerprint().equals(schemaFingerprint)) {
                return ReplayResult.failed("dependency " + dependency.getAlias()
                        + " names a different descriptor set than the replay schema", List.of());
            }
        }
        return null;
    }

    private ReplayResult run() throws IOException {
        Descriptor inputType = findMessage(schema, workflow.getInputType());
        if (inputType == null) {
            return ReplayResult.failed(
                    "input type " + workflow.getInputType() + " not in the replay schema", steps);
        }
        Message input = parse(artifacts, evidence.getInputArtifact(), inputType, "run input");
        scope.put("input", input);
        if (workflow.getValidateContract() && !valid(input)) {
            return ReplayResult.failed("recorded input fails contract validation", steps);
        }
        // Mirrors the live runner: a gate-skipped step binds its name but never becomes
        // the result the workflow returns.
        last = input;

        for (int i = 0; i < workflow.getStepsCount(); i++) {
            ReplayResult stepFailure = replayStep(i);
            if (stepFailure != null) {
                return stepFailure;
            }
        }

        if (evidence.getStepsCount() > workflow.getStepsCount()) {
            return ReplayResult.failed("evidence records more steps than the workflow", steps);
        }
        return verifyRunOutput();
    }

    private ReplayResult replayStep(int index) throws IOException {
        WorkflowStep step = workflow.getSteps(index);
        if (index >= evidence.getStepsCount()) {
            return ReplayResult.failed("evidence ends before step " + step.getName(), steps);
        }
        StepEvidence recorded = evidence.getSteps(index);
        if (!recorded.getStepName().equals(step.getName())) {
            return ReplayResult.failed("evidence step " + index + " is "
                    + recorded.getStepName() + " but the workflow's is " + step.getName()
                    + "; the workflow changed under the evidence", steps);
        }
        if (!recorded.getMethod().equals(step.getMethod())) {
            return failStep(step.getName(), recorded.getStatus(),
                    "recorded method " + recorded.getMethod()
                            + " differs from the workflow's " + step.getMethod());
        }
        if (step.hasStructured() && !step.hasEdge()) {
            return replayStructured(index, step, recorded);
        }
        MethodDescriptor method = step.hasStructured()
                ? null
                : CompiledWorkflow.resolveMethod(schema, step.getMethod());
        if (recorded.getStatus() == StepStatus.STEP_STATUS_SKIPPED) {
            return replaySkippedStep(step, recorded, method);
        }
        if (step.hasEdge()) {
            return replayEdge(index, step, recorded);
        }
        return replayRpcStep(index, step, recorded, method);
    }

    private ReplayResult replaySkippedStep(WorkflowStep step, StepEvidence recorded,
                                           MethodDescriptor method) {
        String detail = verifySkip(step, scope, method);
        if (detail != null) {
            return failStep(step.getName(), recorded.getStatus(), detail);
        }
        Descriptor skippedType = step.hasFanOut()
                ? collectType(schema, step)
                : method.getOutputType();
        scope.put(step.getName(), DynamicMessage.getDefaultInstance(skippedType));
        addVerifiedStep(step.getName(), recorded.getStatus());
        return null;
    }

    private ReplayResult replayRpcStep(int index, WorkflowStep step, StepEvidence recorded,
                                       MethodDescriptor method) throws IOException {
        if (recorded.getStatus() != StepStatus.STEP_STATUS_SUCCEEDED) {
            // A failed or cancelled step ends the run; nothing after it can be replayed.
            addVerifiedStep(step.getName(), recorded.getStatus());
            return terminalTail(index);
        }
        if (recorded.getGrpcStatusCode() != 0) {
            return failStep(step.getName(), recorded.getStatus(),
                    "succeeded step records gRPC status " + recorded.getGrpcStatusCode());
        }

        // The recorded request must be exactly what the mapping derives from the
        // recorded scope; a drifted fixture or a changed rule both surface here.
        Message expected;
        try {
            expected = buildMessage(mapper, scope, method.getInputType(),
                    step.getRulesList(), step.getCelRulesList());
        } catch (Exception e) {
            return failStep(step.getName(), recorded.getStatus(),
                    "request mapping could not be re-derived: " + e.getMessage());
        }
        if (workflow.getValidateContract()
                && step.getCompletion() == StepCompletion.STEP_COMPLETION_LIVE
                && !valid(expected)) {
            return failStep(step.getName(), recorded.getStatus(),
                    "mapped request fails contract validation");
        }
        if (recorded.hasRequestArtifact()) {
            Message request = parse(artifacts, recorded.getRequestArtifact(),
                    method.getInputType(), "request of step " + step.getName());
            if (!request.equals(expected)) {
                return failStep(step.getName(), recorded.getStatus(),
                        "recorded request differs from what the workflow's mapping "
                                + "derives from the recorded scope");
            }
        } else if (step.getCompletion() == StepCompletion.STEP_COMPLETION_LIVE) {
            return failStep(step.getName(), recorded.getStatus(),
                    "a live step records no request artifact");
        }

        return bindRpcResponse(step, recorded, method);
    }

    private ReplayResult bindRpcResponse(WorkflowStep step, StepEvidence recorded,
                                         MethodDescriptor resolvedMethod) throws IOException {
        String name = step.getName();
        if (!recorded.hasResponseArtifact()) {
            return failStep(name, recorded.getStatus(),
                    "succeeded step records no response artifact");
        }
        MethodDescriptor method = resolvedMethod != null
                ? resolvedMethod
                : CompiledWorkflow.resolveMethod(schema, step.getMethod());
        Message response = parse(artifacts, recorded.getResponseArtifact(),
                method.getOutputType(), "response of step " + name);
        if (step.getValidateResponse() || workflow.getValidateContract()) {
            ValidationResult result = ProtoValidator
                    .forMessageType(method.getOutputType()).validate(response);
            if (!result.valid()) {
                return failStep(name, recorded.getStatus(),
                        "recorded response fails validation: " + result.violations());
            }
        }
        bindStepOutput(name, recorded.getStatus(), response);
        return null;
    }

    private ReplayResult verifyRunOutput() throws IOException {
        if (evidence.hasOutputArtifact() || workflow.getValidateContract()) {
            Message expected;
            try {
                expected = workflow.hasOutput()
                        ? buildMessage(mapper, scope, outputType(schema, workflow),
                                workflow.getOutput().getRulesList(),
                                workflow.getOutput().getCelRulesList())
                        : last;
            } catch (Exception e) {
                return ReplayResult.failed(
                        "output mapping could not be re-derived: " + e.getMessage(), steps);
            }
            if (workflow.getValidateContract() && !valid(expected)) {
                return ReplayResult.failed("derived output fails contract validation", steps);
            }
            if (!evidence.hasOutputArtifact()) {
                return ReplayResult.failed("strict run records no output artifact", steps);
            }
            Descriptor outputDescriptor = workflow.hasOutput()
                    ? outputType(schema, workflow)
                    : last.getDescriptorForType();
            Message output = parse(artifacts, evidence.getOutputArtifact(),
                    outputDescriptor, "run output");
            if (workflow.getValidateContract() && !valid(output)) {
                return ReplayResult.failed("recorded output fails contract validation", steps);
            }
            if (!output.equals(expected)) {
                return ReplayResult.failed(
                        "recorded output differs from what the workflow derives", steps);
            }
        }
        return ReplayResult.ok(steps);
    }

    /**
     * Offline verification of one structured-generation step: no provider, no network,
     * no inference engines. The recorded evidence must carry the spec's identity, the
     * prompt and schema fingerprints must match a fresh persona-free rendering from the
     * replay schema, the request artifact must equal the request the spec produces
     * (after the same redaction pass the recorder applies), and the recorded typed
     * output must re-validate to the recorded verdict. The verified output binds into
     * the scope exactly like a gRPC step response, so downstream steps and the output
     * projection replay unchanged.
     *
     * @return null when the step verified; the terminal result otherwise
     */
    private ReplayResult replayStructured(int index, WorkflowStep step,
                                          StepEvidence recorded) throws IOException {
        String name = step.getName();
        if (!recorded.hasStructured()) {
            return failStep(name, recorded.getStatus(),
                    "structured step records no structured-generation evidence");
        }
        StructuredGenerationEvidence provenance = recorded.getStructured();
        StructuredGenerationSpec spec = step.getStructured();
        String identity = structuredIdentityMismatch(provenance, spec);
        if (identity != null) {
            return failStep(name, recorded.getStatus(), identity);
        }
        if (recorded.getStatus() == StepStatus.STEP_STATUS_SKIPPED) {
            return failStep(name, recorded.getStatus(),
                    "structured steps declare no gate; a skipped record is a forgery");
        }
        Descriptor target = findMessage(schema, spec.getTargetType());
        if (target == null) {
            return failStep(name, recorded.getStatus(),
                    "target type " + spec.getTargetType() + " not in the replay schema");
        }
        if (!StructuredProvenance.promptFingerprint(target, spec.getMode())
                .equals(provenance.getPromptFingerprint())) {
            return failStep(name, recorded.getStatus(),
                    "recorded prompt fingerprint does not match the replay schema's "
                            + "rendering of " + spec.getTargetType());
        }
        if (!StructuredProvenance.schemaFingerprint(target)
                .equals(provenance.getSchemaFingerprint())) {
            return failStep(name, recorded.getStatus(),
                    "recorded schema fingerprint does not match the replay schema's "
                            + "rendering of " + spec.getTargetType());
        }
        if (recorded.getStatus() != StepStatus.STEP_STATUS_SUCCEEDED) {
            // A failed structured step ends the run; nothing after it can be replayed.
            addVerifiedStep(name, recorded.getStatus());
            return terminalTail(index);
        }
        if (!recorded.hasRequestArtifact()) {
            return failStep(name, recorded.getStatus(),
                    "a live structured step records no request artifact");
        }
        Message expectedRequest = structuredRequest(spec);
        Message request = parse(artifacts, recorded.getRequestArtifact(),
                GenerateStructuredRequest.getDescriptor(), "request of step " + name);
        if (!request.equals(expectedRequest)) {
            return failStep(name, recorded.getStatus(),
                    "recorded request differs from what the step's structured "
                            + "specification produces");
        }
        return bindStructuredResponse(name, recorded, provenance, target);
    }

    /**
     * The tail both structured paths share: the succeeded step's recorded response must
     * exist, parse as the target type, and re-validate to the recorded verdict before it
     * binds into the scope under the step's name.
     *
     * @return null when the response verified and bound; the terminal result otherwise
     */
    private ReplayResult bindStructuredResponse(String name, StepEvidence recorded,
                                                StructuredGenerationEvidence provenance,
                                                Descriptor target) throws IOException {
        if (!recorded.hasResponseArtifact()) {
            return failStep(name, recorded.getStatus(),
                    "succeeded structured step records no response artifact");
        }
        Message response = parse(artifacts, recorded.getResponseArtifact(), target,
                "response of step " + name);
        boolean valid = ProtoValidator.forMessageType(target).validate(response).valid();
        if (valid != provenance.getValidationPassed()) {
            return failStep(name, recorded.getStatus(),
                    "recorded validation outcome " + provenance.getValidationPassed()
                            + " but the recorded response re-validates to " + valid);
        }
        bindStepOutput(name, recorded.getStatus(), response);
        return null;
    }

    /**
     * Offline verification of one edge-carrying step: no provider, no network, no
     * inference engines. The edge fingerprint is recomputed from the workflow spec, the
     * produced value is re-derived from the recorded scope with the same mapper and
     * compared to the recorded request artifact, the projection and validation verdict
     * are re-run and compared, and for fan-out the cardinality, branch identities, and
     * collected message are rebuilt and compared. The verified output - the response
     * or the collected message - binds into the scope under the step's name.
     *
     * @return null when the step verified; the terminal result otherwise
     */
    private ReplayResult replayEdge(int index, WorkflowStep step,
                                    StepEvidence recorded) throws IOException {
        String name = step.getName();
        if (!recorded.hasEdge()) {
            return failStep(name, recorded.getStatus(),
                    "step carries an edge but records no edge evidence");
        }
        EdgeEvidence edgeEvidence = recorded.getEdge();
        if (!WorkflowValidation.edgeFingerprint(step)
                .equals(edgeEvidence.getEdgeFingerprint())) {
            return failStep(name, recorded.getStatus(),
                    "recorded edge fingerprint does not match the workflow's edge");
        }
        var edge = step.getEdge();
        if (edgeEvidence.getSourceCount() != edge.getSourcesCount()) {
            return failStep(name, recorded.getStatus(),
                    "recorded source count " + edgeEvidence.getSourceCount()
                            + " differs from the edge's declared "
                            + edge.getSourcesCount());
        }
        Map<String, Message> restricted = new LinkedHashMap<>();
        for (String source : edge.getSourcesList()) {
            Message value = scope.get(source);
            if (value == null) {
                return failStep(name, recorded.getStatus(),
                        "edge source '" + source + "' is not in the recorded scope");
            }
            restricted.put(source, value);
        }
        Descriptor produceType = findMessage(schema, edge.getProduceType());
        if (produceType == null) {
            return failStep(name, recorded.getStatus(),
                    "produce type " + edge.getProduceType() + " not in the replay schema");
        }
        Message produced;
        try {
            produced = buildMessage(mapper, restricted, produceType, edge.getRulesList(),
                    edge.getCelRulesList());
        } catch (Exception e) {
            return failStep(name, recorded.getStatus(),
                    "edge mapping could not be re-derived: " + e.getMessage());
        }
        if (!recorded.hasRequestArtifact()) {
            return failStep(name, recorded.getStatus(),
                    "an edge step records no request artifact");
        }
        Message recordedProduced = parse(artifacts, recorded.getRequestArtifact(),
                produceType, "produced value of step " + name);
        if (!recordedProduced.equals(mask(produced))) {
            return failStep(name, recorded.getStatus(),
                    "recorded produced value differs from what the edge derives from "
                            + "the recorded scope");
        }
        return replayPreparedEdge(index, step, recorded, produced);
    }

    private ReplayResult replayPreparedEdge(int index, WorkflowStep step, StepEvidence recorded,
                                            Message produced) throws IOException {
        String name = step.getName();
        var edge = step.getEdge();
        MessageProjection projection = null;
        if (!edge.getProjectTo().isEmpty()) {
            Descriptor projectTo = findMessage(schema, edge.getProjectTo());
            if (projectTo == null) {
                return failStep(name, recorded.getStatus(),
                        "projection target " + edge.getProjectTo()
                                + " not in the replay schema");
            }
            try {
                projection = MessageProjection
                        .forTarget(projectTo, registry).orElse(null);
            } catch (ProjectionException e) {
                return failStep(name, recorded.getStatus(),
                        "projection target is broken: " + e.getMessage());
            }
            if (projection == null) {
                return failStep(name, recorded.getStatus(),
                        "projection target " + edge.getProjectTo()
                                + " declares no projection sources");
            }
        }

        if (step.hasFanOut()) {
            return WorkflowFanOutReplay.replayFanOut(this, index, produced, projection);
        }

        Message delivered = produced;
        if (projection != null) {
            try {
                delivered = projection.project(produced);
            } catch (ProjectionException e) {
                return failStep(name, recorded.getStatus(),
                        "edge projection could not be re-run: " + e.getMessage());
            }
        }
        EdgeEvidence edgeEvidence = recorded.getEdge();
        boolean valid = !(edge.getValidate() || workflow.getValidateContract())
                || ProtoValidator.forMessageType(delivered.getDescriptorForType())
                        .validate(delivered).valid();
        if (valid != edgeEvidence.getValidationPassed()) {
            return failStep(name, recorded.getStatus(),
                    "recorded edge verdict " + edgeEvidence.getValidationPassed()
                            + " but the re-derived value validates to " + valid);
        }
        if (recorded.getStatus() != StepStatus.STEP_STATUS_SUCCEEDED) {
            // A failed edge step ends the run; nothing after it can be replayed.
            addVerifiedStep(name, recorded.getStatus());
            return terminalTail(index);
        }
        if (!valid) {
            return failStep(name, recorded.getStatus(), "succeeded edge fails contract validation");
        }
        if (recorded.getGrpcStatusCode() != 0) {
            return failStep(name, recorded.getStatus(),
                    "succeeded step records gRPC status " + recorded.getGrpcStatusCode());
        }
        if (step.hasStructured()) {
            return replayEdgeStructured(step, recorded, delivered);
        }
        return bindRpcResponse(step, recorded, null);
    }

    /**
     * The structured-generation checks of an edge step: the provenance identity and
     * schema fingerprint as ever, but the prompt fingerprint is recomputed with the
     * re-derived grounding rendered in, and the request artifact was already compared
     * against the edge-produced value by the caller.
     *
     * @return null when the step verified; the terminal result otherwise
     */
    private ReplayResult replayEdgeStructured(WorkflowStep step, StepEvidence recorded,
                                              Message delivered) throws IOException {
        String name = step.getName();
        if (!recorded.hasStructured()) {
            return failStep(name, recorded.getStatus(),
                    "structured step records no structured-generation evidence");
        }
        StructuredGenerationEvidence provenance = recorded.getStructured();
        StructuredGenerationSpec spec = step.getStructured();
        String identity = structuredIdentityMismatch(provenance, spec);
        if (identity != null) {
            return failStep(name, recorded.getStatus(), identity);
        }
        Descriptor target = findMessage(schema, spec.getTargetType());
        if (target == null) {
            return failStep(name, recorded.getStatus(),
                    "target type " + spec.getTargetType() + " not in the replay schema");
        }
        String promptFingerprint = StructuredProvenance.promptFingerprint(target,
                Any.pack(delivered), typeRegistry.get(), spec.getMode());
        if (!promptFingerprint.equals(provenance.getPromptFingerprint())) {
            return failStep(name, recorded.getStatus(),
                    "recorded prompt fingerprint does not match the replay schema's "
                            + "grounded rendering of " + spec.getTargetType());
        }
        if (!StructuredProvenance.schemaFingerprint(target)
                .equals(provenance.getSchemaFingerprint())) {
            return failStep(name, recorded.getStatus(),
                    "recorded schema fingerprint does not match the replay schema's "
                            + "rendering of " + spec.getTargetType());
        }
        return bindStructuredResponse(name, recorded, provenance, target);
    }

    Workflow workflow() {
        return workflow;
    }

    RunEvidence evidence() {
        return evidence;
    }

    List<FileDescriptor> schema() {
        return schema;
    }

    ArtifactRepository artifacts() {
        return artifacts;
    }

    void bindStepOutput(String name, StepStatus status, Message output) {
        scope.put(name, output);
        last = output;
        addVerifiedStep(name, status);
    }

    void addVerifiedStep(String name, StepStatus status) {
        steps.add(new StepReplay(name, status, true, ""));
    }

    /** Nothing may be recorded after a failed or cancelled step. */
    ReplayResult terminalTail(int failedIndex) {
        if (evidence.getStepsCount() > failedIndex + 1) {
            return ReplayResult.failed(
                    "evidence records steps after a terminal step", steps);
        }
        return ReplayResult.ok(steps);
    }

    ReplayResult failStep(String name, StepStatus status, String detail) {
        steps.add(new StepReplay(name, status, false, detail));
        return ReplayResult.failed("step " + name + ": " + detail, steps);
    }
}
