package ai.protomolt.proto.workflow;

import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.inference.v1.GenerateStructuredRequest;
import ai.protomolt.proto.inference.v1.GenerateStructuredResponse;
import ai.protomolt.proto.shapes.ScopedProtoMapper;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import ai.protomolt.proto.workflow.WorkflowRunner.Checkpoint;
import ai.protomolt.proto.workflow.WorkflowRunner.ExecutionObserver;
import ai.protomolt.proto.workflow.WorkflowRunner.FailureKind;
import ai.protomolt.proto.workflow.WorkflowRunner.Result;
import ai.protomolt.proto.workflow.WorkflowRunner.Segment;
import ai.protomolt.proto.workflow.WorkflowRunner.StepOutcome;
import ai.protomolt.proto.workflow.WorkflowRunner.WorkflowExecutionException;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.grpc.ManagedChannel;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static ai.protomolt.proto.workflow.StepMessages.buildMessage;
import static ai.protomolt.proto.workflow.StepMessages.contractValue;
import static ai.protomolt.proto.workflow.StepMessages.outputTypeOf;
import static ai.protomolt.proto.workflow.StepMessages.projectValue;
import static ai.protomolt.proto.workflow.StepMessages.structuredRequest;
import static ai.protomolt.proto.workflow.StepMessages.summary;
import static ai.protomolt.proto.workflow.StepMessages.unpackStructured;
import static ai.protomolt.proto.workflow.StepMessages.validateContractMessage;
import static ai.protomolt.proto.workflow.StepMessages.validateResponse;

/**
 * State and serial step orchestration for one workflow segment execution: checkpoint
 * replay, gate evaluation, typed-edge evaluation, structured generation, unary gRPC
 * dispatch, and final output composition.
 */
final class WorkflowSegmentRun {

    private final CompiledWorkflow workflow;
    private final StepInvoker invoker;
    private final Consumer<Checkpoint> onCheckpoint;
    private final ExecutionObserver observer;
    private final DescriptorRegistry registry;
    private final ScopedProtoMapper mapper;
    private final Map<String, Message> values = new LinkedHashMap<>();
    private final List<StepOutcome> outcomes = new ArrayList<>();
    private final List<Checkpoint> checkpoints = new ArrayList<>();
    private Message last;

    WorkflowSegmentRun(CompiledWorkflow workflow, StepInvoker invoker,
                       Consumer<Checkpoint> onCheckpoint, ExecutionObserver observer) {
        this.workflow = workflow;
        this.invoker = invoker;
        this.onCheckpoint = onCheckpoint;
        this.observer = observer;
        this.registry = DescriptorRegistry.create();
        for (FileDescriptor file : workflow.files()) {
            this.registry.registerFile(file);
        }
        this.mapper = new ScopedProtoMapper(this.registry);
    }

    /** Replays {@code prior} checkpoints and runs remaining steps until completion or park. */
    Segment execute(DynamicMessage input, List<Checkpoint> prior)
            throws WorkflowExecutionException {
        values.put("input", input);
        checkpoints.addAll(prior);
        last = input;
        int index = 0;
        for (CompiledWorkflow.Step step : workflow.steps()) {
            if (index < prior.size()) {
                replayCheckpoint(step, prior.get(index), index);
                index++;
                continue;
            }
            if (step.external()) {
                if (step.edge() != null) {
                    throw new WorkflowExecutionException(step.name(), FailureKind.WORKFLOW,
                            null, "external-completion steps do not carry edges; "
                                    + "the completion lane owns their request", null);
                }
                return new Segment.Parked(step.name(), List.copyOf(checkpoints));
            }
            if (!passesGate(step)) {
                skipStep(step);
                index++;
                continue;
            }
            last = executeStep(step);
            index++;
        }
        Message output = buildOutput();
        return new Segment.Completed(new Result(output, List.copyOf(outcomes)),
                List.copyOf(checkpoints));
    }

    private void replayCheckpoint(CompiledWorkflow.Step step, Checkpoint done, int index)
            throws WorkflowExecutionException {
        if (!done.name().equals(step.name())) {
            throw new WorkflowExecutionException(step.name(), FailureKind.WORKFLOW, null,
                    "checkpoint " + index + " belongs to step '" + done.name()
                            + "' but the workflow's step " + index + " is '"
                            + step.name() + "'; the workflow definition changed "
                            + "under the job", null);
        }
        Message replayed = done.skipped()
                ? DynamicMessage.getDefaultInstance(outputTypeOf(step))
                : done.response();
        if (workflow.validateContract() && !done.skipped()) {
            replayed = contractValue(replayed, outputTypeOf(step), step.name());
        }
        values.put(step.name(), replayed);
        outcomes.add(new StepOutcome(step.name(), done.skipped()));
        if (!done.skipped()) {
            last = replayed;
        }
    }

    private boolean passesGate(CompiledWorkflow.Step step) throws WorkflowExecutionException {
        if (step.structured() != null || step.when() == null || step.when().isBlank()) {
            return true;
        }
        CelEvaluator gateEvaluator = ScopedMapping.evaluator(values,
                step.method().getInputType());
        try {
            return gateEvaluator.evaluateBooleanOrFail(step.when(), Map.copyOf(values));
        } catch (Exception e) {
            throw new WorkflowExecutionException(step.name(), FailureKind.GATE, null,
                    "gate failed: " + e.getMessage(), e);
        }
    }

    private void skipStep(CompiledWorkflow.Step step) throws WorkflowExecutionException {
        // A skipped step still binds its name: the well-defined default
        // instance of its output type. Later rules, gates, and the output
        // mapping see deterministic empty values - the same scope the
        // verifier checked - instead of an undeclared reference.
        values.put(step.name(), DynamicMessage.getDefaultInstance(outputTypeOf(step)));
        outcomes.add(new StepOutcome(step.name(), true));
        Instant skippedAt = Instant.now();
        observer.stepCompleted(step, null, null, true, skippedAt, skippedAt);
        record(new Checkpoint(step.name(), true, null), step.name());
    }

    private Message executeStep(CompiledWorkflow.Step step) throws WorkflowExecutionException {
        if (step.edge() != null) {
            return runEdgeStep(step);
        }
        if (step.structured() != null) {
            return runStructured(step, null);
        }
        DynamicMessage request = buildMessage(mapper,
                ScopedMapping.evaluator(values, step.method().getInputType()), values,
                step.method().getInputType(), step.rules(), step.celRules(),
                step.name());
        if (workflow.validateContract()) {
            validateContractMessage(request, step.name());
        }
        return callAndRecordGrpc(step, request);
    }

    /**
     * Executes one structured-generation step: the coordinator fills the step's target
     * type with the step's model, and the unpacked, validated message binds into the
     * scope exactly like a gRPC step's response. A coordinator failure fails the workflow
     * with the step named, like a gRPC failure.
     */
    private Message runStructured(CompiledWorkflow.Step step, Any grounding)
            throws WorkflowExecutionException {
        GenerateStructuredRequest request = structuredRequest(step, grounding);
        Instant stepStarted = Instant.now();
        observer.structuredStepStarted(step, request, stepStarted);
        GenerateStructuredResponse generated = invoker.invokeCoordinator(step, request);
        Message output = unpackStructured(step, generated);
        values.put(step.name(), output);
        outcomes.add(new StepOutcome(step.name(), false));
        observer.structuredStepCompleted(step, request, output, generated, stepStarted,
                Instant.now());
        record(new Checkpoint(step.name(), false, output), step.name());
        return output;
    }

    /**
     * Executes one edge-carrying step: map the edge's declared sources into the
     * produced type, then either deliver the (projected, validated) value to one
     * invocation or fan out over its items. The produced message and the verdict are
     * reported to the observer before anything executes, so a pre-invocation
     * rejection still leaves complete evidence.
     */
    private Message runEdgeStep(CompiledWorkflow.Step step) throws WorkflowExecutionException {
        CompiledWorkflow.EdgeSpec edge = step.edge();
        Map<String, Message> restricted = new LinkedHashMap<>();
        for (String source : edge.sources()) {
            Message value = values.get(source);
            if (value == null) {
                throw new WorkflowExecutionException(step.name(), FailureKind.EDGE, null,
                        "edge source '" + source + "' is not 'input' or a prior step",
                        null);
            }
            restricted.put(source, value);
        }
        DynamicMessage produced = buildMessage(mapper,
                ScopedMapping.evaluator(restricted, edge.produceType()), restricted,
                edge.produceType(), edge.rules(), edge.celRules(), step.name());
        if (step.fanOut() != null) {
            return new WorkflowFanOutRunner(this, step).run(produced, restricted.size());
        }

        Message delivered = produced;
        if (edge.projectTo() != null) {
            delivered = projectValue(step, edge.projectTo(), produced, registry);
        }
        if (edge.validate() || workflow.validateContract()) {
            ValidationResult result = ProtoValidator
                    .forMessageType(delivered.getDescriptorForType()).validate(delivered);
            if (!result.valid()) {
                observer.edgeEvaluated(step, produced, false, restricted.size(), 0);
                throw new WorkflowExecutionException(step.name(), FailureKind.VALIDATION, null,
                        "edge value failed validation before the step executed: "
                                + summary(result), null);
            }
        }
        observer.edgeEvaluated(step, produced, true, restricted.size(), 0);

        if (step.structured() != null) {
            return runStructured(step, Any.pack(delivered));
        }
        return callAndRecordGrpc(step, (DynamicMessage) delivered);
    }

    private DynamicMessage callAndRecordGrpc(CompiledWorkflow.Step step, DynamicMessage request)
            throws WorkflowExecutionException {
        long callMs = invoker.remainingMs(step);
        ManagedChannel channel = invoker.openChannel(step, callMs);
        Instant stepStarted = Instant.now();
        observer.stepStarted(step, request, stepStarted);
        DynamicMessage response = StepInvoker.call(step, channel, request, callMs);
        validateResponse(step, response, workflow.validateContract());
        completeStep(step, request, response, stepStarted);
        return response;
    }

    private Message buildOutput() throws WorkflowExecutionException {
        Message output = workflow.output() == null
                ? last
                : buildMessage(mapper,
                        ScopedMapping.evaluator(values, workflow.output().type()), values,
                        workflow.output().type(), workflow.output().rules(),
                        workflow.output().celRules(), "output");
        if (workflow.validateContract()) {
            validateContractMessage(output, "output");
        }
        return output;
    }

    void completeStep(CompiledWorkflow.Step step, DynamicMessage request,
                      DynamicMessage response, Instant stepStarted)
            throws WorkflowExecutionException {
        values.put(step.name(), response);
        outcomes.add(new StepOutcome(step.name(), false));
        observer.stepCompleted(step, request, response, false, stepStarted, Instant.now());
        record(new Checkpoint(step.name(), false, response), step.name());
    }

    /** Appends a checkpoint and notifies the observer; an observer failure fails the segment. */
    private void record(Checkpoint checkpoint, String step) throws WorkflowExecutionException {
        checkpoints.add(checkpoint);
        try {
            onCheckpoint.accept(checkpoint);
        } catch (RuntimeException e) {
            throw new WorkflowExecutionException(step, FailureKind.WORKFLOW, null,
                    "checkpoint observer failed; the step's response may not have "
                            + "persisted: " + e.getMessage(), e);
        }
    }

    DescriptorRegistry registry() {
        return registry;
    }

    StepInvoker invoker() {
        return invoker;
    }

    ExecutionObserver observer() {
        return observer;
    }

    boolean validateContract() {
        return workflow.validateContract();
    }
}
