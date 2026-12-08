package ai.protomolt.proto.workflow;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.inference.structured.StructuredGenerator;
import ai.protomolt.proto.inference.v1.GenerateStructuredRequest;
import ai.protomolt.proto.inference.v1.GenerateStructuredResponse;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.grpc.ManagedChannel;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

import static ai.protomolt.proto.workflow.StepMessages.contractValue;

/**
 * Executes a workflow: serial, fail-fast, deadline-bounded. Each step's request is built from
 * the scope (the workflow {@code input} plus every prior step's response) with scoped text
 * rules and CEL (expressions also see {@code target}, the progressive request); a false
 * {@code when} gate skips the step, binding its name to the output type's default instance
 * so later references stay well-defined; {@code validate} runs the response's declared
 * rules before proceeding. Nothing persists between calls - a workflow execution lives inside one
 * invocation, by design.
 */
public final class WorkflowRunner {

    /** Receives bounded in-memory step fixtures while a run is executing. */
    public interface ExecutionObserver {

        /** Called after request mapping and immediately before the live gRPC call. */
        default void stepStarted(CompiledWorkflow.Step step, DynamicMessage request,
                                 Instant startedAt) {
        }

        /** Called for a successful or gate-skipped step. Skipped steps have null fixtures. */
        default void stepCompleted(CompiledWorkflow.Step step, DynamicMessage request,
                                   DynamicMessage response, boolean skipped,
                                   Instant startedAt, Instant completedAt) {
        }

        /** Called immediately before the structured-generation coordinator runs. */
        default void structuredStepStarted(CompiledWorkflow.Step step,
                                           GenerateStructuredRequest request,
                                           Instant startedAt) {
        }

        /**
         * Called for a successful structured-generation step. {@code output} is the
         * unpacked, validated typed message bound into the workflow scope;
         * {@code structuredResponse} is the coordinator's full envelope (attempt
         * history, fingerprints, provider provenance) so a recorder can persist
         * attempt evidence. The envelope's raw attempt texts must never be persisted.
         */
        default void structuredStepCompleted(CompiledWorkflow.Step step,
                                             GenerateStructuredRequest request,
                                             Message output,
                                             GenerateStructuredResponse structuredResponse,
                                             Instant startedAt, Instant completedAt) {
        }

        /**
         * Called after a typed edge produced its value and before the step executes:
         * {@code produced} is the mapped, pre-projection message (the fan-out items
         * holder); {@code validationPassed} is the verdict of the edge's declared
         * validation (true when the edge declares none); {@code itemCount} is the
         * fan-out cardinality, 0 without fan-out. A {@code false} verdict means the
         * step was rejected before any invocation.
         */
        default void edgeEvaluated(CompiledWorkflow.Step step, DynamicMessage produced,
                                   boolean validationPassed, int sourceCount,
                                   int itemCount) {
        }

        /**
         * Called once per fan-out branch, in stable index order after the fan-out
         * settles. {@code response} is the branch output, null on failure;
         * {@code failureSummary} is the bounded failure detail, null on success.
         */
        default void branchCompleted(CompiledWorkflow.Step step, String branchId,
                                     int branchIndex, Message response,
                                     String failureSummary) {
        }
    }

    private static final ExecutionObserver NO_OBSERVER = new ExecutionObserver() {
    };

    /** Opens the channel a step calls through; a test seam and a TLS/policy hook. */
    public interface ChannelFactory {
        ManagedChannel open(CompiledWorkflow.Step step);

        /** Validates a step target before the workflow performs its first network operation. */
        default void validateTarget(CompiledWorkflow.Step step) {
        }

        /** Validates the effective per-call deadline against the host policy. */
        default void validateDeadline(long deadlineMillis) {
        }
    }

    /** How the workflow ended per step: executed or gate-skipped. */
    public record StepOutcome(String name, boolean skipped) {
    }

    public record Result(Message output, List<StepOutcome> steps) {
    }

    /**
     * One persisted step response: the unit a workflow run checkpoints and resumes from.
     * {@code skipped} steps carry a null {@code response} (the output type's default
     * instance is bound on replay, exactly as a live skip does).
     */
    public record Checkpoint(String name, boolean skipped, Message response) {
    }

    /**
     * The outcome of one execution segment: either the workflow ran to completion, or it
     * parked on an {@code external}-completion step. Both carry the full checkpoint
     * prefix (replayed plus newly executed) so the caller persists one list.
     */
    public sealed interface Segment {

        /** The workflow completed; {@code result} is the composed output. */
        record Completed(Result result, List<Checkpoint> checkpoints) implements Segment {
        }

        /** The workflow parked on {@code step}, awaiting {@code complete-step}. */
        record Parked(String step, List<Checkpoint> checkpoints) implements Segment {
        }
    }

    /** Why a step failed; the jobs worker's retry decision rides on this. */
    public enum FailureKind {
        /** The 'when' gate could not be evaluated. Not retryable (deterministic). */
        GATE,
        /** Request/output mapping failed. Not retryable (deterministic). */
        MAPPING,
        /** The step's gRPC call returned a status; retryable per the exception's grpcCode. */
        GRPC,
        /** A structured-generation step failed in the coordinator or a provider. */
        STRUCTURED,
        /** A typed edge could not map, project, or bound the step input. Not
         *  retryable (deterministic). */
        EDGE,
        /** A message failed declared validation rules. A verdict, not a transport error. */
        VALIDATION,
        /** The workflow (segment) deadline was exhausted. Retryable: resume continues. */
        DEADLINE,
        /** Synchronous execution reached an external-completion step. Not retryable. */
        EXTERNAL,
        /** Workflow-level corruption (e.g. checkpoints no longer match the definition). */
        WORKFLOW
    }

    /** A step failed: gRPC status, gate/mapping evaluation, or response validation. */
    @SuppressWarnings("serial")
    public static final class WorkflowExecutionException extends Exception {
        private final String step;
        private final FailureKind kind;
        private final io.grpc.Status.Code grpcCode;

        public WorkflowExecutionException(String step, FailureKind kind,
                                       io.grpc.Status.Code grpcCode,
                                       String message, Throwable cause) {
            super(message, cause);
            this.step = step;
            this.kind = kind;
            this.grpcCode = grpcCode;
        }

        public String step() {
            return step;
        }

        public FailureKind kind() {
            return kind;
        }

        /** The gRPC status code when {@link #kind()} is {@link FailureKind#GRPC}. */
        public io.grpc.Status.Code grpcCode() {
            return grpcCode;
        }
    }

    private final ChannelFactory channels;
    private final StructuredGenerator generator;
    // The workflow budget's clock. Injectable so the deadline arithmetic is
    // testable without racing the wall clock (a parallel build's scheduler
    // noise once flaked a 200ms-budget test); production always ticks real
    // nanoTime.
    private final LongSupplier nanoClock;

    public WorkflowRunner() {
        this(OutboundChannelPolicy.defaults());
    }

    /** Creates a runner using a host-configured shared outbound channel policy. */
    public WorkflowRunner(OutboundChannelPolicy policy) {
        this(StepInvoker.policyFactory(Objects.requireNonNull(policy, "channel policy")));
    }

    /** Creates a policy-backed runner that can execute structured steps. */
    public WorkflowRunner(OutboundChannelPolicy policy, StructuredGenerator generator) {
        this(StepInvoker.policyFactory(Objects.requireNonNull(policy, "channel policy")),
                generator);
    }

    public WorkflowRunner(ChannelFactory channels) {
        this(channels, null);
    }

    /**
     * Creates a runner that can also execute structured-generation steps through
     * {@code generator}. A structured step on a runner built without a generator
     * fails fast, naming the step.
     */
    public WorkflowRunner(ChannelFactory channels, StructuredGenerator generator) {
        this(channels, generator, System::nanoTime);
    }

    /** Visible for tests: a runner whose workflow budget ticks {@code nanoClock}. */
    WorkflowRunner(ChannelFactory channels, StructuredGenerator generator,
                   LongSupplier nanoClock) {
        this.channels = channels;
        this.generator = generator;
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
    }

    /**
     * Synchronous execution: the whole workflow inside one invocation. Rejects
     * external-completion steps - parking needs a job; submit the workflow with
     * {@code submit-workflow} instead.
     */
    public Result run(CompiledWorkflow workflow, DynamicMessage input)
            throws WorkflowExecutionException {
        return run(workflow, input, NO_OBSERVER);
    }

    /** Runs a workflow while reporting the exact request and response fixtures per step. */
    public Result run(CompiledWorkflow workflow, DynamicMessage input, ExecutionObserver observer)
            throws WorkflowExecutionException {
        // Segment is sealed: the switch is exhaustive, so parking is refused by
        // name rather than by a cast on the fall-through.
        return switch (runSegment(workflow, input, List.of(), checkpoint -> { }, observer)) {
            case Segment.Completed(Result result, List<Checkpoint> _) -> result;
            case Segment.Parked(String step, List<Checkpoint> _) ->
                    throw new WorkflowExecutionException(step, FailureKind.EXTERNAL, null,
                            "step declares completion='external'; synchronous run-workflow "
                                    + "cannot park - submit the workflow as a job "
                                    + "(submit-workflow) so complete-step can supply the "
                                    + "response", null);
        };
    }

    /**
     * Executes one segment of a workflow with no prior checkpoints and no observer.
     *
     * @see #runSegment(CompiledWorkflow, DynamicMessage, List, Consumer)
     */
    public Segment runSegment(CompiledWorkflow workflow, DynamicMessage input,
                              List<Checkpoint> prior) throws WorkflowExecutionException {
        return runSegment(workflow, input, prior, checkpoint -> { }, NO_OBSERVER);
    }

    /**
     * Executes one segment of a workflow: replays the checkpoint prefix, then runs steps
     * until the workflow completes or an external-completion step parks it. The workflow
     * deadline bounds this segment, not the job's wall-clock life - a workflow parked for
     * hours of human review must not hold a 30-second budget across the park.
     *
     * @param prior the persisted checkpoint prefix; entry i must name step i of the
     *        workflow, so a workflow definition edited under a live job fails loud instead of
     *        resuming against a shifted scope
     * @param onCheckpoint called with each newly executed (or gate-skipped) step's
     *        checkpoint as it lands - the jobs worker's per-step persistence hook.
     *        Replayed checkpoints are not re-reported. A throwing observer fails the
     *        segment as {@link FailureKind#WORKFLOW}: a checkpoint that did not persist
     *        must not be treated as done.
     */
    public Segment runSegment(CompiledWorkflow workflow, DynamicMessage input,
                              List<Checkpoint> prior, Consumer<Checkpoint> onCheckpoint)
            throws WorkflowExecutionException {
        return runSegment(workflow, input, prior, onCheckpoint, NO_OBSERVER);
    }

    /** Executes a segment with both durable-checkpoint and evidence observers. */
    public Segment runSegment(CompiledWorkflow workflow, DynamicMessage input,
                              List<Checkpoint> prior, Consumer<Checkpoint> onCheckpoint,
                              ExecutionObserver observer)
            throws WorkflowExecutionException {
        Objects.requireNonNull(observer, "observer");
        DynamicMessage verifiedInput = workflow.validateContract()
                ? contractValue(input, workflow.inputType(), "input")
                : input;
        long deadlineNanos = nanoClock.getAsLong()
                + TimeUnit.MILLISECONDS.toNanos(workflow.deadlineMs());
        StepInvoker invoker = new StepInvoker(channels, generator, nanoClock, deadlineNanos);
        try {
            return new WorkflowSegmentRun(workflow, invoker, onCheckpoint, observer)
                    .execute(verifiedInput, prior);
        } finally {
            invoker.close();
        }
    }
}
