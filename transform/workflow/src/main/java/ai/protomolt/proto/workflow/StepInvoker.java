package ai.protomolt.proto.workflow;

import ai.protomolt.proto.grpc.invoke.DynamicGrpcCalls;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.inference.structured.StructuredGenerationException;
import ai.protomolt.proto.inference.structured.StructuredGenerator;
import ai.protomolt.proto.inference.v1.GenerateStructuredRequest;
import ai.protomolt.proto.inference.v1.GenerateStructuredResponse;
import ai.protomolt.proto.workflow.WorkflowRunner.ChannelFactory;
import ai.protomolt.proto.workflow.WorkflowRunner.FailureKind;
import ai.protomolt.proto.workflow.WorkflowRunner.WorkflowExecutionException;
import com.google.protobuf.DynamicMessage;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Per-segment step transport and deadline budget: opens and caches outbound gRPC channels
 * under the configured policy, bounds per-call deadlines against the remaining segment
 * budget, dispatches unary gRPC and structured-generation calls, and closes opened
 * channels when the segment ends.
 */
final class StepInvoker {

    private final ChannelFactory channels;
    private final StructuredGenerator generator;
    private final LongSupplier nanoClock;
    private final long deadlineNanos;
    private final Map<String, ManagedChannel> open = new LinkedHashMap<>();

    StepInvoker(ChannelFactory channels, StructuredGenerator generator,
                LongSupplier nanoClock, long deadlineNanos) {
        this.channels = channels;
        this.generator = generator;
        this.nanoClock = nanoClock;
        this.deadlineNanos = deadlineNanos;
    }

    /** Adapts an {@link OutboundChannelPolicy} into a runner {@link ChannelFactory}. */
    static ChannelFactory policyFactory(OutboundChannelPolicy policy) {
        return new ChannelFactory() {
            @Override
            public ManagedChannel open(CompiledWorkflow.Step step) {
                return policy.open(step.target(), step.tls(), canonical -> {
                    ManagedChannelBuilder<?> builder = ManagedChannelBuilder.forTarget(canonical);
                    if (!step.tls()) {
                        builder.usePlaintext();
                    }
                    return builder.build();
                });
            }

            @Override
            public void validateTarget(CompiledWorkflow.Step step) {
                policy.validateTarget(step.target(), step.tls());
            }

            @Override
            public void validateDeadline(long deadlineMillis) {
                policy.validateDeadline(deadlineMillis);
            }
        };
    }

    /** The per-call budget: the step's own deadline nested in the remaining workflow budget. */
    long remainingMs(CompiledWorkflow.Step step) throws WorkflowExecutionException {
        long remainingMs = TimeUnit.NANOSECONDS.toMillis(
                deadlineNanos - nanoClock.getAsLong());
        if (remainingMs <= 0) {
            throw new WorkflowExecutionException(step.name(), FailureKind.DEADLINE, null,
                    "workflow deadline exhausted before the step ran", null);
        }
        return step.deadlineMs() > 0
                ? Math.min(step.deadlineMs(), remainingMs)
                : remainingMs;
    }

    /** Opens (or reuses) the step's channel after the outbound policy accepts the call. */
    ManagedChannel openChannel(CompiledWorkflow.Step step, long callMs)
            throws WorkflowExecutionException {
        try {
            channels.validateTarget(step);
            channels.validateDeadline(callMs);
        } catch (IllegalArgumentException e) {
            throw new WorkflowExecutionException(step.name(), FailureKind.WORKFLOW, null,
                    "outbound channel policy rejected step: " + e.getMessage(), e);
        }
        try {
            return open.computeIfAbsent(step.target() + (step.tls() ? "+tls" : ""),
                    key -> channels.open(step));
        } catch (OutboundChannelPolicyException e) {
            throw new WorkflowExecutionException(step.name(), FailureKind.GRPC,
                    Status.Code.RESOURCE_EXHAUSTED,
                    "outbound channel policy rejected step: " + e.getMessage(), e);
        }
    }

    /** One unary call with the step's budget. */
    static DynamicMessage call(CompiledWorkflow.Step step, ManagedChannel channel,
                               DynamicMessage request, long callMs)
            throws WorkflowExecutionException {
        try {
            return DynamicGrpcCalls.call(channel, step.method(), request,
                    CallOptions.DEFAULT.withDeadlineAfter(callMs, TimeUnit.MILLISECONDS),
                    new Metadata(), 1).getFirst();
        } catch (StatusRuntimeException e) {
            throw new WorkflowExecutionException(step.name(), FailureKind.GRPC,
                    e.getStatus().getCode(),
                    "gRPC " + e.getStatus().getCode() + " from " + step.target()
                            + ": " + e.getStatus().getDescription(), e);
        }
    }

    /** Runs the coordinator for one structured request, failing the workflow on rejection. */
    GenerateStructuredResponse invokeCoordinator(CompiledWorkflow.Step step,
                                                 GenerateStructuredRequest request)
            throws WorkflowExecutionException {
        if (generator == null) {
            throw new WorkflowExecutionException(step.name(), FailureKind.STRUCTURED, null,
                    "structured step '" + step.name() + "' needs a StructuredGenerator; "
                            + "this runner was built without one", null);
        }
        long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - nanoClock.getAsLong());
        if (remainingMs <= 0) {
            throw new WorkflowExecutionException(step.name(), FailureKind.DEADLINE, null,
                    "workflow deadline exhausted before the step ran", null);
        }
        try {
            return generator.generate(request, step.structured().targetType());
        } catch (StructuredGenerationException e) {
            throw new WorkflowExecutionException(step.name(), FailureKind.STRUCTURED, null,
                    "structured generation failed: " + e.getMessage(), e);
        }
    }

    /** Shuts down every channel opened during the segment. */
    void close() {
        for (ManagedChannel channel : open.values()) {
            channel.shutdown();
        }
    }
}
