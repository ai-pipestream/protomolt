package ai.protomolt.proto.workflow;

import ai.protomolt.proto.inference.v1.GenerateStructuredRequest;
import ai.protomolt.proto.inference.v1.GenerateStructuredResponse;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import ai.protomolt.proto.workflow.FanOutBranches.BranchFailure;
import ai.protomolt.proto.workflow.FanOutBranches.BranchOutcome;
import ai.protomolt.proto.workflow.WorkflowRunner.ExecutionObserver;
import ai.protomolt.proto.workflow.WorkflowRunner.FailureKind;
import ai.protomolt.proto.workflow.WorkflowRunner.WorkflowExecutionException;
import com.google.protobuf.Any;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.grpc.ManagedChannel;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import static ai.protomolt.proto.workflow.StepMessages.structuredRequest;
import static ai.protomolt.proto.workflow.StepMessages.summary;
import static ai.protomolt.proto.workflow.StepMessages.unpackStructured;
import static ai.protomolt.proto.workflow.StepMessages.validateContractMessage;

/**
 * Concurrent branch execution for one fanned-out edge step: runs each prepared item on a
 * virtual thread bounded by the configured concurrency semaphore, records outcomes in
 * deterministic index order, enforces the branch failure policy, and collects survivors.
 */
final class WorkflowFanOutRunner {

    private final WorkflowSegmentRun segment;
    private final CompiledWorkflow.Step step;
    private final CompiledWorkflow.FanOutSpec fanOut;
    private final Semaphore permits;
    private final AtomicBoolean abandoned = new AtomicBoolean();

    WorkflowFanOutRunner(WorkflowSegmentRun segment, CompiledWorkflow.Step step) {
        this.segment = segment;
        this.step = step;
        this.fanOut = step.fanOut();
        this.permits = new Semaphore(this.fanOut.maxConcurrency());
    }

    /**
     * Executes the fan-out step over {@code produced}'s items and binds the collected
     * message into the workflow segment scope.
     */
    DynamicMessage run(DynamicMessage produced, int sourceCount)
            throws WorkflowExecutionException {
        ExecutionObserver observer = segment.observer();
        boolean validateContract = segment.validateContract();
        List<Message> items = FanOutBranches.items(step, produced);
        FanOutBranches.Prepared prepared =
                FanOutBranches.prepare(step, items, segment.registry(), validateContract);
        observer.edgeEvaluated(step, produced, prepared.allValid(), sourceCount, items.size());
        if (validateContract && !prepared.allValid()
                && fanOut.failurePolicy() == CompiledWorkflow.BranchFailurePolicy.FAIL_FAST) {
            failInvalidFanOutInput(prepared.slots());
        }

        // gRPC branches share one channel, opened before any task starts: the channel
        // map is confined to this thread.
        ManagedChannel channel = null;
        long callMs = -1;
        if (step.structured() == null) {
            callMs = segment.invoker().remainingMs(step);
            channel = segment.invoker().openChannel(step, callMs);
        }
        Instant stepStarted = Instant.now();
        if (step.structured() == null) {
            observer.stepStarted(step, produced, stepStarted);
        }

        executeBranches(prepared, channel, callMs);
        List<Message> outputs = settleBranches(prepared.slots());

        DynamicMessage collected = FanOutBranches.collect(step, outputs);
        if (validateContract) {
            validateContractMessage(collected, step.name());
        }
        segment.completeStep(step, produced, collected, stepStarted);
        return collected;
    }

    private void failInvalidFanOutInput(BranchOutcome[] slots)
            throws WorkflowExecutionException {
        ExecutionObserver observer = segment.observer();
        BranchOutcome rejected = null;
        for (int i = 0; i < slots.length; i++) {
            BranchOutcome outcome = slots[i];
            observer.branchCompleted(step, FanOutBranches.branchId(step.name(), i), i, null,
                    outcome == null
                            ? "abandoned after input validation failed"
                            : outcome.summary());
            if (rejected == null && outcome != null) {
                rejected = outcome;
            }
        }
        throw new WorkflowExecutionException(step.name(), rejected.kind(), rejected.grpcCode(),
                "fan-out input failed before any invocation: " + rejected.summary(), null);
    }

    private void executeBranches(FanOutBranches.Prepared prepared, ManagedChannel channel,
                                 long callMs) throws WorkflowExecutionException {
        BranchOutcome[] slots = prepared.slots();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(slots.length);
            for (int i = 0; i < slots.length; i++) {
                int index = i;
                if (slots[index] != null) {
                    // The item never reached an invocation: rejected up front. Under
                    // FAIL_FAST every later branch is abandoned.
                    if (fanOut.failurePolicy()
                            == CompiledWorkflow.BranchFailurePolicy.FAIL_FAST) {
                        break;
                    }
                    continue;
                }
                futures.add(executor.submit(
                        () -> runBranchTask(prepared, index, channel, callMs)));
            }
            awaitBranches(futures);
        }
    }

    private void runBranchTask(FanOutBranches.Prepared prepared, int index,
                               ManagedChannel channel, long callMs) {
        if (abandoned.get()) {
            return;
        }
        try {
            permits.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        try {
            if (abandoned.get()) {
                return;
            }
            prepared.slots()[index] = executeBranch(prepared.values()[index], index,
                    channel, callMs);
        } catch (BranchFailure failure) {
            prepared.slots()[index] = failure.outcome();
            if (fanOut.failurePolicy() == CompiledWorkflow.BranchFailurePolicy.FAIL_FAST) {
                abandoned.set(true);
            }
        } finally {
            permits.release();
        }
    }

    private void awaitBranches(List<Future<?>> futures) throws WorkflowExecutionException {
        for (Future<?> future : futures) {
            try {
                if (abandoned.get()) {
                    future.cancel(true);
                } else {
                    future.get();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new WorkflowExecutionException(step.name(), FailureKind.WORKFLOW, null,
                        "interrupted while fanning out", e);
            } catch (ExecutionException | CancellationException e) {
                // Branch bodies record their own outcomes; a cancelled branch was
                // abandoned and keeps its null slot.
            }
        }
    }

    private List<Message> settleBranches(BranchOutcome[] slots)
            throws WorkflowExecutionException {
        ExecutionObserver observer = segment.observer();
        List<Message> outputs = new ArrayList<>(slots.length);
        BranchOutcome firstFailure = null;
        int firstFailureIndex = -1;
        for (int i = 0; i < slots.length; i++) {
            String branchId = FanOutBranches.branchId(step.name(), i);
            BranchOutcome outcome = slots[i];
            if (outcome == null) {
                observer.branchCompleted(step, branchId, i, null,
                        "abandoned after the first branch failure");
                continue;
            }
            observer.branchCompleted(step, branchId, i, outcome.response(),
                    outcome.summary());
            if (outcome.response() != null) {
                outputs.add(outcome.response());
            } else if (firstFailure == null) {
                firstFailure = outcome;
                firstFailureIndex = i;
            }
        }
        if (firstFailure != null
                && fanOut.failurePolicy() == CompiledWorkflow.BranchFailurePolicy.FAIL_FAST) {
            throw new WorkflowExecutionException(step.name(), firstFailure.kind(),
                    firstFailure.grpcCode(),
                    "branch '" + FanOutBranches.branchId(step.name(), firstFailureIndex)
                            + "' failed: " + firstFailure.summary(), null);
        }
        return outputs;
    }

    /**
     * Executes one fan-out branch on its prepared (projected, validated) value. Every
     * failure is a {@link BranchFailure}; the failure policy decides what it does to
     * the step.
     */
    private BranchOutcome executeBranch(Message value, int index,
                                        ManagedChannel channel, long callMs)
            throws BranchFailure {
        if (step.structured() != null) {
            GenerateStructuredRequest request = structuredRequest(step, Any.pack(value));
            GenerateStructuredResponse generated;
            try {
                generated = segment.invoker().invokeCoordinator(step, request);
            } catch (WorkflowExecutionException e) {
                throw new BranchFailure(new BranchOutcome(null,
                        e.kind() == FailureKind.STRUCTURED
                                ? "structured generation failed at branch '"
                                        + FanOutBranches.branchId(step.name(), index) + "'"
                                : e.getMessage(),
                        e.kind(), e.grpcCode()));
            }
            try {
                return BranchOutcome.success(unpackStructured(step, generated));
            } catch (WorkflowExecutionException e) {
                throw new BranchFailure(new BranchOutcome(null, e.getMessage(),
                        FailureKind.WORKFLOW, null));
            }
        }
        DynamicMessage response;
        try {
            response = StepInvoker.call(step, channel, (DynamicMessage) value, callMs);
        } catch (WorkflowExecutionException e) {
            throw new BranchFailure(new BranchOutcome(null, e.getMessage(), e.kind(),
                    e.grpcCode()));
        }
        if (step.validate() || segment.validateContract()) {
            ValidationResult result = ProtoValidator
                    .forMessageType(step.method().getOutputType()).validate(response);
            if (!result.valid()) {
                throw new BranchFailure(new BranchOutcome(null,
                        "branch response failed validation: " + summary(result),
                        FailureKind.VALIDATION, null));
            }
        }
        return BranchOutcome.success(response);
    }
}
