package ai.protomolt.proto.jobs.service.store;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.Objects;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The workflow-runs persistence SPI: the worker, the relay, and the verbs see
 * only this. Every method is one unit of work and every commit point writes
 * its outbox event IN THE SAME TRANSACTION as the job mutation it describes
 * — an event can never drift from the state change it announces.
 * <p>
 * Everything fails loud: SQL failures propagate as
 * {@link WorkflowRunStoreException}, never swallowed, never defaulted.
 * Worker mutations require the original immutable {@link WorkerClaim}. The
 * store checks RUNNING state, owner, attempt and an unexpired lease using the
 * database clock in the mutation transaction. Failure of that gate throws
 * {@link ClaimLostException} without changing the row or adding an event.
 * Callers must stop that attempt; they must not reload a newer claim or settle
 * its failure using another worker's authority. Parked completion has its own
 * WAITING-state transaction and does not use a worker claim.
 */
public interface WorkflowRunStore {

    /**
     * The outcome of {@link #insert}: the row as stored plus whether this
     * call created it.
     *
     * @param job the stored row (the pre-existing one on a conflict)
     * @param created true when this call inserted the row (and its event)
     * @param conflict true when the id already belongs to a different submitted
     *        workflow or input; neither row nor event was written
     */
    record InsertOutcome(WorkflowRunRecord job, boolean created, boolean conflict) {
    }

    /** Compare only the immutable submission, not execution state or retry settings. */
    static boolean sameSubmission(WorkflowRunRecord left, WorkflowRunRecord right) {
        if (!Objects.equals(left.workflowName, right.workflowName)
                || !Objects.equals(left.inputRef, right.inputRef)) {
            return false;
        }
        if (left.pipelineDefinition != null || right.pipelineDefinition != null) {
            // A pipeline definition is stored deterministically, so equal submissions
            // are equal bytes.
            return java.util.Arrays.equals(left.pipelineDefinition, right.pipelineDefinition);
        }
        return sameJson(left.workflowDefinition, right.workflowDefinition)
                && sameJson(left.input, right.input);
    }

    private static boolean sameJson(String left, String right) {
        try {
            ObjectMapper json = new ObjectMapper();
            JsonNode a = json.readTree(left);
            JsonNode b = json.readTree(right);
            return Objects.equals(a, b);
        } catch (Exception e) {
            throw new IllegalStateException("stored workflow submission JSON is unreadable", e);
        }
    }

    /**
     * Insert a new job and its first outbox event (ACCEPTED, or FAILED for a
     * broker-native submit of an unknown workflow) in one transaction.
     * A repeated {@code job_id} writes nothing. It is an idempotent retry only
     * when the workflow name, resolved workflow snapshot, input, and input
     * reference match; otherwise the outcome reports a payload conflict.
     *
     * @param job the job row to insert
     * @param event the outbox event for the insert commit point
     * @return the stored row and whether this call created it
     */
    InsertOutcome insert(WorkflowRunRecord job, WorkflowRunEventRecord event);

    /**
     * Load one job by id.
     *
     * @param jobId the job id
     * @return the row, or empty
     */
    Optional<WorkflowRunRecord> get(UUID jobId);

    /**
     * Page jobs, newest first. Null filters match everything.
     *
     * @param statusOrNull restrict to this status, or null
     * @param workflowNameOrNull restrict to this workflow, or null
     * @param limit page size
     * @param offset rows to skip
     * @return the page (possibly empty)
     */
    List<WorkflowRunRecord> list(String statusOrNull, String workflowNameOrNull, int limit, long offset);

    /**
     * Claim the oldest eligible QUEUED job ({@code run_after <= now()}) for
     * {@code workerId}: one atomic {@code UPDATE ... FOR UPDATE SKIP LOCKED}
     * that flips it RUNNING, stamps the lease, and increments the attempt
     * counter. Concurrent workers never claim the same row.
     *
     * @param workerId the claiming worker's identity (the lease owner)
     * @param leaseDuration how long the claim holds before the sweeper may
     *        requeue the job
     * @return the claimed row (attempt already incremented), or empty
     */
    Optional<WorkflowRunRecord> claim(String workerId, Duration leaseDuration);

    /**
     * Crash recovery: flip expired RUNNING claims with attempts remaining back
     * to QUEUED. Expired claims at the retry ceiling become DEAD with a terminal
     * outbox event in the same transaction. The persisted checkpoints make an
     * eligible resume safe. Parked continuations are not part of this sweep.
     *
     * @return how many jobs were requeued
     */
    int requeueExpiredLeases();

    /**
     * Persist the checkpoint array after a step landed, and the
     * STEP_CHECKPOINT event, in one transaction.
     *
     * @param claim original worker claim; lost or expired claims throw ClaimLostException
     * @param checkpointsJson the FULL checkpoint array so far (raw JSON)
     * @param stepEvent the STEP_CHECKPOINT outbox event
     */
    void saveCheckpoint(WorkerClaim claim, String checkpointsJson, WorkflowRunEventRecord stepEvent);

    /**
     * Park the job on an external-completion step: status WAITING,
     * outstanding_step set, lease cleared, checkpoints replaced, and the
     * WAITING event — one transaction.
     *
     * @param claim original worker claim; lost or expired claims throw ClaimLostException
     * @param stepName the external step the job is parked on
     * @param checkpointsJson the full checkpoint array so far (raw JSON)
     * @param event the WAITING outbox event
     */
    void markWaiting(WorkerClaim claim, String stepName, String checkpointsJson,
                     WorkflowRunEventRecord event);

    /**
     * Terminate the job successfully: status COMPLETED, the result document
     * and verdict, lease and outstanding step cleared, completed_at stamped,
     * and the COMPLETED event — one transaction.
     *
     * @param claim original worker claim; lost or expired claims throw ClaimLostException
     * @param resultJson the workflow's composed output (raw proto3 JSON)
     * @param verdict the one-line completion summary
     * @param event the COMPLETED outbox event
     */
    void markCompleted(WorkerClaim claim, String resultJson, String verdict,
                       WorkflowRunEventRecord event);

    /**
     * Terminate the job as failed: a validation verdict or a non-retryable
     * error. The error is stored verbatim (the court's review queue consumes
     * these), completed_at stamped, and the FAILED event — one transaction.
     *
     * @param claim original worker claim; lost or expired claims throw ClaimLostException
     * @param error the verbatim failure detail
     * @param event the FAILED outbox event
     */
    void markFailed(WorkerClaim claim, String error, WorkflowRunEventRecord event);

    /**
     * Dead-letter the job: retries exhausted. The last error is stored
     * verbatim and the DEAD event written — one transaction. Operator
     * territory: nothing re-enqueues a DEAD job.
     *
     * @param claim original worker claim; lost or expired claims throw ClaimLostException
     * @param error the verbatim last error
     * @param event the DEAD outbox event
     */
    void markDead(WorkerClaim claim, String error, WorkflowRunEventRecord event);

    /**
     * Back off a failed attempt: status QUEUED with {@code run_after} pushed
     * {@code delay} into the future, lease cleared. No event — a requeue is
     * not a lifecycle commit point.
     *
     * @param claim original worker claim; lost or expired claims throw ClaimLostException
     * @param delay how long until the job is claimable again
     */
    void requeue(WorkerClaim claim, Duration delay);

    /**
     * Save a pipeline run's checkpoints after a step, as {@link #saveCheckpoint} does for a
     * workflow run. The four pipeline writes are refused by a store that predates pipeline
     * runs; a store that accepts a pipeline submission implements all four.
     *
     * @param claim the worker's claim on the job
     * @param checkpoints a serialized {@code PipelineRunCheckpoints}: every checkpoint so far
     * @param stepEvent the step event committed with the row
     */
    default void savePipelineCheckpoints(WorkerClaim claim, byte[] checkpoints,
                                         WorkflowRunEventRecord stepEvent) {
        throw new UnsupportedOperationException("this store does not hold pipeline runs");
    }

    /**
     * Park a pipeline run on an external-completion step, as {@link #markWaiting} does for a
     * workflow run.
     *
     * @param claim the worker's claim on the job
     * @param stepName the external step the run waits on
     * @param checkpoints a serialized {@code PipelineRunCheckpoints}: every checkpoint so far
     * @param event the event committed with the row
     */
    default void markPipelineWaiting(WorkerClaim claim, String stepName, byte[] checkpoints,
                                     WorkflowRunEventRecord event) {
        throw new UnsupportedOperationException("this store does not hold pipeline runs");
    }

    /**
     * Complete a pipeline run, as {@link #markCompleted} does for a workflow run.
     *
     * @param claim the worker's claim on the job
     * @param result a serialized {@code PipelineRunResult}
     * @param verdict the one-line completion summary
     * @param event the event committed with the row
     */
    default void markPipelineCompleted(WorkerClaim claim, byte[] result, String verdict,
                                       WorkflowRunEventRecord event) {
        throw new UnsupportedOperationException("this store does not hold pipeline runs");
    }

    /**
     * Accept the completion of a parked external pipeline step, with the same gating,
     * idempotency and outcomes as {@link #completeParkedStep}. A step already checkpointed
     * with byte-identical content is {@code AlreadyDone}; with different content,
     * {@code Conflict}.
     *
     * @param jobId the job
     * @param stepName the external step being completed
     * @param checkpoint the step's checkpoint
     * @param event the event committed with the row
     * @param validationError null to accept, or the reason the completion fails the run
     */
    default ParkedCompletion completeParkedPipelineStep(UUID jobId, String stepName,
            ai.protomolt.proto.pipeline.v1.PipelineRunCheckpoint checkpoint,
            WorkflowRunEventRecord event, String validationError) {
        throw new UnsupportedOperationException("this store does not hold pipeline runs");
    }

    /**
     * Accept the response for a parked external step, atomically gated on
     * the job's state: only a WAITING job whose outstanding_step is exactly
     * {@code stepName} takes the checkpoint (appended), requeues, and writes
     * the STEP_CHECKPOINT event — one transaction. A step already present in
     * the checkpoints is an idempotent redelivery only when its response
     * matches; different content conflicts. See {@link ParkedCompletion}.
     *
     * @param jobId the job
     * @param stepName the step being completed
     * @param checkpointEntryJson the checkpoint entry
     *        ({@code {"name", "skipped": false, "responseBase64"}}) as raw JSON.
     *        {@code responseBase64} is the step output's canonical protobuf wire.
     * @param stepEvent the STEP_CHECKPOINT outbox event
     * @return the gate's verdict
     */
    default ParkedCompletion completeParkedStep(UUID jobId, String stepName,
                                        String checkpointEntryJson,
                                        WorkflowRunEventRecord stepEvent) {
        return completeParkedStep(jobId, stepName, checkpointEntryJson, stepEvent, null);
    }

    /**
     * Atomically accepts or rejects a response. An existing checkpoint returns
     * success only for the same response; different content conflicts. A non-null
     * validationError fails only a job still waiting on this step, using the
     * supplied FAILED event. Neither stale rejection nor conflict mutates state.
     */
    ParkedCompletion completeParkedStep(UUID jobId, String stepName,
            String checkpointEntryJson, WorkflowRunEventRecord event, String validationError);

    /**
     * Claim up to {@code limit} PENDING outbox rows, oldest first
     * ({@code FOR UPDATE SKIP LOCKED}). The claim transaction commits before
     * the relay publishes, so this is at-least-once claiming, not exclusive
     * ownership (a competing relay may republish; consumers dedupe on
     * {@code event_id}).
     *
     * @param limit the batch size
     * @return the claimed rows, possibly empty
     */
    List<WorkflowRunEventRecord> pollPendingEvents(int limit);

    /**
     * Mark a claimed outbox row PUBLISHED after the broker ack. Conditional
     * on PENDING: a row settled by a competing relay is not re-settled.
     *
     * @param eventId the outbox row id
     * @return true when this call moved the row
     */
    boolean markEventPublished(UUID eventId);

    /**
     * Record a relay failure: attempts + 1 and the error detail, landing the
     * row FAILED (the DLQ) at the attempts ceiling.
     *
     * @param event the row whose publication failed
     * @param error the failure detail (truncated to the column's cap)
     * @return the updated row, or empty when it was no longer PENDING
     */
    Optional<WorkflowRunEventRecord> markEventFailed(WorkflowRunEventRecord event, String error);
}
