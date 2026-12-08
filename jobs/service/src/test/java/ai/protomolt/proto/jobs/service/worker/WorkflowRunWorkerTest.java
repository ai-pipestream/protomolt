package ai.protomolt.proto.jobs.service.worker;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.workflow.WorkflowRunner;
import ai.protomolt.proto.jobs.service.WorkflowRunSubmitter;
import ai.protomolt.proto.jobs.service.WorkflowRunsConfig;
import ai.protomolt.proto.jobs.service.TestWorkflows;
import ai.protomolt.proto.jobs.service.actions.CompleteStepAction;
import ai.protomolt.proto.jobs.service.events.WorkflowRunEventFactory;
import ai.protomolt.proto.jobs.service.store.WorkflowRunEventRecord;
import ai.protomolt.proto.jobs.service.store.WorkflowRunRecord;
import ai.protomolt.proto.jobs.service.store.InMemoryWorkflowRunStore;
import ai.protomolt.proto.jobs.v1.WorkflowRunRequest;
import ai.protomolt.proto.workflow.WorkflowRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The worker's execute loop end to end against live in-process gRPC
 * services and the in-memory store: the complete cycle, the park/resume
 * cycle over an external step, the retry → dead-letter path, the
 * verifier-rejection fail-loud path, gate-skip checkpointing, and the
 * checkpoint-observer store hiccup (a retryable WORKFLOW-kind failure — the
 * step's response may not have persisted, so the job requeues instead of
 * settling).
 */
class WorkflowRunWorkerTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    static TestWorkflows workflows;
    static String inProcessName;
    static WorkflowRunner runner;
    static ActionContext context;

    InMemoryWorkflowRunStore store;
    WorkflowRunWorker worker;
    WorkflowRunSubmitter submitter;

    @BeforeAll
    static void start() {
        workflows = new TestWorkflows();
        inProcessName = workflows.startInProcess();
        runner = workflows.inProcessRunner(inProcessName);
        context = ActionContext.create();
    }

    @AfterAll
    static void stop() {
        workflows.stop();
    }

    @BeforeEach
    void fresh() {
        store = new InMemoryWorkflowRunStore();
        WorkflowRunsConfig config = new WorkflowRunsConfig("test-worker", 1,
                Duration.ofSeconds(30), Duration.ofMillis(50), 1, 2, 4,
                null, "workflow-run-events", null, null);
        worker = new WorkflowRunWorker(store, context, null, runner, config);
        submitter = new WorkflowRunSubmitter(store, null, config.maxAttemptsDefault());
    }

    private static JsonNode input(String text, boolean fail) {
        try {
            return MAPPER.readTree(
                    "{\"text\": \"" + text + "\", \"fail\": " + fail + "}");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private UUID submit(com.fasterxml.jackson.databind.node.ObjectNode workflow, JsonNode input) {
        WorkflowRunSubmitter.Outcome outcome = submitter.submit(workflow, null, input, null, context);
        assertThat(outcome.ok()).as("submit failed: %s", outcome.error()).isTrue();
        return UUID.fromString(outcome.jobId());
    }

    private static List<String> eventTypes(InMemoryWorkflowRunStore store) {
        return store.events().stream().map(event -> event.eventType).toList();
    }

    @Test
    void brokerSubmissionRefusesConflictingPayloadWithoutChangingTheFirstJob() {
        WorkflowRunsConfig config = new WorkflowRunsConfig("test-worker", 1,
                Duration.ofSeconds(30), Duration.ofMillis(50), 1, 2, 4,
                null, "workflow-run-events", null, null);
        WorkflowRepository repository = name -> "embed-text".equals(name)
                ? Optional.of(workflows.twoStepWorkflow(inProcessName, null))
                : Optional.empty();
        WorkflowRunWorker brokerWorker = new WorkflowRunWorker(store, context, repository,
                runner, config);
        String id = UUID.randomUUID().toString();
        brokerWorker.submitRequest(brokerRequest(id, "hi"));

        assertThatThrownBy(() -> brokerWorker.submitRequest(brokerRequest(id, "different")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("conflicting WorkflowRunRequest");
        assertThat(store.get(UUID.fromString(id)).orElseThrow().input).contains("hi");
        assertThat(eventTypes(store)).containsExactly(WorkflowRunEventRecord.TYPE_ACCEPTED);
    }

    private static WorkflowRunRequest brokerRequest(String id, String text) {
        return WorkflowRunRequest.newBuilder()
                .setJobId(id)
                .setWorkflowName("embed-text")
                .setInput(Struct.newBuilder().putFields("text",
                        Value.newBuilder().setStringValue(text).build()))
                .build();
    }

    private DynamicMessage decodeCheckpoint(JsonNode entry, String messageName) throws Exception {
        assertThat(entry.has("response")).isFalse();
        Descriptor type = workflows.file().findMessageTypeByName(messageName);
        byte[] wire = Base64.getDecoder().decode(entry.get("responseBase64").asText());
        return DynamicMessage.parseFrom(type, wire);
    }

    @Test
    void aTwoStepWorkflowRunsToCompletionWithPerStepCheckpoints() throws Exception {
        UUID jobId = submit(workflows.twoStepWorkflow("in-process", null), input("hi", false));

        assertThat(worker.workOnce()).isTrue();
        assertThat(worker.workOnce()).isFalse();

        WorkflowRunRecord job = store.get(jobId).orElseThrow();
        assertThat(job.status).isEqualTo(WorkflowRunRecord.STATUS_COMPLETED);
        assertThat(job.attempt).isEqualTo(1);
        assertThat(job.leaseOwner).isNull();
        assertThat(job.completedAt).isNotNull();
        assertThat(job.verdict).isEqualTo("2 steps, output jobs.test.Embedding");

        JsonNode checkpoints = MAPPER.readTree(job.checkpoints);
        assertThat(checkpoints).hasSize(2);
        assertThat(checkpoints.get(0).get("name").asText()).isEqualTo("tokenize");
        assertThat(checkpoints.get(0).get("skipped").asBoolean()).isFalse();
        DynamicMessage tokens = decodeCheckpoint(checkpoints.get(0), "Tokens");
        assertThat(tokens.getRepeatedFieldCount(
                tokens.getDescriptorForType().findFieldByName("ids"))).isEqualTo(2);
        assertThat(checkpoints.get(1).get("name").asText()).isEqualTo("embed");

        JsonNode result = MAPPER.readTree(job.result);
        assertThat(result.get("sourceText").asText()).isEqualTo("hi");
        assertThat(result.get("vector")).hasSize(2);

        assertThat(eventTypes(store)).containsExactly(
                WorkflowRunEventRecord.TYPE_ACCEPTED,
                WorkflowRunEventRecord.TYPE_STEP_CHECKPOINT,
                WorkflowRunEventRecord.TYPE_STEP_CHECKPOINT,
                WorkflowRunEventRecord.TYPE_COMPLETED);
    }

    @Test
    void anExternalStepParksTheJobAndCompleteStepResumesIt() throws Exception {
        UUID jobId = submit(workflows.threeStepWorkflow("in-process"), input("hi", false));

        assertThat(worker.workOnce()).isTrue();
        WorkflowRunRecord parked = store.get(jobId).orElseThrow();
        assertThat(parked.status).isEqualTo(WorkflowRunRecord.STATUS_WAITING);
        assertThat(parked.outstandingStep).isEqualTo("review");
        assertThat(MAPPER.readTree(parked.checkpoints)).hasSize(1);
        assertThat(eventTypes(store)).containsExactly(
                WorkflowRunEventRecord.TYPE_ACCEPTED,
                WorkflowRunEventRecord.TYPE_STEP_CHECKPOINT,
                WorkflowRunEventRecord.TYPE_WAITING);

        // The human-in-the-loop lane supplies the review's response via CompleteStepAction.
        var completeRequest = MAPPER.createObjectNode();
        completeRequest.put("jobId", jobId.toString());
        completeRequest.put("stepName", "review");
        completeRequest.putObject("response").put("notes", "looks good");
        JsonNode completionReply = ActionCatalog.defaults(context)
                .replace(new CompleteStepAction(store))
                .execute("complete-step", completeRequest);
        assertThat(completionReply.path("ok").asBoolean()).isTrue();

        JsonNode queuedCheckpoints = MAPPER.readTree(store.get(jobId).orElseThrow().checkpoints);
        assertThat(queuedCheckpoints.get(1).path("responseBase64").asText()).isNotBlank();

        assertThat(worker.workOnce()).isTrue();
        WorkflowRunRecord done = store.get(jobId).orElseThrow();
        assertThat(done.status).isEqualTo(WorkflowRunRecord.STATUS_COMPLETED);
        JsonNode checkpoints = MAPPER.readTree(done.checkpoints);
        assertThat(checkpoints).hasSize(3);
        assertThat(checkpoints.get(1).get("name").asText()).isEqualTo("review");
        assertThat(checkpoints.get(1).path("responseBase64").asText()).isNotBlank();
        assertThat(checkpoints.get(1).has("response")).isFalse();
        DynamicMessage review = decodeCheckpoint(checkpoints.get(1), "Review");
        assertThat(review.getField(review.getDescriptorForType().findFieldByName("notes")))
                .isEqualTo("looks good");
        JsonNode result = MAPPER.readTree(done.result);
        assertThat(result.get("notes").asText()).isEqualTo("looks good");
        assertThat(done.verdict).isEqualTo("3 steps, output jobs.test.Embedding");
    }

    @Test
    void aJsonOnlyParkedCompletionWithoutResponseBase64FailsReplay() throws Exception {
        UUID jobId = submit(workflows.threeStepWorkflow("in-process"), input("hi", false));

        assertThat(worker.workOnce()).isTrue();
        WorkflowRunRecord parked = store.get(jobId).orElseThrow();
        assertThat(parked.status).isEqualTo(WorkflowRunRecord.STATUS_WAITING);
        assertThat(parked.outstandingStep).isEqualTo("review");

        var jsonOnlyEntry = MAPPER.createObjectNode();
        jsonOnlyEntry.put("name", "review");
        jsonOnlyEntry.put("skipped", false);
        jsonOnlyEntry.putObject("response").put("notes", "stored json completion");
        assertThat(store.completeParkedStep(
                        jobId,
                        "review",
                        jsonOnlyEntry.toString(),
                        WorkflowRunEventFactory.stepCheckpoint(parked, "review")))
                .isInstanceOf(ai.protomolt.proto.jobs.service.store.ParkedCompletion.Completed.class);

        assertThat(worker.workOnce()).isTrue();
        WorkflowRunRecord failed = store.get(jobId).orElseThrow();
        assertThat(failed.status).isEqualTo(WorkflowRunRecord.STATUS_FAILED);
        assertThat(failed.error).contains("missing responseBase64");
    }

    @Test
    void aRetryableFailureRequeuesWithBackoffAndThenDeadLetters() throws Exception {
        UUID jobId = submit(workflows.twoStepWorkflow("in-process", null), input("hi", true));

        // Attempt 1: UNAVAILABLE is retryable; attempt (1) < max (2) → requeue.
        assertThat(worker.workOnce()).isTrue();
        WorkflowRunRecord requeued = store.get(jobId).orElseThrow();
        assertThat(requeued.status).isEqualTo(WorkflowRunRecord.STATUS_QUEUED);
        assertThat(requeued.attempt).isEqualTo(1);
        assertThat(requeued.leaseOwner).isNull();
        assertThat(requeued.runAfter).isAfter(java.time.Instant.now());

        // The backoff gate: not claimable until run_after passes.
        assertThat(worker.workOnce()).isFalse();
        // Elapse the backoff on the stored record instead of waiting it out.
        requeued.runAfter = java.time.Instant.now();

        // Attempt 2: retryable but exhausted → DEAD with the error verbatim.
        assertThat(worker.workOnce()).isTrue();
        WorkflowRunRecord dead = store.get(jobId).orElseThrow();
        assertThat(dead.status).isEqualTo(WorkflowRunRecord.STATUS_DEAD);
        assertThat(dead.attempt).isEqualTo(2);
        assertThat(dead.error).contains("GRPC").contains("UNAVAILABLE")
                .contains("model loading");
        assertThat(dead.completedAt).isNotNull();
        assertThat(eventTypes(store)).contains(WorkflowRunEventRecord.TYPE_DEAD);
    }

    @Test
    void aStoredWorkflowThatDoesNotVerifyFailsLoud() {
        // Inserted directly (submit would refuse it): the worker re-verifies
        // the snapshotted definition and fails the job with the findings.
        WorkflowRunRecord record = new WorkflowRunRecord();
        record.jobId = UUID.randomUUID();
        record.workflowName = "embed-text";
        record.workflowDefinition = workflows.brokenWorkflow("in-process").toString();
        record.input = "{\"text\": \"hi\"}";
        record.maxAttempts = 3;
        record.runAfter = java.time.Instant.now();
        store.insert(record, WorkflowRunEventFactory.accepted(record));

        assertThat(worker.workOnce()).isTrue();
        WorkflowRunRecord failed = store.get(record.jobId).orElseThrow();
        assertThat(failed.status).isEqualTo(WorkflowRunRecord.STATUS_FAILED);
        assertThat(failed.error).contains("does not verify").contains("typo");
        assertThat(eventTypes(store)).containsExactly(
                WorkflowRunEventRecord.TYPE_ACCEPTED, WorkflowRunEventRecord.TYPE_FAILED);
    }

    @Test
    void aGateSkippedStepCheckpointsAsSkippedAndTheWorkflowCompletes() throws Exception {
        UUID jobId = submit(workflows.twoStepWorkflow("in-process", "!input.fail"),
                input("hi", true));

        assertThat(worker.workOnce()).isTrue();
        WorkflowRunRecord job = store.get(jobId).orElseThrow();
        assertThat(job.status).isEqualTo(WorkflowRunRecord.STATUS_COMPLETED);
        JsonNode checkpoints = MAPPER.readTree(job.checkpoints);
        assertThat(checkpoints).hasSize(2);
        assertThat(checkpoints.get(1).get("name").asText()).isEqualTo("embed");
        assertThat(checkpoints.get(1).get("skipped").asBoolean()).isTrue();
        assertThat(checkpoints.get(1).has("response")).isFalse();
        assertThat(checkpoints.get(1).has("responseBase64")).isFalse();
        // The skipped step binds defaults: an empty vector, not an error.
        assertThat(MAPPER.readTree(job.result).get("vector")).isEmpty();
    }

    @Test
    void aCheckpointStoreHiccupRequeuesInsteadOfFailingTheWork() throws Exception {
        UUID jobId = submit(workflows.twoStepWorkflow("in-process", null), input("hi", false));
        store.failNextCheckpoint = true;

        // The checkpoint write fails inside the runner's observer: a
        // WORKFLOW-kind failure whose cause is the store — retryable, because
        // the step's response may not have persisted.
        assertThat(worker.workOnce()).isTrue();
        WorkflowRunRecord requeued = store.get(jobId).orElseThrow();
        assertThat(requeued.status).isEqualTo(WorkflowRunRecord.STATUS_QUEUED);
        assertThat(requeued.attempt).isEqualTo(1);
        assertThat(eventTypes(store)).containsExactly(WorkflowRunEventRecord.TYPE_ACCEPTED);

        requeued.runAfter = java.time.Instant.now();
        // The next attempt re-executes the un-checkpointed step and completes.
        assertThat(worker.workOnce()).isTrue();
        WorkflowRunRecord done = store.get(jobId).orElseThrow();
        assertThat(done.status).isEqualTo(WorkflowRunRecord.STATUS_COMPLETED);
        assertThat(done.attempt).isEqualTo(2);
        assertThat(MAPPER.readTree(done.checkpoints)).hasSize(2);
    }

    @Test
    void aLostClaimInsideTheCheckpointObserverDoesNotSettleTheReplacementAttempt()
            throws Exception {
        UUID jobId = submit(workflows.twoStepWorkflow("in-process", null), input("hi", false));
        store.stealClaimAtCheckpoint = 2;

        assertThat(worker.workOnce()).isTrue();

        WorkflowRunRecord replacement = store.get(jobId).orElseThrow();
        assertThat(replacement.status).isEqualTo(WorkflowRunRecord.STATUS_RUNNING);
        assertThat(replacement.leaseOwner).isEqualTo("replacement-worker");
        assertThat(replacement.attempt).isEqualTo(2);
        assertThat(MAPPER.readTree(replacement.checkpoints)).hasSize(1);
        assertThat(MAPPER.readTree(replacement.checkpoints).get(0).get("name").asText())
                .isEqualTo("tokenize");
        assertThat(eventTypes(store)).containsExactly(
                WorkflowRunEventRecord.TYPE_ACCEPTED,
                WorkflowRunEventRecord.TYPE_STEP_CHECKPOINT);

        // The stale attempt stopped after its observer lost the lease. It neither failed nor
        // requeued the replacement claim, and no second job is eligible for this one-shot run.
        assertThat(worker.workOnce()).isFalse();
        assertThat(store.get(jobId).orElseThrow().status)
                .isEqualTo(WorkflowRunRecord.STATUS_RUNNING);
        assertThat(eventTypes(store)).containsExactly(
                WorkflowRunEventRecord.TYPE_ACCEPTED,
                WorkflowRunEventRecord.TYPE_STEP_CHECKPOINT);
    }
}
