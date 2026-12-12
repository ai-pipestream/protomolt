package ai.protomolt.proto.jobs.service.actions;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Reply;
import ai.protomolt.proto.http.json.ProtobufJsonException;
import ai.protomolt.proto.jobs.service.PipelineJobCoordinator;
import ai.protomolt.proto.jobs.service.store.WorkflowRunRecord;
import ai.protomolt.proto.jobs.service.store.WorkflowRunStore;
import ai.protomolt.proto.workflow.CompiledWorkflow;
import ai.protomolt.proto.workflow.WorkflowJson;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;

import java.time.Instant;
import java.util.Base64;
import java.util.UUID;

/**
 * The shared plumbing of the workflow-runs verbs: the null-store "unavailable"
 * gate (a server without {@code --jobs-jdbc}/{@code --jobs-kafka} answers
 * every jobs verb the same way), minimal envelope validation (the actions
 * module's own {@code Inputs} is package-private), and the row → JSON
 * mapping for get-job/list-jobs.
 */
final class ActionSupport {

    /** The message every jobs verb answers when no store is mounted. */
    static final String UNAVAILABLE_MESSAGE = "workflow runs are not configured on this "
            + "server (start protomolt-serve with --jobs-jdbc and --jobs-kafka)";

    private static final com.fasterxml.jackson.databind.ObjectMapper JSON =
            new com.fasterxml.jackson.databind.ObjectMapper();

    private ActionSupport() {
    }

    /** The null-store gate: no store means every call answers "unavailable". */
    static WorkflowRunStore requireStore(WorkflowRunStore store) throws ActionException {
        if (store == null) {
            throw new ActionException("unavailable", UNAVAILABLE_MESSAGE);
        }
        return store;
    }

    static ActionException invalidInput(String message) {
        return new ActionException("invalid-input", message);
    }

    static String requireString(ObjectNode input, String field) throws ActionException {
        JsonNode node = input.get(field);
        if (node == null || node.isNull()) {
            throw invalidInput("Missing required string field '" + field + "'");
        }
        if (!node.isTextual()) {
            throw invalidInput("Field '" + field + "' must be a string");
        }
        return node.asText();
    }

    /** Returns {@code null} when absent; rejects present non-string values. */
    static String optionalString(ObjectNode input, String field) throws ActionException {
        JsonNode node = input.get(field);
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isTextual()) {
            throw invalidInput("Field '" + field + "' must be a string");
        }
        return node.asText();
    }

    static ObjectNode requireObject(ObjectNode input, String field) throws ActionException {
        JsonNode node = input.get(field);
        if (node == null || node.isNull()) {
            throw invalidInput("Missing required object field '" + field + "'");
        }
        if (!node.isObject()) {
            throw invalidInput("Field '" + field + "' must be a JSON object");
        }
        return (ObjectNode) node;
    }

    /** Returns {@code null} when absent; rejects present non-object values. */
    static ObjectNode optionalObject(ObjectNode input, String field) throws ActionException {
        JsonNode node = input.get(field);
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isObject()) {
            throw invalidInput("Field '" + field + "' must be a JSON object");
        }
        return (ObjectNode) node;
    }

    /** Parses {@code field} as an int in [min, max]; absent → {@code fallback}. */
    static int optionalInt(ObjectNode input, String field, int fallback, int min, int max)
            throws ActionException {
        JsonNode node = input.get(field);
        if (node == null || node.isNull()) {
            return fallback;
        }
        if (!node.canConvertToInt()) {
            throw invalidInput("Field '" + field + "' must be an integer");
        }
        int value = node.asInt();
        if (value < min) {
            throw invalidInput("Field '" + field + "' must be >= " + min);
        }
        return Math.min(value, max);
    }

    /** Parses {@code field} as a non-negative long; absent → 0. */
    static long optionalOffset(ObjectNode input, String field) throws ActionException {
        JsonNode node = input.get(field);
        if (node == null || node.isNull()) {
            return 0;
        }
        if (!node.canConvertToLong() || node.asLong() < 0) {
            throw invalidInput("Field '" + field + "' must be a non-negative integer");
        }
        return node.asLong();
    }

    /**
     * The row as the get-job JSON document: camelCase, nulls omitted,
     * timestamps ISO-8601, the JSONB columns ({@code input},
     * {@code checkpoints}, {@code result}) re-parsed into real JSON.
     *
     * @param job the row
     * @param full true for get-job (input/checkpoints/result included),
     *        false for the list-jobs summary
     * @return the JSON document
     */
    /**
     * Writes one run into {@code run}, the contract's own shape for it.
     *
     * @param full true for get-job (input, checkpoints and result included), false for the
     *        list-jobs summary
     */
    static void writeJob(Reply run, WorkflowRunRecord job, boolean full, ActionContext context) {
        run.set("jobId", job.jobId.toString())
                .set("workflowName", job.workflowName)
                .set("status", job.status)
                .set("attempt", job.attempt)
                .set("outstandingStep", text(job.outstandingStep));
        if (full) {
            RunDocuments documents = RunDocuments.of(job);
            run.set("input", documents.input());
            boolean pipeline = PipelineJobCoordinator.isPipelineJob(job);
            CompiledWorkflow workflow = pipeline ? null : workflow(job, context);
            for (JsonNode entry : documents.checkpoints()) {
                var checkpoint = run.append("checkpoints")
                        .set("name", entry.path("name").asText())
                        .set("skipped", entry.path("skipped").asBoolean());
                if (pipeline) {
                    JsonNode response = entry.get("response");
                    if (response != null && !response.isNull()) {
                        checkpoint.set("response", response);
                    }
                } else {
                    JsonNode rendered = workflowResponse(entry, workflow, context);
                    if (rendered != null) {
                        checkpoint.set("response", rendered);
                    }
                }
                checkpoint.build();
            }
            if (documents.result() != null) {
                run.set("result", documents.result());
            }
        }
        run.set("verdict", text(job.verdict))
                .set("error", text(job.error))
                .set("createdAt", text(iso(job.createdAt)))
                .set("updatedAt", text(iso(job.updatedAt)))
                .set("completedAt", text(iso(job.completedAt)))
                .build();
    }

    /**
     * The job id a request names.
     *
     * <p>The message declares it as a uuid, so a malformed one is refused before dispatch;
     * this parses what the rule already accepted.
     */
    static UUID jobId(String text) throws ActionException {
        try {
            return UUID.fromString(text.trim());
        } catch (IllegalArgumentException e) {
            throw invalidInput("'jobId' must be a uuid; got '" + text + "'");
        }
    }

    /** The stored workflow definition, resolved so a checkpoint can be rendered for display. */
    private static CompiledWorkflow workflow(WorkflowRunRecord job, ActionContext context) {
        if (context == null) {
            throw new IllegalStateException("workflow checkpoint display requires an action context");
        }
        try {
            JsonNode tree = context.objectMapper().readTree(
                    job.workflowDefinition == null ? "{}" : job.workflowDefinition);
            if (!(tree instanceof ObjectNode object)) {
                throw new IllegalStateException("stored workflow definition is not an object");
            }
            return WorkflowJson.parse(object, context);
        } catch (WorkflowJson.WorkflowParseException | java.io.IOException e) {
            throw new IllegalStateException(
                    "stored workflow definition is not readable: " + e.getMessage(), e);
        }
    }

    /**
     * The step output as proto3 JSON for the get-job reply. The stored
     * {@code responseBase64} wire bytes stay the checkpoint.
     */
    private static JsonNode workflowResponse(
            JsonNode entry, CompiledWorkflow workflow, ActionContext context) {
        JsonNode wire = entry.get("responseBase64");
        if (wire == null || !wire.isTextual()) {
            return null;
        }
        String name = entry.path("name").asText();
        Descriptor output = null;
        for (CompiledWorkflow.Step step : workflow.steps()) {
            if (step.name().equals(name)) {
                output = step.method().getOutputType();
                break;
            }
        }
        if (output == null) {
            throw new IllegalStateException(
                    "checkpoint '" + name + "' does not name a step in the stored workflow");
        }
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(wire.asText());
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(
                    "checkpoint '" + name + "' responseBase64 is not valid base64", e);
        }
        DynamicMessage message;
        try {
            message = DynamicMessage.parseFrom(output, bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException(
                    "checkpoint '" + name + "' responseBase64 is not valid protobuf wire for "
                            + output.getFullName(), e);
        }
        try {
            return context.objectMapper().readTree(context.transcoder().toJson(message));
        } catch (ProtobufJsonException | java.io.IOException e) {
            throw new IllegalStateException(
                    "checkpoint '" + name + "' did not render as proto3 JSON: " + e.getMessage(), e);
        }
    }

    /** An absent value as the empty string the field already means it by. */
    private static String text(String value) {
        return value == null ? "" : value;
    }

    static ObjectNode jobJson(WorkflowRunRecord job, boolean full) {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("jobId", job.jobId.toString());
        node.put("workflowName", job.workflowName);
        node.put("status", job.status);
        node.put("attempt", job.attempt);
        putText(node, "outstandingStep", job.outstandingStep);
        if (full) {
            RunDocuments documents = RunDocuments.of(job);
            node.set("input", documents.input());
            node.set("checkpoints", documents.checkpoints());
            if (documents.result() != null) {
                node.set("result", documents.result());
            }
        }
        putText(node, "verdict", job.verdict);
        putText(node, "error", job.error);
        putText(node, "createdAt", iso(job.createdAt));
        putText(node, "updatedAt", iso(job.updatedAt));
        putText(node, "completedAt", iso(job.completedAt));
        return node;
    }

    /**
     * A run's input, checkpoints and result as JSON for a reply. A workflow run stores them
     * as JSON; a pipeline run stores protobuf, rendered here for display only.
     */
    private record RunDocuments(JsonNode input, JsonNode checkpoints, JsonNode result) {
        static RunDocuments of(WorkflowRunRecord job) {
            if (PipelineJobCoordinator.isPipelineJob(job)) {
                PipelineJobCoordinator.RunView view = PipelineJobCoordinator.view(job);
                return new RunDocuments(view.input(), view.checkpoints(), view.result());
            }
            return new RunDocuments(
                    parse(job.input),
                    parse(job.checkpoints == null ? "[]" : job.checkpoints),
                    job.result == null ? null : parse(job.result));
        }
    }

    private static JsonNode parse(String json) {
        try {
            return JSON.readTree(json);
        } catch (Exception e) {
            throw new IllegalStateException("stored JSONB is not readable: " + e.getMessage(), e);
        }
    }

    private static void putText(ObjectNode node, String field, String value) {
        if (value != null) {
            node.put(field, value);
        }
    }

    private static String iso(Instant instant) {
        return instant == null ? null : instant.toString();
    }
}
