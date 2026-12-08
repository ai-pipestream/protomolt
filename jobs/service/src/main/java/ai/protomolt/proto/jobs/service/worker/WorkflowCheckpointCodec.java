package ai.protomolt.proto.jobs.service.worker;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.http.json.MalformedProtobufJsonException;
import ai.protomolt.proto.http.json.ProtobufJsonException;
import ai.protomolt.proto.workflow.WorkflowRunner;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.Base64;

/**
 * Binary-faithful encoding and decoding for persisted {@link WorkflowRunner.Checkpoint} entries.
 *
 * <p>Persists canonical protobuf wire bytes in {@code responseBase64} alongside a human-inspectable
 * proto3 JSON preview in {@code response}. Checkpoint reconstruction decodes authoritatively from
 * {@code responseBase64} whenever that field is present (failing closed if it is null, non-textual,
 * invalid Base64, or malformed protobuf wire) so step outputs retain unknown fields, raw
 * {@code bytes}, full-range {@code uint64}/{@code fixed64} values, and {@code google.protobuf.Any}
 * payloads without lossy JSON round-tripping. Stored entries where {@code responseBase64} is absent
 * fall back to read-only proto3 JSON decoding from {@code response} for rolling-upgrade
 * compatibility with in-flight runs.
 */
final class WorkflowCheckpointCodec {
    static final String RESPONSE_FIELD = "response";
    static final String RESPONSE_BASE64_FIELD = "responseBase64";

    private WorkflowCheckpointCodec() {}

    static void writeResponse(
            ObjectNode entry, WorkflowRunner.Checkpoint checkpoint, ActionContext context) {
        if (checkpoint.skipped()) {
            return;
        }
        if (checkpoint.response() == null) {
            throw new IllegalArgumentException(
                    "non-skipped checkpoint '" + checkpoint.name() + "' requires a response");
        }
        entry.put(
                RESPONSE_BASE64_FIELD,
                Base64.getEncoder().encodeToString(checkpoint.response().toByteArray()));
        String preview;
        try {
            preview = context.transcoder().toJson(checkpoint.response());
        } catch (ProtobufJsonException unrenderable) {
            // proto3 JSON cannot print an Any whose type is outside the registry. The preview is
            // then null; responseBase64 above is the authoritative payload read on replay.
            entry.putNull(RESPONSE_FIELD);
            return;
        }
        try {
            entry.set(RESPONSE_FIELD, context.objectMapper().readTree(preview));
        } catch (JsonProcessingException notJson) {
            throw new IllegalStateException(
                    "proto3 JSON printer produced text that is not JSON for checkpoint '"
                            + checkpoint.name() + "'", notJson);
        }
    }

    static WorkflowRunner.Checkpoint readCheckpoint(
            String name,
            boolean skipped,
            JsonNode entry,
            Descriptors.Descriptor outputType,
            ActionContext context)
            throws CorruptCheckpointException {
        if (skipped) {
            return new WorkflowRunner.Checkpoint(name, true, null);
        }
        if (entry.has(RESPONSE_BASE64_FIELD)) {
            return readBinaryCheckpoint(name, entry.get(RESPONSE_BASE64_FIELD), outputType);
        }
        JsonNode response = entry.get(RESPONSE_FIELD);
        if (response == null || response.isNull()) {
            throw new CorruptCheckpointException(
                    "checkpoint '" + name + "' is missing response payload");
        }
        try {
            return new WorkflowRunner.Checkpoint(
                    name,
                    false,
                    context.transcoder().fromJsonDynamic(response.toString(), outputType));
        } catch (MalformedProtobufJsonException e) {
            throw new CorruptCheckpointException(
                    "checkpoint '"
                            + name
                            + "' response is not valid proto3 JSON for "
                            + outputType.getFullName()
                            + ": "
                            + e.getMessage());
        }
    }

    private static WorkflowRunner.Checkpoint readBinaryCheckpoint(
            String name, JsonNode base64Node, Descriptors.Descriptor outputType)
            throws CorruptCheckpointException {
        if (base64Node == null || base64Node.isNull()) {
            throw new CorruptCheckpointException(
                    "checkpoint '" + name + "' responseBase64 is null");
        }
        if (!base64Node.isTextual()) {
            throw new CorruptCheckpointException(
                    "checkpoint '" + name + "' responseBase64 is not a base64 string");
        }
        byte[] wire;
        try {
            wire = Base64.getDecoder().decode(base64Node.asText());
        } catch (IllegalArgumentException e) {
            throw new CorruptCheckpointException(
                    "checkpoint '"
                            + name
                            + "' responseBase64 is not valid base64: "
                            + e.getMessage());
        }
        try {
            return new WorkflowRunner.Checkpoint(
                    name, false, DynamicMessage.parseFrom(outputType, wire));
        } catch (InvalidProtocolBufferException e) {
            throw new CorruptCheckpointException(
                    "checkpoint '"
                            + name
                            + "' responseBase64 is not valid protobuf wire for "
                            + outputType.getFullName()
                            + ": "
                            + e.getMessage());
        }
    }

    static final class CorruptCheckpointException extends Exception {
        CorruptCheckpointException(String message) {
            super(message);
        }
    }
}
