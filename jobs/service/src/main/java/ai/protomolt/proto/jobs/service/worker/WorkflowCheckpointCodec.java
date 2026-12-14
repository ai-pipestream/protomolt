package ai.protomolt.proto.jobs.service.worker;


import ai.protomolt.proto.workflow.WorkflowRunner;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.Base64;

/**
 * Encoding and decoding for persisted {@link WorkflowRunner.Checkpoint} entries.
 *
 * <p>A non-skipped checkpoint stores the step output as canonical protobuf wire
 * bytes in {@code responseBase64}. Reconstruction parses those bytes with the
 * step output descriptor. A missing, null, non-textual, or undecodable value is
 * a corrupt checkpoint.
 */
final class WorkflowCheckpointCodec {
    static final String RESPONSE_BASE64_FIELD = "responseBase64";

    private WorkflowCheckpointCodec() {}

    static void writeResponse(ObjectNode entry, WorkflowRunner.Checkpoint checkpoint) {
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
    }

    static WorkflowRunner.Checkpoint readCheckpoint(
            String name,
            boolean skipped,
            JsonNode entry,
            Descriptors.Descriptor outputType)
            throws CorruptCheckpointException {
        if (skipped) {
            return new WorkflowRunner.Checkpoint(name, true, null);
        }
        if (!entry.has(RESPONSE_BASE64_FIELD)) {
            throw new CorruptCheckpointException(
                    "checkpoint '" + name + "' is missing responseBase64");
        }
        return readBinaryCheckpoint(name, entry.get(RESPONSE_BASE64_FIELD), outputType);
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
