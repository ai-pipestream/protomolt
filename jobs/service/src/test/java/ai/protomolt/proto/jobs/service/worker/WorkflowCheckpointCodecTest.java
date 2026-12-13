package ai.protomolt.proto.jobs.service.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.workflow.WorkflowRunner;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.AnyProto;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.UnknownFieldSet;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.Test;

/**
 * Verifies binary-faithful checkpoint round-tripping for step responses carrying unknown fields,
 * raw bytes, unsigned 64-bit values, and unregistered {@code google.protobuf.Any} payloads, and
 * fail-closed rejection of a missing, null, non-textual, or undecodable {@code responseBase64}.
 */
class WorkflowCheckpointCodecTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test void roundTripsUnknownFieldsBytesUint64AndUnregisteredAnyWithoutLoss() throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();
        Descriptor anyDescriptor = AnyProto.getDescriptor().findMessageTypeByName("Any");

        DynamicMessage unregisteredAny = DynamicMessage.newBuilder(anyDescriptor)
                .setField(
                        anyDescriptor.findFieldByName("type_url"),
                        "type.googleapis.com/unregistered.vendor.ExtensionV9")
                .setField(
                        anyDescriptor.findFieldByName("value"),
                        ByteString.copyFrom(new byte[] {0x08, 0x2A, 0x12, 0x03, 0x61, 0x62, 0x63}))
                .build();

        UnknownFieldSet unknownFields = UnknownFieldSet.newBuilder()
                .addField(
                        77,
                        UnknownFieldSet.Field.newBuilder()
                                .addLengthDelimited(
                                        ByteString.copyFrom("preserved-extension", StandardCharsets.UTF_8))
                                .addVarint(999_999L)
                                .build())
                .build();

        byte[] rawBinary = new byte[] {0x00, (byte) 0xFF, 0x7F, (byte) 0x80, 0x13, 0x37};
        long maxUnsigned = -1L; // 0xFFFFFFFFFFFFFFFF unsigned uint64

        DynamicMessage original = DynamicMessage.newBuilder(stepOutput)
                .setField(stepOutput.findFieldByName("raw_bytes"), ByteString.copyFrom(rawBinary))
                .setField(stepOutput.findFieldByName("unsigned_seq"), maxUnsigned)
                .setField(stepOutput.findFieldByName("detail"), unregisteredAny)
                .setUnknownFields(unknownFields)
                .build();

        ObjectNode entry = MAPPER.createObjectNode();
        entry.put("name", "enrich");
        entry.put("skipped", false);
        WorkflowCheckpointCodec.writeResponse(
                entry, new WorkflowRunner.Checkpoint("enrich", false, original));

        assertThat(entry.has(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD)).isTrue();
        assertThat(entry.has("response")).isFalse();
        assertThat(Base64.getDecoder().decode(
                        entry.get(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD).asText()))
                .isEqualTo(original.toByteArray());

        WorkflowRunner.Checkpoint restored = WorkflowCheckpointCodec.readCheckpoint(
                "enrich", false, entry, stepOutput);
        assertThat(restored.skipped()).isFalse();
        assertThat(restored.response()).isNotNull();
        assertThat(restored.response().toByteArray()).isEqualTo(original.toByteArray());
        assertThat(restored.response().getUnknownFields()).isEqualTo(unknownFields);
        assertThat(restored.response().getField(stepOutput.findFieldByName("unsigned_seq")))
                .isEqualTo(maxUnsigned);
        assertThat(restored.response().getField(stepOutput.findFieldByName("raw_bytes")))
                .isEqualTo(ByteString.copyFrom(rawBinary));
        assertThat(restored.response().getField(stepOutput.findFieldByName("detail")).toString())
                .isEqualTo(unregisteredAny.toString());
    }

    @Test void roundTripsEmptyDefaultProtobufResponseAndSkippedSteps() throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();
        DynamicMessage defaultInstance = DynamicMessage.getDefaultInstance(stepOutput);

        ObjectNode emptyResponseEntry = MAPPER.createObjectNode();
        emptyResponseEntry.put("name", "empty-step");
        emptyResponseEntry.put("skipped", false);
        WorkflowCheckpointCodec.writeResponse(
                emptyResponseEntry,
                new WorkflowRunner.Checkpoint("empty-step", false, defaultInstance));
        assertThat(emptyResponseEntry.get(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD).asText())
                .isEmpty();
        assertThat(emptyResponseEntry.has("response")).isFalse();

        WorkflowRunner.Checkpoint restoredDefault = WorkflowCheckpointCodec.readCheckpoint(
                "empty-step", false, emptyResponseEntry, stepOutput);
        assertThat(restoredDefault.skipped()).isFalse();
        assertThat(restoredDefault.response()).isEqualTo(defaultInstance);
    }

    @Test void refusesACheckpointThatHasOnlyAJsonResponse() throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();
        ObjectNode jsonOnly = MAPPER.createObjectNode();
        jsonOnly.put("name", "enrich");
        jsonOnly.put("skipped", false);
        jsonOnly.putObject("response").put("unsignedSeq", "42");

        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "enrich", false, jsonOnly, stepOutput))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("missing responseBase64");

        ObjectNode nullWire = MAPPER.createObjectNode();
        nullWire.put("name", "enrich");
        nullWire.put("skipped", false);
        nullWire.putNull(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD);
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "enrich", false, nullWire, stepOutput))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("responseBase64 is null");
    }

    @Test void skippedCheckpointsDoNotRequireResponseBytes() throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();
        ObjectNode skippedEntry = MAPPER.createObjectNode();
        skippedEntry.put("name", "skipped-step");
        skippedEntry.put("skipped", true);
        skippedEntry.putObject("response").put("unsignedSeq", "42");
        WorkflowCheckpointCodec.writeResponse(
                skippedEntry,
                new WorkflowRunner.Checkpoint("skipped-step", true, null));
        assertThat(skippedEntry.has(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD)).isFalse();
        assertThat(skippedEntry.has("response")).isTrue();

        WorkflowRunner.Checkpoint skipped = WorkflowCheckpointCodec.readCheckpoint(
                "skipped-step", true, skippedEntry, stepOutput);
        assertThat(skipped.skipped()).isTrue();
        assertThat(skipped.response()).isNull();
    }

    @Test void writeResponseRejectsANonSkippedCheckpointWithoutAResponse() {
        assertThatThrownBy(() -> WorkflowCheckpointCodec.writeResponse(
                        MAPPER.createObjectNode(),
                        new WorkflowRunner.Checkpoint("enrich", false, null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires a response");
    }

    @Test void aJsonOnlyCheckpointFailsWithMissingResponseBase64() throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();
        ObjectNode jsonOnlyEntry = MAPPER.createObjectNode();
        jsonOnlyEntry.put("name", "json-only-step");
        jsonOnlyEntry.put("skipped", false);
        ObjectNode jsonPayload = jsonOnlyEntry.putObject("response");
        jsonPayload.put("rawBytes", Base64.getEncoder().encodeToString(new byte[] {1, 2, 3}));
        jsonPayload.put("unsignedSeq", "42");

        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "json-only-step", false, jsonOnlyEntry, stepOutput))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("missing responseBase64");

        ObjectNode missingBoth = MAPPER.createObjectNode();
        missingBoth.put("name", "missing-step");
        missingBoth.put("skipped", false);
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "missing-step", false, missingBoth, stepOutput))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("missing responseBase64");
    }

    @Test void loadsResponseBase64AndIgnoresAJsonResponseObject() throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();
        DynamicMessage original = DynamicMessage.newBuilder(stepOutput)
                .setField(stepOutput.findFieldByName("unsigned_seq"), 99L)
                .setField(stepOutput.findFieldByName("raw_bytes"),
                        ByteString.copyFrom(new byte[] {9, 8, 7}))
                .build();
        ObjectNode entry = MAPPER.createObjectNode();
        WorkflowCheckpointCodec.writeResponse(
                entry, new WorkflowRunner.Checkpoint("enrich", false, original));
        entry.putObject("response").put("unsignedSeq", "1");

        WorkflowRunner.Checkpoint restored = WorkflowCheckpointCodec.readCheckpoint(
                "enrich", false, entry, stepOutput);
        assertThat(restored.response().toByteArray()).isEqualTo(original.toByteArray());
        assertThat(restored.response().getField(stepOutput.findFieldByName("unsigned_seq")))
                .isEqualTo(99L);
        assertThat(restored.response().getField(stepOutput.findFieldByName("raw_bytes")))
                .isEqualTo(ByteString.copyFrom(new byte[] {9, 8, 7}));
    }

    @Test void rejectsNullOrCorruptResponseBase64EvenWhenAJsonResponseObjectIsPresent()
            throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();

        ObjectNode nullBase64WithValidJson = MAPPER.createObjectNode();
        nullBase64WithValidJson.put("name", "step-1");
        nullBase64WithValidJson.put("skipped", false);
        nullBase64WithValidJson.putNull(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD);
        nullBase64WithValidJson.putObject("response").put("unsignedSeq", "42");
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "step-1", false, nullBase64WithValidJson, stepOutput))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("responseBase64 is null");

        ObjectNode badBase64 = MAPPER.createObjectNode();
        badBase64.put(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD, "not-valid-base64!!!");
        badBase64.putObject("response").put("unsignedSeq", "42");
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "step-1", false, badBase64, stepOutput))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("not valid base64");

        ObjectNode nonStringBase64 = MAPPER.createObjectNode();
        nonStringBase64.put(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD, 123);
        nonStringBase64.putObject("response").put("unsignedSeq", "42");
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "step-1", false, nonStringBase64, stepOutput))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("not a base64 string");

        // Tag 1 length-delimited claiming 50 bytes with 0 bytes remaining -> truncated wire
        ObjectNode truncatedWire = MAPPER.createObjectNode();
        truncatedWire.put(
                WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD,
                Base64.getEncoder().encodeToString(new byte[] {0x0A, 0x32}));
        truncatedWire.putObject("response").put("unsignedSeq", "42");
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "step-1", false, truncatedWire, stepOutput))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("not valid protobuf wire");
    }

    private static Descriptor buildStepOutputDescriptor() throws Exception {
        FileDescriptorProto fileProto = FileDescriptorProto.newBuilder()
                .setName("test/checkpoint_fidelity.proto")
                .setPackage("test.checkpoint")
                .setSyntax("proto3")
                .addDependency(AnyProto.getDescriptor().getName())
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("StepOutput")
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("raw_bytes")
                                .setNumber(1)
                                .setLabel(Label.LABEL_OPTIONAL)
                                .setType(Type.TYPE_BYTES))
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("unsigned_seq")
                                .setNumber(2)
                                .setLabel(Label.LABEL_OPTIONAL)
                                .setType(Type.TYPE_UINT64))
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("detail")
                                .setNumber(3)
                                .setLabel(Label.LABEL_OPTIONAL)
                                .setType(Type.TYPE_MESSAGE)
                                .setTypeName(".google.protobuf.Any")))
                .build();
        FileDescriptor fd = FileDescriptor.buildFrom(
                fileProto, new FileDescriptor[] {AnyProto.getDescriptor()});
        return fd.findMessageTypeByName("StepOutput");
    }
}
