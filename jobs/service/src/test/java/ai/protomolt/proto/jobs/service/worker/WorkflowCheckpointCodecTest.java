package ai.protomolt.proto.jobs.service.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.workflow.WorkflowRunner;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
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
 * raw bytes, unsigned 64-bit values, and unregistered {@code google.protobuf.Any} payloads,
 * upgrade-transition proto3 JSON fallback when {@code responseBase64} is absent, and fail-closed
 * rejection whenever {@code responseBase64} is present and malformed or null.
 */
class WorkflowCheckpointCodecTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final ActionContext CONTEXT = ActionContext.create();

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
                entry, new WorkflowRunner.Checkpoint("enrich", false, original), CONTEXT);

        assertThat(entry.has(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD)).isTrue();
        // Unregistered Any cannot be rendered by proto3 JSON, so response preview falls back to null
        // without failing the checkpoint write, while responseBase64 retains exact wire bytes.
        assertThat(entry.get(WorkflowCheckpointCodec.RESPONSE_FIELD).isNull()).isTrue();

        WorkflowRunner.Checkpoint restored = WorkflowCheckpointCodec.readCheckpoint(
                "enrich", false, entry, stepOutput, CONTEXT);
        assertThat(restored.skipped()).isFalse();
        assertThat(restored.response()).isNotNull();
        assertThat(restored.response().toByteArray()).isEqualTo(original.toByteArray());
        assertThat(restored.response().getUnknownFields()).isEqualTo(unknownFields);
        assertThat(restored.response().getField(stepOutput.findFieldByName("unsigned_seq")))
                .isEqualTo(maxUnsigned);
        assertThat(restored.response().getField(stepOutput.findFieldByName("raw_bytes")))
                .isEqualTo(ByteString.copyFrom(rawBinary));
    }

    @Test void roundTripsEmptyDefaultProtobufResponseAndSkippedSteps() throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();
        DynamicMessage defaultInstance = DynamicMessage.getDefaultInstance(stepOutput);

        ObjectNode emptyResponseEntry = MAPPER.createObjectNode();
        emptyResponseEntry.put("name", "empty-step");
        emptyResponseEntry.put("skipped", false);
        WorkflowCheckpointCodec.writeResponse(
                emptyResponseEntry,
                new WorkflowRunner.Checkpoint("empty-step", false, defaultInstance),
                CONTEXT);
        assertThat(emptyResponseEntry.get(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD).asText())
                .isEmpty();

        WorkflowRunner.Checkpoint restoredDefault = WorkflowCheckpointCodec.readCheckpoint(
                "empty-step", false, emptyResponseEntry, stepOutput, CONTEXT);
        assertThat(restoredDefault.skipped()).isFalse();
        assertThat(restoredDefault.response()).isEqualTo(defaultInstance);

        ObjectNode skippedEntry = MAPPER.createObjectNode();
        skippedEntry.put("name", "skipped-step");
        skippedEntry.put("skipped", true);
        WorkflowCheckpointCodec.writeResponse(
                skippedEntry,
                new WorkflowRunner.Checkpoint("skipped-step", true, null),
                CONTEXT);
        assertThat(skippedEntry.has(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD)).isFalse();

        WorkflowRunner.Checkpoint skipped = WorkflowCheckpointCodec.readCheckpoint(
                "skipped-step", true, skippedEntry, stepOutput, CONTEXT);
        assertThat(skipped.skipped()).isTrue();
        assertThat(skipped.response()).isNull();
    }

    @Test void previewFailureOtherThanUnrenderableProtobufStopsTheCheckpointWrite() throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();
        DynamicMessage renderable = DynamicMessage.newBuilder(stepOutput)
                .setField(stepOutput.findFieldByName("unsigned_seq"), 7L)
                .build();
        ObjectMapper brokenMapper = new ObjectMapper() {
            @Override
            public JsonNode readTree(String content) {
                throw new IllegalStateException("mapper fault");
            }
        };
        ActionContext brokenContext = ActionContext.builder().objectMapper(brokenMapper).build();

        ObjectNode entry = MAPPER.createObjectNode();
        assertThatThrownBy(() -> WorkflowCheckpointCodec.writeResponse(
                        entry, new WorkflowRunner.Checkpoint("enrich", false, renderable),
                        brokenContext))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("mapper fault");

        assertThatThrownBy(() -> WorkflowCheckpointCodec.writeResponse(
                        MAPPER.createObjectNode(),
                        new WorkflowRunner.Checkpoint("enrich", false, null),
                        CONTEXT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires a response");
    }

    @Test void loadsLegacyJsonOnlyCheckpointWhenResponseBase64IsAbsent() throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();
        ObjectNode legacyEntry = MAPPER.createObjectNode();
        legacyEntry.put("name", "legacy-step");
        legacyEntry.put("skipped", false);
        ObjectNode jsonPayload = legacyEntry.putObject(WorkflowCheckpointCodec.RESPONSE_FIELD);
        jsonPayload.put("rawBytes", Base64.getEncoder().encodeToString(new byte[] {1, 2, 3}));
        jsonPayload.put("unsignedSeq", "42");

        WorkflowRunner.Checkpoint restored = WorkflowCheckpointCodec.readCheckpoint(
                "legacy-step", false, legacyEntry, stepOutput, CONTEXT);
        assertThat(restored.skipped()).isFalse();
        assertThat(restored.response()).isNotNull();
        assertThat(restored.response().getField(stepOutput.findFieldByName("unsigned_seq")))
                .isEqualTo(42L);
        assertThat(restored.response().getField(stepOutput.findFieldByName("raw_bytes")))
                .isEqualTo(ByteString.copyFrom(new byte[] {1, 2, 3}));

        ObjectNode missingBoth = MAPPER.createObjectNode();
        missingBoth.put("name", "missing-step");
        missingBoth.put("skipped", false);
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "missing-step", false, missingBoth, stepOutput, CONTEXT))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("missing response payload");
    }

    @Test void rejectsNullOrCorruptResponseBase64EvenWhenJsonPreviewIsPresent() throws Exception {
        Descriptor stepOutput = buildStepOutputDescriptor();

        ObjectNode nullBase64WithValidJson = MAPPER.createObjectNode();
        nullBase64WithValidJson.put("name", "step-1");
        nullBase64WithValidJson.put("skipped", false);
        nullBase64WithValidJson.putNull(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD);
        nullBase64WithValidJson.putObject(WorkflowCheckpointCodec.RESPONSE_FIELD)
                .put("unsignedSeq", "42");
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "step-1", false, nullBase64WithValidJson, stepOutput, CONTEXT))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("responseBase64 is null");

        ObjectNode badBase64 = MAPPER.createObjectNode();
        badBase64.put(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD, "not-valid-base64!!!");
        badBase64.putObject(WorkflowCheckpointCodec.RESPONSE_FIELD).put("unsignedSeq", "42");
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "step-1", false, badBase64, stepOutput, CONTEXT))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("not valid base64");

        ObjectNode nonStringBase64 = MAPPER.createObjectNode();
        nonStringBase64.put(WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD, 123);
        nonStringBase64.putObject(WorkflowCheckpointCodec.RESPONSE_FIELD).put("unsignedSeq", "42");
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "step-1", false, nonStringBase64, stepOutput, CONTEXT))
                .isInstanceOf(WorkflowCheckpointCodec.CorruptCheckpointException.class)
                .hasMessageContaining("not a base64 string");

        // Tag 1 length-delimited claiming 50 bytes with 0 bytes remaining -> truncated wire
        ObjectNode truncatedWire = MAPPER.createObjectNode();
        truncatedWire.put(
                WorkflowCheckpointCodec.RESPONSE_BASE64_FIELD,
                Base64.getEncoder().encodeToString(new byte[] {0x0A, 0x32}));
        truncatedWire.putObject(WorkflowCheckpointCodec.RESPONSE_FIELD).put("unsignedSeq", "42");
        assertThatThrownBy(() -> WorkflowCheckpointCodec.readCheckpoint(
                        "step-1", false, truncatedWire, stepOutput, CONTEXT))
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
