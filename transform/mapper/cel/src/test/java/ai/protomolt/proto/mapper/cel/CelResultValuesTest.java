package ai.protomolt.proto.mapper.cel;

import ai.protomolt.proto.cel.CelEnvironmentFactory;
import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.mapper.ProtoFieldMapperImpl;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Duration;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CelResultValuesTest {

    private static final Timestamp WHEN = Timestamp.newBuilder().setSeconds(1_767_323_045L)
            .setNanos(500_000_000).build();

    @Test
    void setsBytesTimestampsAndDurationsFromCelResults() throws Exception {
        Descriptor descriptor = record();
        Message.Builder target = DynamicMessage.newBuilder(descriptor)
                .setField(descriptor.findFieldByName("source_when"), WHEN);

        mapper(descriptor).map(target, List.of(
                new CelMappingRule(null, "b'abc'", "body"),
                new CelMappingRule(null, "[b'a', b'b']", "parts"),
                new CelMappingRule(null, "timestamp('2026-01-02T03:04:05.5Z')", "when"),
                new CelMappingRule(null, "input.source_when + duration('1s')", "copied_when"),
                new CelMappingRule(null, "duration('90.25s')", "wait"),
                new CelMappingRule(null, "[timestamp('2026-01-02T03:04:05.5Z')]", "history")));

        Message mapped = target.build();
        assertEquals(ByteString.copyFromUtf8("abc"), mapped.getField(descriptor.findFieldByName("body")));
        assertEquals(List.of(ByteString.copyFromUtf8("a"), ByteString.copyFromUtf8("b")),
                mapped.getField(descriptor.findFieldByName("parts")));
        assertEquals(WHEN, mapped.getField(descriptor.findFieldByName("when")));
        assertEquals(WHEN.toBuilder().setSeconds(WHEN.getSeconds() + 1).build(),
                mapped.getField(descriptor.findFieldByName("copied_when")));
        assertEquals(Duration.newBuilder().setSeconds(90).setNanos(250_000_000).build(),
                mapped.getField(descriptor.findFieldByName("wait")));
        assertEquals(List.of(WHEN), mapped.getField(descriptor.findFieldByName("history")));
    }

    private static CelProtoMapper mapper(Descriptor descriptor) {
        CelEvaluator evaluator = new CelEvaluator(CelEnvironmentFactory.builder()
                .addMessageType(descriptor).addMessageVar("input", descriptor).build());
        return new CelProtoMapper(new ProtoFieldMapperImpl(new DescriptorRegistry()), evaluator);
    }

    private static Descriptor record() throws Exception {
        DescriptorProto record = DescriptorProto.newBuilder().setName("Record")
                .addField(field("body", 1, FieldDescriptorProto.Type.TYPE_BYTES, null, false))
                .addField(field("parts", 2, FieldDescriptorProto.Type.TYPE_BYTES, null, true))
                .addField(field("when", 3, FieldDescriptorProto.Type.TYPE_MESSAGE,
                        ".google.protobuf.Timestamp", false))
                .addField(field("source_when", 4, FieldDescriptorProto.Type.TYPE_MESSAGE,
                        ".google.protobuf.Timestamp", false))
                .addField(field("copied_when", 5, FieldDescriptorProto.Type.TYPE_MESSAGE,
                        ".google.protobuf.Timestamp", false))
                .addField(field("wait", 6, FieldDescriptorProto.Type.TYPE_MESSAGE,
                        ".google.protobuf.Duration", false))
                .addField(field("history", 7, FieldDescriptorProto.Type.TYPE_MESSAGE,
                        ".google.protobuf.Timestamp", true))
                .build();
        return FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
                        .setName("cel_results.proto").setPackage("ai.protomolt.test.results").setSyntax("proto3")
                        .addDependency(Timestamp.getDescriptor().getFile().getName())
                        .addDependency(Duration.getDescriptor().getFile().getName())
                        .addMessageType(record).build(),
                new FileDescriptor[]{Timestamp.getDescriptor().getFile(), Duration.getDescriptor().getFile()})
                .findMessageTypeByName("Record");
    }

    private static FieldDescriptorProto field(String name, int number, FieldDescriptorProto.Type type,
            String typeName, boolean repeated) {
        FieldDescriptorProto.Builder field = FieldDescriptorProto.newBuilder().setName(name).setNumber(number)
                .setType(type).setLabel(repeated ? FieldDescriptorProto.Label.LABEL_REPEATED
                        : FieldDescriptorProto.Label.LABEL_OPTIONAL);
        if (typeName != null) {
            field.setTypeName(typeName);
        }
        return field.build();
    }
}
