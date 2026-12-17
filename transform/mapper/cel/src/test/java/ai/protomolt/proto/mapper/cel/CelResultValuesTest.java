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

/**
 * Selectors that return CEL bytes, timestamps and durations. CEL-Java evaluates these to
 * {@code CelByteString}, {@link java.time.Instant} and {@link java.time.Duration}, which a
 * protobuf field does not take as they are.
 */
class CelResultValuesTest {

    private static final Timestamp WHEN = Timestamp.newBuilder().setSeconds(1_767_323_045L)
            .setNanos(500_000_000).build();
    private static final Duration WAIT = Duration.newBuilder().setSeconds(90).setNanos(250_000_000).build();
    private static final ByteString ABC = ByteString.copyFromUtf8("abc");
    private static final Descriptor RECORD = record();

    @Test
    void aBytesLiteralSetsABytesField() throws Exception {
        assertEquals(ABC, mapOne("b'abc'", "body"));
    }

    @Test
    void anInputBytesFieldCopiesIntoABytesField() throws Exception {
        assertEquals(ABC, mapOne("input.source_body", "body"));
    }

    @Test
    void aStringConvertedToBytesSetsABytesField() throws Exception {
        assertEquals(ABC, mapOne("bytes('abc')", "body"));
    }

    @Test
    void nonUtf8BytesKeepEveryByte() throws Exception {
        assertEquals(ByteString.copyFrom(new byte[] {0, (byte) 0xff, (byte) 0x80}), mapOne("b'\\x00\\xff\\x80'", "body"));
    }

    @Test
    void emptyBytesSetAnEmptyBytesField() throws Exception {
        assertEquals(ByteString.EMPTY, mapOne("b''", "body"));
    }

    @Test
    void aListOfBytesSetsARepeatedBytesField() throws Exception {
        assertEquals(List.of(ByteString.copyFromUtf8("a"), ABC), mapOne("[b'a', input.source_body]", "parts"));
    }

    @Test
    void aTimestampLiteralSetsATimestampField() throws Exception {
        assertEquals(WHEN, mapOne("timestamp('2026-01-02T03:04:05.5Z')", "when"));
    }

    @Test
    void anInputTimestampCopiesIntoATimestampField() throws Exception {
        assertEquals(WHEN, mapOne("input.source_when", "when"));
    }

    @Test
    void timestampArithmeticSetsATimestampField() throws Exception {
        assertEquals(WHEN.toBuilder().setSeconds(WHEN.getSeconds() + 1).build(),
                mapOne("input.source_when + duration('1s')", "when"));
    }

    @Test
    void aTimestampBeforeTheEpochKeepsItsNanosPositive() throws Exception {
        assertEquals(Timestamp.newBuilder().setSeconds(-1).setNanos(500_000_000).build(),
                mapOne("timestamp('1969-12-31T23:59:59.5Z')", "when"));
    }

    @Test
    void aListOfTimestampsSetsARepeatedTimestampField() throws Exception {
        assertEquals(List.of(WHEN, WHEN), mapOne("[timestamp('2026-01-02T03:04:05.5Z'), input.source_when]",
                "history"));
    }

    @Test
    void aDurationLiteralSetsADurationField() throws Exception {
        assertEquals(WAIT, mapOne("duration('90.25s')", "wait"));
    }

    @Test
    void anInputDurationCopiesIntoADurationField() throws Exception {
        assertEquals(WAIT, mapOne("input.source_wait", "wait"));
    }

    @Test
    void theDifferenceOfTwoTimestampsSetsADurationField() throws Exception {
        assertEquals(Duration.newBuilder().setSeconds(1).build(),
                mapOne("(input.source_when + duration('1s')) - input.source_when", "wait"));
    }

    @Test
    void aNegativeDurationGivesSecondsAndNanosOneSign() throws Exception {
        assertEquals(Duration.newBuilder().setSeconds(-90).setNanos(-250_000_000).build(),
                mapOne("duration('-90.25s')", "wait"));
        assertEquals(Duration.newBuilder().setNanos(-500_000_000).build(), mapOne("duration('-0.5s')", "wait"));
    }

    @Test
    void aListOfDurationsSetsARepeatedDurationField() throws Exception {
        assertEquals(List.of(WAIT, Duration.newBuilder().setSeconds(1).build()),
                mapOne("[input.source_wait, duration('1s')]", "waits"));
    }

    @Test
    void bytesAndTimestampsSetFieldsOfANestedMessage() throws Exception {
        Message.Builder target = input();
        mapper().map(target, List.of(
                new CelMappingRule(null, "b'abc'", "child.body"),
                new CelMappingRule(null, "input.source_when", "child.when")));

        Message child = (Message) target.build().getField(RECORD.findFieldByName("child"));
        assertEquals(ABC, child.getField(RECORD.findFieldByName("body")));
        assertEquals(WHEN, child.getField(RECORD.findFieldByName("when")));
    }

    @Test
    void aCelBuiltMessageWithBytesAndATimestampSetsAMessageField() throws Exception {
        Message child = (Message) mapOne(
                "ai.protomolt.test.results.Record{body: b'abc', when: timestamp('2026-01-02T03:04:05.5Z')}", "child");
        assertEquals(ABC, child.getField(RECORD.findFieldByName("body")));
        assertEquals(WHEN, child.getField(RECORD.findFieldByName("when")));
    }

    @Test
    void otherValuesPassThroughUnchanged() {
        assertEquals("abc", CelResultValues.toProtobuf("abc"));
        assertEquals(7L, CelResultValues.toProtobuf(7L));
        assertEquals(List.of("a", 1L), CelResultValues.toProtobuf(List.of("a", 1L)));
    }

    private static Object mapOne(String selector, String target) throws Exception {
        Message.Builder builder = input();
        mapper().map(builder, List.of(new CelMappingRule(null, selector, target)));
        return builder.build().getField(RECORD.findFieldByName(target));
    }

    private static Message.Builder input() {
        return DynamicMessage.newBuilder(RECORD)
                .setField(RECORD.findFieldByName("source_body"), ABC)
                .setField(RECORD.findFieldByName("source_when"), WHEN)
                .setField(RECORD.findFieldByName("source_wait"), WAIT);
    }

    private static CelProtoMapper mapper() {
        CelEvaluator evaluator = new CelEvaluator(CelEnvironmentFactory.builder()
                .addMessageType(RECORD).addMessageVar("input", RECORD).build());
        return new CelProtoMapper(new ProtoFieldMapperImpl(new DescriptorRegistry()), evaluator);
    }

    private static Descriptor record() {
        DescriptorProto record = DescriptorProto.newBuilder().setName("Record")
                .addField(field("body", 1, FieldDescriptorProto.Type.TYPE_BYTES, null, false))
                .addField(field("parts", 2, FieldDescriptorProto.Type.TYPE_BYTES, null, true))
                .addField(field("when", 3, FieldDescriptorProto.Type.TYPE_MESSAGE, ".google.protobuf.Timestamp", false))
                .addField(field("history", 4, FieldDescriptorProto.Type.TYPE_MESSAGE, ".google.protobuf.Timestamp", true))
                .addField(field("wait", 5, FieldDescriptorProto.Type.TYPE_MESSAGE, ".google.protobuf.Duration", false))
                .addField(field("waits", 6, FieldDescriptorProto.Type.TYPE_MESSAGE, ".google.protobuf.Duration", true))
                .addField(field("source_body", 7, FieldDescriptorProto.Type.TYPE_BYTES, null, false))
                .addField(field("source_when", 8, FieldDescriptorProto.Type.TYPE_MESSAGE,
                        ".google.protobuf.Timestamp", false))
                .addField(field("source_wait", 9, FieldDescriptorProto.Type.TYPE_MESSAGE,
                        ".google.protobuf.Duration", false))
                .addField(field("child", 10, FieldDescriptorProto.Type.TYPE_MESSAGE,
                        ".ai.protomolt.test.results.Record", false))
                .build();
        try {
            return FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
                            .setName("cel_results.proto").setPackage("ai.protomolt.test.results").setSyntax("proto3")
                            .addDependency(Timestamp.getDescriptor().getFile().getName())
                            .addDependency(Duration.getDescriptor().getFile().getName())
                            .addMessageType(record).build(),
                    new FileDescriptor[]{Timestamp.getDescriptor().getFile(), Duration.getDescriptor().getFile()})
                    .findMessageTypeByName("Record");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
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
