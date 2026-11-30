package ai.protomolt.proto.mapper;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Unsigned values whose top bit is set: protobuf-java stores uint32 3,000,000,000 as
 * {@code Integer} -1294967296 and uint64 2^64-1 as {@code Long} -1. Rules copy them exactly,
 * and refuse them for a signed target they do not fit.
 */
class UnsignedValueCopyTest {

    private static final long UINT32_HIGH = 3_000_000_000L;
    private static final BigInteger UINT64_MAX = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

    private static Descriptor doc;

    private final ProtoFieldMapperImpl mapper = new ProtoFieldMapperImpl(new DescriptorRegistry());

    @BeforeAll
    static void compile() throws Exception {
        var compiled = new ProtoSourceCompiler().compile(ProtoSourceSet.builder()
                .add("unsigned/doc.proto", """
                        syntax = "proto3";
                        package unsigned;
                        message Doc {
                          uint32 u32 = 1;
                          uint64 u64 = 2;
                          fixed32 f32 = 3;
                          fixed64 f64 = 4;
                          uint32 u32_copy = 5;
                          uint64 u64_copy = 6;
                          fixed32 f32_copy = 7;
                          fixed64 f64_copy = 8;
                          int32 i32 = 9;
                          int64 i64 = 10;
                          string text = 11;
                          repeated uint64 u64s = 12;
                          repeated uint64 u64s_copy = 13;
                        }
                        """, "unsigned").build());
        doc = compiled.descriptorFor("unsigned/doc.proto").orElseThrow().findMessageTypeByName("Doc");
    }

    private static FieldDescriptor field(String name) {
        return doc.findFieldByName(name);
    }

    private static DynamicMessage source() {
        return DynamicMessage.newBuilder(doc)
                .setField(field("u32"), (int) UINT32_HIGH)
                .setField(field("u64"), -1L)
                .setField(field("f32"), (int) UINT32_HIGH)
                .setField(field("f64"), -1L)
                .addRepeatedField(field("u64s"), -1L)
                .addRepeatedField(field("u64s"), 7L)
                .build();
    }

    @Test
    void highBitUnsignedValuesCopyUnchanged() throws Exception {
        DynamicMessage source = source();
        DynamicMessage.Builder target = DynamicMessage.newBuilder(doc);
        mapper.map(source, target, List.of(
                "u32_copy = u32", "u64_copy = u64", "f32_copy = f32", "f64_copy = f64",
                "u64s_copy = u64s"));
        DynamicMessage copied = target.build();
        assertEquals(source.getField(field("u32")), copied.getField(field("u32_copy")));
        assertEquals(source.getField(field("u64")), copied.getField(field("u64_copy")));
        assertEquals(source.getField(field("f32")), copied.getField(field("f32_copy")));
        assertEquals(source.getField(field("f64")), copied.getField(field("f64_copy")));
        assertEquals(source.getField(field("u64s")), copied.getField(field("u64s_copy")));
    }

    @Test
    void getValueReturnsTheExactUnsignedNumber() throws Exception {
        DynamicMessage source = source();
        assertEquals(UINT32_HIGH, mapper.getValue(source, "u32"));
        assertEquals(UINT64_MAX, mapper.getValue(source, "u64"));
        assertEquals(UINT32_HIGH, mapper.getValue(source, "f32"));
        assertEquals(UINT64_MAX, mapper.getValue(source, "f64"));
        assertEquals(List.of(UINT64_MAX, 7L), mapper.getValue(source, "u64s"));
    }

    @Test
    void aHighBitUnsignedValueIsRefusedForASignedTargetItDoesNotFit() {
        DynamicMessage source = source();
        assertThrows(MappingException.class, () -> mapper.map(
                source, DynamicMessage.newBuilder(doc), List.of("i32 = u32")));
        assertThrows(MappingException.class, () -> mapper.map(
                source, DynamicMessage.newBuilder(doc), List.of("i64 = u64")));
    }

    @Test
    void aHighBitUnsignedValueWidensIntoInt64AndRendersAsItsNumber() throws Exception {
        DynamicMessage.Builder target = DynamicMessage.newBuilder(doc);
        mapper.map(source(), target, List.of("i64 = u32", "text = u64"));
        assertEquals(UINT32_HIGH, target.getField(field("i64")));
        assertEquals(UINT64_MAX.toString(), target.getField(field("text")));
    }
}
