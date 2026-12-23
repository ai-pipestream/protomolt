package ai.protomolt.proto.sources;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto.ReservedRange;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto.EnumReservedRange;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Declarations Wire's encoder leaves out and {@link ProtoSourceCompiler} writes back. The
 * expected ranges and names are those of protoc 37.1.
 */
class ProtoSourceCompilerReservedTest {

    @Test
    void aMessageKeepsItsReservedNumbersAndNames() throws Exception {
        FileDescriptorProto file = compile("""
                syntax = "proto2";
                package example;
                message Outer {
                  reserved 5, 7 to 9;
                  reserved "old", "größer";
                  reserved 1000 to max;
                  message Inner { reserved 2; }
                }
                """);

        DescriptorProto outer = file.getMessageType(0);
        assertThat(outer.getReservedRangeList())
                .containsExactly(range(5, 6), range(7, 10), range(1000, 536870912));
        assertThat(outer.getReservedNameList()).containsExactly("old", "größer");
        assertThat(outer.getNestedType(0).getReservedRangeList()).containsExactly(range(2, 3));
    }

    @Test
    void anEnumKeepsItsReservedNumbersAndNames() throws Exception {
        FileDescriptorProto file = compile("""
                syntax = "proto3";
                package example;
                enum Color { NONE = 0; reserved -9 to -3, 4, 50 to max; reserved "BLUE"; }
                message M { enum Shade { DARK = 0; reserved 2, 600000000 to 700000000; } }
                """);

        EnumDescriptorProto color = file.getEnumType(0);
        assertThat(color.getReservedRangeList()).containsExactly(
                enumRange(-9, -3), enumRange(4, 4), enumRange(50, Integer.MAX_VALUE));
        assertThat(color.getReservedNameList()).containsExactly("BLUE");
        assertThat(file.getMessageType(0).getEnumType(0).getReservedRangeList())
                .containsExactly(enumRange(2, 2), enumRange(600000000, 700000000));
    }

    @Test
    void theNumberWireReadsMaxAsIsNotTheLastNumberOfAnEnum() throws Exception {
        FileDescriptorProto file = compile("""
                syntax = "proto3";
                package example;
                enum E { A = 0; reserved 50 to 536870911; }
                /* größer */ enum F { B = 0; reserved -1, 50 to max; reserved "536870911"; }
                """);

        assertThat(file.getEnumType(0).getReservedRangeList()).containsExactly(enumRange(50, 536870911));
        assertThat(file.getEnumType(1).getReservedRangeList())
                .containsExactly(enumRange(-1, -1), enumRange(50, Integer.MAX_VALUE));
    }

    /** Wire reports a wrong position behind a decoded line feed and behind a comment of several lines. */
    @Test
    void theEndOfARangeIsReadWhateverStandsBeforeIt() throws Exception {
        FileDescriptorProto file = compile("""
                syntax = "proto3";
                option java_package = "a\\n\\n\\012\\x0a\\nb";
                enum E { A = 0; reserved "r\\n"; /* one
                  two */
                  reserved 50 to max; }
                enum F { B = 0; reserved 50 to 536870911; } enum G { C = 0; reserved 60 to max; }
                """);

        assertThat(file.getEnumTypeList()).extracting(type -> type.getReservedRange(0).getEnd())
                .containsExactly(Integer.MAX_VALUE, 536870911, Integer.MAX_VALUE);
    }

    @Test
    void aReservedNameIsReadWithItsEscapes() throws Exception {
        FileDescriptorProto file = compile("""
                syntax = "proto2";
                message M { reserved "\\u0066oo", 'gr\\303\\266' "\\u00dfe"; }
                enum E { A = 0; reserved "\\U00000042LUE"; }
                """);

        assertThat(file.getMessageType(0).getReservedNameList()).containsExactly("foo", "größe");
        assertThat(file.getEnumType(0).getReservedNameList()).containsExactly("BLUE");
    }

    @Test
    void aFieldKeepsItsJsonNameInProto3() throws Exception {
        FileDescriptor file = descriptor("""
                syntax = "proto3";
                package example;
                message M {
                  string plain_name = 1;
                  string first = 2 [json_name = "other"];
                  oneof choice { string second = 3 [json_name = "@second"]; }
                  map<string, string> third = 4 [json_name = "labels"];
                  message Nested { string fourth = 1 [json_name = "4"]; }
                }
                """);

        Descriptor message = file.findMessageTypeByName("M");
        assertThat(message.getFields()).extracting(FieldDescriptor::getJsonName)
                .containsExactly("plainName", "other", "@second", "labels");
        assertThat(message.findNestedTypeByName("Nested").getFields())
                .extracting(FieldDescriptor::getJsonName).containsExactly("4");
    }

    @Test
    void aProto2JsonNameThatIsTheFieldNameIsNotTheDefault() throws Exception {
        FileDescriptor file = descriptor("""
                syntax = "proto2";
                package example;
                message M { optional string foo_bar = 1 [json_name = "foo_bar"]; }
                """);

        assertThat(file.findMessageTypeByName("M").getFields())
                .extracting(FieldDescriptor::getJsonName).containsExactly("foo_bar");
    }

    private static FileDescriptorProto compile(String source) throws Exception {
        return descriptor(source).toProto();
    }

    private static FileDescriptor descriptor(String source) throws Exception {
        return new ProtoSourceCompiler()
                .compile(ProtoSourceSet.builder().add("test.proto", source, "test").build())
                .descriptorFor("test.proto").orElseThrow();
    }

    private static ReservedRange range(int start, int end) {
        return ReservedRange.newBuilder().setStart(start).setEnd(end).build();
    }

    private static EnumReservedRange enumRange(int start, int end) {
        return EnumReservedRange.newBuilder().setStart(start).setEnd(end).build();
    }
}
