package ai.protomolt.proto.sources;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Text that is not plain ASCII, or that needs an escape, in options, defaults and JSON names.
 * Every expected value is what protoc 37.1 reads from the same source.
 */
class ProtoSourceCompilerLiteralsTest {

    private static final String OPTIONS = """
            syntax = "proto2";
            package example;
            import "google/protobuf/descriptor.proto";
            extend google.protobuf.FieldOptions {
              optional bytes mark = 50001;
              optional string note = 50002;
            }
            """;

    @Test
    void aBytesOptionHoldsTheEscapedBytesAndTheUtf8OfACharacter() throws Exception {
        FileDescriptor file = compile(OPTIONS + """
                message M {
                  optional string a = 1 [(mark) = "\\x89PNG\\310"];
                  optional string b = 2 [(mark) = "é"];
                }
                """);

        assertThat(option(file, "a", "mark"))
                .isEqualTo(ByteString.copyFrom(new byte[] {(byte) 0x89, 'P', 'N', 'G', (byte) 0xC8}));
        assertThat(option(file, "b", "mark"))
                .isEqualTo(ByteString.copyFrom(new byte[] {(byte) 0xC3, (byte) 0xA9}));
    }

    @Test
    void aStringOptionReadsAlikeWrittenPlainlyOrInEscapes() throws Exception {
        FileDescriptor file = compile(OPTIONS + """
                message M {
                  optional string a = 1 [(note) = "Größe 尺寸 😀"];
                  optional string b = 2 [(note) = "Gr\\303\\266\\xc3\\x9fe"];
                }
                """);

        assertThat(option(file, "a", "note")).isEqualTo("Größe 尺寸 😀");
        assertThat(option(file, "b", "note")).isEqualTo("Größe");
    }

    @Test
    void aStringOptionThatIsNotUtf8IsRefused() {
        assertThatThrownBy(() -> compile(OPTIONS + """
                message M { optional string a = 1 [(note) = "\\310"]; }
                """))
                .isInstanceOf(ProtoCompilationException.class)
                .hasMessageContaining("note").hasMessageContaining("not valid UTF-8");
    }

    @Test
    void aDefaultKeepsQuotesBackslashesAndBytes() throws Exception {
        FileDescriptor file = compile("""
                syntax = "proto2";
                package example;
                message M {
                  optional string quoted = 1 [default = "say \\"no\\" to C:\\\\"];
                  optional string line = 2 [default = 'one\\ntwo "é" \\303\\251'];
                  optional bytes raw = 3 [default = "\\310\\\\\\"é\\000"];
                }
                """);

        assertThat(field(file, "quoted").getDefaultValue()).isEqualTo("say \"no\" to C:\\");
        assertThat(field(file, "line").getDefaultValue()).isEqualTo("one\ntwo \"é\" é");
        assertThat(field(file, "raw").getDefaultValue()).isEqualTo(ByteString.copyFrom(
                new byte[] {(byte) 0xC8, '\\', '"', (byte) 0xC3, (byte) 0xA9, 0}));
    }

    @Test
    void aJsonNameKeepsCharactersQuotesAndBackslashes() throws Exception {
        FileDescriptor file = compile("""
                syntax = "proto3";
                package example;
                message M {
                  string size = 1 [json_name = "größe"];
                  string path = 2 [json_name = "\\"C:\\\\"];
                }
                """);

        assertThat(field(file, "size").getJsonName()).isEqualTo("größe");
        assertThat(field(file, "path").getJsonName()).isEqualTo("\"C:\\");
    }

    private static FileDescriptor compile(String source) throws ProtoCompilationException {
        return new ProtoSourceCompiler()
                .compile(ProtoSourceSet.builder().add("test.proto", source, "test").build())
                .descriptorFor("test.proto").orElseThrow();
    }

    private static FieldDescriptor field(FileDescriptor file, String name) {
        return file.findMessageTypeByName("M").findFieldByName(name);
    }

    /** The value of a custom option, read back from the wire form of the field's options. */
    private static Object option(FileDescriptor file, String field, String extension) {
        FieldDescriptor type = file.findExtensionByName(extension);
        ByteString value = field(file, field).toProto().getOptions().getUnknownFields()
                .getField(type.getNumber()).getLengthDelimitedList().getFirst();
        return type.getType() == FieldDescriptor.Type.BYTES ? value : value.toStringUtf8();
    }
}
