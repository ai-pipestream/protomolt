package ai.protomolt.proto.sources;

import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Defaults of {@code bytes} and {@code string} fields reach the descriptor as {@code protoc}
 * writes them: bytes escaped, strings as plain text.
 */
class BytesDefaultTest {

    private static final String PROTO2 = "syntax = \"proto2\";\n";

    private final ProtoSourceCompiler compiler = new ProtoSourceCompiler();

    /** The literal in the source, then the {@code default_value} that protoc writes for it. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "\"say \\\"hi\\\"\" | say \\\"hi\\\"",
            "'say \"hi\"'       | say \\\"hi\\\"",
            "\"it's\"           | it\\'s",
            "\"a\\\\n\"         | a\\\\n",
            "\"a\\n\\r\\tb\"    | a\\n\\r\\tb",
            "\"a\\n\"           | a\\n",
            "\"\\a\\v\\0\"      | \\007\\013\\000",
            "\"\\xff\\303\\251\" | \\377\\303\\251",
            "\"a//b/*c*/];}\"   | a//b/*c*/];}",
            "'a' \"b\\\"\"      | ab\\\"",
            "\"plain\"          | plain",
            "\"\"               | ``"})
    void aBytesDefaultIsEscapedLikeProtoc(String literal, String expected) throws Exception {
        FieldDescriptorProto field = field("bytes", literal);

        assertThat(field.hasDefaultValue()).isTrue();
        assertThat(field.getDefaultValue()).isEqualTo(expected);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "\"say \\\"hi\\\"\" | say \"hi\"",
            "'say \"hi\"'       | say \"hi\"",
            "\"it's\"           | it's",
            "\"a\\\\n\"         | a\\n"})
    void aStringDefaultWithAQuoteOrBackslashStaysPlainText(String literal, String expected) throws Exception {
        assertThat(field("string", literal).getDefaultValue()).isEqualTo(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "import \"https://example.org/other.proto\";\n"})
    void everyFieldPositionKeepsItsBytesInBothLinkingPaths(String iriImport) throws Exception {
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add("m.proto", PROTO2 + iriImport + """
                        message M {
                          extensions 100 to 199;
                          optional bytes plain = 1 [default = "\\"\\xff"];
                          oneof pick { bytes chosen = 2 [default = "\\"\\xff"]; }
                          message Inner { optional bytes deep = 1 [default = "\\"\\xff"]; }
                        }
                        extend M { optional bytes added = 100 [default = "\\"\\xff"]; }
                        """, "test")
                .add("https://example.org/other.proto", PROTO2, "test")
                .build();
        ByteString expected = ByteString.copyFrom(new byte[] {'"', (byte) 0xFF});

        FileDescriptor file = compiler.compile(sources).descriptorFor("m.proto").orElseThrow();

        var message = file.findMessageTypeByName("M");
        assertThat(message.findFieldByName("plain").getDefaultValue()).isEqualTo(expected);
        assertThat(message.findFieldByName("chosen").getDefaultValue()).isEqualTo(expected);
        assertThat(message.findNestedTypeByName("Inner").findFieldByName("deep").getDefaultValue())
                .isEqualTo(expected);
        assertThat(file.findExtensionByName("added").getDefaultValue()).isEqualTo(expected);
    }

    @Test
    void aCharacterWrittenOutInABytesDefaultIsItsUtf8() throws Exception {
        assertThat(field("bytes", "\"\u20ac \ud83d\ude00\"").getDefaultValue())
                .isEqualTo("\\342\\202\\254 \\360\\237\\230\\200");
    }

    @Test
    void aBytesDefaultThatCouldBeAnEscapeOrALetterIsRefused() {
        // Wire hands over the same character for the letter and for the escape \xe9.
        assertThatThrownBy(() -> field("bytes", "\"\u00e9\""))
                .isInstanceOf(ProtoCompilationException.class)
                .hasMessageContaining("field f in m.proto")
                .hasMessageContaining("escape");
    }

    private FieldDescriptorProto field(String type, String literal) throws ProtoCompilationException {
        String source = PROTO2 + "message M { optional " + type + " f = 1 [default = " + literal + "]; }\n";
        ProtoSourceSet sources = ProtoSourceSet.builder().add("m.proto", source, "test").build();
        return compiler.compile(sources).descriptorSet().getFile(0).getMessageType(0).getField(0);
    }
}
