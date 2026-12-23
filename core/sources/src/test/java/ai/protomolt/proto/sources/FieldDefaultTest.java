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
class FieldDefaultTest {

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

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "\"caf\\u00e9 au lait\"  | caf\\303\\251 au lait     | caf\u00e9 au lait",
            "\"\\u0022\\\"\"         | \\\"\\\"                  | \"\"",
            "\"\\U0001F600!\"        | \\360\\237\\230\\200!     | \ud83d\ude00!",
            "\"\\ud83d\\ude00\"      | \\360\\237\\230\\200      | \ud83d\ude00",
            "\"\\303\\251\"          | \\303\\251                | \u00e9",
            "'\\303' /* \\251 */ \"\\251\" | \\303\\251          | \u00e9",
            "\"\\501\\101\"          | AA                        | AA",
            "\"\u00e9\u20ac\ud83d\ude00\" | \\303\\251\\342\\202\\254\\360\\237\\230\\200 | \u00e9\u20ac\ud83d\ude00"})
    void everyEscapeGivesTheBytesOfProtoc(String literal, String bytes, String text) throws Exception {
        // A comment with the letters that the escapes could be mistaken for.
        String comment = "/* caf\u00e9 \u0141\u00f3d\u017a \u0141 */ ";

        assertThat(field("bytes", comment + literal).getDefaultValue()).isEqualTo(bytes);
        assertThat(field("string", comment + literal).getDefaultValue()).isEqualTo(text);
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"\\d\"", "\"\\8\"", "\"\\u12\"", "\"\\u12g4\"", "\"\\U0001F60\"", "\"\\U00110000\""})
    void anEscapeThatIsNotOneIsRefusedWithItsPosition(String literal) {
        for (String type : new String[] {"bytes", "string"}) {
            assertThatThrownBy(() -> field(type, "\n  " + literal)).as(type)
                    .isInstanceOf(ProtoCompilationException.class)
                    .hasMessageContaining("Invalid escape sequence").hasMessageContaining("m.proto:3:4");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"{ a: 1 }", "5", "abc", "[\"a\"]"})
    void aBytesDefaultThatIsNotAStringLiteralIsRefused(String value) {
        assertThatThrownBy(() -> field("bytes", value))
                .isInstanceOf(ProtoCompilationException.class)
                .hasMessageContaining("bytes field f in m.proto is not a string literal");
    }

    @Test
    void aStringDefaultThatIsNotUtf8IsRefusedAndTheSameBytesAreNot() throws Exception {
        assertThatThrownBy(() -> field("string", "\"\\xff\""))
                .isInstanceOf(ProtoCompilationException.class)
                .hasMessageContaining("string field f in m.proto is not valid UTF-8");
        assertThat(field("bytes", "\"\\xff\"").getDefaultValue()).isEqualTo("\\377");
    }

    @Test
    void theDefaultIsFoundAmongOtherOptionsCommentsAndFields() throws Exception {
        String source = PROTO2 + """
                import "google/protobuf/descriptor.proto";
                message Extra { optional string default = 1; repeated int32 list = 2; }
                extend google.protobuf.FieldOptions {
                  optional string default = 50001;
                  optional Extra extra = 50002;
                }
                message M { optional bytes a = 1 [default = "\\u0041"]; /* [default = "x"] */
                \toptional // [default = "x"]\r
                  bytes b = 2 [json_name = "]default = '", (default) = "no",
                    (extra) = {default: "no" list: [1, 2]}, default/* = "x" */= // "x"
                    "\\u0042" , deprecated = true]; optional bytes c = 3 [(default) = "no"];
                  optional string d = 4 [(default) = "no"];
                  optional bytes e = 5; optional bytes f = 6 [default = "\\u0043"];
                }
                """;
        ProtoSourceSet sources = ProtoSourceSet.builder().add("m.proto", source, "test").build();

        var message = compiler.compile(sources).descriptorFor("m.proto").orElseThrow().findMessageTypeByName("M");

        assertThat(message.getFields()).filteredOn(field -> field.hasDefaultValue())
                .extracting(field -> field.getName() + "=" + field.toProto().getDefaultValue())
                .containsExactly("a=A", "b=B", "f=C");
        assertThat(message.findFieldByName("b").getOptions().getDeprecated()).isTrue();
        assertThat(message.findFieldByName("b").getJsonName()).isEqualTo("]default = '");
    }

    @Test
    void theDefaultIsReadWhenTheCustomOptionOfThatNameFollows() throws Exception {
        String source = PROTO2 + """
                import "google/protobuf/descriptor.proto";
                extend google.protobuf.FieldOptions { optional string default = 50001; }
                message M {
                  optional string a = 1 [default = "a", ( default ) = "no"];
                  optional bytes b = 2 [default = "b", (default) = "no"];
                }
                """;
        ProtoSourceSet sources = ProtoSourceSet.builder().add("m.proto", source, "test").build();

        assertThat(compiler.compile(sources).descriptorSet().getFile(0).getMessageType(0).getFieldList())
                .extracting(FieldDescriptorProto::getDefaultValue).containsExactly("a", "b");
    }

    /** Wire's line numbers count decoded line feeds, and skip those in a comment behind a field. */
    @ParameterizedTest
    @ValueSource(strings = {
            "optional string a = 1 [default = \"x\\ny\"];\n",
            "optional string a = 1 [default = \"x\\ny\"]; ",
            "optional string a = 1 [default = \"\\n\\n\\n\\n\\n\\n\\n\\n\"];\n",
            "optional string a = 1 [default = \"x\\012y\\x0az\"];\n",
            "optional string a = 1 [default = 'x' /* \\n */ '\\ny']; // \\n\n",
            "optional string a = 1 [default = \"x\ny\"];\n",
            "optional string a = 1 [default = \"x\\\\ny\", json_name = \"\\n\"];\n",
            "option deprecated_legacy_json_field_conflicts = true; reserved \"r\\n\"; optional string a = 1 [default = \"x\"];\n",
            "optional string a = 1 [default = \"x\"]; /* one\n two\n three */\n",
            "/* one\n * two */ optional string a = 1 [default = \"x\"];\n",
            "enum E { Z = 0; /* one\n two */\n } optional string a = 1 [default = \"x\"]; "})
    void aFieldKeepsItsDefaultWhateverStandsBeforeIt(String before) throws Exception {
        for (String option : new String[] {"", "option java_package = \"p\\n\\nq\";\n"}) {
            String source = PROTO2 + option + "message M {\n" + before + """
                    optional string b = 2 [default = "b"]; optional bytes c = 3 [default = "c"];
                    optional string d = 4; optional string e = 5 [default = "e"]; }
                    """;
            ProtoSourceSet sources = ProtoSourceSet.builder().add("m.proto", source, "test").build();

            assertThat(compiler.compile(sources).descriptorSet().getFile(0).getMessageType(0).getFieldList())
                    .as(option).filteredOn(field -> field.getNumber() > 1)
                    .extracting(FieldDescriptorProto::getDefaultValue).containsExactly("b", "c", "", "e");
        }
    }

    @Test
    void aWrongEscapeIsReportedAtItsRealPosition() {
        String source = PROTO2 + """
                message M {
                  optional string a = 1 [default = "\\n\\n"]; /* one
                    two */
                  optional string b = 2 [default = "\\d"];
                }
                """;
        ProtoSourceSet sources = ProtoSourceSet.builder().add("m.proto", source, "test").build();

        assertThatThrownBy(() -> compiler.compile(sources))
                .isInstanceOf(ProtoCompilationException.class).hasMessageContaining("m.proto:5:37");
    }

    private FieldDescriptorProto field(String type, String literal) throws ProtoCompilationException {
        String source = PROTO2 + "message M { optional " + type + " f = 1 [default = " + literal + "]; }\n";
        ProtoSourceSet sources = ProtoSourceSet.builder().add("m.proto", source, "test").build();
        return compiler.compile(sources).descriptorSet().getFile(0).getMessageType(0).getField(0);
    }
}
