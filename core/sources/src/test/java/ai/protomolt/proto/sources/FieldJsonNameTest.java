package ai.protomolt.proto.sources;

import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code json_name} of a field reaches the descriptor with the text {@code protoc} 37.1 writes
 * for the same source, however it is spelled and whatever stands before it.
 */
class FieldJsonNameTest {

    private static final String PROTO3 = "syntax = \"proto3\";\n";
    private static final String IRI_IMPORT = "import \"https://example.org/other.proto\";\n";

    private final ProtoSourceCompiler compiler = new ProtoSourceCompiler();

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "\"plain\"                  | plain",
            "\"\u00e9\u20ac\ud83d\ude00\" | \u00e9\u20ac\ud83d\ude00",
            "\"\\303\\251\"              | \u00e9",
            "\"\\xc3\\xa9\"              | \u00e9",
            "\"caf\\u00e9\"              | caf\u00e9",
            "\"\\U0001F600\"             | \ud83d\ude00",
            "\"\\ud83d\\ude00\"          | \ud83d\ude00",
            "\"\\501\\101\"              | AA",
            "'\\303' /* \\251 */ \"\\251\" | \u00e9",
            "'say \"C:\\\\\"'            | say \"C:\\\""})
    void everyEscapeGivesTheTextOfProtoc(String literal, String expected) throws Exception {
        for (String header : new String[] {PROTO3, PROTO3 + IRI_IMPORT, "syntax = \"proto2\";\n"}) {
            String label = header.contains("proto2") ? "optional " : "";
            String source = header + "message M { " + label + "string f = 1 [json_name = " + literal + "]; }\n";

            assertThat(fields(source)).as(header).extracting(FieldDescriptorProto::getJsonName)
                    .containsExactly(expected);
        }
    }

    /** Wire reports a wrong position behind a decoded line feed and behind a comment of several lines. */
    @ParameterizedTest
    @ValueSource(strings = {
            "string a = 1 [json_name = \"x\\ny\"];\n",
            "string a = 1 [json_name = \"x\\ny\"]; ",
            "string a = 1 [json_name = \"\\n\\n\\n\\n\\n\\n\\n\\n\"];\n",
            "string a = 1 [json_name = \"x\\012y\\x0az\\u000a\"];\n",
            "string a = 1; /* one\n two\n three */\n",
            "/* one\n * two */ string a = 1 [json_name = \"x\"];\n",
            "enum E { Z = 0; /* one\n two */\n } string a = 1 [json_name = \"\u00e9\\\\n\"]; "})
    void aFieldKeepsItsNameWhateverStandsBeforeIt(String before) throws Exception {
        String source = PROTO3 + "option java_package = \"p\\n\\nq\";\nmessage M {\n" + before + """
                string b = 2 [json_name = "b\\u00e9"]; oneof o { string c = 3 [json_name = "c\\n"]; }
                string d = 4; string e = 5 [deprecated = true, json_name = "E"]; }
                """;

        assertThat(fields(source)).filteredOn(field -> field.getNumber() > 1)
                .extracting(FieldDescriptorProto::getJsonName).containsExactly("b\u00e9", "c\n", "", "E");
    }

    @Test
    void aCustomOptionWithALongerNameIsNotTheJsonName() throws Exception {
        String source = PROTO3 + """
                import "google/protobuf/descriptor.proto";
                extend google.protobuf.FieldOptions { string json_name_hint = 50001; }
                message M {
                  string a = 1 [(json_name_hint) = "hint", json_name = "A"];
                  string b = 2 [(json_name_hint) = "hint"];
                }
                """;

        assertThat(fields(source)).extracting(FieldDescriptorProto::getJsonName).containsExactly("A", "");
        assertThat(fields(source)).allSatisfy(field -> assertThat(
                field.getOptions().getUnknownFields().hasField(50001)).isTrue());
    }

    /** Wire drops such an option and takes its value for the JSON name. */
    @ParameterizedTest
    @ValueSource(strings = {"(json_name) = \"no\"", "json_name = \"A\", ( json_name ) = \"no\""})
    void aCustomOptionNamedLikeTheJsonNameIsRefused(String options) {
        assertThatThrownBy(() -> fields(PROTO3 + """
                import "google/protobuf/descriptor.proto";
                extend google.protobuf.FieldOptions { string json_name = 50001; }
                message M { string a = 1 [%s]; }
                """.formatted(options)))
                .isInstanceOf(ProtoCompilationException.class)
                .hasMessageContaining("custom option (json_name) of field a in m.proto");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "\"\\d\"   | Invalid escape sequence in the string literal at m.proto:3:32",
            "\"\\xff\" | JSON name of field f in m.proto is not valid UTF-8",
            "name      | JSON name of field f in m.proto is not a string literal"})
    void aNameThatIsNoTextIsRefused(String value, String message) {
        assertThatThrownBy(() -> fields(PROTO3 + "message M {\n  string f = 1 [json_name =   " + value + "]; }\n"))
                .isInstanceOf(ProtoCompilationException.class).hasMessageContaining(message);
    }

    private List<FieldDescriptorProto> fields(String source) throws ProtoCompilationException {
        ProtoSourceSet.Builder sources = ProtoSourceSet.builder().add("m.proto", source, "test");
        if (source.contains(IRI_IMPORT)) {
            sources.add("https://example.org/other.proto", PROTO3, "test");
        }
        FileDescriptor file = compiler.compile(sources.build()).descriptorFor("m.proto").orElseThrow();
        return file.findMessageTypeByName("M").toProto().getFieldList();
    }
}
