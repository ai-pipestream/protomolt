package ai.protomolt.proto.sources;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A string literal that {@code protoc} 37.1 refuses is refused wherever a literal can stand, and one
 * that only looks broken is not.
 */
class BrokenLiteralTest {

    private static final List<String> REFUSED = List.of(
            // Escapes that are cut short.
            "\"\\x\"", "\"\\xg1\"", "'a\\X'", "\"\\x é\"", "\"\\u\"", "\"\\u12\"", "\"\\u12g4\"", "\"\\U0001F60\"",
            // Escapes that do not exist.
            "\"\\d\"", "\"\\8\"", "\"\\ \"", "\"\\é\"", "\"a\" '\\-'",
            // Raw characters that end a literal.
            "\"a\nb\"", "\"caf\u00e9\nnext\"", "'\\n\n'", "\"a\\\nb\"", "\"a\u0000b\"", "\"\u00e9\u0000\"",
            // Quotes that are missing or do not match.
            "\"a", "'a\"", "\"a\\\"", "\"a\" 'b", "a\"");

    private static final List<String> ACCEPTED = List.of(
            "\"\\x1g\"", "\"\\x123\"", "\"\\18\"", "\"\\u00e9f\"", "\"\\??\"", "\"\t\u0001\u007f\r\"",
            "\"/* \" /* \"\\x */ \" */\"", "'\"' \"'\"", "\"\u00e9\u20ac\ud83d\ude00\"");

    /** Every place in a file where the compiler reads a literal. */
    enum Place {
        STRING_DEFAULT("message M { optional string f = 1 [default = %s]; }"),
        BYTES_DEFAULT("message M { optional bytes f = 1 [default = %s]; }"),
        JSON_NAME("message M { optional string f = 1 [json_name = %s]; }"),
        STRING_OPTION("message M { optional string f = 1 [(note) = %s]; }"),
        BYTES_OPTION("message M { optional string f = 1 [(mark) = %s]; }"),
        OPTION_FIELD("message M { optional string f = 1 [(extra).text = %s]; }"),
        AGGREGATE_OPTION("message M { optional string f = 1 [(extra) = { raw: \"a\" text: %s }]; }"),
        FILE_OPTION("option java_package = %s;"),
        MESSAGE_RESERVED("message M { reserved %s; }"),
        ENUM_RESERVED("enum E { A = 0; reserved \"x\", %s; }");

        private final String declaration;

        Place(String declaration) {
            this.declaration = declaration;
        }
    }

    private final ProtoSourceCompiler compiler = new ProtoSourceCompiler();

    @ParameterizedTest
    @EnumSource(Place.class)
    void aLiteralThatProtocRefusesIsRefusedEverywhere(Place place) {
        List<String> compiled = new ArrayList<>();
        for (String literal : REFUSED) {
            try {
                compile(place, literal);
                compiled.add(literal);
            } catch (ProtoCompilationException expected) {
                assertThat(expected).hasMessageNotContaining("not valid UTF-8");
            }
        }

        assertThat(compiled).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(Place.class)
    void aLiteralThatOnlyLooksBrokenIsRead(Place place) {
        for (String literal : ACCEPTED) {
            assertThatCode(() -> compile(place, literal)).as(literal).doesNotThrowAnyException();
        }
    }

    /** Such a character cannot come from a file, but it can from a string. */
    @Test
    void halfOfASurrogatePairIsRefused() {
        for (String literal : List.of("\"\ud83d\"", "\"a\ude00\ud83d\"", "'\ud83d\\n'")) {
            assertThatThrownBy(() -> compile(Place.STRING_DEFAULT, literal))
                    .isInstanceOf(ProtoCompilationException.class).hasMessageContaining("Half of a surrogate pair");
        }
    }

    @Test
    void anImportThatProtocRefusesIsRefusedThoughWireFindsAFile() {
        for (String path : List.of("a\\d.proto", "ad\\x.proto", "ad\n.proto")) {
            ProtoSourceSet sources = ProtoSourceSet.builder()
                    .add("ad.proto", "syntax = \"proto3\";", "test")
                    .add("ad\n.proto", "syntax = \"proto3\";", "test")
                    .add("ad\0.proto", "syntax = \"proto3\";", "test")
                    .add("m.proto", "syntax = \"proto3\"; import \"" + path + "\";", "test").build();

            assertThatThrownBy(() -> compiler.compile(sources)).as(path)
                    .isInstanceOf(ProtoCompilationException.class)
                    .hasMessageContaining("in the string literal at m.proto:");
        }
    }

    private void compile(Place place, String literal) throws ProtoCompilationException {
        String source = """
                syntax = "proto2";
                import "google/protobuf/descriptor.proto";
                message Extra { optional string text = 1; optional bytes raw = 2; }
                extend google.protobuf.FieldOptions {
                  optional string note = 50001;
                  optional bytes mark = 50002;
                  optional Extra extra = 50003;
                }
                """ + place.declaration.replace("%s", literal) + "\n";
        compiler.compile(ProtoSourceSet.builder().add("m.proto", source, "test").build());
    }
}
