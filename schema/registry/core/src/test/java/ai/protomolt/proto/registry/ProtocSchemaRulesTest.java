package ai.protomolt.proto.registry;

import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.TextFormat;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Descriptor sets protobuf-java links although protoc has a rule against them, one row for each
 * rule, and the neighbouring sets protoc accepts. The rows were checked against protoc 37.1: it
 * refuses the text of a refused row, or reads something else from it.
 */
class ProtocSchemaRulesTest {

    private static final String PROTO2 = "syntax: 'proto2'";
    private static final String PROTO3 = "syntax: 'proto3'";
    private static final String E2023 = "syntax: 'editions' edition: EDITION_2023";
    private static final String E2024 = "syntax: 'editions' edition: EDITION_2024";
    private static final String E2026 = "syntax: 'editions' edition: EDITION_2026";

    @ParameterizedTest(name = "{0}")
    @MethodSource({"syntaxes", "enums", "messages", "fields", "files", "options", "names"})
    void isRefusedByName(String rule, List<FileDescriptorProto> set, List<String> named) {
        assertThatThrownBy(() -> validate(set))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContainingAll(named.toArray(String[]::new));
    }

    static Stream<Arguments> syntaxes() {
        return Stream.of(
                refused("an unknown syntax", file("syntax: 'proto4'"), "main.proto", "proto4"),
                refused("editions without an edition", file("syntax: 'editions'"),
                        "main.proto", "no edition"),
                refused("an edition protoc does not have",
                        file("syntax: 'editions' edition: EDITION_99997_TEST_ONLY"),
                        "main.proto", "EDITION_99997_TEST_ONLY"),
                refused("a legacy edition", file("syntax: 'editions' edition: EDITION_PROTO3"),
                        "main.proto", "EDITION_PROTO3"),
                refused("an edition with a legacy syntax",
                        file("syntax: 'proto3' edition: EDITION_2023"), "main.proto", "EDITION_2023"));
    }

    static Stream<Arguments> enums() {
        return Stream.of(
                refused("an alias without allow_alias",
                        file(PROTO3, enumType("value { name: 'A' number: 0 } value { name: 'B' number: 0 }")),
                        "test.E", "'B'", "'A'", "allow_alias"),
                refused("allow_alias without an alias",
                        file(PROTO3, enumType("value { name: 'A' number: 0 } options { allow_alias: true }")),
                        "test.E", "allow_alias"),
                refused("values that differ in case only",
                        file(PROTO3, enumType("value { name: 'E_A' number: 0 } value { name: 'a' number: 1 }")),
                        "test.E", "'E_A'", "'a'"),
                refused("an open enum that does not start with 0",
                        file(PROTO3, enumType("value { name: 'A' number: 1 }")), "test.E", "not 0"),
                refused("a value named like a statement",
                        file(PROTO3, enumType("value { name: 'option' number: 0 }")), "test.E.option"),
                refused("a value with a reserved number", file(PROTO3, enumType(
                        "value { name: 'A' number: 0 } reserved_range { start: -2 end: 0 }")),
                        "test.E", "'A'", "-2 to 0"),
                refused("a reserved name that is no identifier", file(E2023, enumType(
                        "value { name: 'A' number: 0 } reserved_name: 'x-y'")), "test.E", "'x-y'"));
    }

    static Stream<Arguments> messages() {
        return Stream.of(
                refused("ranges that overlap", file(PROTO2, message(
                        "reserved_range { start: 5 end: 9 } extension_range { start: 8 end: 20 }")),
                        "test.M", "extension range 8 to 19", "reserved range 5 to 8"),
                refused("a field in a reserved range",
                        file(PROTO3, message(field("a", 6) + "reserved_range { start: 5 end: 9 }")),
                        "test.M", "'a'", "6", "5 to 8"),
                refused("a field in an extension range",
                        file(PROTO2, message(field("a", 100) + "extension_range { start: 100 end: 200 }")),
                        "test.M", "'a'", "100 to 199"),
                refused("a range that starts at 0",
                        file(PROTO3, message("reserved_range { start: 0 end: 2 }")), "test.M", "below 1"),
                refused("an extension range above the last number", file(PROTO2, message(
                        "extension_range { start: 100 end: 536870913 }")), "test.M", "536870911"),
                refused("a reserved name in use",
                        file(PROTO3, message(field("a", 1) + "reserved_name: 'a'")), "test.M", "'a'"),
                refused("a name reserved twice",
                        file(PROTO3, message("reserved_name: 'a' reserved_name: 'a'")), "'a' twice"),
                refused("a reserved name that is no identifier",
                        file(E2023, message("reserved_name: 'bad name'")), "test.M", "'bad name'"),
                refused("an extension range in proto3",
                        file(PROTO3, message("extension_range { start: 100 end: 200 }")), "test.M", "proto3"),
                refused("a message set with a field", file(PROTO2, message(
                        field("a", 1) + "options { message_set_wire_format: true }")), "test.M", "'a'"),
                refused("one default JSON name for two fields",
                        file(PROTO3, message(field("foo_bar", 1) + field("fooBar", 2))),
                        "test.M.fooBar", "'fooBar'", "'foo_bar'"),
                refused("one declared JSON name for two fields", file(PROTO2, message(
                        field("a", 1, "json_name: 'x'") + field("b", 2, "json_name: 'x'"))),
                        "test.M.b", "'x'", "'a'"),
                refused("messages nested too deeply", file(PROTO3, nested(32)), "31"),
                refused("a visibility keyword before edition 2024",
                        file(E2023, message("visibility: VISIBILITY_LOCAL")), "test.M", "edition 2024"),
                refused("fields of a oneof that are apart", file(PROTO3, message(
                        "oneof_decl { name: 'x' }" + field("a", 1, "oneof_index: 0") + field("b", 2)
                                + field("c", 3, "oneof_index: 0"))), "test.M", "'c'", "'x'"));
    }

    static Stream<Arguments> fields() {
        return Stream.of(
                refused("a number protobuf keeps", file(PROTO3, message(field("a", 19_001))),
                        "test.M.a", "19001"),
                refused("a number above the last one", file(PROTO3, message(field("a", 536_870_912))),
                        "test.M.a", "536870912"),
                refused("a JSON name that reads as an extension",
                        file(PROTO3, message(field("a", 1, "json_name: '[a]'"))), "test.M.a", "'[a]'"),
                refused("a required proto3 field", file(PROTO3,
                        "message_type { name: 'M' field { name: 'a' number: 1 type: TYPE_BOOL"
                                + " label: LABEL_REQUIRED } }"), "test.M.a", "required"),
                refused("a proto3 default", file(PROTO3, message(field("a", 1, "default_value: '7'"))),
                        "test.M.a", "default"),
                refused("a closed enum in proto3", List.of(
                        file("closed.proto", PROTO2, enumType("value { name: 'A' number: 0 }")),
                        file(PROTO3 + " dependency: 'closed.proto'", "message_type { name: 'M' field {"
                                + " name: 'a' number: 1 type: TYPE_ENUM type_name: '.test.E'"
                                + " label: LABEL_OPTIONAL } }")), "test.M.a", "test.E"),
                refused("proto3_optional outside proto3", file(PROTO2, message(
                        "oneof_decl { name: '_a' }" + field("a", 1, "oneof_index: 0 proto3_optional: true"))),
                        "test.M.a", "proto3"),
                refused("a repeated proto3 optional extension", file(
                        PROTO3 + " dependency: 'google/protobuf/descriptor.proto'",
                        "extension { name: 'x' number: 50001 type: TYPE_BOOL label: LABEL_REPEATED"
                                + " extendee: '.google.protobuf.FileOptions' proto3_optional: true }"),
                        "test.x", "proto3 optional", "repeated"),
                refused("a lazy number", file(PROTO3, message(field("a", 1, "options { lazy: true }"))),
                        "test.M.a", "lazy"),
                refused("jstype on a 32-bit number",
                        file(PROTO3, message(field("a", 1, "options { jstype: JS_STRING }"))),
                        "test.M.a", "jstype"),
                refused("ctype in edition 2024",
                        file(E2024, message(field("a", 1, "options { ctype: CORD }"))), "test.M.a", "ctype"),
                refused("a feature in proto3", file(PROTO3, message(
                        field("a", 1, "options { features { field_presence: EXPLICIT } }"))), "test.M.a"),
                refused("UTF-8 validation of a number", file(E2023, message(
                        field("a", 1, "options { features { utf8_validation: NONE } }"))), "test.M.a"),
                refused("a map with a floating key", file(PROTO3, map("AEntry", "TYPE_DOUBLE")),
                        "test.M.a", "key"),
                refused("a map entry with another name", file(PROTO3, map("OtherEntry", "TYPE_STRING")),
                        "test.M.a", "test.M.OtherEntry"));
    }

    static Stream<Arguments> files() {
        return Stream.of(
                refused("an option import before edition 2024",
                        List.of(file("a.proto", PROTO3), file(E2023 + " option_dependency: 'a.proto'")),
                        "main.proto", "a.proto", "edition 2024"),
                refused("a weak import in edition 2024", List.of(file("a.proto", PROTO3),
                        file(E2024 + " dependency: 'a.proto' weak_dependency: 0")), "main.proto", "weak"),
                refused("a lite import of a file that is not lite", List.of(
                        file("a.proto", PROTO3, "options { optimize_for: LITE_RUNTIME }"),
                        file(PROTO3 + " dependency: 'a.proto'")), "main.proto", "a.proto", "LITE_RUNTIME"),
                refused("the local message of another file", List.of(
                        file("a.proto", E2024, message("visibility: VISIBILITY_LOCAL")),
                        file(E2024 + " dependency: 'a.proto'", "message_type { name: 'N' field { name: 'a'"
                                + " number: 1 type: TYPE_MESSAGE type_name: '.test.M'"
                                + " label: LABEL_OPTIONAL } }")), "test.N.a", "test.M", "local"),
                refused("java_string_check_utf8 in editions",
                        file(E2023, "options { java_string_check_utf8: true }"), "java_string_check_utf8"));
    }

    static Stream<Arguments> options() {
        return Stream.of(
                refused("an option of a file that is not imported", List.of(levelOption(""),
                        file("a.proto", PROTO3 + " dependency: 'level.proto'"),
                        withLevel(PROTO3 + " dependency: 'a.proto'")),
                        "test.M.a", "test.level", "level.proto", "import"),
                refused("an option on the wrong element", List.of(
                        levelOption("options { targets: TARGET_TYPE_MESSAGE }"),
                        withLevel(PROTO3 + " dependency: 'level.proto'")),
                        "test.M.a", "test.level"));
    }

    static Stream<Arguments> names() {
        String unknown = "value { name: 'UNKNOWN' number: 0 }";
        return Stream.of(
                refused("one value name in two enums of a scope", file(PROTO3,
                        "enum_type { name: 'A' " + unknown + " } enum_type { name: 'B' " + unknown + " }"),
                        "test.B.UNKNOWN", "test.A.UNKNOWN", "'test.UNKNOWN'"),
                refused("a oneof named like a field", file(PROTO3, message("oneof_decl { name: 'b' }"
                        + field("a", 1, "oneof_index: 0") + field("b", 2))), "oneof 'test.M.b'", "field"),
                refused("one name in two files", List.of(
                        file("a.proto", PROTO3, message("")), file("b.proto", PROTO3, message("")),
                        file(PROTO3 + " dependency: 'a.proto' dependency: 'b.proto'")),
                        "test.M", "a.proto", "b.proto"),
                refused("a message named like the package of an indirect import", List.of(
                        file("a.proto", PROTO3 + " package: 'test.M.inner'"),
                        file("b.proto", PROTO3 + " dependency: 'a.proto'"),
                        file(PROTO3 + " dependency: 'b.proto'", message(""))),
                        "test.M", "package", "a.proto"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("accepted")
    void isWritten(String rule, List<FileDescriptorProto> set, List<String> lines) {
        assertThat(validate(set)).contains(lines);
    }

    static Stream<Arguments> accepted() {
        return Stream.of(
                written("reserved names as identifiers in editions", file(E2023,
                        message("reserved_name: 'foo' reserved_name: 'bar'"),
                        enumType("value { name: 'A' number: 0 } reserved_name: 'B' reserved_name: 'C'")),
                        "  reserved foo, bar;", "  reserved B, C;"),
                written("reserved names as strings before editions",
                        file(PROTO3, message("reserved_name: 'bad name'")), "  reserved \"bad name\";"),
                written("aliases", file(PROTO3, enumType("value { name: 'A' number: 0 }"
                        + " value { name: 'B' number: 0 } options { allow_alias: true }")),
                        "  option allow_alias = true;", "  B = 0;"),
                written("a legacy edition that matches the syntax",
                        file("syntax: 'proto3' edition: EDITION_PROTO3"), "syntax = \"proto3\";"),
                written("edition 2026", file(E2026), "edition = \"2026\";"),
                written("a kept number in an imported file", List.of(
                        file("a.proto", PROTO3, message(field("a", 19_001))),
                        file(PROTO3 + " dependency: 'a.proto'")), "import \"a.proto\";"),
                written("an option of a publicly imported file", List.of(levelOption(""),
                        file("a.proto", PROTO3 + " dependency: 'level.proto' public_dependency: 0"),
                        withLevel(PROTO3 + " dependency: 'a.proto'")), "(.test.level) = 3"),
                written("an option of a file imported for its options", List.of(levelOption(""),
                        withLevel(E2024 + " option_dependency: 'level.proto'")),
                        "import option \"level.proto\";", "(.test.level) = 3"),
                written("a proto3 optional field whose oneof has a taken name", file(PROTO3, message(
                        "oneof_decl { name: '_a' }" + field("a", 1, "oneof_index: 0 proto3_optional: true")
                                + field("_a", 2, "json_name: 'other'"))), "  optional int32 a = 1;"),
                written("a name that breaks the style of edition 2024",
                        file(E2024, message(field("BadName", 1))), "enforce_naming_style: STYLE_LEGACY"),
                written("a nested message without a keyword in edition 2024",
                        file(E2024, message("nested_type { name: 'Inner' }")),
                        "default_symbol_visibility: EXPORT_ALL"));
    }

    private static Arguments refused(String rule, FileDescriptorProto file, String... named) {
        return refused(rule, List.of(file), named);
    }

    private static Arguments refused(String rule, List<FileDescriptorProto> set, String... named) {
        return arguments(rule, set, List.of(named));
    }

    private static Arguments written(String rule, FileDescriptorProto file, String... text) {
        return written(rule, List.of(file), text);
    }

    private static Arguments written(String rule, List<FileDescriptorProto> set, String... text) {
        return arguments(rule, set, List.of(text));
    }

    /** The text of the last file, registered with the others. */
    private static String validate(List<FileDescriptorProto> set) {
        return BinaryDescriptorValidator.validate("subject",
                FileDescriptorSet.newBuilder().addAllFile(set).build().toByteString(),
                set.getLast().getName()).entrySchemaText();
    }

    private static FileDescriptorProto file(String... parts) {
        return parts[0].contains(".proto") && !parts[0].contains("'")
                ? parse("name: '" + parts[0] + "' ", List.of(parts).subList(1, parts.length))
                : parse("name: 'main.proto' ", List.of(parts));
    }

    private static FileDescriptorProto parse(String name, List<String> parts) {
        String body = String.join(" ", parts);
        try {
            return TextFormat.parse(name + (body.contains("package:") ? "" : "package: 'test' ") + body,
                    FileDescriptorProto.class);
        } catch (TextFormat.ParseException e) {
            throw new IllegalArgumentException(name + body, e);
        }
    }

    private static String enumType(String body) {
        return "enum_type { name: 'E' " + body + " }";
    }

    private static String message(String body) {
        return "message_type { name: 'M' " + body + " }";
    }

    private static String field(String name, int number, String... more) {
        return "field { name: '" + name + "' number: " + number
                + " type: TYPE_INT32 label: LABEL_OPTIONAL " + String.join(" ", more) + " } ";
    }

    private static String nested(int depth) {
        return "message_type { name: 'M' " + "nested_type { name: 'M' ".repeat(depth - 1)
                + "} ".repeat(depth);
    }

    private static String map(String entry, String keyType) {
        return "message_type { name: 'M' field { name: 'a' number: 1 type: TYPE_MESSAGE"
                + " type_name: '.test.M." + entry + "' label: LABEL_REPEATED }"
                + " nested_type { name: '" + entry + "' options { map_entry: true }"
                + " field { name: 'key' number: 1 label: LABEL_OPTIONAL type: " + keyType + " }"
                + " field { name: 'value' number: 2 label: LABEL_OPTIONAL type: TYPE_BOOL } } }";
    }

    /** {@code level.proto}, which defines the field option {@code (test.level)}. */
    private static FileDescriptorProto levelOption(String more) {
        return file("level.proto", PROTO3 + " dependency: 'google/protobuf/descriptor.proto'",
                "extension { name: 'level' number: 50001 type: TYPE_INT32 label: LABEL_OPTIONAL"
                        + " extendee: '.google.protobuf.FieldOptions' " + more + " }");
    }

    /** A file whose message sets {@code (test.level)} to 3 on its field, as a set holds an option. */
    private static FileDescriptorProto withLevel(String header) {
        FileDescriptorProto.Builder file = file(header, message(field("a", 1))).toBuilder();
        file.getMessageTypeBuilder(0).getFieldBuilder(0).getOptionsBuilder().setUnknownFields(
                UnknownFieldSet.newBuilder().addField(50_001,
                        UnknownFieldSet.Field.newBuilder().addVarint(3).build()).build());
        return file.build();
    }
}
