package ai.protomolt.proto.sources;

import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A custom option keeps its value, and leaves the known option of the same name alone, when it is
 * called like an option {@code protoc} knows. Every expected value is the one of protoc 37.1.
 */
class CustomOptionNameTest {

    private final ProtoSourceCompiler compiler = new ProtoSourceCompiler();

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "none", value = {
            "[default = \"y\", (default) = \"x\"]             | y    | none",
            "[(default) = \"x\", default = \"y\"]             | y    | none",
            "[ /* ( */ ( default /* ) */ ) = \"x\"]           | none | none",
            "[(default) = \"x\", json_name = \"J\"]           | none | J",
            "[json_name = \"J\", (default) = \"x\"]           | none | J"})
    void aDefaultAndACustomOptionOfThatNameAreBothRead(String options, String expected, String jsonName)
            throws Exception {
        for (String type : new String[] {"string", "bytes"}) {
            FieldDescriptorProto field = field("package p.q;", "", type, options);

            assertThat(field.hasDefaultValue() ? field.getDefaultValue() : null).isEqualTo(expected);
            assertThat(field.hasJsonName() ? field.getJsonName() : null).isEqualTo(jsonName);
            assertThat(text(field.getOptions(), 50001)).isEqualTo("x");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "[(json_name) = \"x\"]", "[(json_name) = \"x\", json_name = \"J\"]",
            "[json_name = \"J\", (json_name) = \"x\"]", "[deprecated = true, (json_name) = \"x\"]"})
    void aJsonNameAndACustomOptionOfThatNameAreBothRead(String options) throws Exception {
        FieldDescriptorProto field = field("", "", "string", options);

        assertThat(field.getJsonName()).isEqualTo(options.contains("\"J\"") ? "J" : "");
        assertThat(text(field.getOptions(), 50002)).isEqualTo("x");
        assertThat(field.getOptions().getDeprecated()).isEqualTo(options.contains("deprecated"));
    }

    @Test
    void aNumberFieldKeepsItsDefault() throws Exception {
        FieldDescriptorProto field = field("package p;", "", "int32", "[(default) = \"7\", default = 5]");

        assertThat(field.getDefaultValue()).isEqualTo("5");
        assertThat(text(field.getOptions(), 50001)).isEqualTo("7");
        assertThat(field("package p;", "", "int32", "[(default) = \"7\"]").hasDefaultValue()).isFalse();
    }

    @Test
    void aCustomOptionNamedLikeOneOfTheDescriptorFileIsNotThatOption() throws Exception {
        FieldOptions options = field("package p;", "", "string", "[(weak) = \"x\", (lazy) = true]").getOptions();

        assertThat(options.getUnknownFields().asMap()).containsOnlyKeys(50003, 50004);
        assertThat(options.hasWeak() || options.hasLazy()).isFalse();
        assertThat(text(options, 50003)).isEqualTo("x");

        FileDescriptorProto file = file("package p;", """
                option (java_package) = "custom";
                option java_package = "known";
                extend google.protobuf.FileOptions { optional string java_package = 50001; }
                """, "string", "");
        assertThat(file.getOptions().getJavaPackage()).isEqualTo("known");
        assertThat(file.getOptions().getUnknownFields().getField(50001).getLengthDelimitedList())
                .containsExactly(ByteString.copyFromUtf8("custom"));
    }

    @ParameterizedTest
    @CsvSource({"package a.b.c;, a.b.c, own", "package a.b.c;, a.b, outer", "package a.b.c;, '', root", "'', '', root"})
    void theExtensionOfTheNearestPackageIsMeant(String packageLine, String extensionPackage, String value)
            throws Exception {
        String packageDeclaration = extensionPackage.isEmpty() ? "" : "package " + extensionPackage + ";";
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add("ext.proto", "syntax = \"proto2\";" + packageDeclaration + """
                        import "google/protobuf/descriptor.proto";
                        extend google.protobuf.FieldOptions { optional string default = 50009; }
                        """, "test")
                .add("m.proto", "syntax = \"proto2\";" + packageLine + """
                        import "ext.proto";
                        message M { optional string f = 1 [default = "d", (default) = "%s"]; }
                        """.formatted(value), "test")
                .build();

        FieldDescriptorProto field = compiler.compile(sources).descriptorFor("m.proto").orElseThrow()
                .findMessageTypeByName("M").findFieldByName("f").toProto();

        assertThat(field.getDefaultValue()).isEqualTo("d");
        assertThat(text(field.getOptions(), 50009)).isEqualTo(value);
    }

    @ParameterizedTest
    @ValueSource(strings = {"(lazy)", "(.lazy)"})
    void anOptionWithoutAPackageIsRefusedWhenItCannotBeToldFromTheKnownOne(String name) {
        assertThatThrownBy(() -> withoutPackage("FieldOptions", "optional string f = 1 [" + name + " = true];"))
                .isInstanceOf(ProtoCompilationException.class)
                .hasMessageContainingAll("(lazy)", "m.proto", "declare it in a package");
    }

    @Test
    void anOptionWithoutAPackageIsReadWhereNoKnownOneHasItsName() throws Exception {
        assertThat(withoutPackage("FileOptions", "} option (lazy) = true; message N {")
                .getOptions().getUnknownFields().hasField(50001)).isTrue();
        FieldOptions known = withoutPackage("FieldOptions", "optional M f = 1 [lazy = true];")
                .getMessageType(0).getField(0).getOptions();
        assertThat(known.getLazy()).isTrue();
        assertThat(known.getUnknownFields().asMap()).isEmpty();
    }

    @Test
    void aPartOfACustomOptionIsSetInBothLinkingPaths() throws Exception {
        for (String iriImport : new String[] {"", "import \"https://example.org/other.proto\";\n"}) {
            FieldDescriptorProto field = field("package p;", iriImport, "string",
                    "[(ctype).text = \"t\", default = \"y\", (ctype).list = \"l\"]");

            assertThat(field.getDefaultValue()).isEqualTo("y");
            assertThat(UnknownFieldSet.parseFrom(field.getOptions().getUnknownFields().getField(50005)
                    .getLengthDelimitedList().getFirst()).asMap()).containsOnlyKeys(1, 2);
        }
    }

    @Test
    void aMethodMayTakeAMessageWithSuchAName() throws Exception {
        FileDescriptorProto file = file("package p;", """
                message packed {} message jstype {}
                service S { rpc option (packed) returns (jstype); rpc Do(jstype) returns (stream packed); }
                """, "string", "");

        assertThat(file.getService(0).getMethodList()).extracting(method -> method.getInputType() + method.getOutputType())
                .containsExactly(".p.packed.p.jstype", ".p.jstype.p.packed");
    }

    @ParameterizedTest
    @ValueSource(strings = {"[(default) = \"x\"]", "[(packed) = true]", "[(json_name) = \"x\"]"})
    void anOptionNoFileDeclaresIsRefused(String options) {
        assertThatThrownBy(() -> compiler.compile(ProtoSourceSet.builder().add("m.proto", """
                syntax = "proto2";
                import "google/protobuf/descriptor.proto";
                message M { optional string f = 1 %s; }
                """.formatted(options), "test").build()))
                .isInstanceOf(ProtoCompilationException.class).hasMessageContaining("unable to resolve option");
    }

    private FileDescriptorProto withoutPackage(String extended, String body) throws ProtoCompilationException {
        return compiler.compile(ProtoSourceSet.builder().add("m.proto", """
                syntax = "proto2";
                import "google/protobuf/descriptor.proto";
                extend google.protobuf.%s { optional bool lazy = 50001; }
                message M { %s }
                """.formatted(extended, body), "test").build()).descriptorFor("m.proto").orElseThrow().toProto();
    }

    private FieldDescriptorProto field(String packageLine, String header, String type, String options)
            throws ProtoCompilationException {
        return file(packageLine, header, type, options).getMessageTypeList().stream()
                .filter(message -> message.getName().equals("M")).findFirst().orElseThrow().getField(0);
    }

    private FileDescriptorProto file(String packageLine, String header, String type, String options)
            throws ProtoCompilationException {
        ProtoSourceSet.Builder sources = ProtoSourceSet.builder();
        if (header.contains("://")) {
            sources.add("https://example.org/other.proto", "syntax = \"proto2\";", "test");
        }
        String source = "syntax = \"proto2\";\n" + packageLine + "import \"google/protobuf/descriptor.proto\";\n" + header + """
                message Extra { optional string text = 1; repeated string list = 2; }
                extend google.protobuf.FieldOptions {
                  optional string default = 50001;
                  optional string json_name = 50002;
                  optional string weak = 50003;
                  optional bool lazy = 50004;
                  optional Extra ctype = 50005;
                }
                message M { optional %s f = 1 %s; }
                """.formatted(type, options);
        return compiler.compile(sources.add("m.proto", source, "test").build())
                .descriptorFor("m.proto").orElseThrow().toProto();
    }

    private static String text(FieldOptions options, int number) {
        return options.getUnknownFields().getField(number).getLengthDelimitedList().getFirst().toStringUtf8();
    }
}
