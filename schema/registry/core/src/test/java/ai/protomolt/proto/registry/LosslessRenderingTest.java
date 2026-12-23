package ai.protomolt.proto.registry;

import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.Edition;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumValueDescriptorProto;
import com.google.protobuf.DescriptorProtos.ExtensionRangeOptions;
import com.google.protobuf.DescriptorProtos.FeatureSet;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.FileOptions;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.DescriptorProtos.OneofDescriptorProto;
import com.google.protobuf.DescriptorProtos.SymbolVisibility;
import com.google.protobuf.DescriptorProtos.UninterpretedOption;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.JavaFeaturesProto;
import com.google.protobuf.JavaFeaturesProto.JavaFeatures;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code .proto} text derived from a binary descriptor set holds everything the set says, or
 * the registration is refused. Nothing is left out without an error.
 */
class LosslessRenderingTest {

    private static final int RULE_OPTION = 50_001;
    private static final int LEVEL_OPTION = 50_002;

    @Test
    void anExplicitDefaultInAnEditionsFileIsRendered() {
        FileDescriptorProto file = editions("ed/defaults.proto", Edition.EDITION_2023)
                .addMessageType(message("M", string("s", 1).setDefaultValue("abc")))
                .build();

        assertThat(render(file)).contains("string s = 1 [default = \"abc\"];");
    }

    @Test
    void anExplicitDefaultInAProto3FileIsRefused() {
        FileDescriptorProto file = proto3("p3/defaults.proto")
                .addMessageType(message("M", string("s", 1).setDefaultValue("abc")))
                .build();

        assertRefused(file, "test.M.s", "default value");
    }

    /** A descriptor stores a bytes default escaped, but nothing checks that a quote in it is. */
    @Test
    void aBytesDefaultStaysInsideItsLiteral() {
        assertThat(renderBytesDefault("a\", deprecated = true, json_name = \"x"))
                .contains("bytes f = 1 [default = \"a\\\", deprecated = true, json_name = \\\"x\"];");
        assertThat(renderBytesDefault("\\000\\377\\\"\\\\\\n"))
                .contains("bytes f = 1 [default = \"\\000\\377\\\"\\\\\\n\"];");
        assertThat(renderBytesDefault("\\x41'\u00e9"))
                .contains("bytes f = 1 [default = \"A'\\303\\251\"];");
    }

    private static String renderBytesDefault(String stored) {
        return renderDefault(Type.TYPE_BYTES, stored);
    }

    private static String renderDefault(Type type, String stored) {
        return render(FileDescriptorProto.newBuilder()
                .setName("p2/defaults.proto").setPackage("test").setSyntax("proto2")
                .addMessageType(message("M", FieldDescriptorProto.newBuilder()
                        .setName("f").setNumber(1).setLabel(Label.LABEL_OPTIONAL)
                        .setType(type).setDefaultValue(stored)))
                .build());
    }

    @Test
    void aDefaultIsWrittenAsTheValueTheFieldHas() {
        String[][] cases = {
                {"TYPE_BOOL", "true, deprecated = true", "false"}, {"TYPE_BOOL", "TRUE", "true"},
                {"TYPE_BOOL", "yes", "false"}, {"TYPE_BOOL", "true", "true"},
                {"TYPE_DOUBLE", "Infinity", "inf"}, {"TYPE_DOUBLE", "-inf", "-inf"},
                {"TYPE_DOUBLE", "NaN", "nan"}, {"TYPE_DOUBLE", "1.5d", "1.5"},
                {"TYPE_DOUBLE", "0x1.8p1", "3.0"}, {"TYPE_FLOAT", "0.1f", "0.1"},
                {"TYPE_FLOAT", "inf", "inf"}, {"TYPE_INT32", "+5", "5"}, {"TYPE_INT32", "010", "8"},
                {"TYPE_SINT64", "-0x10", "-16"}, {"TYPE_UINT32", "4294967295", "4294967295"},
                {"TYPE_UINT64", "18446744073709551615", "18446744073709551615"}};
        for (String[] one : cases) {
            assertThat(renderDefault(Type.valueOf(one[0]), one[1]))
                    .as(one[0] + " " + one[1]).contains(" f = 1 [default = " + one[2] + "];");
        }
    }

    @Test
    void aMapEntryThatSaysMoreThanItsTypesIsRefused() {
        assertThat(render(mapField(entry()))).contains("map<string, string> props = 1;");
        // The compiler copies the features of an editions map field to its key and value.
        FieldOptions.Builder features = FieldOptions.newBuilder().setFeatures(FeatureSet.newBuilder()
                .setUtf8Validation(FeatureSet.Utf8Validation.NONE));
        DescriptorProto.Builder copied = entry();
        copied.getFieldBuilderList().forEach(part -> part.setOptions(features));
        FileDescriptorProto.Builder editions = mapField(copied).toBuilder()
                .setSyntax("editions").setEdition(Edition.EDITION_2023);
        editions.getMessageTypeBuilder(0).getFieldBuilder(0).setOptions(features);
        assertThat(render(editions.build())).contains("map<string, string> props = 1 [features = ");

        DescriptorProto.Builder deprecated = entry();
        deprecated.getFieldBuilder(1).setOptions(FieldOptions.newBuilder().setDeprecated(true));
        assertRefused(mapField(deprecated), "test.M.PropsEntry", "more than a key and a value type");
        assertRefused(mapField(entry().addReservedName("old")), "test.M.PropsEntry");
        assertRefused(proto3("m/orphan.proto").addMessageType(message("M", string("s", 1))
                .addNestedType(entry())).build(), "test.M.PropsEntry", "belongs to no map field");
    }

    @Test
    void anEmptyOneofOrRangeIsRefused() {
        assertRefused(proto3("e/oneof.proto").addMessageType(message("M", string("s", 1))
                .addOneofDecl(OneofDescriptorProto.newBuilder().setName("choice"))).build(),
                "test.M.choice", "has no fields");
        assertRefused(proto3("e/reserved.proto").addMessageType(message("M", string("s", 1))
                .addReservedRange(DescriptorProto.ReservedRange.newBuilder().setStart(5).setEnd(5))).build(),
                "'test.M'", "starts at 5", "empty");
        assertRefused(editions("e/extensions.proto", Edition.EDITION_2023).addMessageType(message("M")
                .addExtensionRange(DescriptorProto.ExtensionRange.newBuilder().setStart(5).setEnd(5))).build(),
                "'test.M'", "starts at 5", "empty");
    }

    private static DescriptorProto.Builder entry() {
        return message("PropsEntry", string("key", 1), string("value", 2))
                .setOptions(MessageOptions.newBuilder().setMapEntry(true));
    }

    private static FileDescriptorProto mapField(DescriptorProto.Builder entry) {
        return proto3("m/map.proto").addMessageType(message("M",
                reference("props", 1, ".test.M.PropsEntry").setLabel(Label.LABEL_REPEATED))
                .addNestedType(entry)).build();
    }

    /** A registration refuses such a range, because the text compiler would drop its options. */
    @Test
    void theOptionsOfAnExtensionRangeAreRendered() throws Exception {
        FileDescriptorProto file = editions("ed/ranges.proto", Edition.EDITION_2023)
                .addMessageType(message("M").addExtensionRange(DescriptorProto.ExtensionRange.newBuilder()
                        .setStart(100).setEnd(200)
                        .setOptions(ExtensionRangeOptions.newBuilder()
                                .setVerification(ExtensionRangeOptions.VerificationState.DECLARATION)
                                .addDeclaration(ExtensionRangeOptions.Declaration.newBuilder()
                                        .setNumber(100).setFullName(".test.ext").setType(".test.M")))))
                .build();

        assertRefused(file, "extension range options", "ed/ranges.proto");
        assertThat(print(file)).contains("extensions 100 to 199 [")
                .contains("verification = DECLARATION")
                .contains("declaration = { number: 100, full_name: \".test.ext\", type: \".test.M\" }");
    }

    @Test
    void anUndefinedOptionOfAnExtensionRangeIsRefused() {
        FileDescriptorProto file = editions("ed/range_option.proto", Edition.EDITION_2023)
                .addMessageType(message("M").addExtensionRange(DescriptorProto.ExtensionRange.newBuilder()
                        .setStart(100).setEnd(200)
                        .setOptions(ExtensionRangeOptions.newBuilder().setUnknownFields(varint(51_234, 7)))))
                .build();

        assertRefused(file, "extension range options", "ed/range_option.proto");
        assertThatThrownBy(() -> print(file))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContainingAll("google.protobuf.ExtensionRangeOptions", "do not define");
    }

    @Test
    void aDelimitedEditionsFieldIsRefused() {
        FileDescriptorProto file = editions("ed/delimited.proto", Edition.EDITION_2023)
                .addMessageType(message("Sub", string("s", 1)))
                .addMessageType(message("M",
                        string("kept", 1),
                        reference("lost", 2, ".test.Sub").setOptions(FieldOptions.newBuilder()
                                .setFeatures(delimited()))))
                .build();

        assertRefused(file, "lost", "delimited message encoding");
    }

    @Test
    void aFieldDelimitedByItsFilesFeaturesIsRefused() {
        FileDescriptorProto file = editions("ed/file_delimited.proto", Edition.EDITION_2023)
                .setOptions(FileOptions.newBuilder().setFeatures(delimited()))
                .addMessageType(message("Sub", string("s", 1)))
                .addMessageType(message("M", reference("lost", 2, ".test.Sub")))
                .build();

        assertRefused(file, "lost", "delimited message encoding");
    }

    @Test
    void anOptionNoFileOfTheSetDefinesIsRefused() {
        FileDescriptorProto file = proto3("o/undefined.proto")
                .addMessageType(message("M", string("s", 1).setOptions(FieldOptions.newBuilder()
                        .setUnknownFields(varint(51_234, 7)))))
                .build();

        assertRefused(file, "google.protobuf.FieldOptions", "do not define");
    }

    @Test
    void anUninterpretedOptionIsRefusedInEveryOptionsMessage() {
        UninterpretedOption option = UninterpretedOption.newBuilder()
                .addName(UninterpretedOption.NamePart.newBuilder()
                        .setNamePart("my_custom_thing").setIsExtension(false))
                .setIdentifierValue("hello")
                .build();
        FileDescriptorProto onField = proto3("o/field.proto")
                .addMessageType(message("M", string("s", 1).setOptions(
                        FieldOptions.newBuilder().addUninterpretedOption(option))))
                .build();
        FileDescriptorProto onFile = proto3("o/file.proto")
                .setOptions(FileOptions.newBuilder().addUninterpretedOption(option))
                .addMessageType(message("M", string("s", 1)))
                .build();
        FileDescriptorProto onMessage = proto3("o/message.proto")
                .addMessageType(message("M", string("s", 1)).setOptions(
                        MessageOptions.newBuilder().addUninterpretedOption(option)))
                .build();

        assertRefused(onField, "google.protobuf.FieldOptions", "uninterpreted");
        assertRefused(onFile, "google.protobuf.FileOptions", "uninterpreted");
        assertRefused(onMessage, "google.protobuf.MessageOptions", "uninterpreted");
    }

    @Test
    void anUndefinedFieldInsideAMessageOptionIsRefused() {
        ByteString rule = UnknownFieldSet.newBuilder()
                .addField(1, UnknownFieldSet.Field.newBuilder().addVarint(3).build())
                .addField(9, UnknownFieldSet.Field.newBuilder().addVarint(1).build())
                .build()
                .toByteString();

        assertThatThrownBy(() -> validate(optionDefinitions(), withOption(
                UnknownFieldSet.newBuilder().addField(RULE_OPTION, UnknownFieldSet.Field.newBuilder()
                        .addLengthDelimited(rule).build()).build())))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining("test.Rule")
                .hasMessageContaining("does not define");
    }

    @Test
    void aLanguageFeatureTheSetDefinesIsRendered() {
        FileDescriptorProto javaFeatures = JavaFeaturesProto.getDescriptor().toProto();
        FileDescriptorProto file = editions("ed/java.proto", Edition.EDITION_2023)
                .addDependency(javaFeatures.getName())
                .setOptions(FileOptions.newBuilder().setFeatures(FeatureSet.newBuilder()
                        .setExtension(JavaFeaturesProto.java_, JavaFeatures.newBuilder()
                                .setUtf8Validation(JavaFeatures.Utf8Validation.VERIFY).build())))
                .addMessageType(message("M", string("s", 1)))
                .build();
        String rendered = "option features = { [pb.java]: { utf8_validation: VERIFY } };";

        assertThat(validate(javaFeatures, file)).contains(rendered);
        // protoc --include_imports puts descriptor.proto in the set, and pb.java extends that copy.
        assertThat(validate(DescriptorProtos.getDescriptor().toProto(), javaFeatures, file))
                .contains(rendered);
    }

    @Test
    void anEnumOptionValueTheEnumDoesNotNameIsRefused() {
        assertThat(validate(optionDefinitions(), withOption(varint(LEVEL_OPTION, 1))))
                .contains("(.test.level) = LEVEL_HIGH");

        assertThatThrownBy(() -> validate(optionDefinitions(), withOption(varint(LEVEL_OPTION, 7))))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining("test.level")
                .hasMessageContaining("test.Level");
    }

    @Test
    void symbolVisibilityAndOptionImportsAreRendered() {
        FileDescriptorProto file = editions("ed/visibility.proto", Edition.EDITION_2024)
                .addOptionDependency("ed/options.proto")
                .addMessageType(message("Shared", string("s", 1))
                        .setVisibility(SymbolVisibility.VISIBILITY_EXPORT))
                .addMessageType(message("Internal", string("s", 1))
                        .setVisibility(SymbolVisibility.VISIBILITY_LOCAL))
                .addEnumType(level().setVisibility(SymbolVisibility.VISIBILITY_LOCAL))
                .build();

        FileDescriptorProto options = editions("ed/options.proto", Edition.EDITION_2024).build();

        assertRefused(file, "ed/options.proto", "missing");
        assertThat(validate(options, file))
                .contains("import option \"ed/options.proto\";")
                .contains("export message Shared {")
                .contains("local message Internal {")
                .contains("local enum Level {");
    }

    private static void assertRefused(FileDescriptorProto file, String... named) {
        assertThatThrownBy(() -> render(file))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContainingAll(named);
    }

    private static String render(FileDescriptorProto file) {
        return validate(file);
    }

    /** The derived text of a file without imports, printed without registering it. */
    private static String print(FileDescriptorProto file) throws DescriptorValidationException {
        FileDescriptor linked = FileDescriptor.buildFrom(file, new FileDescriptor[0]);
        return DescriptorProtoPrinter.print(linked, List.of(linked));
    }

    /** The derived text of the last file, registered with the others as its imports. */
    private static String validate(FileDescriptorProto... files) {
        FileDescriptorSet.Builder set = FileDescriptorSet.newBuilder();
        for (FileDescriptorProto file : files) {
            set.addFile(file);
        }
        return BinaryDescriptorValidator.validate(
                "subject", set.build().toByteString(), files[files.length - 1].getName())
                .entrySchemaText();
    }

    private static FileDescriptorProto optionDefinitions() {
        return proto3("o/definitions.proto")
                .addDependency("google/protobuf/descriptor.proto")
                .addMessageType(message("Rule", FieldDescriptorProto.newBuilder()
                        .setName("min").setNumber(1)
                        .setLabel(Label.LABEL_OPTIONAL).setType(Type.TYPE_INT32)))
                .addEnumType(level())
                .addExtension(reference("rule", RULE_OPTION, ".test.Rule")
                        .setExtendee(".google.protobuf.FieldOptions"))
                .addExtension(FieldDescriptorProto.newBuilder()
                        .setName("level").setNumber(LEVEL_OPTION)
                        .setLabel(Label.LABEL_OPTIONAL).setType(Type.TYPE_ENUM)
                        .setTypeName(".test.Level")
                        .setExtendee(".google.protobuf.FieldOptions"))
                .build();
    }

    private static FileDescriptorProto withOption(UnknownFieldSet option) {
        return proto3("o/used.proto")
                .addDependency("o/definitions.proto")
                .addMessageType(message("M", string("s", 1).setOptions(
                        FieldOptions.newBuilder().setUnknownFields(option))))
                .build();
    }

    private static UnknownFieldSet varint(int number, long value) {
        return UnknownFieldSet.newBuilder()
                .addField(number, UnknownFieldSet.Field.newBuilder().addVarint(value).build())
                .build();
    }

    private static FeatureSet delimited() {
        return FeatureSet.newBuilder()
                .setMessageEncoding(FeatureSet.MessageEncoding.DELIMITED)
                .build();
    }

    private static FileDescriptorProto.Builder editions(String name, Edition edition) {
        return FileDescriptorProto.newBuilder()
                .setName(name).setPackage("test").setSyntax("editions").setEdition(edition);
    }

    private static FileDescriptorProto.Builder proto3(String name) {
        return FileDescriptorProto.newBuilder()
                .setName(name).setPackage("test").setSyntax("proto3");
    }

    private static DescriptorProto.Builder message(
            String name, FieldDescriptorProto.Builder... fields) {
        DescriptorProto.Builder message = DescriptorProto.newBuilder().setName(name);
        for (FieldDescriptorProto.Builder field : fields) {
            message.addField(field);
        }
        return message;
    }

    private static EnumDescriptorProto.Builder level() {
        return EnumDescriptorProto.newBuilder().setName("Level")
                .addValue(EnumValueDescriptorProto.newBuilder()
                        .setName("LEVEL_UNSPECIFIED").setNumber(0))
                .addValue(EnumValueDescriptorProto.newBuilder()
                        .setName("LEVEL_HIGH").setNumber(1));
    }

    private static FieldDescriptorProto.Builder string(String name, int number) {
        return FieldDescriptorProto.newBuilder().setName(name).setNumber(number)
                .setLabel(Label.LABEL_OPTIONAL).setType(Type.TYPE_STRING);
    }

    private static FieldDescriptorProto.Builder reference(String name, int number, String type) {
        return FieldDescriptorProto.newBuilder().setName(name).setNumber(number)
                .setLabel(Label.LABEL_OPTIONAL).setType(Type.TYPE_MESSAGE).setTypeName(type);
    }
}
