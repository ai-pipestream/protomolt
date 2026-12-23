package ai.protomolt.proto.registry;

import ai.protomolt.proto.registry.FederationPeer.FederatedVersion;
import ai.protomolt.proto.registry.FederationSchemaIdentity.DecomposedBinary;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.Edition;
import com.google.protobuf.DescriptorProtos.FeatureSet;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.FileOptions;
import com.google.protobuf.JavaFeaturesProto;
import com.google.protobuf.JavaFeaturesProto.JavaFeatures;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Rendering and linking rules for binary descriptor sets: custom options survive a set that
 * carries its own {@code descriptor.proto}, message-typed options render, type names are fully
 * qualified, the schema is the entry file's import closure, and file count, import depth and
 * cycles are bounded without recursion.
 */
class BinaryDescriptorRenderingTest {

    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    private static final int LABEL_OPTION = 50000;
    private static final int RULE_OPTION = 50001;
    private static final int RATIO_OPTION = 50002;

    @Test
    void customOptionsSurviveWhenTheSetCarriesItsOwnDescriptorProto() {
        ByteString withDescriptor = optionsSet(true);
        ByteString withoutDescriptor = optionsSet(false);

        for (ByteString set : List.of(withDescriptor, withoutDescriptor)) {
            BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                    BinaryDescriptorValidator.validate("acme-m", set, "acme/m.proto");
            assertThat(validated.entrySchemaText())
                    .contains("deprecated = true")
                    .contains("(.acme.label) = \"x\\001y\"")
                    .contains("(.acme.rule) = { min: 3 }")
                    .contains("(.acme.ratio) = inf");
            assertThat(validated.renderedFiles().get("acme/opts.proto"))
                    .contains("extend .google.protobuf.FieldOptions {")
                    .contains(".acme.Rule rule = " + RULE_OPTION);
            assertThat(validated.renderedFiles()).doesNotContainKey(
                    "google/protobuf/descriptor.proto");
        }

        FederatedVersion binary = new FederatedVersion(
                "acme-m", "1", "", List.of(), BinaryDescriptorValidator
                        .validate("acme-m", withDescriptor, "acme/m.proto").artifact());
        DecomposedBinary decomposed = FederationSchemaIdentity.decomposeForTextTarget(binary);
        assertThat(decomposed.rootVersion().schemaText())
                .contains("(.acme.label) = \"x\\001y\"")
                .contains("(.acme.rule) = { min: 3 }");
        assertThat(decomposed.dependencyVersions())
                .extracting(FederatedVersion::subject)
                .containsExactly("acme/opts.proto");
    }

    @Test
    void renderedOptionTextRecompilesWithTheSameOptions() throws Exception {
        BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                BinaryDescriptorValidator.validate("acme-m", optionsSetWithoutRatio(), "acme/m.proto");

        CompiledProtos compiled = COMPILER.compile(validated.toProtoSourceSet("test"));

        FileDescriptorProto recompiled = compiled.descriptorSet().getFileList().stream()
                .filter(file -> file.getName().equals("acme/m.proto"))
                .findFirst()
                .orElseThrow();
        FieldOptions options = recompiled.getMessageType(0).getField(0).getOptions();
        assertThat(options.getDeprecated()).isTrue();
        assertThat(options.getUnknownFields().hasField(LABEL_OPTION)
                || options.getAllFields().keySet().stream()
                        .anyMatch(field -> field.getNumber() == LABEL_OPTION))
                .isTrue();
        assertThat(options.getUnknownFields().hasField(RULE_OPTION)
                || options.getAllFields().keySet().stream()
                        .anyMatch(field -> field.getNumber() == RULE_OPTION))
                .isTrue();
    }

    @Test
    void aFieldOfAnOuterTypeKeepsItsTypeWhenANestedTypeShadowsTheName() throws Exception {
        DescriptorProto outer = DescriptorProto.newBuilder()
                .setName("Outer")
                .addNestedType(DescriptorProto.newBuilder()
                        .setName("Inner")
                        .addField(stringField("nested", 1)))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("b")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".pkg.Inner"))
                .build();
        ByteString set = FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("pkg/shadow.proto")
                        .setPackage("pkg")
                        .setSyntax("proto3")
                        .addMessageType(DescriptorProto.newBuilder()
                                .setName("Inner")
                                .addField(stringField("top", 1)))
                        .addMessageType(outer))
                .build()
                .toByteString();

        BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                BinaryDescriptorValidator.validate("shadow", set, "pkg/shadow.proto");
        assertThat(validated.entrySchemaText()).contains(".pkg.Inner b = 2;");

        CompiledProtos compiled = COMPILER.compile(ProtoSourceSet.builder()
                .add("pkg/shadow.proto", validated.entrySchemaText(), "test")
                .build());
        DescriptorProto recompiledOuter = compiled.descriptorSet().getFile(0).getMessageTypeList()
                .stream()
                .filter(message -> message.getName().equals("Outer"))
                .findFirst()
                .orElseThrow();
        assertThat(recompiledOuter.getField(0).getTypeName()).isEqualTo(".pkg.Inner");
    }

    @Test
    void filesTheEntryNeverImportsAreKeptAsBytesButLeftOutOfTheSchema() {
        ByteString set = FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("stray.proto")
                        .setPackage("stray")
                        .setSyntax("proto3")
                        .addMessageType(DescriptorProto.newBuilder().setName("Stray")))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("dep.proto")
                        .setPackage("dep")
                        .setSyntax("proto3")
                        .addMessageType(DescriptorProto.newBuilder().setName("Dep")))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("entry.proto")
                        .setPackage("entry")
                        .setSyntax("proto3")
                        .addDependency("dep.proto")
                        .addMessageType(DescriptorProto.newBuilder()
                                .setName("Entry")
                                .addField(FieldDescriptorProto.newBuilder()
                                        .setName("dep")
                                        .setNumber(1)
                                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                                        .setTypeName(".dep.Dep"))))
                .build()
                .toByteString();

        BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                BinaryDescriptorValidator.validate("entry-subject", set, "entry.proto");

        assertThat(validated.linkedFiles().keySet()).containsExactly("dep.proto", "entry.proto");
        assertThat(validated.parsedSet().getFileList())
                .extracting(FileDescriptorProto::getName)
                .containsExactly("dep.proto", "entry.proto");
        assertThat(validated.renderedFiles().keySet()).containsExactly("dep.proto", "entry.proto");
        assertThat(validated.artifact().descriptorSet()).isEqualTo(set);

        DecomposedBinary decomposed = FederationSchemaIdentity.decomposeForTextTarget(
                new FederatedVersion("entry-subject", "1", "", List.of(), validated.artifact()));
        assertThat(decomposed.dependencyVersions())
                .extracting(FederatedVersion::subject)
                .containsExactly("dep.proto");
    }

    @Test
    void importChainsAreBoundedByDepthAndCyclesAreNamedWithoutRecursion() {
        assertThat(BinaryDescriptorValidator.validate(
                "chain", linearChain(BinaryDescriptorValidator.MAX_IMPORT_DEPTH), "f0.proto")
                .linkedFiles()).hasSize(BinaryDescriptorValidator.MAX_IMPORT_DEPTH);

        assertThatThrownBy(() -> BinaryDescriptorValidator.validate(
                "chain", linearChain(BinaryDescriptorValidator.MAX_IMPORT_DEPTH + 1), "f0.proto"))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining("deeper than " + BinaryDescriptorValidator.MAX_IMPORT_DEPTH);

        ByteString cycle = FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("a.proto").setSyntax("proto3").addDependency("b.proto"))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("b.proto").setSyntax("proto3").addDependency("a.proto"))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("c.proto").setSyntax("proto3").addDependency("a.proto"))
                .build()
                .toByteString();
        assertThatThrownBy(() -> BinaryDescriptorValidator.validate("cycle", cycle, "c.proto"))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining("cyclic dependency")
                .hasMessageContaining("a.proto")
                .hasMessageContaining("b.proto");
    }

    @Test
    void aSetOverTheFileLimitIsRefusedBeforeLinking() {
        FileDescriptorSet.Builder many = FileDescriptorSet.newBuilder();
        for (int i = 0; i <= BinaryDescriptorValidator.MAX_FILES; i++) {
            many.addFile(FileDescriptorProto.newBuilder()
                    .setName("f" + i + ".proto")
                    .setSyntax("proto3"));
        }
        assertThatThrownBy(() -> BinaryDescriptorValidator.validate(
                "many", many.build().toByteString(), "f0.proto"))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining("over the limit of " + BinaryDescriptorValidator.MAX_FILES);
    }

    private static FileDescriptorProto extensionRangeOptionsFile() {
        var rangeOptions = DescriptorProtos.ExtensionRangeOptions.newBuilder()
                .addDeclaration(DescriptorProtos.ExtensionRangeOptions.Declaration.newBuilder()
                        .setNumber(110)
                        .setFullName(".ranges.my_ext")
                        .setType(".ranges.MyType"))
                .setVerification(
                        DescriptorProtos.ExtensionRangeOptions.VerificationState.DECLARATION)
                .build();
        return FileDescriptorProto.newBuilder()
                .setName("ranges.proto")
                .setPackage("ranges")
                .setSyntax("proto2")
                .addMessageType(DescriptorProto.newBuilder().setName("MyType"))
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("Extensible")
                        .addExtensionRange(DescriptorProto.ExtensionRange.newBuilder()
                                .setStart(100).setEnd(201).setOptions(rangeOptions)))
                .addExtension(FieldDescriptorProto.newBuilder()
                        .setName("my_ext")
                        .setNumber(110)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".ranges.MyType")
                        .setExtendee(".ranges.Extensible"))
                .build();
    }

    @Test
    void extensionRangeOptionsArePreservedInRenderedText() throws Exception {
        var linked = com.google.protobuf.Descriptors.FileDescriptor.buildFrom(
                extensionRangeOptionsFile(),
                new com.google.protobuf.Descriptors.FileDescriptor[0]);
        assertThat(DescriptorProtoPrinter.print(linked, List.of(linked)))
                .contains("extensions 100 to 200")
                .contains("declaration = { number: 110")
                .contains(".ranges.my_ext")
                .contains("verification = DECLARATION");
    }

    @Test
    void extensionRangeOptionsAreRefusedBeforeWriting() {
        ByteString set = FileDescriptorSet.newBuilder()
                .addFile(extensionRangeOptionsFile()).build().toByteString();
        assertThatThrownBy(() -> BinaryDescriptorValidator.validate("ranges", set, "ranges.proto"))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining("extension range options");
    }

    /** Buf keeps the range declarations of descriptor.proto in the images it builds. */
    @Test
    void aSetCarryingDescriptorProtoWithRangeDeclarationsIsAccepted() throws Exception {
        FileDescriptorProto.Builder descriptorProto =
                DescriptorProtos.getDescriptor().toProto().toBuilder();
        var declaration = extensionRangeOptionsFile().getMessageType(1).getExtensionRange(0).getOptions();
        int featureSet = DescriptorProtos.FeatureSet.getDescriptor().getIndex();
        descriptorProto.getMessageTypeBuilder(featureSet).getExtensionRangeBuilder(0)
                .setOptions(declaration);
        FileDescriptorProto entry = FileDescriptorProto.newBuilder()
                .setName("labels.proto").setPackage("labels").setSyntax("proto3")
                .addDependency("google/protobuf/descriptor.proto")
                .addMessageType(DescriptorProto.newBuilder().setName("Labelled"))
                .build();
        ByteString set = FileDescriptorSet.newBuilder()
                .addFile(descriptorProto).addFile(entry).build().toByteString();

        var validated = BinaryDescriptorValidator.validate("labels", set, "labels.proto");

        assertThat(validated.artifact().descriptorSet()).isEqualTo(set);
    }

    @Test
    void undecodableExtensionRangeOptionsAreRefusedAtRender() throws Exception {
        UnknownFieldSet stray = UnknownFieldSet.newBuilder()
                .addField(9999, UnknownFieldSet.Field.newBuilder().addVarint(1).build())
                .build();
        FileDescriptorProto file = extensionRangeOptionsFile().toBuilder()
                .setMessageType(1, DescriptorProto.newBuilder().setName("Extensible")
                        .addExtensionRange(DescriptorProto.ExtensionRange.newBuilder()
                                .setStart(100).setEnd(201)
                                .setOptions(extensionRangeOptionsFile()
                                        .getMessageType(1).getExtensionRange(0).getOptions()
                                        .toBuilder().setUnknownFields(stray))))
                .build();
        var linked = com.google.protobuf.Descriptors.FileDescriptor.buildFrom(
                file,
                new com.google.protobuf.Descriptors.FileDescriptor[0]);
        assertThatThrownBy(() -> DescriptorProtoPrinter.print(linked, List.of(linked)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("do not define");
    }

    @Test
    void aLanguageFeatureTheSetDefinesIsRendered() {
        FileDescriptorProto javaFeatures = JavaFeaturesProto.getDescriptor().toProto();
        FileDescriptorProto file = javaFeatureFile()
                .addDependency(javaFeatures.getName()).build();

        // protoc --include_imports puts descriptor.proto in the set, and pb.java extends that copy.
        for (ByteString set : List.of(
                setOf(javaFeatures, file),
                setOf(DescriptorProtos.getDescriptor().toProto(), javaFeatures, file))) {
            assertThat(BinaryDescriptorValidator.validate("java", set, file.getName())
                    .entrySchemaText())
                    .contains("option features = { [pb.java]: { utf8_validation: VERIFY } };");
        }
    }

    @Test
    void anUndefinedFieldInsideAMessageOptionIsRefused() {
        FileDescriptorProto file = javaFeatureFile().build();

        assertThatThrownBy(() -> BinaryDescriptorValidator.validate(
                "java", setOf(file), file.getName()))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining(file.getName())
                .hasMessageContaining("google.protobuf.FeatureSet")
                .hasMessageContaining("does not define");
    }

    /** An editions file with a Java feature, without the import that defines the feature. */
    private static FileDescriptorProto.Builder javaFeatureFile() {
        return FileDescriptorProto.newBuilder()
                .setName("java.proto").setPackage("java")
                .setSyntax("editions").setEdition(Edition.EDITION_2023)
                .setOptions(FileOptions.newBuilder().setFeatures(FeatureSet.newBuilder()
                        .setExtension(JavaFeaturesProto.java_, JavaFeatures.newBuilder()
                                .setUtf8Validation(JavaFeatures.Utf8Validation.VERIFY).build())))
                .addMessageType(DescriptorProto.newBuilder().setName("M"));
    }

    private static ByteString setOf(FileDescriptorProto... files) {
        return FileDescriptorSet.newBuilder().addAllFile(List.of(files)).build().toByteString();
    }

    @Test
    void unknownFieldsOnRangesAndSourceInfoAreRefused() {
        UnknownFieldSet stray = UnknownFieldSet.newBuilder()
                .addField(999, UnknownFieldSet.Field.newBuilder().addVarint(1).build())
                .build();
        FileDescriptorProto base = FileDescriptorProto.newBuilder()
                .setName("ranges.proto")
                .setPackage("ranges")
                .setSyntax("proto2")
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("M")
                        .addReservedRange(DescriptorProto.ReservedRange.newBuilder()
                                .setStart(5).setEnd(6).setUnknownFields(stray)))
                .build();
        assertThatThrownBy(() -> BinaryDescriptorValidator.validate(
                "ranges", FileDescriptorSet.newBuilder().addFile(base).build().toByteString(),
                "ranges.proto"))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining("reserved range");

        FileDescriptorProto withSourceInfo = base.toBuilder()
                .setMessageType(0, DescriptorProto.newBuilder().setName("M"))
                .setSourceCodeInfo(DescriptorProtos.SourceCodeInfo.newBuilder()
                        .addLocation(DescriptorProtos.SourceCodeInfo.Location.newBuilder()
                                .addPath(4)
                                .setUnknownFields(stray)))
                .build();
        assertThatThrownBy(() -> BinaryDescriptorValidator.validate(
                "ranges",
                FileDescriptorSet.newBuilder().addFile(withSourceInfo).build().toByteString(),
                "ranges.proto"))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContaining("source location");
    }

    /** {@code f0 -> f1 -> ... -> f(n-1)}: an import chain {@code n} files deep. */
    private static ByteString linearChain(int files) {
        FileDescriptorSet.Builder chain = FileDescriptorSet.newBuilder();
        for (int i = 0; i < files; i++) {
            FileDescriptorProto.Builder file = FileDescriptorProto.newBuilder()
                    .setName("f" + i + ".proto")
                    .setSyntax("proto3");
            if (i + 1 < files) {
                file.addDependency("f" + (i + 1) + ".proto");
            }
            chain.addFile(file);
        }
        return chain.build().toByteString();
    }

    private static ByteString optionsSet(boolean includeDescriptorProto) {
        return optionsSet(includeDescriptorProto, true);
    }

    private static ByteString optionsSetWithoutRatio() {
        return optionsSet(false, false);
    }

    /**
     * {@code acme/opts.proto} declares string, message and double field options;
     * {@code acme/m.proto} sets them, with {@code deprecated}, on its one field.
     */
    private static ByteString optionsSet(boolean includeDescriptorProto, boolean withRatio) {
        FileDescriptorProto.Builder opts = FileDescriptorProto.newBuilder()
                .setName("acme/opts.proto")
                .setPackage("acme")
                .setSyntax("proto2")
                .addDependency("google/protobuf/descriptor.proto")
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("Rule")
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("min")
                                .setNumber(1)
                                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(FieldDescriptorProto.Type.TYPE_INT32)))
                .addExtension(extension("label", LABEL_OPTION,
                        FieldDescriptorProto.Type.TYPE_STRING, null))
                .addExtension(extension("rule", RULE_OPTION,
                        FieldDescriptorProto.Type.TYPE_MESSAGE, ".acme.Rule"));
        if (withRatio) {
            opts.addExtension(extension("ratio", RATIO_OPTION,
                    FieldDescriptorProto.Type.TYPE_DOUBLE, null));
        }

        UnknownFieldSet.Builder custom = UnknownFieldSet.newBuilder()
                .addField(LABEL_OPTION, UnknownFieldSet.Field.newBuilder()
                        .addLengthDelimited(ByteString.copyFromUtf8("x\u0001y"))
                        .build())
                .addField(RULE_OPTION, UnknownFieldSet.Field.newBuilder()
                        .addLengthDelimited(ByteString.copyFrom(new byte[] {0x08, 0x03}))
                        .build());
        if (withRatio) {
            custom.addField(RATIO_OPTION, UnknownFieldSet.Field.newBuilder()
                    .addFixed64(Double.doubleToRawLongBits(Double.POSITIVE_INFINITY))
                    .build());
        }
        FieldDescriptorProto annotated = stringField("a", 1).toBuilder()
                .setOptions(FieldOptions.newBuilder()
                        .setDeprecated(true)
                        .setUnknownFields(custom.build()))
                .build();
        FileDescriptorProto m = FileDescriptorProto.newBuilder()
                .setName("acme/m.proto")
                .setPackage("acme")
                .setSyntax("proto3")
                .addDependency("acme/opts.proto")
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("M")
                        .addField(annotated))
                .build();

        List<FileDescriptorProto> files = new ArrayList<>();
        if (includeDescriptorProto) {
            files.add(DescriptorProtos.getDescriptor().toProto());
        }
        files.add(opts.build());
        files.add(m);
        return FileDescriptorSet.newBuilder().addAllFile(files).build().toByteString();
    }

    private static FieldDescriptorProto extension(
            String name, int number, FieldDescriptorProto.Type type, String typeName) {
        FieldDescriptorProto.Builder ext = FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .setType(type)
                .setExtendee(".google.protobuf.FieldOptions");
        if (typeName != null) {
            ext.setTypeName(typeName);
        }
        return ext.build();
    }

    private static FieldDescriptorProto stringField(String name, int number) {
        return FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .setType(FieldDescriptorProto.Type.TYPE_STRING)
                .build();
    }
}
