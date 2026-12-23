package ai.protomolt.proto.registry;

import ai.protomolt.proto.registry.BinaryDescriptorValidator.ValidatedDescriptorSet;
import ai.protomolt.proto.registry.FederationPeer.FederatedReference;
import ai.protomolt.proto.registry.FederationPeer.FederatedVersion;
import ai.protomolt.proto.registry.FederationSchemaIdentity.DecomposedBinary;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.Edition;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.FileOptions;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A file imported with {@code import option} belongs to the import closure like any other: the
 * text of the importing file names it, so it has to travel with it.
 */
class OptionImportClosureTest {

    private static final String DEFINITIONS = "opt/defs.proto";
    private static final String ENTRY = "opt/main.proto";

    @Test
    void theSetIsAcceptedWithoutNamingItsEntryFile() {
        ValidatedDescriptorSet validated = BinaryDescriptorValidator.validate("subject", set(), "");

        assertThat(validated.artifact().entryFile()).isEqualTo(ENTRY);
        assertThat(validated.renderedFiles()).containsOnlyKeys(DEFINITIONS, ENTRY);
        assertThat(validated.entrySchemaText())
                .contains("import option \"" + DEFINITIONS + "\";")
                .contains("option (.opt.owner) = \"team\";");
    }

    @Test
    void aTextTargetGetsTheFileAsAReference() {
        ValidatedDescriptorSet validated = BinaryDescriptorValidator.validate("subject", set(), ENTRY);

        DecomposedBinary decomposed = FederationSchemaIdentity.decomposeForTextTarget(
                new FederatedVersion("subject", "1", "", List.of(), validated.artifact()));

        assertThat(decomposed.dependencyVersions()).extracting(FederatedVersion::subject)
                .containsExactly(DEFINITIONS);
        assertThat(decomposed.rootVersion().references()).extracting(FederatedReference::name)
                .containsExactly(DEFINITIONS);
    }

    @Test
    void aMavenArtifactCarriesTheFile() {
        try (InMemorySchemaRegistryStore store = new InMemorySchemaRegistryStore()) {
            store.registerDescriptorSet(DescriptorRegistrationRequest.of("subject", set()));

            assertThat(MavenDescriptorArtifact.fromSubject(
                    store, new MavenCoordinate("com.example", "options", "1.0.0"), "subject")
                    .protoFiles()).containsOnlyKeys(DEFINITIONS, ENTRY);
        }
    }

    /**
     * protoc leaves the option imports of an imported file out of the set. Nothing can write that
     * file then, so the refusal says how to get a complete set.
     */
    @Test
    void aSetWithoutTheOptionImportOfAnImportedFileIsRefusedWithTheRemedy() {
        ByteString incomplete = FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("dep.proto").setSyntax("editions").setEdition(Edition.EDITION_2024)
                        .addOptionDependency(DEFINITIONS))
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("main.proto").setSyntax("proto3").addDependency("dep.proto"))
                .build().toByteString();

        assertThatThrownBy(() -> BinaryDescriptorValidator.validate("subject", incomplete, ""))
                .isInstanceOf(InvalidSchemaException.class)
                .hasMessageContainingAll(DEFINITIONS, "name 'dep.proto' on its command line too");
    }

    /** What {@code protoc --include_imports} writes for a file that uses one imported option. */
    private static ByteString set() {
        FileDescriptorProto definitions = FileDescriptorProto.newBuilder()
                .setName(DEFINITIONS).setPackage("opt").setSyntax("proto3")
                .addDependency("google/protobuf/descriptor.proto")
                .addExtension(FieldDescriptorProto.newBuilder()
                        .setName("owner").setNumber(50_001)
                        .setExtendee(".google.protobuf.FileOptions")
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING))
                .build();
        FileDescriptorProto entry = FileDescriptorProto.newBuilder()
                .setName(ENTRY).setPackage("opt").setSyntax("editions").setEdition(Edition.EDITION_2024)
                .addOptionDependency(DEFINITIONS)
                .setOptions(FileOptions.newBuilder().setUnknownFields(UnknownFieldSet.newBuilder()
                        .addField(50_001, UnknownFieldSet.Field.newBuilder()
                                .addLengthDelimited(ByteString.copyFromUtf8("team")).build())
                        .build()))
                .addMessageType(DescriptorProto.newBuilder().setName("M"))
                .build();
        return FileDescriptorSet.newBuilder().addFile(definitions).addFile(entry).build()
                .toByteString();
    }
}
