package ai.protomolt.proto.meta;

import ai.protomolt.proto.meta.testdata.Catalog;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DocumentationCoverageTest {
    @Test
    void countsDeclaredFieldsMessagesAndEnumValuesWithoutFollowingReferences() throws Exception {
        var file = Catalog.getDescriptor().getFile();
        verifyCatalog(file);

        var raw = FileDescriptorProto.parseFrom(file.toProto().toByteString());
        var unregistered = FileDescriptor.buildFrom(raw, file.getDependencies().toArray(FileDescriptor[]::new));
        assertThat(unregistered.getOptions().hasExtension(DocumentationProto.file)).isFalse();
        assertThat(unregistered.getEnumTypes().getFirst().getValues().getLast().getOptions()
                .hasExtension(DocumentationProto.enumValue)).isFalse();
        verifyCatalog(unregistered);
    }

    private static void verifyCatalog(FileDescriptor file) {
        var meta = DescriptorMetadata.file(file).orElseThrow();
        assertThat(meta.getOwner()).isEqualTo("catalog");
        assertThat(meta.getLicense()).isEqualTo("Apache-2.0");
        assertThat(meta.getVersionNotes()).isEqualTo("Added status");
        var status = file.findMessageTypeByName("Catalog").findNestedTypeByName("Entry").findEnumTypeByName("Status");
        assertThat(DescriptorMetadata.enumValue(status.getValues().getFirst())).isEmpty();
        assertThat(DescriptorMetadata.enumValue(status.getValues().getLast()).orElseThrow().getDescription())
                .isEqualTo("Available");
        var coverage = DocumentationCoverage.measure(file);
        assertThat(coverage).isEqualTo(new DocumentationCoverage(2, 1, 3, 1, 4, 2));
        assertThat(coverage.total()).isEqualTo(9);
        assertThat(coverage.documented()).isEqualTo(4);
    }

    @Test
    void preservesAbsenceForAnEmptySchema() throws Exception {
        var file = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder().setName("empty.proto").build(),
                new FileDescriptor[0]);
        assertThat(DescriptorMetadata.file(file)).isEmpty();
        assertThat(DocumentationCoverage.measure(file)).isEqualTo(new DocumentationCoverage(0, 0, 0, 0, 0, 0));
    }
}
