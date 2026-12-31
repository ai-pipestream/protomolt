package ai.protomolt.proto.meta;

import ai.protomolt.proto.meta.testdata.Catalog;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    void mergesEveryOccurrenceOfTheRequestedOptionAndOnlyDecodesThatOption() throws Exception {
        int number = DocumentationProto.file.getNumber();
        var options = UnknownFieldSet.newBuilder()
                .mergeLengthDelimitedField(number, FileMeta.newBuilder().setOwner("team").build().toByteString())
                .mergeLengthDelimitedField(number, FileMeta.newBuilder().setLicense("MIT").build().toByteString())
                .mergeLengthDelimitedField(StabilityProto.fileStability.getNumber(), ByteString.copyFromUtf8("x"))
                .build();
        var proto = FileDescriptorProto.newBuilder().setName("mixed.proto");
        proto.getOptionsBuilder().setUnknownFields(options);
        var file = FileDescriptor.buildFrom(proto.build(), new FileDescriptor[0]);
        assertThat(DescriptorMetadata.file(file))
                .contains(FileMeta.newBuilder().setOwner("team").setLicense("MIT").build());
        assertThatThrownBy(() -> DescriptorMetadata.fileStabilityOption(file))
                .isInstanceOf(IllegalArgumentException.class)
                .hasCauseInstanceOf(InvalidProtocolBufferException.class);
    }

    @Test
    void preservesAbsenceForAnEmptySchema() throws Exception {
        var file = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder().setName("empty.proto").build(),
                new FileDescriptor[0]);
        assertThat(DescriptorMetadata.file(file)).isEmpty();
        assertThat(DocumentationCoverage.measure(file)).isEqualTo(new DocumentationCoverage(0, 0, 0, 0, 0, 0));
    }
}
