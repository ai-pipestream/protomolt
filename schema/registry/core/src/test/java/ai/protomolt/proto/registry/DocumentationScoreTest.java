package ai.protomolt.proto.registry;

import ai.protomolt.proto.meta.DocumentationProto;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DocumentationScoreTest {
    @Test
    void componentsAreBoundedAndCoverageRoundsDown() {
        assertThat(new DocumentationScore(0, 0, false, false, false, 0).total()).isZero();
        assertThat(new DocumentationScore(2, 7, false, false, false, 0).coveragePoints()).isEqualTo(17);
        var perfect = new DocumentationScore(Integer.MAX_VALUE, Integer.MAX_VALUE,
                true, true, true, Integer.MAX_VALUE);
        assertThat(perfect.coveragePoints()).isEqualTo(60);
        assertThat(perfect.metadataPoints()).isEqualTo(30);
        assertThat(perfect.reusePoints()).isEqualTo(10);
        assertThat(perfect.total()).isEqualTo(100);
    }

    @Test
    void unrelatedExtensionsMayUseTheSameNumbersInAnIndependentSchema() throws Exception {
        String schema = """
                syntax = "proto3";
                package other;
                import "google/protobuf/descriptor.proto";
                extend google.protobuf.FileOptions { string label = 59100563; }
                extend google.protobuf.MessageOptions { string title = 59100492; }
                option (other.label) = "unrelated";
                message Entry { option (other.title) = "external"; }
                """;
        try (var store = new InMemorySchemaRegistryStore(null)) {
            var text = store.register("other.proto", schema, List.of());
            assertThat(text.documentationScore()).contains(new DocumentationScore(0, 1, false, false, false, 0));
            var sources = StoredSchemaSources.resolve(store, text);
            var bytes = new ProtoSourceCompiler().compile(sources.sources()).descriptorSet().toByteString();
            var binary = store.registerDescriptorSet(
                    new DescriptorRegistrationRequest("other", bytes, "other.proto", "independent"));
            assertThat(binary.schema().documentationScore()).isEqualTo(text.documentationScore());
            assertThat(binary.descriptorSet()).isEqualTo(bytes);
        }
    }

    @Test
    void malformedBinaryFileOptionLeavesNoVersionOrReservedId() {
        var file = FileDescriptorProto.newBuilder().setName("bad.proto").setSyntax("proto3");
        var truncated = ByteString.copyFrom(new byte[] {10, 2, 65});
        file.getOptionsBuilder().setUnknownFields(UnknownFieldSet.newBuilder()
                .mergeLengthDelimitedField(DocumentationProto.file.getNumber(), truncated).build());
        var docs = DocumentationProto.getDescriptor();
        file.addDependency(docs.getName());
        var bytes = FileDescriptorSet.newBuilder()
                .addFile(docs.toProto()).addFile(file).build().toByteString();
        var request = new DescriptorRegistrationRequest("bad", bytes, "bad.proto", "bad-docs");
        try (var store = new InMemorySchemaRegistryStore(null)) {
            assertThatThrownBy(() -> store.registerDescriptorSet(request))
                    .isInstanceOf(InvalidSchemaException.class)
                    .hasMessageContaining("does not decode against the set's extensions")
                    .hasCauseInstanceOf(IllegalArgumentException.class);
            assertThat(store.subjects()).isEmpty();
            assertThat(store.register("ok", "syntax = \"proto3\";", List.of()).globalId()).isOne();
        }
    }
}
