package ai.protomolt.proto.search.index.protobuf;

import ai.protomolt.proto.meta.FieldMeta;
import ai.protomolt.proto.meta.FieldPropagation;
import ai.protomolt.proto.meta.MetadataPropagationException;
import ai.protomolt.proto.meta.MetadataProto;
import ai.protomolt.proto.meta.PropagationOperation;
import ai.protomolt.proto.meta.PropagationProto;
import ai.protomolt.proto.search.index.hints.FieldIndexHint;
import ai.protomolt.proto.search.index.hints.IndexFieldType;
import ai.protomolt.proto.search.index.hints.IndexingHintsProto;
import ai.protomolt.proto.search.index.spi.CatalogIndexingHintSource;
import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.IndexMappingException;
import ai.protomolt.proto.search.index.spi.IndexMappingFactory;
import ai.protomolt.proto.search.index.spi.ResolvedFieldHint;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexingMetadataPropagationTest {

    private static Descriptor prohibitedDocType;
    private static Descriptor skippedProhibitedDocType;
    private static Descriptor schemaSkipDocType;
    private static Descriptor nestedSensitivityDocType;

    @BeforeAll
    static void setUpDescriptors() throws Exception {
        DescriptorProto prohibitedDoc = DescriptorProto.newBuilder()
                .setName("ProhibitedDoc")
                .addField(stringField("title", 1, FieldOptions.getDefaultInstance()))
                .addField(stringField("secret_token", 2,
                        FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .addProhibitedOperations(
                                                        PropagationOperation.PROPAGATION_OPERATION_INDEXING)
                                                .build())
                                .build()))
                .build();

        DescriptorProto skippedProhibitedDoc = DescriptorProto.newBuilder()
                .setName("SkippedProhibitedDoc")
                .addField(stringField("title", 1, FieldOptions.getDefaultInstance()))
                .addField(stringField("secret_token", 2,
                        FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .addProhibitedOperations(
                                                        PropagationOperation.PROPAGATION_OPERATION_INDEXING)
                                                .build())
                                .setExtension(IndexingHintsProto.index,
                                        FieldIndexHint.newBuilder()
                                                .setType(IndexFieldType.INDEX_FIELD_TYPE_SKIP)
                                                .build())
                                .build()))
                .build();

        DescriptorProto schemaSkipDoc = DescriptorProto.newBuilder()
                .setName("SchemaSkipDoc")
                .addField(stringField("audit_blob", 1,
                        FieldOptions.newBuilder()
                                .setExtension(IndexingHintsProto.index,
                                        FieldIndexHint.newBuilder()
                                                .setType(IndexFieldType.INDEX_FIELD_TYPE_SKIP)
                                                .build())
                                .build()))
                .build();

        DescriptorProto nestedChild = DescriptorProto.newBuilder()
                .setName("ChildNote")
                .addField(stringField("body", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("internal").build())
                                .build()))
                .build();

        DescriptorProto nestedParent = DescriptorProto.newBuilder()
                .setName("NestedSensitivityDoc")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("confidential_section")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.search.prop.v1.ChildNote")
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(IndexingHintsProto.index,
                                        FieldIndexHint.newBuilder()
                                                .setType(IndexFieldType.INDEX_FIELD_TYPE_TEXT)
                                                .build())
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .build()))
                .build();

        FileDescriptor file = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/search/prop/v1/index_prop.proto")
                        .setSyntax("proto3")
                        .setPackage("test.search.prop.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addDependency(PropagationProto.getDescriptor().getName())
                        .addDependency(IndexingHintsProto.getDescriptor().getName())
                        .addMessageType(prohibitedDoc)
                        .addMessageType(skippedProhibitedDoc)
                        .addMessageType(schemaSkipDoc)
                        .addMessageType(nestedChild)
                        .addMessageType(nestedParent)
                        .build(),
                new FileDescriptor[]{
                        MetadataProto.getDescriptor(),
                        PropagationProto.getDescriptor(),
                        IndexingHintsProto.getDescriptor()
                });

        prohibitedDocType = file.findMessageTypeByName("ProhibitedDoc");
        skippedProhibitedDocType = file.findMessageTypeByName("SkippedProhibitedDoc");
        schemaSkipDocType = file.findMessageTypeByName("SchemaSkipDoc");
        nestedSensitivityDocType = file.findMessageTypeByName("NestedSensitivityDoc");
    }

    @Test
    void indexMappingFactoryRejectsProhibitedAndConflictingCatalogOverrideAndPropagatesAncestorSensitivity() {
        IndexMappingFactory factory = IndexMappingFactory.defaults(new CatalogIndexingHintSource());

        assertThatThrownBy(() -> factory.create(prohibitedDocType))
                .isInstanceOf(IndexMappingException.class)
                .hasMessageContaining("PROPAGATION_OPERATION_INDEXING");

        // Explicitly skipping a prohibited field in the mapping is permitted.
        IndexMapping skipped = factory.create(skippedProhibitedDocType);
        assertThat(skipped.indexable()).extracting(IndexMapping.IndexedField::path)
                .containsExactly("title");

        // Attempting to force-enable indexing in the catalog when the schema declared SKIP fails closed.
        CatalogIndexingHintSource overridingCatalog = new CatalogIndexingHintSource()
                .put(schemaSkipDocType.getFullName(), "audit_blob", ResolvedFieldHint.of(IndexFieldKind.TEXT));
        IndexMappingFactory conflictingFactory = IndexMappingFactory.defaults(overridingCatalog);
        assertThatThrownBy(() -> conflictingFactory.create(schemaSkipDocType))
                .isInstanceOf(IndexMappingException.class)
                .hasMessageContaining("INDEX_FIELD_TYPE_SKIP");

        // Nested field inherits the strictest sensitivity ceiling along its ancestor path.
        IndexMapping nestedMapping = factory.create(nestedSensitivityDocType);
        assertThat(nestedMapping.find("confidential_section.body"))
                .isPresent()
                .get()
                .extracting(IndexMapping.IndexedField::sensitivity)
                .isEqualTo("restricted");
    }

    @Test
    void protobufIndexerRefusesNdjsonWriteWhenPopulatedFieldProhibitsIndexing() throws Exception {
        ProtobufIndexer indexer = ProtobufIndexer.defaults(null);

        DynamicMessage cleanMsg = DynamicMessage.newBuilder(skippedProhibitedDocType)
                .setField(skippedProhibitedDocType.findFieldByName("title"), "Allowed")
                .build();
        assertThat(indexer.toNdjsonLine(cleanMsg)).contains("Allowed");

        DynamicMessage populatedSecret = DynamicMessage.newBuilder(skippedProhibitedDocType)
                .setField(skippedProhibitedDocType.findFieldByName("title"), "Allowed")
                .setField(skippedProhibitedDocType.findFieldByName("secret_token"), "leak")
                .build();
        assertThatThrownBy(() -> indexer.toNdjsonLine(populatedSecret))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("PROPAGATION_OPERATION_INDEXING");
    }

    private static FieldDescriptorProto stringField(String name, int number, FieldOptions options) {
        return FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .setType(FieldDescriptorProto.Type.TYPE_STRING)
                .setOptions(options)
                .build();
    }
}
