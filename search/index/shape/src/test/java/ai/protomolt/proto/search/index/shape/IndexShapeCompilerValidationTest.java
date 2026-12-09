package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.meta.FieldMeta;
import ai.protomolt.proto.meta.FieldPropagation;
import ai.protomolt.proto.meta.MetadataProto;
import ai.protomolt.proto.meta.PropagationClass;
import ai.protomolt.proto.meta.PropagationOperation;
import ai.protomolt.proto.meta.PropagationProto;
import ai.protomolt.proto.search.index.hints.FieldIndexHint;
import ai.protomolt.proto.search.index.hints.IndexFieldType;
import ai.protomolt.proto.search.index.hints.IndexingHintsProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexShapeCompilerValidationTest {

    private static Descriptor dossierType;

    @BeforeAll
    static void setUpSchema() throws Exception {
        DescriptorProto section = DescriptorProto.newBuilder()
                .setName("Section")
                .addField(stringField("heading", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("public").build())
                                .build()))
                .addField(stringField("pii_excerpt", 2,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .build()))
                .build();

        DescriptorProto tagsEntry = DescriptorProto.newBuilder()
                .setName("TagsEntry")
                .setOptions(MessageOptions.newBuilder().setMapEntry(true).build())
                .addField(stringField("key", 1, FieldOptions.getDefaultInstance()))
                .addField(stringField("value", 2, FieldOptions.getDefaultInstance()))
                .build();

        DescriptorProto dossier = DescriptorProto.newBuilder()
                .setName("Dossier")
                .addNestedType(tagsEntry)
                .addField(stringField("doc_id", 1, FieldOptions.getDefaultInstance()))
                .addField(stringField("ctx_owner", 2,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setOwner("legal-ops").build())
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setClassification(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL)
                                                .build())
                                .build()))
                .addField(stringField("prohibited_secret", 3,
                        FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .addProhibitedOperations(
                                                        PropagationOperation.PROPAGATION_OPERATION_INDEXING)
                                                .build())
                                .build()))
                .addField(stringField("skip_hinted", 4,
                        FieldOptions.newBuilder()
                                .setExtension(IndexingHintsProto.index,
                                        FieldIndexHint.newBuilder()
                                                .setType(IndexFieldType.INDEX_FIELD_TYPE_SKIP)
                                                .build())
                                .build()))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("sections")
                        .setNumber(5)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.shape.v1.Section"))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("tags")
                        .setNumber(6)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.shape.v1.Dossier.TagsEntry"))
                .build();

        FileDescriptor file = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/shape/v1/dossier.proto")
                        .setSyntax("proto3")
                        .setPackage("test.shape.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addDependency(PropagationProto.getDescriptor().getName())
                        .addDependency(IndexingHintsProto.getDescriptor().getName())
                        .addMessageType(section)
                        .addMessageType(dossier)
                        .build(),
                new FileDescriptor[]{
                        MetadataProto.getDescriptor(),
                        PropagationProto.getDescriptor(),
                        IndexingHintsProto.getDescriptor()
                });
        dossierType = file.findMessageTypeByName("Dossier");
    }

    @Test
    void rejectsInvalidFieldPathsUnsplitCollectionTraversalIllTypedCelAndMismatchedSplitKinds() {
        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape().addFields(pathField("bad", "no_such_field")).build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("Field 'no_such_field' does not exist");

        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape().addFields(pathField("heading", "sections.heading")).build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("traverses repeated field");

        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape().addFields(celField("broken_cel", "source.doc_id + 42")).build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("CEL compilation failed");

        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape()
                        .setFilterCel("source.doc_id")
                        .addFields(pathField("id_copy", "doc_id"))
                        .build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("filter_cel must evaluate to bool");

        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape()
                        .addSplits(IndexSplitRule.newBuilder()
                                .setBinding("sec")
                                .setPath("sections")
                                .setKind(IndexSplitKind.INDEX_SPLIT_KIND_MAP))
                        .addFields(pathField("heading", "sec.heading"))
                        .build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("ordinary repeated field");

        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape()
                        .addSplits(IndexSplitRule.newBuilder()
                                .setBinding("tag")
                                .setPath("tags")
                                .setKind(IndexSplitKind.INDEX_SPLIT_KIND_REPEATED))
                        .addFields(pathField("id_copy", "doc_id"))
                        .build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("map<K, V> field");

        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape().addFields(pathField("_doc_id", "doc_id")).build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("reserved");
    }

    @Test
    void enforcesMetadataPropagationClassesSensitivityModesAndAllowedSensitivities() {
        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape().addFields(pathField("secret", "prohibited_secret")).build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("PROPAGATION_OPERATION_INDEXING");

        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape().addFields(pathField("owner", "ctx_owner")).build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("allow_contextual_rebind=true");

        CompiledIndexShape rebound = IndexShapeCompiler.compile(
                baseShape()
                        .addFields(IndexShapeField.newBuilder()
                                .setName("owner")
                                .setValue(IndexValueSource.newBuilder().setFieldPath("ctx_owner"))
                                .setAllowContextualRebind(true))
                        .build(),
                dossierType);
        assertThat(rebound.fieldPolicies()).containsKey("owner");

        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape().addFields(pathField("skipped", "skip_hinted")).build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("restricts indexing");

        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape()
                        .addSplits(IndexSplitRule.newBuilder()
                                .setBinding("sec")
                                .setPath("sections"))
                        .addFields(pathField("excerpt", "sec.pii_excerpt"))
                        .build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("Sensitivity downgrade");

        assertThatThrownBy(() -> IndexShapeCompiler.compile(
                baseShape()
                        .addSplits(IndexSplitRule.newBuilder()
                                .setBinding("sec")
                                .setPath("sections"))
                        .addFields(celField("combined", "sec.heading + ': ' + sec.pii_excerpt"))
                        .setMetadataPolicy(IndexMetadataPolicy.newBuilder()
                                .setSensitivityMode(IndexSensitivityMode.INDEX_SENSITIVITY_MODE_INHERIT)
                                .addAllowedSensitivities("public"))
                        .build(),
                dossierType))
                .isInstanceOf(IndexShapeException.class)
                .hasMessageContaining("not permitted by allowed_sensitivities");

        CompiledIndexShape inherited = IndexShapeCompiler.compile(
                baseShape()
                        .addSplits(IndexSplitRule.newBuilder()
                                .setBinding("sec")
                                .setPath("sections"))
                        .addFields(celField("combined", "sec.heading + ': ' + sec.pii_excerpt"))
                        .setMetadataPolicy(IndexMetadataPolicy.newBuilder()
                                .setSensitivityMode(IndexSensitivityMode.INDEX_SENSITIVITY_MODE_INHERIT)
                                .addAllowedSensitivities("public")
                                .addAllowedSensitivities("pii"))
                        .build(),
                dossierType);
        assertThat(inherited.fieldPolicies().get("combined").classification())
                .isEqualTo(PropagationClass.PROPAGATION_CLASS_DERIVED);
        assertThat(inherited.fieldPolicies().get("combined").effectiveSensitivity())
                .isEqualTo("pii");
        assertThat(inherited.indexMapping().find("combined"))
                .isPresent()
                .get()
                .extracting(f -> f.sensitivity())
                .isEqualTo("pii");
    }

    private static IndexShape.Builder baseShape() {
        return IndexShape.newBuilder()
                .setShapeId("dossier-shape")
                .setTargetIndex("dossiers")
                .setSourceType("test.shape.v1.Dossier")
                .setParentId(IndexValueSource.newBuilder().setFieldPath("doc_id"));
    }

    private static IndexShapeField pathField(String name, String path) {
        return IndexShapeField.newBuilder()
                .setName(name)
                .setValue(IndexValueSource.newBuilder().setFieldPath(path))
                .build();
    }

    private static IndexShapeField celField(String name, String cel) {
        return IndexShapeField.newBuilder()
                .setName(name)
                .setValue(IndexValueSource.newBuilder().setCel(cel))
                .build();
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
