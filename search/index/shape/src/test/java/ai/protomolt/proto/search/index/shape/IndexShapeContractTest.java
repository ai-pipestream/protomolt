package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.meta.PropagationClass;
import ai.protomolt.proto.search.index.hints.FieldIndexHint;
import ai.protomolt.proto.search.index.hints.IndexFieldType;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class IndexShapeContractTest {

    private static final ProtoValidator PROTOMOLT =
            ProtoValidator.create(List.of(new ProtomoltRuleSource()));
    private static final ProtoValidator PROTOVALIDATE =
            ProtoValidator.create(List.of(new ProtovalidateRuleSource()));

    @Test
    void validIndexShapePassesBothValidationDialects() {
        IndexShape valid = IndexShape.newBuilder()
                .setShapeId("case-claims-v1")
                .setTargetIndex("court-claims")
                .setSourceType("acme.court.v1.CaseDocument")
                .setParentId(IndexValueSource.newBuilder().setFieldPath("case_id"))
                .addSplits(IndexSplitRule.newBuilder()
                        .setBinding("claim")
                        .setPath("claims")
                        .setKind(IndexSplitKind.INDEX_SPLIT_KIND_REPEATED)
                        .setOnEmpty(IndexEmptySplitBehavior.INDEX_EMPTY_SPLIT_BEHAVIOR_OMIT))
                .addSplits(IndexSplitRule.newBuilder()
                        .setBinding("attr")
                        .setPath("claim.attributes")
                        .setKind(IndexSplitKind.INDEX_SPLIT_KIND_MAP))
                .setFilterCel("attr_value != ''")
                .addFields(IndexShapeField.newBuilder()
                        .setName("claim_title")
                        .setValue(IndexValueSource.newBuilder().setFieldPath("claim.title"))
                        .setHint(FieldIndexHint.newBuilder()
                                .setType(IndexFieldType.INDEX_FIELD_TYPE_TEXT)
                                .setStored(true))
                        .setPropagation(PropagationClass.PROPAGATION_CLASS_TRANSFERABLE))
                .addFields(IndexShapeField.newBuilder()
                        .setName("attr_pair")
                        .setValue(IndexValueSource.newBuilder().setCel("attr_key + '=' + attr_value"))
                        .setPropagation(PropagationClass.PROPAGATION_CLASS_DERIVED))
                .setMetadataPolicy(IndexMetadataPolicy.newBuilder()
                        .setSensitivityMode(IndexSensitivityMode.INDEX_SENSITIVITY_MODE_INHERIT)
                        .addAllowedSensitivities("public")
                        .addAllowedSensitivities("internal")
                        .addSensitivityOrder("public")
                        .addSensitivityOrder("internal")
                        .addSensitivityOrder("restricted"))
                .build();

        assertValidBothDialects(valid);
    }

    @Test
    void invalidIndexShapesAndComponentsFailBothValidationDialects() {
        // Missing required fields & empty fields list.
        assertInvalidBothDialects(IndexShape.getDefaultInstance());

        // Invalid shape_id slug.
        assertInvalidBothDialects(minimalValidShape().toBuilder()
                .setShapeId("INVALID SHAPE!")
                .build());

        // Invalid source_type FQN.
        assertInvalidBothDialects(minimalValidShape().toBuilder()
                .setSourceType("not a valid fqn")
                .build());

        // Empty IndexValueSource oneof.
        assertInvalidBothDialects(IndexValueSource.getDefaultInstance());

        // Split binding named 'source' is rejected by CEL constraint in both dialects.
        assertInvalidBothDialects(IndexSplitRule.newBuilder()
                .setBinding("source")
                .setPath("items")
                .build());

        // IndexShapeField declaring PROHIBITED propagation class is rejected by CEL constraint.
        assertInvalidBothDialects(IndexShapeField.newBuilder()
                .setName("bad_field")
                .setValue(IndexValueSource.newBuilder().setFieldPath("title"))
                .setPropagation(PropagationClass.PROPAGATION_CLASS_PROHIBITED)
                .build());

        // Duplicate allowed_sensitivities rejected.
        assertInvalidBothDialects(IndexMetadataPolicy.newBuilder()
                .addAllowedSensitivities("pii")
                .addAllowedSensitivities("pii")
                .build());
    }

    private static IndexShape minimalValidShape() {
        return IndexShape.newBuilder()
                .setShapeId("doc-flat")
                .setTargetIndex("docs")
                .setSourceType("acme.v1.Doc")
                .setParentId(IndexValueSource.newBuilder().setFieldPath("id"))
                .addFields(IndexShapeField.newBuilder()
                        .setName("title")
                        .setValue(IndexValueSource.newBuilder().setFieldPath("title")))
                .build();
    }

    private static void assertValidBothDialects(Message message) {
        ValidationResult pm = PROTOMOLT.validate(message);
        ValidationResult pv = PROTOVALIDATE.validate(message);
        assertThat(pm.valid()).as("validate.v1: %s", pm.violations()).isTrue();
        assertThat(pv.valid()).as("buf.validate: %s", pv.violations()).isTrue();
    }

    private static void assertInvalidBothDialects(Message message) {
        assertThat(PROTOMOLT.validate(message).valid()).as("validate.v1 should reject").isFalse();
        assertThat(PROTOVALIDATE.validate(message).valid()).as("buf.validate should reject").isFalse();
    }
}
