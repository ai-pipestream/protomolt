package ai.protomolt.proto.meta;

import ai.protomolt.proto.validate.FieldRules;
import ai.protomolt.proto.validate.StringRules;
import ai.protomolt.proto.validate.ValidateProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetadataPropagationTest {

    private static Descriptor sourceType;
    private static Descriptor targetType;

    @BeforeAll
    static void buildSchemas() throws Exception {
        DescriptorProto sourceProto = DescriptorProto.newBuilder()
                .setName("SourceRecord")
                .addField(stringField("public_title", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("public").build())
                                .build()))
                .addField(stringField("pii_email", 2,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setClassification(PropagationClass.PROPAGATION_CLASS_TRANSFERABLE)
                                                .build())
                                .setExtension(ValidateProto.field,
                                        FieldRules.newBuilder()
                                                .setString(StringRules.newBuilder()
                                                        .setMinLen(5)
                                                        .setMaxLen(64))
                                                .build())
                                .build()))
                .addField(stringField("restricted_ssn", 3,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .build()))
                .addField(stringField("tenant_owner_ctx", 4,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setOwner("platform-auth").build())
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setClassification(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL)
                                                .build())
                                .build()))
                .addField(stringField("vault_secret", 5,
                        FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setClassification(PropagationClass.PROPAGATION_CLASS_PROHIBITED)
                                                .build())
                                .build()))
                .addField(stringField("no_index_token", 6,
                        FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .addProhibitedOperations(
                                                        PropagationOperation.PROPAGATION_OPERATION_INDEXING)
                                                .build())
                                .build()))
                .build();

        DescriptorProto targetProto = DescriptorProto.newBuilder()
                .setName("TargetRecord")
                .addField(stringField("unclassified_out", 1, FieldOptions.getDefaultInstance()))
                .addField(stringField("pii_strict_out", 2,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .setExtension(ValidateProto.field,
                                        FieldRules.newBuilder()
                                                .setString(StringRules.newBuilder()
                                                        .setMinLen(5)
                                                        .setMaxLen(64))
                                                .build())
                                .build()))
                .addField(stringField("pii_weakened_out", 3,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .setExtension(ValidateProto.field,
                                        FieldRules.newBuilder()
                                                .setString(StringRules.newBuilder()
                                                        .setMinLen(2)
                                                        .setMaxLen(120))
                                                .build())
                                .build()))
                .addField(stringField("restricted_summary", 4,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setClassification(PropagationClass.PROPAGATION_CLASS_DERIVED)
                                                .setDerivedOutput(true)
                                                .build())
                                .build()))
                .addField(stringField("rebound_owner", 5,
                        FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setAllowContextualRebind(true)
                                                .build())
                                .build()))
                .build();

        FileDescriptorProto fileProto = FileDescriptorProto.newBuilder()
                .setName("test/meta/v1/propagation_cases.proto")
                .setSyntax("proto3")
                .setPackage("test.meta.v1")
                .addDependency(MetadataProto.getDescriptor().getName())
                .addDependency(PropagationProto.getDescriptor().getName())
                .addDependency(ValidateProto.getDescriptor().getName())
                .addMessageType(sourceProto)
                .addMessageType(targetProto)
                .build();

        FileDescriptor file = FileDescriptor.buildFrom(
                fileProto,
                new FileDescriptor[]{
                        MetadataProto.getDescriptor(),
                        PropagationProto.getDescriptor(),
                        ValidateProto.getDescriptor()
                });
        sourceType = file.findMessageTypeByName("SourceRecord");
        targetType = file.findMessageTypeByName("TargetRecord");
    }

    @Test
    void sensitivityLatticeJoinsKnownTiersAndRejectsUnknownOrIncomparableClasses() {
        SensitivityLattice lattice = SensitivityLattice.defaults();
        assertThat(lattice.join(
                PropagationOperation.PROPAGATION_OPERATION_PROJECTION,
                "out",
                List.of("public", "pii", "confidential")))
                .isEqualTo("pii");
        assertThat(lattice.isAtLeastAsRestrictive("secret", "restricted")).isTrue();
        assertThat(lattice.isAtLeastAsRestrictive("internal", "confidential")).isFalse();

        assertThatThrownBy(() -> lattice.join(
                PropagationOperation.PROPAGATION_OPERATION_MERGE,
                "merged",
                List.of("hipaa_phi", "pci_cardholder")))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("Cannot derive sensitivity ceiling");

        SensitivityLattice custom = SensitivityLattice.of(List.of("tier_a", "tier_b", "tier_c"));
        assertThat(custom.join(
                PropagationOperation.PROPAGATION_OPERATION_JOIN,
                "joined",
                List.of("tier_a", "tier_c")))
                .isEqualTo("tier_c");
    }

    @Test
    void optionCatalogClassifiesExtensionsAndSubfields() {
        assertThat(OptionPropagationCatalog.classifyFieldExtension(
                OptionPropagationCatalog.EXT_VALIDATE_FIELD))
                .isEqualTo(PropagationClass.PROPAGATION_CLASS_TRANSFERABLE);
        assertThat(OptionPropagationCatalog.classifyFieldExtension(
                OptionPropagationCatalog.EXT_PROJECTION_FROM))
                .isEqualTo(PropagationClass.PROPAGATION_CLASS_DERIVED);
        assertThat(OptionPropagationCatalog.classifyFieldExtension(
                OptionPropagationCatalog.EXT_LLM_FIELD))
                .isEqualTo(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL);
        assertThat(OptionPropagationCatalog.classifyFieldMetaAttribute("owner"))
                .isEqualTo(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL);
        assertThat(OptionPropagationCatalog.classifyFieldMetaAttribute("sensitivity"))
                .isEqualTo(PropagationClass.PROPAGATION_CLASS_TRANSFERABLE);

        assertThat(OptionPropagationCatalog.effectiveClassification(
                sourceType.findFieldByName("tenant_owner_ctx")))
                .isEqualTo(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL);
    }

    @Test
    void transferableRejectsSensitivityDowngradeAndValidationWeakening() {
        FieldDescriptor piiEmail = sourceType.findFieldByName("pii_email");
        MetadataPropagation.ResolvedFieldPolicy ok = MetadataPropagation.verifyPathToTarget(
                PropagationOperation.PROPAGATION_OPERATION_PROJECTION,
                List.of(piiEmail),
                targetType.findFieldByName("pii_strict_out"));
        assertThat(ok.classification()).isEqualTo(PropagationClass.PROPAGATION_CLASS_TRANSFERABLE);
        assertThat(ok.effectiveSensitivity()).isEqualTo("pii");

        assertThatThrownBy(() -> MetadataPropagation.verifyPathToTarget(
                PropagationOperation.PROPAGATION_OPERATION_PROJECTION,
                List.of(piiEmail),
                targetType.findFieldByName("unclassified_out")))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("Sensitivity downgrade");

        assertThatThrownBy(() -> MetadataPropagation.verifyPathToTarget(
                PropagationOperation.PROPAGATION_OPERATION_PROJECTION,
                List.of(piiEmail),
                targetType.findFieldByName("pii_weakened_out")))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("weakens source");
    }

    @Test
    void contextualRequiresExplicitTargetRebindAcrossMessages() {
        FieldDescriptor ownerCtx = sourceType.findFieldByName("tenant_owner_ctx");

        assertThatThrownBy(() -> MetadataPropagation.verifyPathToTarget(
                PropagationOperation.PROPAGATION_OPERATION_JOIN,
                List.of(ownerCtx),
                targetType.findFieldByName("unclassified_out")))
                .isInstanceOf(MetadataPropagationException.class)
                .extracting(e -> ((MetadataPropagationException) e).classification())
                .isEqualTo(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL);

        MetadataPropagation.ResolvedFieldPolicy rebound = MetadataPropagation.verifyPathToTarget(
                PropagationOperation.PROPAGATION_OPERATION_JOIN,
                List.of(ownerCtx),
                targetType.findFieldByName("rebound_owner"));
        assertThat(rebound.contributingFields())
                .containsExactly("test.meta.v1.SourceRecord.tenant_owner_ctx");
    }

    @Test
    void derivedEnforcesStrictestInputSensitivityCeilingAndMarksDerivedProvenance() {
        List<FieldDescriptor> inputs = List.of(
                sourceType.findFieldByName("public_title"),
                sourceType.findFieldByName("pii_email"),
                sourceType.findFieldByName("restricted_ssn"));

        assertThatThrownBy(() -> MetadataPropagation.verifyDerivedToTarget(
                PropagationOperation.PROPAGATION_OPERATION_JOIN,
                inputs,
                targetType.findFieldByName("pii_strict_out")))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("cannot hold derived sensitivity ceiling 'restricted'");

        MetadataPropagation.ResolvedFieldPolicy ok = MetadataPropagation.verifyDerivedToTarget(
                PropagationOperation.PROPAGATION_OPERATION_JOIN,
                inputs,
                targetType.findFieldByName("restricted_summary"));
        assertThat(ok.classification()).isEqualTo(PropagationClass.PROPAGATION_CLASS_DERIVED);
        assertThat(ok.derived()).isTrue();
        assertThat(ok.effectiveSensitivity()).isEqualTo("restricted");
        assertThat(ok.contributingFields()).hasSize(3);
    }

    @Test
    void prohibitedFailsClosedGloballyAndPerOperation() {
        FieldDescriptor vaultSecret = sourceType.findFieldByName("vault_secret");
        for (PropagationOperation op : List.of(
                PropagationOperation.PROPAGATION_OPERATION_PROJECTION,
                PropagationOperation.PROPAGATION_OPERATION_MERGE,
                PropagationOperation.PROPAGATION_OPERATION_JOIN,
                PropagationOperation.PROPAGATION_OPERATION_INFERENCE,
                PropagationOperation.PROPAGATION_OPERATION_FAN_OUT,
                PropagationOperation.PROPAGATION_OPERATION_INDEXING)) {
            assertThatThrownBy(() -> MetadataPropagation.requireNotProhibited(op, vaultSecret))
                    .isInstanceOf(MetadataPropagationException.class)
                    .extracting(e -> ((MetadataPropagationException) e).classification())
                    .isEqualTo(PropagationClass.PROPAGATION_CLASS_PROHIBITED);
        }

        FieldDescriptor noIndex = sourceType.findFieldByName("no_index_token");
        MetadataPropagation.requireNotProhibited(
                PropagationOperation.PROPAGATION_OPERATION_PROJECTION, noIndex);
        assertThatThrownBy(() -> MetadataPropagation.requireNotProhibited(
                PropagationOperation.PROPAGATION_OPERATION_INDEXING, noIndex))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("PROPAGATION_OPERATION_INDEXING");
    }

    @Test
    void messageLevelInferenceCeilingAndProhibitedChecksFailClosed() throws Exception {
        DescriptorProto sensitiveGround = DescriptorProto.newBuilder()
                .setName("SensitiveGround")
                .addField(stringField("note", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("secret").build())
                                .build()))
                .build();
        DescriptorProto weakForm = DescriptorProto.newBuilder()
                .setName("WeakForm")
                .addField(stringField("answer", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("internal").build())
                                .build()))
                .build();
        DescriptorProto clearedForm = DescriptorProto.newBuilder()
                .setName("ClearedForm")
                .setOptions(MessageOptions.newBuilder()
                        .setExtension(MetadataProto.message,
                                MessageMeta.newBuilder().setSensitivity("secret").build())
                        .build())
                .addField(stringField("answer", 1, FieldOptions.getDefaultInstance()))
                .build();

        FileDescriptor file = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/meta/v1/inference_cases.proto")
                        .setSyntax("proto3")
                        .setPackage("test.meta.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addMessageType(sensitiveGround)
                        .addMessageType(weakForm)
                        .addMessageType(clearedForm)
                        .build(),
                new FileDescriptor[]{MetadataProto.getDescriptor()});

        Descriptor ground = file.findMessageTypeByName("SensitiveGround");
        assertThatThrownBy(() -> MetadataPropagation.verifyInferenceGrounding(
                ground, file.findMessageTypeByName("WeakForm")))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("downgrades grounding sensitivity ceiling 'secret'");

        MetadataPropagation.verifyInferenceGrounding(
                ground, file.findMessageTypeByName("ClearedForm"));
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
