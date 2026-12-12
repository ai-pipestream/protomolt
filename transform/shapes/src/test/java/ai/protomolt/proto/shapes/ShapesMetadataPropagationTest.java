package ai.protomolt.proto.shapes;

import ai.protomolt.proto.mapper.cel.CelMappingRule;
import ai.protomolt.proto.meta.DescriptorMetadata;
import ai.protomolt.proto.meta.FieldMeta;
import ai.protomolt.proto.meta.FieldPropagation;
import ai.protomolt.proto.meta.MetadataPropagationException;
import ai.protomolt.proto.meta.MetadataProto;
import ai.protomolt.proto.meta.OptionPropagationCatalog;
import ai.protomolt.proto.meta.PropagationClass;
import ai.protomolt.proto.meta.PropagationProto;
import ai.protomolt.proto.validate.FieldRules;
import ai.protomolt.proto.validate.StringRules;
import ai.protomolt.proto.validate.ValidateProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ShapesMetadataPropagationTest {

    private static Descriptor leftType;
    private static Descriptor rightType;
    private static Descriptor conflictRightType;
    private static Descriptor joinTargetWeak;
    private static Descriptor joinTargetStrong;

    @BeforeAll
    static void setUpSchemas() throws Exception {
        DescriptorProto left = DescriptorProto.newBuilder()
                .setName("LeftAccount")
                .addField(stringField("shared_id", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("internal").build())
                                .setExtension(ValidateProto.field,
                                        FieldRules.newBuilder()
                                                .setString(StringRules.newBuilder().setMinLen(3))
                                                .build())
                                .build()))
                .addField(stringField("pii_contact", 2,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder()
                                                .setSensitivity("pii")
                                                .setOwner("billing-steward")
                                                .build())
                                .build()))
                .addField(stringField("ctx_owner", 3,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setOwner("billing").build())
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setClassification(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL)
                                                .build())
                                .build()))
                .addField(stringField("prohibited_pin", 4,
                        FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setClassification(PropagationClass.PROPAGATION_CLASS_PROHIBITED)
                                                .build())
                                .build()))
                .build();

        DescriptorProto right = DescriptorProto.newBuilder()
                .setName("RightBilling")
                .addField(stringField("shared_id", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .setExtension(ValidateProto.field,
                                        FieldRules.newBuilder()
                                                .setString(StringRules.newBuilder().setMinLen(3))
                                                .build())
                                .build()))
                .addField(stringField("tier", 2,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("public").build())
                                .build()))
                .build();

        DescriptorProto conflictRight = DescriptorProto.newBuilder()
                .setName("ConflictBilling")
                .addField(stringField("shared_id", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .setExtension(ValidateProto.field,
                                        FieldRules.newBuilder()
                                                .setString(StringRules.newBuilder().setMinLen(10))
                                                .build())
                                .build()))
                .build();

        DescriptorProto targetWeak = DescriptorProto.newBuilder()
                .setName("JoinedWeak")
                .addField(stringField("contact", 1, FieldOptions.getDefaultInstance()))
                .addField(stringField("combined", 2,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .build()))
                .build();

        DescriptorProto targetStrong = DescriptorProto.newBuilder()
                .setName("JoinedStrong")
                .addField(stringField("contact", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .build()))
                .addField(stringField("combined", 2,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .build()))
                .build();

        FileDescriptor file = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/shapes/v1/merge_join.proto")
                        .setSyntax("proto3")
                        .setPackage("test.shapes.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addDependency(PropagationProto.getDescriptor().getName())
                        .addDependency(ValidateProto.getDescriptor().getName())
                        .addMessageType(left)
                        .addMessageType(right)
                        .addMessageType(conflictRight)
                        .addMessageType(targetWeak)
                        .addMessageType(targetStrong)
                        .build(),
                new FileDescriptor[]{
                        MetadataProto.getDescriptor(),
                        PropagationProto.getDescriptor(),
                        ValidateProto.getDescriptor()
                });

        leftType = file.findMessageTypeByName("LeftAccount");
        rightType = file.findMessageTypeByName("RightBilling");
        conflictRightType = file.findMessageTypeByName("ConflictBilling");
        joinTargetWeak = file.findMessageTypeByName("JoinedWeak");
        joinTargetStrong = file.findMessageTypeByName("JoinedStrong");
    }

    @Test
    void shapeSynthesizerCarriesTransferableSensitivityAndRejectsContextualOrProhibited() {
        ShapeSynthesizer synth = new ShapeSynthesizer();
        List<ShapeSynthesizer.NamedType> sources = List.of(
                new ShapeSynthesizer.NamedType("left", leftType),
                new ShapeSynthesizer.NamedType("right", rightType));

        ShapeSynthesizer.SynthesizedShape shape = synth.projection(
                "test.shapes.v1.SynthesizedView",
                sources,
                List.of(
                        new ShapeSynthesizer.ProjectedField("contact", "left.pii_contact"),
                        new ShapeSynthesizer.ProjectedField("tier", "right.tier")));

        FieldDescriptor contactOut = shape.type().findFieldByName("contact");
        assertThat(OptionPropagationCatalog.effectiveSensitivity(contactOut)).isEqualTo("pii");
        assertThat(DescriptorMetadata.field(contactOut).orElseThrow().getOwner()).isEmpty();

        assertThatThrownBy(() -> synth.projection(
                "test.shapes.v1.BadCtxView",
                sources,
                List.of(new ShapeSynthesizer.ProjectedField("owner", "left.ctx_owner"))))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("Contextual field");

        assertThatThrownBy(() -> synth.projection(
                "test.shapes.v1.BadProhibitedView",
                sources,
                List.of(new ShapeSynthesizer.ProjectedField("pin", "left.prohibited_pin"))))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("PROHIBITED");
    }

    @Test
    void schemaMergerCoalescesStrictestDerivedSensitivityAndRejectsConflictingValidation() throws Exception {
        Descriptor cleanLeft = buildCleanLeft();
        SchemaMerger merger = new SchemaMerger();

        SchemaMerger.MergeResult merged = merger.merge(
                "test.shapes.v1.MergedAccount",
                List.of(
                        new ShapeSynthesizer.NamedType("a", cleanLeft),
                        new ShapeSynthesizer.NamedType("b", rightType)),
                Map.of());
        assertThat(merged.resolved()).isTrue();
        FieldDescriptor sharedId = merged.shape().type().findFieldByName("shared_id");
        assertThat(OptionPropagationCatalog.effectiveSensitivity(sharedId)).isEqualTo("restricted");
        assertThat(DescriptorMetadata.fieldPropagation(sharedId))
                .isPresent()
                .get()
                .satisfies(fp -> {
                    assertThat(fp.getClassification()).isEqualTo(PropagationClass.PROPAGATION_CLASS_DERIVED);
                    assertThat(fp.getDerivedOutput()).isTrue();
                });

        assertThatThrownBy(() -> merger.merge(
                "test.shapes.v1.ConflictingMerged",
                List.of(
                        new ShapeSynthesizer.NamedType("a", cleanLeft),
                        new ShapeSynthesizer.NamedType("b", conflictRightType)),
                Map.of()))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("conflicting validation rules");

        // LeftAccount contains prohibited & contextual fields, so full merge fails closed.
        assertThatThrownBy(() -> merger.merge(
                "test.shapes.v1.BlockedMerged",
                List.of(
                        new ShapeSynthesizer.NamedType("a", leftType),
                        new ShapeSynthesizer.NamedType("b", rightType)),
                Map.of()))
                .isInstanceOf(MetadataPropagationException.class);
    }

    @Test
    void ruleCheckerAndMessageJoinerEnforceTransferableDerivedAndProhibitedJoinRules() throws Exception {
        RuleChecker checker = new RuleChecker();
        Map<String, Descriptor> sources = Map.of("left", leftType, "right", rightType);

        List<RuleChecker.Finding> downgradeFindings = checker.checkScoped(
                sources,
                joinTargetWeak,
                List.of("contact = left.pii_contact"),
                List.of(new CelMappingRule(null, "left.pii_contact + ':' + right.shared_id", "combined", List.of())),
                List.of("left.prohibited_pin != ''"));
        assertThat(downgradeFindings).hasSize(3);

        List<RuleChecker.Finding> validFindings = checker.checkScoped(
                sources,
                joinTargetStrong,
                List.of("contact = left.pii_contact"),
                List.of(new CelMappingRule(null, "left.pii_contact + ':' + right.shared_id", "combined", List.of())),
                List.of("right.tier == 'gold'"));
        assertThat(validFindings).isEmpty();

        MessageJoiner joiner = new MessageJoiner();
        DynamicMessage leftMsg = DynamicMessage.newBuilder(leftType)
                .setField(leftType.findFieldByName("pii_contact"), "bob@example.com")
                .build();
        DynamicMessage rightMsg = DynamicMessage.newBuilder(rightType)
                .setField(rightType.findFieldByName("shared_id"), "acct-99")
                .setField(rightType.findFieldByName("tier"), "gold")
                .build();
        MessageScope scope = MessageScope.builder()
                .add("left", leftMsg)
                .add("right", rightMsg)
                .build();

        assertThatThrownBy(() -> joiner.join(
                joinTargetWeak,
                scope,
                List.of("contact = left.pii_contact"),
                List.of()))
                .isInstanceOf(MetadataPropagationException.class)
                .hasMessageContaining("Sensitivity downgrade");

        DynamicMessage joined = joiner.join(
                joinTargetStrong,
                scope,
                List.of("contact = left.pii_contact"),
                List.of(new CelMappingRule(null, "left.pii_contact + ':' + right.shared_id", "combined", List.of())));
        assertThat(joined.getField(joinTargetStrong.findFieldByName("contact")))
                .isEqualTo("bob@example.com");
        assertThat(joined.getField(joinTargetStrong.findFieldByName("combined")))
                .isEqualTo("bob@example.com:acct-99");
    }

    private static Descriptor buildCleanLeft() throws Exception {
        DescriptorProto cleanLeft = DescriptorProto.newBuilder()
                .setName("CleanLeft")
                .addField(stringField("shared_id", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("internal").build())
                                .setExtension(ValidateProto.field,
                                        FieldRules.newBuilder()
                                                .setString(StringRules.newBuilder().setMinLen(3))
                                                .build())
                                .build()))
                .addField(stringField("pii_contact", 2,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .build()))
                .build();
        FileDescriptor file = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/shapes/v1/clean_left.proto")
                        .setSyntax("proto3")
                        .setPackage("test.shapes.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addDependency(ValidateProto.getDescriptor().getName())
                        .addMessageType(cleanLeft)
                        .build(),
                new FileDescriptor[]{
                        MetadataProto.getDescriptor(),
                        ValidateProto.getDescriptor()
                });
        return file.findMessageTypeByName("CleanLeft");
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
