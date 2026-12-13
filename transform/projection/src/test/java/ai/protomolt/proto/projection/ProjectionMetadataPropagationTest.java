package ai.protomolt.proto.projection;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.meta.FieldMeta;
import ai.protomolt.proto.meta.FieldPropagation;
import ai.protomolt.proto.meta.MetadataPropagation.ResolvedFieldPolicy;
import ai.protomolt.proto.meta.MetadataProto;
import ai.protomolt.proto.meta.PropagationClass;
import ai.protomolt.proto.meta.PropagationProto;
import ai.protomolt.proto.validate.FieldRules;
import ai.protomolt.proto.validate.StringRules;
import ai.protomolt.proto.validate.ValidateProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProjectionMetadataPropagationTest {

    private static FileDescriptor sourceFile;
    private static Descriptor sourceType;
    private static DescriptorRegistry registry;

    @BeforeAll
    static void setUpSource() throws Exception {
        DescriptorProto customerProto = DescriptorProto.newBuilder()
                .setName("CustomerSource")
                .addField(field("public_name", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("public").build())
                                .build()))
                .addField(field("pii_email", 2,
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
                                                        .setMinLen(4)
                                                        .setMaxLen(80))
                                                .build())
                                .build()))
                .addField(field("restricted_tax_id", 3,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .build()))
                .addField(field("contextual_owner", 4,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setOwner("crm-team").build())
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setClassification(PropagationClass.PROPAGATION_CLASS_CONTEXTUAL)
                                                .build())
                                .build()))
                .addField(field("prohibited_key", 5,
                        FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setClassification(PropagationClass.PROPAGATION_CLASS_PROHIBITED)
                                                .build())
                                .build()))
                .build();

        sourceFile = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/projection/v1/customer_source.proto")
                        .setSyntax("proto3")
                        .setPackage("test.projection.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addDependency(PropagationProto.getDescriptor().getName())
                        .addDependency(ValidateProto.getDescriptor().getName())
                        .addMessageType(customerProto)
                        .build(),
                new FileDescriptor[]{
                        MetadataProto.getDescriptor(),
                        PropagationProto.getDescriptor(),
                        ValidateProto.getDescriptor()
                });
        sourceType = sourceFile.findMessageTypeByName("CustomerSource");
        registry = DescriptorRegistry.create();
        registry.registerFile(sourceFile);
    }

    @Test
    void rejectsSensitivityDowngradeAndValidationWeakeningOnPathProjection() throws Exception {
        Descriptor downgradeTarget = buildTarget("DowngradeView",
                field("email", 1, FieldOptions.newBuilder()
                        .setExtension(ProjectionProto.from, fromPath("pii_email"))
                        .setExtension(MetadataProto.field,
                                FieldMeta.newBuilder().setSensitivity("public").build())
                        .build()));

        assertThatThrownBy(() -> MessageProjection.forTarget(downgradeTarget, registry))
                .isInstanceOf(ProjectionException.class)
                .hasMessageContaining("Sensitivity downgrade");

        Descriptor weakenedValidationTarget = buildTarget("WeakValidationView",
                field("email", 1, FieldOptions.newBuilder()
                        .setExtension(ProjectionProto.from, fromPath("pii_email"))
                        .setExtension(MetadataProto.field,
                                FieldMeta.newBuilder().setSensitivity("pii").build())
                        .setExtension(ValidateProto.field,
                                FieldRules.newBuilder()
                                        .setString(StringRules.newBuilder().setMinLen(1).setMaxLen(200))
                                        .build())
                        .build()));

        assertThatThrownBy(() -> MessageProjection.forTarget(weakenedValidationTarget, registry))
                .isInstanceOf(ProjectionException.class)
                .hasMessageContaining("weakens source");
    }

    @Test
    void enforcesContextualRebindAndProhibitedRejectionBothEagerlyAndAtProjectTime() throws Exception {
        Descriptor unboundContextual = buildTarget("UnboundContextualView",
                field("owner", 1, FieldOptions.newBuilder()
                        .setExtension(ProjectionProto.from, fromPath("contextual_owner"))
                        .build()));
        assertThatThrownBy(() -> MessageProjection.forTarget(unboundContextual, registry))
                .isInstanceOf(ProjectionException.class)
                .hasMessageContaining("Contextual field");

        Descriptor reboundContextual = buildTarget("ReboundContextualView",
                field("owner", 1, FieldOptions.newBuilder()
                        .setExtension(ProjectionProto.from, fromPath("contextual_owner"))
                        .setExtension(PropagationProto.fieldPropagation,
                                FieldPropagation.newBuilder()
                                        .setAllowContextualRebind(true)
                                        .build())
                        .build()));
        MessageProjection okProj = MessageProjection.forTarget(reboundContextual, registry).orElseThrow();
        DynamicMessage input = DynamicMessage.newBuilder(sourceType)
                .setField(sourceType.findFieldByName("contextual_owner"), "alice")
                .build();
        DynamicMessage projected = okProj.project(input);
        assertThat(projected.getField(reboundContextual.findFieldByName("owner"))).isEqualTo("alice");

        Descriptor prohibitedTarget = buildTarget("ProhibitedView",
                field("key", 1, FieldOptions.newBuilder()
                        .setExtension(ProjectionProto.from, fromPath("prohibited_key"))
                        .build()));
        assertThatThrownBy(() -> MessageProjection.forTarget(prohibitedTarget, registry))
                .isInstanceOf(ProjectionException.class)
                .hasMessageContaining("PROHIBITED");

        // When compiled with an empty SourceResolver, project(Message) still gates fail-closed.
        MessageProjection lazyCompiled =
                MessageProjection.forTarget(prohibitedTarget, SourceResolver.of()).orElseThrow();
        DynamicMessage secretInput = DynamicMessage.newBuilder(sourceType)
                .setField(sourceType.findFieldByName("prohibited_key"), "top-secret")
                .build();
        assertThatThrownBy(() -> lazyCompiled.project(secretInput))
                .isInstanceOf(ProjectionException.class)
                .hasMessageContaining("PROHIBITED");
    }

    @Test
    void enforcesDerivedLatticeSensitivityCeilingAcrossMultiFieldCelProjection() throws Exception {
        String cel = "source.public_name + ':' + source.pii_email + ':' + source.restricted_tax_id";

        Descriptor insufficientTarget = buildTarget("InsufficientDerivedView",
                field("summary", 1, FieldOptions.newBuilder()
                        .setExtension(ProjectionProto.from,
                                FieldProjection.newBuilder().setCel(cel).build())
                        .setExtension(MetadataProto.field,
                                FieldMeta.newBuilder().setSensitivity("pii").build())
                        .build()));
        assertThatThrownBy(() -> MessageProjection.forTarget(insufficientTarget, registry))
                .isInstanceOf(ProjectionException.class)
                .hasMessageContaining("cannot hold derived sensitivity ceiling 'restricted'");

        Descriptor sufficientTarget = buildTarget("SufficientDerivedView",
                field("summary", 1, FieldOptions.newBuilder()
                        .setExtension(ProjectionProto.from,
                                FieldProjection.newBuilder().setCel(cel).build())
                        .setExtension(MetadataProto.field,
                                FieldMeta.newBuilder().setSensitivity("restricted").build())
                        .build()));
        MessageProjection proj = MessageProjection.forTarget(sufficientTarget, registry).orElseThrow();
        Map<String, ResolvedFieldPolicy> policies = proj.fieldPolicies(sourceType);
        assertThat(policies).containsKey("summary");
        ResolvedFieldPolicy summaryPolicy = policies.get("summary");
        assertThat(summaryPolicy.classification()).isEqualTo(PropagationClass.PROPAGATION_CLASS_DERIVED);
        assertThat(summaryPolicy.derived()).isTrue();
        assertThat(summaryPolicy.effectiveSensitivity()).isEqualTo("restricted");
        assertThat(summaryPolicy.contributingFields()).containsExactlyInAnyOrder(
                "test.projection.v1.CustomerSource.public_name",
                "test.projection.v1.CustomerSource.pii_email",
                "test.projection.v1.CustomerSource.restricted_tax_id");
    }

    private static FieldProjection fromPath(String path) {
        return FieldProjection.newBuilder()
                .setPaths(ProjectionPaths.newBuilder().addPath(path))
                .build();
    }

    private static Descriptor buildTarget(String name, FieldDescriptorProto... fields) throws Exception {
        DescriptorProto.Builder msg = DescriptorProto.newBuilder()
                .setName(name)
                .setOptions(MessageOptions.newBuilder()
                        .setExtension(ProjectionProto.sources,
                                ProjectionSources.newBuilder()
                                        .addSource("test.projection.v1.CustomerSource")
                                        .build())
                        .build());
        for (FieldDescriptorProto f : fields) {
            msg.addField(f);
        }
        FileDescriptor file = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/projection/v1/" + name.toLowerCase() + ".proto")
                        .setSyntax("proto3")
                        .setPackage("test.projection.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addDependency(PropagationProto.getDescriptor().getName())
                        .addDependency(ValidateProto.getDescriptor().getName())
                        .addDependency(ProjectionProto.getDescriptor().getName())
                        .addMessageType(msg)
                        .build(),
                new FileDescriptor[]{
                        MetadataProto.getDescriptor(),
                        PropagationProto.getDescriptor(),
                        ValidateProto.getDescriptor(),
                        ProjectionProto.getDescriptor()
                });
        return file.findMessageTypeByName(name);
    }

    private static FieldDescriptorProto field(String name, int number, FieldOptions options) {
        return FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .setType(FieldDescriptorProto.Type.TYPE_STRING)
                .setOptions(options)
                .build();
    }
}
