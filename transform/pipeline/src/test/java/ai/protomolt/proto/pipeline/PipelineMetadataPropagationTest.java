package ai.protomolt.proto.pipeline;

import ai.protomolt.proto.grpc.workflow.v1.ServiceDependency;
import ai.protomolt.proto.grpc.workflow.v1.StructuredGenerationSpec;
import ai.protomolt.proto.grpc.workflow.v1.TypedEdge;
import ai.protomolt.proto.meta.FieldMeta;
import ai.protomolt.proto.meta.FieldPropagation;
import ai.protomolt.proto.meta.MessageMeta;
import ai.protomolt.proto.meta.MetadataProto;
import ai.protomolt.proto.meta.PropagationClass;
import ai.protomolt.proto.meta.PropagationOperation;
import ai.protomolt.proto.meta.PropagationProto;
import ai.protomolt.proto.pipeline.v1.CollectStep;
import ai.protomolt.proto.pipeline.v1.Pipeline;
import ai.protomolt.proto.pipeline.v1.PipelineStep;
import ai.protomolt.proto.pipeline.v1.StructuredStep;
import ai.protomolt.proto.pipeline.v1.UnnestStep;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Duration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PipelineMetadataPropagationTest {

    private static List<FileDescriptor> files;
    private static String fingerprint;

    @BeforeAll
    static void setUpDescriptors() throws Exception {
        DescriptorProto sensitiveItem = DescriptorProto.newBuilder()
                .setName("SensitiveItem")
                .setOptions(MessageOptions.newBuilder()
                        .setExtension(MetadataProto.message,
                                MessageMeta.newBuilder().setSensitivity("restricted").build())
                        .build())
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("body")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING)
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .build()))
                .build();

        DescriptorProto batchInput = DescriptorProto.newBuilder()
                .setName("BatchInput")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("items")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.pipeline.v1.SensitiveItem"))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("prohibited_items")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.pipeline.v1.SensitiveItem")
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .addProhibitedOperations(
                                                        PropagationOperation.PROPAGATION_OPERATION_FAN_OUT)
                                                .build())
                                .build()))
                .build();

        DescriptorProto weakCollect = DescriptorProto.newBuilder()
                .setName("WeakCollect")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("results")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.pipeline.v1.SensitiveItem")
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("public").build())
                                .build()))
                .build();

        DescriptorProto strongCollect = DescriptorProto.newBuilder()
                .setName("StrongCollect")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("results")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.pipeline.v1.SensitiveItem")
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .build()))
                .build();

        DescriptorProto weakForm = DescriptorProto.newBuilder()
                .setName("WeakForm")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("summary")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING)
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("public").build())
                                .build()))
                .build();

        DescriptorProto strongForm = DescriptorProto.newBuilder()
                .setName("StrongForm")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("summary")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                        .setType(FieldDescriptorProto.Type.TYPE_STRING)
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .build()))
                .build();

        FileDescriptor mainFile = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/pipeline/v1/prop.proto")
                        .setSyntax("proto3")
                        .setPackage("test.pipeline.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addDependency(PropagationProto.getDescriptor().getName())
                        .addMessageType(sensitiveItem)
                        .addMessageType(batchInput)
                        .addMessageType(weakCollect)
                        .addMessageType(strongCollect)
                        .addMessageType(weakForm)
                        .addMessageType(strongForm)
                        .build(),
                new FileDescriptor[]{
                        MetadataProto.getDescriptor(),
                        PropagationProto.getDescriptor()
                });
        files = List.of(
                MetadataProto.getDescriptor(),
                PropagationProto.getDescriptor(),
                mainFile);
        fingerprint = DescriptorSets.fingerprint(files);
    }

    @Test
    void rejectsProhibitedUnnestAndSensitivityDowngradeOnCollect() {
        PipelineChecker checker = new PipelineChecker();

        Pipeline prohibitedUnnest = basePipeline()
                .addSteps(PipelineStep.newBuilder()
                        .setName("split")
                        .setUnnest(UnnestStep.newBuilder()
                                .setSource("input")
                                .setPath("prohibited_items")))
                .build();
        List<PipelineChecker.Finding> unnestFindings = checker.verify(prohibitedUnnest, files);
        assertThat(unnestFindings).anyMatch(f ->
                f.kind().equals("unnest") && f.error().contains("PROPAGATION_OPERATION_FAN_OUT"));

        Pipeline downgradeCollect = basePipeline()
                .addSteps(PipelineStep.newBuilder()
                        .setName("split")
                        .setUnnest(UnnestStep.newBuilder()
                                .setSource("input")
                                .setPath("items")))
                .addSteps(PipelineStep.newBuilder()
                        .setName("gathered")
                        .setCollect(CollectStep.newBuilder()
                                .setSource("split")
                                .setCollectType("test.pipeline.v1.WeakCollect")
                                .setCollectInto("results")))
                .build();
        List<PipelineChecker.Finding> collectFindings = checker.verify(downgradeCollect, files);
        assertThat(collectFindings).anyMatch(f ->
                f.kind().equals("collect") && f.error().contains("downgrades branch output sensitivity"));

        Pipeline validCollect = basePipeline()
                .addSteps(PipelineStep.newBuilder()
                        .setName("split")
                        .setUnnest(UnnestStep.newBuilder()
                                .setSource("input")
                                .setPath("items")))
                .addSteps(PipelineStep.newBuilder()
                        .setName("gathered")
                        .setCollect(CollectStep.newBuilder()
                                .setSource("split")
                                .setCollectType("test.pipeline.v1.StrongCollect")
                                .setCollectInto("results")))
                .build();
        assertThat(checker.verify(validCollect, files)).isEmpty();
    }

    @Test
    void enforcesStructuredInferenceGroundingSensitivityCeiling() {
        PipelineChecker checker = new PipelineChecker();

        Pipeline weakStructured = basePipeline()
                .setInputType("test.pipeline.v1.SensitiveItem")
                .addSteps(PipelineStep.newBuilder()
                        .setName("extract")
                        .setDependency("structured-generation")
                        .setStructured(StructuredStep.newBuilder()
                                .setSpec(StructuredGenerationSpec.newBuilder()
                                        .setTargetType("test.pipeline.v1.WeakForm")
                                        .setModel("test-model"))
                                .setEdge(TypedEdge.newBuilder()
                                        .addSources("input")
                                        .setProduceType("test.pipeline.v1.SensitiveItem")
                                        .addRules("body = input.body"))))
                .build();
        List<PipelineChecker.Finding> weakFindings = checker.verify(weakStructured, files);
        assertThat(weakFindings).anyMatch(f ->
                f.kind().equals("structured")
                        && f.error().contains("downgrades grounding sensitivity ceiling 'restricted'"));

        Pipeline strongStructured = basePipeline()
                .setInputType("test.pipeline.v1.SensitiveItem")
                .addSteps(PipelineStep.newBuilder()
                        .setName("extract")
                        .setDependency("structured-generation")
                        .setStructured(StructuredStep.newBuilder()
                                .setSpec(StructuredGenerationSpec.newBuilder()
                                        .setTargetType("test.pipeline.v1.StrongForm")
                                        .setModel("test-model"))
                                .setEdge(TypedEdge.newBuilder()
                                        .addSources("input")
                                        .setProduceType("test.pipeline.v1.SensitiveItem")
                                        .addRules("body = input.body"))))
                .build();
        assertThat(checker.verify(strongStructured, files)).isEmpty();
    }

    private static Pipeline.Builder basePipeline() {
        return Pipeline.newBuilder()
                .setName("propagation-check")
                .setInputType("test.pipeline.v1.BatchInput")
                .setDescriptorFingerprint(fingerprint)
                .addDependencies(ServiceDependency.newBuilder()
                        .setAlias("structured-generation")
                        .setServiceProfile("structured-generation")
                        .setEndpoint("local")
                        .setDescriptorFingerprint(fingerprint))
                .setDeadline(Duration.newBuilder().setSeconds(30))
                .setMaxStreamMessages(100);
    }
}
