package ai.protomolt.proto.workflow;

import ai.protomolt.proto.meta.FieldMeta;
import ai.protomolt.proto.meta.FieldPropagation;
import ai.protomolt.proto.meta.MessageMeta;
import ai.protomolt.proto.meta.MetadataPropagationException;
import ai.protomolt.proto.meta.MetadataProto;
import ai.protomolt.proto.meta.PropagationClass;
import ai.protomolt.proto.meta.PropagationOperation;
import ai.protomolt.proto.meta.PropagationProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.DynamicMessage;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkflowMetadataPropagationTest {

    private static List<FileDescriptor> files;
    private static Descriptor itemType;
    private static Descriptor batchType;
    private static Descriptor weakCollectType;
    private static Descriptor strongCollectType;
    private static Descriptor weakFormType;
    private static Descriptor strongFormType;
    private static Descriptor streamRecordType;
    private static Descriptor weakJoinOutType;
    private static MethodDescriptor unaryEchoMethod;
    private static MethodDescriptor serverStreamMethod;

    @BeforeAll
    static void setUpSchema() throws Exception {
        DescriptorProto item = DescriptorProto.newBuilder()
                .setName("WorkItem")
                .setOptions(MessageOptions.newBuilder()
                        .setExtension(MetadataProto.message,
                                MessageMeta.newBuilder().setSensitivity("restricted").build())
                        .build())
                .addField(stringField("text", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .build()))
                .build();

        DescriptorProto batch = DescriptorProto.newBuilder()
                .setName("WorkBatch")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("items")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.workflow.v1.WorkItem"))
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("blocked_items")
                        .setNumber(2)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.workflow.v1.WorkItem")
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .addProhibitedOperations(
                                                        PropagationOperation.PROPAGATION_OPERATION_FAN_OUT)
                                                .build())
                                .build()))
                .build();

        DescriptorProto weakCollect = DescriptorProto.newBuilder()
                .setName("WeakBatchOut")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("results")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.workflow.v1.WorkItem")
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("public").build())
                                .build()))
                .build();

        DescriptorProto strongCollect = DescriptorProto.newBuilder()
                .setName("StrongBatchOut")
                .addField(FieldDescriptorProto.newBuilder()
                        .setName("results")
                        .setNumber(1)
                        .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                        .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".test.workflow.v1.WorkItem")
                        .setOptions(FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .build()))
                .build();

        DescriptorProto weakForm = DescriptorProto.newBuilder()
                .setName("WeakSummaryForm")
                .addField(stringField("summary", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("public").build())
                                .build()))
                .build();

        DescriptorProto strongForm = DescriptorProto.newBuilder()
                .setName("StrongSummaryForm")
                .addField(stringField("summary", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("restricted").build())
                                .build()))
                .build();

        DescriptorProto streamRecord = DescriptorProto.newBuilder()
                .setName("StreamEvent")
                .addField(stringField("join_key", 1, FieldOptions.getDefaultInstance()))
                .addField(stringField("prohibited_key", 2,
                        FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .setClassification(PropagationClass.PROPAGATION_CLASS_PROHIBITED)
                                                .build())
                                .build()))
                .addField(stringField("pii_payload", 3,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .build()))
                .build();

        DescriptorProto weakJoinOut = DescriptorProto.newBuilder()
                .setName("WeakStreamJoined")
                .addField(stringField("payload", 1, FieldOptions.getDefaultInstance()))
                .build();

        ServiceDescriptorProto svc = ServiceDescriptorProto.newBuilder()
                .setName("WorkerService")
                .addMethod(MethodDescriptorProto.newBuilder()
                        .setName("Echo")
                        .setInputType(".test.workflow.v1.WorkItem")
                        .setOutputType(".test.workflow.v1.WorkItem"))
                .addMethod(MethodDescriptorProto.newBuilder()
                        .setName("Watch")
                        .setInputType(".test.workflow.v1.WorkItem")
                        .setOutputType(".test.workflow.v1.StreamEvent")
                        .setServerStreaming(true))
                .build();

        FileDescriptor mainFile = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/workflow/v1/workflow_prop.proto")
                        .setSyntax("proto3")
                        .setPackage("test.workflow.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addDependency(PropagationProto.getDescriptor().getName())
                        .addMessageType(item)
                        .addMessageType(batch)
                        .addMessageType(weakCollect)
                        .addMessageType(strongCollect)
                        .addMessageType(weakForm)
                        .addMessageType(strongForm)
                        .addMessageType(streamRecord)
                        .addMessageType(weakJoinOut)
                        .addService(svc)
                        .build(),
                new FileDescriptor[]{
                        MetadataProto.getDescriptor(),
                        PropagationProto.getDescriptor()
                });

        files = List.of(
                MetadataProto.getDescriptor(),
                PropagationProto.getDescriptor(),
                mainFile);
        itemType = mainFile.findMessageTypeByName("WorkItem");
        batchType = mainFile.findMessageTypeByName("WorkBatch");
        weakCollectType = mainFile.findMessageTypeByName("WeakBatchOut");
        strongCollectType = mainFile.findMessageTypeByName("StrongBatchOut");
        weakFormType = mainFile.findMessageTypeByName("WeakSummaryForm");
        strongFormType = mainFile.findMessageTypeByName("StrongSummaryForm");
        streamRecordType = mainFile.findMessageTypeByName("StreamEvent");
        weakJoinOutType = mainFile.findMessageTypeByName("WeakStreamJoined");
        unaryEchoMethod = mainFile.findServiceByName("WorkerService").findMethodByName("Echo");
        serverStreamMethod = mainFile.findServiceByName("WorkerService").findMethodByName("Watch");
    }

    @Test
    void workflowVerifierEnforcesFanOutAndStructuredInferencePropagation() {
        WorkflowVerifier verifier = new WorkflowVerifier();

        CompiledWorkflow blockedFanOut = new CompiledWorkflow(
                "blocked-fanout",
                files,
                batchType,
                10_000,
                List.of(new CompiledWorkflow.Step(
                        "fan",
                        "worker",
                        false,
                        unaryEchoMethod,
                        null,
                        List.of(),
                        List.of(),
                        false,
                        0,
                        "",
                        null,
                        new CompiledWorkflow.EdgeSpec(
                                List.of("input"), batchType, List.of("blocked_items = input.blocked_items"),
                                List.of(), null, false),
                        new CompiledWorkflow.FanOutSpec(
                                "blocked_items", 10, 2, CompiledWorkflow.BranchFailurePolicy.FAIL_FAST,
                                strongCollectType, "results"))),
                null);
        assertThat(verifier.verify(blockedFanOut))
                .anyMatch(f -> f.error().contains("PROPAGATION_OPERATION_FAN_OUT"));

        CompiledWorkflow downgradeCollect = new CompiledWorkflow(
                "downgrade-collect",
                files,
                batchType,
                10_000,
                List.of(new CompiledWorkflow.Step(
                        "fan",
                        "worker",
                        false,
                        unaryEchoMethod,
                        null,
                        List.of(),
                        List.of(),
                        false,
                        0,
                        "",
                        null,
                        new CompiledWorkflow.EdgeSpec(
                                List.of("input"), batchType, List.of("items = input.items"),
                                List.of(), null, false),
                        new CompiledWorkflow.FanOutSpec(
                                "items", 10, 2, CompiledWorkflow.BranchFailurePolicy.FAIL_FAST,
                                weakCollectType, "results"))),
                null);
        assertThat(verifier.verify(downgradeCollect))
                .anyMatch(f -> f.kind().equals("fanOut")
                        && f.error().contains("downgrades branch output sensitivity"));

        CompiledWorkflow weakStructured = new CompiledWorkflow(
                "weak-structured",
                files,
                itemType,
                10_000,
                List.of(new CompiledWorkflow.Step(
                        "gen",
                        CompiledWorkflow.Step.STRUCTURED_DEPENDENCY,
                        false,
                        null,
                        null,
                        List.of(),
                        List.of(),
                        false,
                        0,
                        "",
                        new CompiledWorkflow.StructuredSpec(weakFormType, "test-model", 0),
                        new CompiledWorkflow.EdgeSpec(
                                List.of("input"), itemType, List.of("text = input.text"),
                                List.of(), null, false),
                        null)),
                null);
        assertThat(verifier.verify(weakStructured))
                .anyMatch(f -> f.kind().equals("structured")
                        && f.error().contains("downgrades grounding sensitivity ceiling 'restricted'"));

        CompiledWorkflow validStructured = new CompiledWorkflow(
                "valid-structured",
                files,
                itemType,
                10_000,
                List.of(new CompiledWorkflow.Step(
                        "gen",
                        CompiledWorkflow.Step.STRUCTURED_DEPENDENCY,
                        false,
                        null,
                        null,
                        List.of(),
                        List.of(),
                        false,
                        0,
                        "",
                        new CompiledWorkflow.StructuredSpec(strongFormType, "test-model", 0),
                        new CompiledWorkflow.EdgeSpec(
                                List.of("input"), itemType, List.of("text = input.text"),
                                List.of(), null, false),
                        null)),
                null);
        assertThat(verifier.verify(validStructured)).isEmpty();
    }

    @Test
    void streamJoinerFailsClosedBeforeOpeningStreamsOnProhibitedKeyOrDowngradedTarget() {
        ManagedChannel channel = InProcessChannelBuilder.forName("unused-prop-test")
                .directExecutor()
                .build();
        try {
            DynamicMessage req = DynamicMessage.getDefaultInstance(itemType);

            StreamJoiner.Side prohibitedLeft = new StreamJoiner.Side(
                    "a", channel, serverStreamMethod, req, "prohibited_key");
            StreamJoiner.Side cleanRight = new StreamJoiner.Side(
                    "b", channel, serverStreamMethod, req, "join_key");

            assertThatThrownBy(() -> new StreamJoiner(
                    StreamJoiner.Mode.KEYED,
                    prohibitedLeft,
                    cleanRight,
                    8,
                    streamRecordType,
                    List.of("join_key = a.join_key"),
                    List.of()))
                    .isInstanceOf(MetadataPropagationException.class)
                    .hasMessageContaining("PROHIBITED");

            StreamJoiner.Side cleanLeft = new StreamJoiner.Side(
                    "a", channel, serverStreamMethod, req, "join_key");
            assertThatThrownBy(() -> new StreamJoiner(
                    StreamJoiner.Mode.KEYED,
                    cleanLeft,
                    cleanRight,
                    8,
                    weakJoinOutType,
                    List.of("payload = a.pii_payload"),
                    List.of()))
                    .isInstanceOf( IllegalArgumentException.class)
                    .hasMessageContaining("Sensitivity downgrade");
        } finally {
            channel.shutdownNow();
        }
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
