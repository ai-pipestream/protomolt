package ai.protomolt.proto.grpc.service.contract;

import ai.protomolt.proto.grpc.workflow.v1.BranchFailurePolicy;
import ai.protomolt.proto.grpc.workflow.v1.CelMappingRule;
import ai.protomolt.proto.grpc.workflow.v1.FanOutSpec;
import ai.protomolt.proto.grpc.workflow.v1.ServiceDependency;
import ai.protomolt.proto.grpc.workflow.v1.StepCompletion;
import ai.protomolt.proto.grpc.workflow.v1.TypedEdge;
import ai.protomolt.proto.pipeline.v1.CollectStep;
import ai.protomolt.proto.pipeline.v1.EdgeCardinality;
import ai.protomolt.proto.pipeline.v1.GrpcCallStep;
import ai.protomolt.proto.pipeline.v1.MethodShape;
import ai.protomolt.proto.pipeline.v1.Pipeline;
import ai.protomolt.proto.pipeline.v1.PipelineOutput;
import ai.protomolt.proto.pipeline.v1.PipelineStep;
import ai.protomolt.proto.pipeline.v1.UnnestStep;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.Duration;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The submit-pipeline contract carries protobuf from end to end.
 *
 * <p>The verb exists because the earlier way to submit a durable pipeline was a JSON envelope
 * in submit-workflow's {@code workflow} field. These assertions pin what replaced it: a typed
 * {@code Pipeline}, a typed {@code FileDescriptorSet}, the input as bytes, and no structure
 * anywhere a JSON document could ride in again.
 */
class PipelineSubmissionContractTest {

    private static final Set<String> JSON_CARRIERS = Set.of(
            "google.protobuf.Struct", "google.protobuf.Value", "google.protobuf.ListValue");

    private static Descriptor type(String name) {
        Descriptor descriptor = ProtoMoltServiceSchema.file().findMessageTypeByName(name);
        assertThat(descriptor).as("message %s", name).isNotNull();
        return descriptor;
    }

    @Test
    void submitPipelineIsAnRpcWithItsOwnRequestAndResponse() {
        MethodDescriptor method = ProtoMoltServiceSchema.service().findMethodByName("SubmitPipeline");
        assertThat(method).isNotNull();
        assertThat(method.getInputType().getFullName())
                .isEqualTo("ai.protomolt.proto.grpc.service.v1.SubmitPipelineRequest");
        assertThat(method.getOutputType().getFullName())
                .isEqualTo("ai.protomolt.proto.grpc.service.v1.SubmitPipelineResponse");
        assertThat(method.isClientStreaming()).isFalse();
        assertThat(method.isServerStreaming()).isFalse();
    }

    @Test
    void theRequestIsTypedProtobufWithNoJsonEnvelope() {
        Descriptor request = type("SubmitPipelineRequest");
        assertThat(request.findFieldByName("pipeline").getMessageType().getFullName())
                .isEqualTo(Pipeline.getDescriptor().getFullName());
        assertThat(request.findFieldByName("descriptor_set").getMessageType().getFullName())
                .isEqualTo(FileDescriptorSet.getDescriptor().getFullName());
        FieldDescriptor input = request.findFieldByName("input");
        assertThat(input.getType()).isEqualTo(FieldDescriptor.Type.BYTES);
        assertThat(input.isRepeated()).isFalse();
        FieldDescriptor rootFiles = request.findFieldByName("root_files");
        assertThat(rootFiles.getType()).isEqualTo(FieldDescriptor.Type.STRING);
        assertThat(rootFiles.isRepeated()).isTrue();
        assertThat(request.findFieldByName("job_id").getType())
                .isEqualTo(FieldDescriptor.Type.STRING);
        assertThat(request.getFields()).hasSize(5);

        // Nothing the request reaches, the pipeline and the descriptor set included, is a
        // structure a JSON document could be smuggled through.
        Set<String> seen = new HashSet<>();
        Deque<Descriptor> pending = new ArrayDeque<>(List.of(request));
        while (!pending.isEmpty()) {
            Descriptor next = pending.pop();
            if (!seen.add(next.getFullName())) {
                continue;
            }
            assertThat(JSON_CARRIERS).as("%s is reachable from the request", next.getFullName())
                    .doesNotContain(next.getFullName());
            for (FieldDescriptor field : next.getFields()) {
                if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                    pending.push(field.getMessageType());
                }
            }
        }
        assertThat(seen).contains(Pipeline.getDescriptor().getFullName(),
                "google.protobuf.FileDescriptorProto");
    }

    /**
     * The service compiles pipeline.proto from source while the jobs service decodes the field
     * with the generated class. Both must read the same bytes as the same fields, or the verb
     * would store a pipeline other than the one the caller sent.
     */
    @Test
    void theContractPipelineReadsTheGeneratedPipelineWithoutUnknownFields() throws Exception {
        Pipeline pipeline = everyKindOfStep();
        Descriptor contractPipeline =
                type("SubmitPipelineRequest").findFieldByName("pipeline").getMessageType();
        assertThat(contractPipeline).isNotSameAs(Pipeline.getDescriptor());

        DynamicMessage read = DynamicMessage.parseFrom(contractPipeline, pipeline.toByteString());
        assertNoUnknownFields(read, "pipeline");
        assertThat(Pipeline.parseFrom(read.toByteString())).isEqualTo(pipeline);
    }

    @Test
    void theRequestRulesRefuseAMissingPipelineOrDescriptorSet() {
        Descriptor request = type("SubmitPipelineRequest");
        ValidationResult empty = ProtoValidator.forMessageType(request)
                .validate(DynamicMessage.getDefaultInstance(request));
        assertThat(empty.valid()).isFalse();
        assertThat(empty.violations())
                .anyMatch(v -> v.path().equals("pipeline") && v.ruleId().equals("required"))
                .anyMatch(v -> v.path().equals("descriptor_set") && v.ruleId().equals("required"))
                .anyMatch(v -> v.path().startsWith("root_files")
                        && v.ruleId().equals("repeated.min_items"))
                // Empty input bytes are the encoding of an all-default input message.
                .noneMatch(v -> v.path().startsWith("input"))
                // An absent job id means the server mints one.
                .noneMatch(v -> v.path().startsWith("job_id"));
    }

    @Test
    void theRequestRulesRefuseRepeatedRootFilesAndAMalformedJobId() {
        Descriptor request = type("SubmitPipelineRequest");
        DynamicMessage repeated = DynamicMessage.newBuilder(request)
                .addRepeatedField(request.findFieldByName("root_files"), "orders.proto")
                .addRepeatedField(request.findFieldByName("root_files"), "orders.proto")
                .setField(request.findFieldByName("job_id"), "not-a-uuid")
                .build();
        ValidationResult result = ProtoValidator.forMessageType(request).validate(repeated);
        assertThat(result.violations())
                .anyMatch(v -> v.path().startsWith("root_files")
                        && v.ruleId().equals("repeated.unique"))
                .anyMatch(v -> v.path().equals("job_id") && v.ruleId().equals("string.uuid"));

        DynamicMessage distinct = DynamicMessage.newBuilder(request)
                .addRepeatedField(request.findFieldByName("root_files"), "orders.proto")
                .addRepeatedField(request.findFieldByName("root_files"), "billing.proto")
                .setField(request.findFieldByName("job_id"), UUID.randomUUID().toString())
                .setField(request.findFieldByName("input"), ByteString.copyFromUtf8("\n\u0001x"))
                .build();
        assertThat(ProtoValidator.forMessageType(request).validate(distinct).violations())
                .noneMatch(v -> v.path().startsWith("root_files"))
                .noneMatch(v -> v.path().startsWith("job_id"))
                .noneMatch(v -> v.path().startsWith("input"));
    }

    @Test
    void theResponseRulesTieOkToAJobAndARefusalToItsReason() {
        Descriptor response = type("SubmitPipelineResponse");
        ProtoValidator validator = ProtoValidator.forMessageType(response);
        FieldDescriptor ok = response.findFieldByName("ok");
        FieldDescriptor jobId = response.findFieldByName("job_id");
        FieldDescriptor error = response.findFieldByName("error");

        assertThat(validator.validate(DynamicMessage.newBuilder(response)
                .setField(ok, true).build()).violations())
                .anyMatch(v -> v.ruleId().equals("submit_pipeline.accepted_names_its_job"));
        assertThat(validator.validate(DynamicMessage.newBuilder(response)
                .setField(ok, true)
                .setField(jobId, UUID.randomUUID().toString())
                .setField(error, "left over").build()).violations())
                .anyMatch(v -> v.ruleId().equals("submit_pipeline.accepted_names_its_job"));
        assertThat(validator.validate(DynamicMessage.getDefaultInstance(response)).violations())
                .anyMatch(v -> v.ruleId().equals("submit_pipeline.refusal_says_why"));

        assertThat(validator.validate(DynamicMessage.newBuilder(response)
                .setField(ok, true)
                .setField(jobId, UUID.randomUUID().toString())
                .setField(response.findFieldByName("status"), "QUEUED").build()).valid())
                .isTrue();
        assertThat(validator.validate(DynamicMessage.newBuilder(response)
                .setField(error, "descriptor_set does not link").build()).valid())
                .isTrue();
    }

    private static void assertNoUnknownFields(Message message, String path) {
        assertThat(message.getUnknownFields().asMap()).as("unknown fields at %s", path).isEmpty();
        message.getAllFields().forEach((field, value) -> {
            if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                return;
            }
            if (field.isRepeated()) {
                List<?> elements = (List<?>) value;
                for (int i = 0; i < elements.size(); i++) {
                    assertNoUnknownFields((Message) elements.get(i),
                            path + "." + field.getName() + "[" + i + "]");
                }
            } else {
                assertNoUnknownFields((Message) value, path + "." + field.getName());
            }
        });
    }

    /** A pipeline touching every step kind and every embedded workflow message. */
    private static Pipeline everyKindOfStep() {
        String fingerprint = "ab".repeat(32);
        return Pipeline.newBuilder()
                .setName("contract-pipeline")
                .setDescription("every step kind")
                .setInputType("contract.v1.Order")
                .setDescriptorFingerprint(fingerprint)
                .addDependencies(ServiceDependency.newBuilder()
                        .setAlias("orders")
                        .setServiceProfile("orders")
                        .setEndpoint("orders")
                        .setDescriptorFingerprint(fingerprint)
                        .putServiceClosureFingerprints("contract.v1.Orders", "cd".repeat(32)))
                .addSteps(PipelineStep.newBuilder()
                        .setName("price")
                        .setDependency("orders")
                        .setWhen("input.total > 0")
                        .setDeadline(Duration.newBuilder().setSeconds(5))
                        .setGrpcCall(GrpcCallStep.newBuilder()
                                .setMethod("contract.v1.Orders/Price")
                                .setMethodShape(MethodShape.METHOD_SHAPE_UNARY)
                                .setEdge(TypedEdge.newBuilder()
                                        .addSources("input")
                                        .setProduceType("contract.v1.Order")
                                        .addRules("id = input.id")
                                        .addCelRules(CelMappingRule.newBuilder()
                                                .setFilter("input.total > 0")
                                                .setSelector("input.total * 2")
                                                .setTarget("total")
                                                .addFallback("0")))
                                .setFanOut(FanOutSpec.newBuilder()
                                        .setItems("lines")
                                        .setCollectType("contract.v1.Lines")
                                        .setCollectInto("lines")
                                        .setMaxItems(8)
                                        .setMaxConcurrency(2)
                                        .setFailurePolicy(
                                                BranchFailurePolicy.BRANCH_FAILURE_POLICY_CONTINUE))
                                .setEdgeCardinality(EdgeCardinality.EDGE_CARDINALITY_ONE)
                                .setOutputCardinality(EdgeCardinality.EDGE_CARDINALITY_ONE)
                                .setValidateResponse(true)
                                .setCompletion(StepCompletion.STEP_COMPLETION_LIVE)))
                .addSteps(PipelineStep.newBuilder()
                        .setName("each_line")
                        .setUnnest(UnnestStep.newBuilder()
                                .setSource("price")
                                .setPath("lines")))
                .addSteps(PipelineStep.newBuilder()
                        .setName("all_lines")
                        .setCollect(CollectStep.newBuilder()
                                .setSource("each_line")
                                .setCollectType("contract.v1.Lines")
                                .setCollectInto("lines")))
                .setOutput(PipelineOutput.newBuilder()
                        .setType("contract.v1.Lines")
                        .addRules("lines = all_lines.lines"))
                .setDeadline(Duration.newBuilder().setSeconds(30))
                .setSourceWorkflowName("contract-workflow")
                .setSourceWorkflowFingerprint(fingerprint)
                .setMaxStreamMessages(64)
                .build();
    }
}
