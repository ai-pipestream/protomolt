package ai.protomolt.proto.inference.structured;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.inference.spi.ChunkObserver;
import ai.protomolt.proto.inference.spi.InferenceCatalog;
import ai.protomolt.proto.inference.spi.InferenceEngines;
import ai.protomolt.proto.inference.spi.InferenceProvider;
import ai.protomolt.proto.inference.v1.FinishReason;
import ai.protomolt.proto.inference.v1.GenerateRequest;
import ai.protomolt.proto.inference.v1.GenerateResponse;
import ai.protomolt.proto.inference.v1.GenerateStreamRequest;
import ai.protomolt.proto.inference.v1.GenerateStructuredRequest;
import ai.protomolt.proto.inference.v1.GenerateStructuredResponse;
import ai.protomolt.proto.inference.v1.ModelCapabilities;
import ai.protomolt.proto.inference.v1.ModelEntry;
import ai.protomolt.proto.meta.FieldMeta;
import ai.protomolt.proto.meta.FieldPropagation;
import ai.protomolt.proto.meta.MetadataProto;
import ai.protomolt.proto.meta.PropagationOperation;
import ai.protomolt.proto.meta.PropagationProto;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StructuredGeneratorPropagationTest {

    private static Descriptor piiGroundingType;
    private static Descriptor prohibitedGroundingType;
    private static Descriptor publicTargetType;
    private static Descriptor piiTargetType;
    private static DescriptorRegistry descriptorRegistry;

    @BeforeAll
    static void setUpTypes() throws Exception {
        DescriptorProto piiGrounding = DescriptorProto.newBuilder()
                .setName("PiiGrounding")
                .addField(stringField("patient_note", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .build()))
                .build();

        DescriptorProto prohibitedGrounding = DescriptorProto.newBuilder()
                .setName("ProhibitedGrounding")
                .addField(stringField("raw_key", 1,
                        FieldOptions.newBuilder()
                                .setExtension(PropagationProto.fieldPropagation,
                                        FieldPropagation.newBuilder()
                                                .addProhibitedOperations(
                                                        PropagationOperation.PROPAGATION_OPERATION_INFERENCE)
                                                .build())
                                .build()))
                .build();

        DescriptorProto publicTarget = DescriptorProto.newBuilder()
                .setName("PublicSummary")
                .addField(stringField("headline", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("public").build())
                                .build()))
                .build();

        DescriptorProto piiTarget = DescriptorProto.newBuilder()
                .setName("PiiSummary")
                .addField(stringField("headline", 1,
                        FieldOptions.newBuilder()
                                .setExtension(MetadataProto.field,
                                        FieldMeta.newBuilder().setSensitivity("pii").build())
                                .build()))
                .build();

        FileDescriptor file = FileDescriptor.buildFrom(
                FileDescriptorProto.newBuilder()
                        .setName("test/inference/v1/structured_prop.proto")
                        .setSyntax("proto3")
                        .setPackage("test.inference.v1")
                        .addDependency(MetadataProto.getDescriptor().getName())
                        .addDependency(PropagationProto.getDescriptor().getName())
                        .addMessageType(piiGrounding)
                        .addMessageType(prohibitedGrounding)
                        .addMessageType(publicTarget)
                        .addMessageType(piiTarget)
                        .build(),
                new FileDescriptor[]{
                        MetadataProto.getDescriptor(),
                        PropagationProto.getDescriptor()
                });

        piiGroundingType = file.findMessageTypeByName("PiiGrounding");
        prohibitedGroundingType = file.findMessageTypeByName("ProhibitedGrounding");
        publicTargetType = file.findMessageTypeByName("PublicSummary");
        piiTargetType = file.findMessageTypeByName("PiiSummary");
        descriptorRegistry = DescriptorRegistry.create();
        descriptorRegistry.registerFile(file);
    }

    @Test
    void refusesProhibitedOrDowngradedGroundingBeforeCallingProvider() {
        AtomicInteger providerCalls = new AtomicInteger();
        StructuredGenerator generator = buildGenerator(providerCalls);

        DynamicMessage prohibitedMsg = DynamicMessage.newBuilder(prohibitedGroundingType)
                .setField(prohibitedGroundingType.findFieldByName("raw_key"), "secret-123")
                .build();
        GenerateStructuredRequest prohibitedReq = GenerateStructuredRequest.newBuilder()
                .setModel("mock-structured")
                .setTargetType(piiTargetType.getFullName())
                .setGrounding(packAny(prohibitedMsg))
                .build();

        assertThatThrownBy(() -> generator.generate(prohibitedReq))
                .isInstanceOf(StructuredGenerationException.class)
                .hasMessageContaining("PROPAGATION_OPERATION_INFERENCE");
        assertThat(providerCalls.get()).isZero();

        DynamicMessage piiMsg = DynamicMessage.newBuilder(piiGroundingType)
                .setField(piiGroundingType.findFieldByName("patient_note"), "Alice lab results")
                .build();
        GenerateStructuredRequest downgradeReq = GenerateStructuredRequest.newBuilder()
                .setModel("mock-structured")
                .setTargetType(publicTargetType.getFullName())
                .setGrounding(packAny(piiMsg))
                .build();

        assertThatThrownBy(() -> generator.generate(downgradeReq))
                .isInstanceOf(StructuredGenerationException.class)
                .hasMessageContaining("downgrades grounding sensitivity ceiling 'pii'");
        assertThat(providerCalls.get()).isZero();

        GenerateStructuredRequest allowedReq = GenerateStructuredRequest.newBuilder()
                .setModel("mock-structured")
                .setTargetType(piiTargetType.getFullName())
                .setGrounding(packAny(piiMsg))
                .build();
        GenerateStructuredResponse ok = generator.generate(allowedReq);
        assertThat(ok.getMessage().getTypeUrl()).endsWith(piiTargetType.getFullName());
        assertThat(providerCalls.get()).isEqualTo(1);
    }

    private static Any packAny(DynamicMessage msg) {
        return Any.newBuilder()
                .setTypeUrl("type.googleapis.com/" + msg.getDescriptorForType().getFullName())
                .setValue(msg.toByteString())
                .build();
    }

    private static StructuredGenerator buildGenerator(AtomicInteger providerCalls) {
        InferenceProvider mockProvider = new InferenceProvider() {
            @Override
            public String id() {
                return "mock";
            }

            @Override
            public GenerateResponse generate(ModelEntry model, GenerateRequest request) {
                providerCalls.incrementAndGet();
                return GenerateResponse.newBuilder()
                        .setModel(model.getId())
                        .setProvider("mock")
                        .setModelVersion(model.getBackendModel())
                        .setText("{\"headline\": \"Classified summary\"}")
                        .setFinishReason(FinishReason.FINISH_REASON_STOP)
                        .build();
            }

            @Override
            public void generateStream(
                    ModelEntry model, GenerateStreamRequest request, ChunkObserver observer) {
                throw new UnsupportedOperationException();
            }
        };

        InferenceCatalog catalog = new InferenceCatalog();
        InferenceEngines engines = new InferenceEngines(catalog, List.of(mockProvider));
        engines.register(ModelEntry.newBuilder()
                .setId("mock-structured")
                .setProvider("mock")
                .setBackendModel("mock-v1")
                .setEndpoint("https://mock.local")
                .setCapabilities(ModelCapabilities.newBuilder().setStructuredOutput(true))
                .build());
        return new StructuredGenerator(engines, descriptorRegistry);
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
