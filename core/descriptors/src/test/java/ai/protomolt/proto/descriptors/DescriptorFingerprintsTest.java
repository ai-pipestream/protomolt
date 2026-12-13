package ai.protomolt.proto.descriptors;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.DescriptorProtos.SourceCodeInfo;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;
import com.google.protobuf.UnknownFieldSet;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DescriptorFingerprintsTest {
    @Test void preservesExistingCanonicalIdentityAndFileOrderIndependence() {
        var a = FileDescriptorProto.newBuilder().setName("a.proto").build();
        var b = FileDescriptorProto.newBuilder().setName("b.proto").build();
        // SHA-256 of the independently fixed canonical bytes:
        // 0a090a07612e70726f746f0a090a07622e70726f746f
        String expected = "d3c4d34b5ec2e9b260ab80af41371ecb32f4d3bb6c5114204a06783c7e6c833b";
        assertThat(DescriptorFingerprints.fingerprint(FileDescriptorSet.newBuilder().addFile(a).addFile(b).build())).isEqualTo(expected);
        assertThat(DescriptorFingerprints.fingerprint(FileDescriptorSet.newBuilder().addFile(b).addFile(a).build())).isEqualTo(expected);
    }

    @Test void streamedFingerprintMatchesCanonicalBytesAcrossBufferBoundaries() {
        var a = FileDescriptorProto.newBuilder().setName("a.proto")
                .setPackage("example".repeat(3000)).build();
        var b = FileDescriptorProto.newBuilder().setName("b.proto").build();
        var ordered = FileDescriptorSet.newBuilder().addFile(a).addFile(b).build();
        var reversed = FileDescriptorSet.newBuilder().addFile(b).addFile(a).build();
        assertThat(DescriptorFingerprints.bufferBytes(reversed)).isLessThan(ordered.getSerializedSize());
        assertThat(DescriptorFingerprints.fingerprint(reversed))
                .isEqualTo(MessageFingerprints.sha256Hex(ordered.toByteArray()));
    }

    @Test void preservesFileUnknownFieldsButNotSetEnvelopeUnknownFields() throws Exception {
        var unknown = UnknownFieldSet.newBuilder().addField(1000, UnknownFieldSet.Field.newBuilder().addVarint(7).build()).build();
        var original = FileDescriptorSet.newBuilder().addFile(FileDescriptorProto.newBuilder().setName("a.proto")).build();
        var changed = original.toBuilder().setFile(0, original.getFile(0).toBuilder().setUnknownFields(unknown)).build();
        assertThat(DescriptorFingerprints.fingerprint(changed)).isNotEqualTo(DescriptorFingerprints.fingerprint(original));
        assertThat(DescriptorFingerprints.fingerprint(FileDescriptorSet.parseFrom(changed.toByteArray())))
                .isEqualTo(DescriptorFingerprints.fingerprint(changed));
        assertThat(DescriptorFingerprints.fingerprint(original.toBuilder().setUnknownFields(unknown).build()))
                .isEqualTo(DescriptorFingerprints.fingerprint(original));
    }

    @Test void linkedClosureKeepsImportsAndCanDecodeWithoutRegistry() throws Exception {
        var type = com.google.protobuf.Type.getDescriptor();
        var closure = DescriptorFingerprints.closure(type);
        assertThat(closure.getFileCount()).isGreaterThan(1);
        var linked = GoogleDescriptorLoader.fromDescriptorSet(FileDescriptorSet.parseFrom(closure.toByteArray()));
        var restored = linked.stream().filter(file -> file.getName().equals(type.getFile().getName())).findFirst().orElseThrow()
                .findMessageTypeByName(type.getName());
        assertThat(DescriptorFingerprints.fingerprintOf(restored)).isEqualTo(DescriptorFingerprints.fingerprintOf(type));
        var original = com.google.protobuf.Type.newBuilder().setName("example.Record").build();
        var decoded = com.google.protobuf.DynamicMessage.parseFrom(restored, original.toByteArray());
        assertThat(decoded.getField(restored.findFieldByName("name"))).isEqualTo("example.Record");
    }

    @Test void serviceClosureFingerprintIsInvariantToSiblingServicesFileOrderAndSourceCodeInfo() throws Exception {
        FileDescriptorProto money = moneyProto(FieldDescriptorProto.Type.TYPE_INT64, 1);
        FileDescriptorProto orderModel = orderModelProto();
        FileDescriptorProto orderService = orderServiceProto("OrderReply");
        FileDescriptorProto unrelatedAudit = auditServiceProto();

        SourceCodeInfo comments = SourceCodeInfo.newBuilder()
                .addLocation(SourceCodeInfo.Location.newBuilder()
                        .addPath(4).addPath(0)
                        .setLeadingComments("Human documentation comment"))
                .build();

        FileDescriptorSet pipelineBundle = FileDescriptorSet.newBuilder()
                .addFile(orderService.toBuilder().setSourceCodeInfo(comments))
                .addFile(orderModel.toBuilder().setSourceCodeInfo(comments))
                .addFile(money.toBuilder().setSourceCodeInfo(comments))
                .build();
        FileDescriptorSet reflectedBundle = FileDescriptorSet.newBuilder()
                .addFile(unrelatedAudit)
                .addFile(money)
                .addFile(orderService)
                .addFile(orderModel)
                .build();

        List<FileDescriptor> pipelineLinked = GoogleDescriptorLoader.fromDescriptorSet(pipelineBundle);
        List<FileDescriptor> reflectedLinked = GoogleDescriptorLoader.fromDescriptorSet(reflectedBundle);
        ServiceDescriptor pipelineSvc = findService(pipelineLinked, "orders.v1.OrderService");
        ServiceDescriptor reflectedSvc = findService(reflectedLinked, "orders.v1.OrderService");

        String fromPipelineDescriptor = DescriptorFingerprints.serviceClosureFingerprint(pipelineSvc);
        String fromReflectedDescriptor = DescriptorFingerprints.serviceClosureFingerprint(reflectedSvc);
        String fromPipelineSet = DescriptorFingerprints.serviceClosureFingerprint(
                pipelineBundle, "orders.v1.OrderService");
        String fromReflectedSet = DescriptorFingerprints.serviceClosureFingerprint(
                reflectedBundle, "orders.v1.OrderService");

        assertThat(fromPipelineDescriptor).hasSize(64).matches("[0-9a-f]{64}");
        assertThat(fromReflectedDescriptor).isEqualTo(fromPipelineDescriptor);
        assertThat(fromPipelineSet).isEqualTo(fromPipelineDescriptor);
        assertThat(fromReflectedSet).isEqualTo(fromPipelineDescriptor);

        FileDescriptorSet closure = DescriptorFingerprints.serviceClosure(reflectedSvc);
        assertThat(closure.getFileList())
                .extracting(FileDescriptorProto::getName)
                .containsExactly("common/v1/money.proto", "orders/v1/model.proto", "orders/v1/service.proto");
        assertThat(closure.getFileList()).allMatch(f -> !f.hasSourceCodeInfo());

        Map<String, String> allReflected = DescriptorFingerprints.serviceClosureFingerprints(reflectedLinked);
        assertThat(allReflected).containsOnlyKeys("audit.v1.AuditService", "orders.v1.OrderService");
        assertThat(allReflected.get("orders.v1.OrderService")).isEqualTo(fromPipelineDescriptor);
        assertThat(DescriptorFingerprints.serviceClosureFingerprints(reflectedBundle))
                .isEqualTo(allReflected);
    }

    @Test void serviceClosureFingerprintDivergesOnDirectOrTransitiveSchemaChange() throws Exception {
        FileDescriptorSet baseline = FileDescriptorSet.newBuilder()
                .addFile(moneyProto(FieldDescriptorProto.Type.TYPE_INT64, 1))
                .addFile(orderModelProto())
                .addFile(orderServiceProto("OrderReply"))
                .build();
        String baselineFp = DescriptorFingerprints.serviceClosureFingerprint(
                baseline, "orders.v1.OrderService");

        FileDescriptorSet changedImportedFieldType = FileDescriptorSet.newBuilder()
                .addFile(moneyProto(FieldDescriptorProto.Type.TYPE_INT32, 1))
                .addFile(orderModelProto())
                .addFile(orderServiceProto("OrderReply"))
                .build();
        FileDescriptorSet changedImportedFieldNumber = FileDescriptorSet.newBuilder()
                .addFile(moneyProto(FieldDescriptorProto.Type.TYPE_INT64, 2))
                .addFile(orderModelProto())
                .addFile(orderServiceProto("OrderReply"))
                .build();
        FileDescriptorSet changedRpcOutput = FileDescriptorSet.newBuilder()
                .addFile(moneyProto(FieldDescriptorProto.Type.TYPE_INT64, 1))
                .addFile(orderModelProto())
                .addFile(orderServiceProto("OrderRequest"))
                .build();

        assertThat(DescriptorFingerprints.serviceClosureFingerprint(
                changedImportedFieldType, "orders.v1.OrderService")).isNotEqualTo(baselineFp);
        assertThat(DescriptorFingerprints.serviceClosureFingerprint(
                changedImportedFieldNumber, "orders.v1.OrderService")).isNotEqualTo(baselineFp);
        assertThat(DescriptorFingerprints.serviceClosureFingerprint(
                changedRpcOutput, "orders.v1.OrderService")).isNotEqualTo(baselineFp);
    }

    @Test void serviceClosureRefusesMissingServiceMissingImportsAndConflictingFiles() {
        FileDescriptorProto orderService = orderServiceProto("OrderReply");
        FileDescriptorSet incomplete = FileDescriptorSet.newBuilder().addFile(orderService).build();

        assertThatThrownBy(() -> DescriptorFingerprints.serviceClosure(incomplete, "orders.v1.OrderService"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing descriptor import 'orders/v1/model.proto'");
        assertThatThrownBy(() -> DescriptorFingerprints.serviceClosure(incomplete, "orders.v1.Unknown"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("absent from descriptor set");

        FileDescriptorSet conflictingFiles = FileDescriptorSet.newBuilder()
                .addFile(moneyProto(FieldDescriptorProto.Type.TYPE_INT64, 1))
                .addFile(moneyProto(FieldDescriptorProto.Type.TYPE_INT32, 1))
                .build();
        assertThatThrownBy(() -> DescriptorFingerprints.canonicalizeWithoutSourceInfo(conflictingFiles))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("conflicting descriptor file");
    }

    @Test void unlinkedServiceClosureSkipsAbsentWeakImport() {
        FileDescriptorProto serviceWithWeakImport = orderServiceProto("OrderReply").toBuilder()
                .addDependency("missing/v1/weak.proto")
                .addWeakDependency(1)
                .build();
        FileDescriptorSet weakOnly = FileDescriptorSet.newBuilder()
                .addFile(serviceWithWeakImport)
                .addFile(orderModelProto())
                .addFile(moneyProto(FieldDescriptorProto.Type.TYPE_INT64, 1))
                .build();
        FileDescriptorSet closure =
                DescriptorFingerprints.serviceClosure(weakOnly, "orders.v1.OrderService");
        assertThat(closure.getFileList().stream().map(FileDescriptorProto::getName))
                .containsExactlyInAnyOrder(
                        "orders/v1/service.proto", "orders/v1/model.proto", "common/v1/money.proto");
    }

    private static ServiceDescriptor findService(List<FileDescriptor> files, String fullName) {
        for (FileDescriptor file : files) {
            for (ServiceDescriptor service : file.getServices()) {
                if (service.getFullName().equals(fullName)) {
                    return service;
                }
            }
        }
        throw new AssertionError("Service not found: " + fullName);
    }

    private static FileDescriptorProto moneyProto(FieldDescriptorProto.Type unitsType, int unitsNumber) {
        return FileDescriptorProto.newBuilder()
                .setName("common/v1/money.proto")
                .setPackage("common.v1")
                .setSyntax("proto3")
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("Money")
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("units")
                                .setNumber(unitsNumber)
                                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(unitsType)))
                .build();
    }

    private static FileDescriptorProto orderModelProto() {
        return FileDescriptorProto.newBuilder()
                .setName("orders/v1/model.proto")
                .setPackage("orders.v1")
                .setSyntax("proto3")
                .addDependency("common/v1/money.proto")
                .addPublicDependency(0)
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("OrderRequest")
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("total")
                                .setNumber(1)
                                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                                .setTypeName(".common.v1.Money")))
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("OrderReply")
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("order_id")
                                .setNumber(1)
                                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                .setType(FieldDescriptorProto.Type.TYPE_STRING)))
                .build();
    }

    private static FileDescriptorProto orderServiceProto(String outputMessageSimpleName) {
        return FileDescriptorProto.newBuilder()
                .setName("orders/v1/service.proto")
                .setPackage("orders.v1")
                .setSyntax("proto3")
                .addDependency("orders/v1/model.proto")
                .addService(ServiceDescriptorProto.newBuilder()
                        .setName("OrderService")
                        .addMethod(MethodDescriptorProto.newBuilder()
                                .setName("Place")
                                .setInputType(".orders.v1.OrderRequest")
                                .setOutputType(".orders.v1." + outputMessageSimpleName)))
                .build();
    }

    private static FileDescriptorProto auditServiceProto() {
        return FileDescriptorProto.newBuilder()
                .setName("audit/v1/audit.proto")
                .setPackage("audit.v1")
                .setSyntax("proto3")
                .addMessageType(DescriptorProto.newBuilder().setName("Ping"))
                .addService(ServiceDescriptorProto.newBuilder()
                        .setName("AuditService")
                        .addMethod(MethodDescriptorProto.newBuilder()
                                .setName("Check")
                                .setInputType(".audit.v1.Ping")
                                .setOutputType(".audit.v1.Ping")))
                .build();
    }
}
