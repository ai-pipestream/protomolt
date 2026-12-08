package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.projection.MessageProjection;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.LocalInputFile;

/**
 * Compiled in-memory protobuf schemas, row builders, and Parquet group reader utilities for
 * {@link ParquetSaveAsRenditionIT}.
 */
final class ParquetSaveAsTestSchemas {
    private static final String IT_PROTO = """
            syntax = "proto3";
            package pq.saveas.it;

            import "google/protobuf/any.proto";
            import "google/protobuf/struct.proto";
            import "google/protobuf/timestamp.proto";
            import "ai/protomolt/proto/meta/v1/metadata.proto";
            import "ai/protomolt/proto/projection/v1/projection.proto";
            import "ai/protomolt/proto/validate/v1/validate.proto";

            enum ExportStatus {
              EXPORT_STATUS_UNSPECIFIED = 0;
              EXPORT_STATUS_VERIFIED = 1;
            }

            message Observation {
              string obs_id = 1 [(ai.protomolt.proto.validate.v1.field).required = true];
              uint64 high_counter = 2;
              fixed64 max_counter = 3;
              optional string comment = 4;
              string contact_email = 5 [(ai.protomolt.proto.meta.v1.field) = {sensitivity: "pii"}];
              optional string secret_token = 6 [(ai.protomolt.proto.meta.v1.field) = {sensitivity: "secret"}];
              ExportStatus status = 7;
              google.protobuf.Timestamp recorded_at = 8;
              google.protobuf.Struct attributes = 9;
              string unprojected_detail = 10;
            }

            message RecursiveTree {
              string label = 1;
              RecursiveTree child = 2;
            }

            message EmptyPayload {}

            message AnyCarrier {
              string carrier_id = 1;
              string title = 2;
              google.protobuf.Any raw_any = 3;
            }

            message OnlyAny {
              google.protobuf.Any primary_any = 1;
              google.protobuf.Any secondary_any = 2;
            }

            message LineItem {
              string sku = 1;
              int64 units = 2;
              string buyer_email = 3 [(ai.protomolt.proto.meta.v1.field) = {sensitivity: "pii"}];
            }

            message InvoiceDocument {
              string invoice_id = 1 [(ai.protomolt.proto.validate.v1.field).required = true];
              repeated LineItem line_items = 2;
            }

            message InvoiceLineParquetRow {
              option (ai.protomolt.proto.projection.v1.sources) = {
                source: "pq.saveas.it.LineItem"
              };
              string sku = 1 [
                (ai.protomolt.proto.validate.v1.field).required = true,
                (ai.protomolt.proto.projection.v1.from) = { paths: { path: "sku" } }
              ];
              int64 units = 2 [
                (ai.protomolt.proto.validate.v1.field) = { required: true, int64: { gt: 0 } },
                (ai.protomolt.proto.projection.v1.from) = { paths: { path: "units" } }
              ];
              string buyer_email = 3 [
                (ai.protomolt.proto.meta.v1.field) = {sensitivity: "pii"},
                (ai.protomolt.proto.projection.v1.from) = { paths: { path: "buyer_email" } }
              ];
            }
            """;

    static FileDescriptor itFile;
    static Descriptor observationDesc;
    static Descriptor recursiveDesc;
    static Descriptor emptyDesc;
    static Descriptor anyCarrierDesc;
    static Descriptor onlyAnyDesc;
    static Descriptor invoiceDesc;
    static Descriptor lineItemDesc;
    static MessageProjection invoiceLineProjection;

    record ObservationInput(
            String obsId,
            long highCounter,
            long maxCounter,
            String comment,
            String email,
            String secret) {}

    private ParquetSaveAsTestSchemas() {}

    static void compile() throws Exception {
        String metaProto = readResource("ai/protomolt/proto/meta/v1/metadata.proto");
        String projectionProto = readResource("ai/protomolt/proto/projection/v1/projection.proto");
        String validateProto = readResource("ai/protomolt/proto/validate/v1/validate.proto");
        CompiledProtos compiled = new ProtoSourceCompiler().compile(ProtoSourceSet.builder()
                .add("ai/protomolt/proto/meta/v1/metadata.proto", metaProto, "meta")
                .add("ai/protomolt/proto/projection/v1/projection.proto", projectionProto, "proj")
                .add("ai/protomolt/proto/validate/v1/validate.proto", validateProto, "val")
                .add("pq/saveas/it/saveas_it.proto", IT_PROTO, "test")
                .build());
        FileDescriptorSet set =
                FileDescriptorSet.parseFrom(compiled.descriptorSet().toByteArray());
        Map<String, FileDescriptor> linked = linkDescriptorSet(set);
        itFile = linked.get("pq/saveas/it/saveas_it.proto");
        observationDesc = itFile.findMessageTypeByName("Observation");
        recursiveDesc = itFile.findMessageTypeByName("RecursiveTree");
        emptyDesc = itFile.findMessageTypeByName("EmptyPayload");
        anyCarrierDesc = itFile.findMessageTypeByName("AnyCarrier");
        onlyAnyDesc = itFile.findMessageTypeByName("OnlyAny");
        invoiceDesc = itFile.findMessageTypeByName("InvoiceDocument");
        lineItemDesc = itFile.findMessageTypeByName("LineItem");

        DescriptorRegistry registry = DescriptorRegistry.create();
        for (FileDescriptor fd : linked.values()) {
            registry.registerFile(fd);
        }
        Descriptor rowDesc = itFile.findMessageTypeByName("InvoiceLineParquetRow");
        invoiceLineProjection = MessageProjection.forTarget(rowDesc, registry).orElseThrow();
    }

    static DynamicMessage buildObservation(ObservationInput in) throws Exception {
        Descriptor tsDesc = observationDesc.findFieldByName("recorded_at").getMessageType();
        Descriptor structDesc = observationDesc.findFieldByName("attributes").getMessageType();
        DynamicMessage.Builder structBuilder = DynamicMessage.newBuilder(structDesc);
        com.google.protobuf.util.JsonFormat.parser()
                .merge("{\"site\":\"alpha\",\"calibrated\":true}", structBuilder);

        DynamicMessage.Builder b = DynamicMessage.newBuilder(observationDesc)
                .setField(observationDesc.findFieldByName("obs_id"), in.obsId())
                .setField(observationDesc.findFieldByName("high_counter"), in.highCounter())
                .setField(observationDesc.findFieldByName("max_counter"), in.maxCounter())
                .setField(observationDesc.findFieldByName("contact_email"), in.email())
                .setField(
                        observationDesc.findFieldByName("status"),
                        observationDesc.findFieldByName("status")
                                .getEnumType()
                                .findValueByName("EXPORT_STATUS_VERIFIED"))
                .setField(
                        observationDesc.findFieldByName("recorded_at"),
                        DynamicMessage.newBuilder(tsDesc)
                                .setField(tsDesc.findFieldByName("seconds"), 1_720_000_000L)
                                .setField(tsDesc.findFieldByName("nanos"), 789_000)
                                .build())
                .setField(observationDesc.findFieldByName("attributes"), structBuilder.build())
                .setField(
                        observationDesc.findFieldByName("unprojected_detail"),
                        "internal-unprojected");
        if (in.comment() != null) {
            b.setField(observationDesc.findFieldByName("comment"), in.comment());
        }
        if (in.secret() != null) {
            b.setField(observationDesc.findFieldByName("secret_token"), in.secret());
        }
        return b.build();
    }

    static DynamicMessage buildLineItem(String sku, long units, String email) {
        return DynamicMessage.newBuilder(lineItemDesc)
                .setField(lineItemDesc.findFieldByName("sku"), sku)
                .setField(lineItemDesc.findFieldByName("units"), units)
                .setField(lineItemDesc.findFieldByName("buyer_email"), email)
                .build();
    }

    static List<Group> readAllGroups(Path file) throws IOException {
        List<Group> rows = new ArrayList<>();
        try (ParquetReader<Group> reader = new GroupBuilder(new LocalInputFile(file)).build()) {
            Group current;
            while ((current = reader.read()) != null) {
                rows.add(current);
            }
        }
        return rows;
    }

    static Map<String, FileDescriptor> linkDescriptorSet(FileDescriptorSet set)
            throws Exception {
        Map<String, FileDescriptorProto> byName = new LinkedHashMap<>();
        for (FileDescriptorProto proto : set.getFileList()) {
            byName.put(proto.getName(), proto);
        }
        Map<String, FileDescriptor> built = new LinkedHashMap<>();
        for (FileDescriptorProto proto : set.getFileList()) {
            buildFileDescriptor(proto, byName, built);
        }
        return built;
    }

    private static FileDescriptor buildFileDescriptor(
            FileDescriptorProto proto,
            Map<String, FileDescriptorProto> byName,
            Map<String, FileDescriptor> built) throws Exception {
        FileDescriptor existing = built.get(proto.getName());
        if (existing != null) {
            return existing;
        }
        FileDescriptor[] deps = new FileDescriptor[proto.getDependencyCount()];
        for (int i = 0; i < proto.getDependencyCount(); i++) {
            deps[i] = buildFileDescriptor(byName.get(proto.getDependency(i)), byName, built);
        }
        FileDescriptor linked = FileDescriptor.buildFrom(proto, deps);
        built.put(proto.getName(), linked);
        return linked;
    }

    private static String readResource(String path) throws IOException {
        try (InputStream in =
                     ParquetSaveAsTestSchemas.class.getClassLoader().getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("Missing classpath resource: " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static final class GroupBuilder extends ParquetReader.Builder<Group> {
        private GroupBuilder(InputFile file) {
            super(file);
        }

        @Override
        protected ReadSupport<Group> getReadSupport() {
            return new GroupReadSupport();
        }
    }
}
