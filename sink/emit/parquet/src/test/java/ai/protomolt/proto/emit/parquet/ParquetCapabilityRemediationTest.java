package ai.protomolt.proto.emit.parquet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.emit.parquet.v1.ParquetRendererOptions;
import ai.protomolt.proto.emit.renderer.RenderFailure;
import ai.protomolt.proto.emit.renderer.RendererProvider.FieldIncompatibility;
import ai.protomolt.proto.emit.renderer.RendererProvider.IncompatibilityAssessment;
import ai.protomolt.proto.emit.renderer.RendererRegistry;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.UnknownFieldSet;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Verifies options-aware Parquet capability assessment across top-level and nested
 * {@code google.protobuf.Any} columns, pure-Any schemas with zero compatible columns, and sources
 * carrying independent non-remediable violations.
 */
class ParquetCapabilityRemediationTest {
    private static final String TEST_PROTO = """
            syntax = "proto3";
            package pq.remediation.test;

            import "google/protobuf/any.proto";
            import "ai/protomolt/proto/validate/v1/validate.proto";

            message MixedAnyRecord {
              string doc_id = 1 [(ai.protomolt.proto.validate.v1.field).required = true];
              string title = 2;
              google.protobuf.Any raw_any = 3;
            }

            message NestedEnvelope {
              string tag = 1;
              google.protobuf.Any inner_any = 2;
            }

            message NestedAnyRecord {
              string record_id = 1;
              NestedEnvelope envelope = 2;
              int64 count = 3;
            }

            message OnlyAnyRecord {
              google.protobuf.Any primary = 1;
              google.protobuf.Any secondary = 2;
            }
            """;

    private static Descriptor mixedAnyDesc;
    private static Descriptor nestedAnyDesc;
    private static Descriptor onlyAnyDesc;

    @BeforeAll
    static void compileSchemas() throws Exception {
        String validateProto;
        try (InputStream in = ParquetCapabilityRemediationTest.class
                .getClassLoader()
                .getResourceAsStream("ai/protomolt/proto/validate/v1/validate.proto")) {
            validateProto = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        CompiledProtos compiled = new ProtoSourceCompiler().compile(ProtoSourceSet.builder()
                .add("ai/protomolt/proto/validate/v1/validate.proto", validateProto, "val")
                .add("pq/remediation/test/remediation.proto", TEST_PROTO, "test")
                .build());
        FileDescriptorSet set = FileDescriptorSet.parseFrom(compiled.descriptorSet().toByteArray());
        Map<String, FileDescriptor> linked = linkDescriptorSet(set);
        FileDescriptor testFd = linked.get("pq/remediation/test/remediation.proto");
        mixedAnyDesc = testFd.findMessageTypeByName("MixedAnyRecord");
        nestedAnyDesc = testFd.findMessageTypeByName("NestedAnyRecord");
        onlyAnyDesc = testFd.findMessageTypeByName("OnlyAnyRecord");
    }

    @Test
    void identifiesTopLevelAnyColumnAsRemediableAndSucceedsWhenExcluded() throws Exception {
        ParquetRendererProvider provider = new ParquetRendererProvider();
        RendererRegistry registry = new RendererRegistry(
                List.of(provider), Set.of(ParquetRendererProvider.PROVIDER_ID));

        Descriptor anyDesc = mixedAnyDesc.findFieldByName("raw_any").getMessageType();
        DynamicMessage packedAny = DynamicMessage.newBuilder(anyDesc)
                .setField(anyDesc.findFieldByName("type_url"), "type.googleapis.com/vendor.OpaqueV1")
                .setField(anyDesc.findFieldByName("value"), ByteString.copyFromUtf8("payload"))
                .build();
        DynamicMessage record = DynamicMessage.newBuilder(mixedAnyDesc)
                .setField(mixedAnyDesc.findFieldByName("doc_id"), "doc-101")
                .setField(mixedAnyDesc.findFieldByName("title"), "Quarterly Summary")
                .setField(mixedAnyDesc.findFieldByName("raw_any"), packedAny)
                .build();

        ParquetRendererOptions defaults = ParquetRendererOptions.getDefaultInstance();
        RenderFailure failure = catchRenderFailure(() -> registry.check(
                ParquetRendererProvider.PROVIDER_ID, record, defaults, (c, i, o) -> {}, () -> false));

        IncompatibilityAssessment assessment = registry.assessIncompatibility(
                ParquetRendererProvider.PROVIDER_ID, record, defaults, failure, () -> false);
        assertThat(assessment.remediable()).isTrue();
        assertThat(assessment.optionField()).isEqualTo("columns");
        assertThat(assessment.compatibleValues()).containsExactly("doc_id", "title");
        assertThat(assessment.fieldIncompatibilities())
                .extracting(
                        FieldIncompatibility::optionField,
                        FieldIncompatibility::topLevelField,
                        FieldIncompatibility::fieldPath)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("columns", "raw_any", "raw_any"));

        ParquetRendererOptions excludingAny = ParquetRendererOptions.newBuilder()
                .addAllColumns(assessment.compatibleValues())
                .build();
        registry.check(
                ParquetRendererProvider.PROVIDER_ID,
                record,
                excludingAny,
                (c, i, o) -> {},
                () -> false);

        ParquetRendererOptions includingAny = ParquetRendererOptions.newBuilder()
                .addColumns("doc_id")
                .addColumns("raw_any")
                .build();
        assertThatThrownBy(() -> registry.check(
                        ParquetRendererProvider.PROVIDER_ID,
                        record,
                        includingAny,
                        (c, i, o) -> {},
                        () -> false))
                .isInstanceOf(RenderFailure.class)
                .hasMessageContaining("google.protobuf.Any");
    }

    @Test
    void identifiesNestedAnyPathUnderTopLevelColumnAndRemediatesViaRemainingColumns()
            throws Exception {
        ParquetRendererProvider provider = new ParquetRendererProvider();
        DynamicMessage record = DynamicMessage.newBuilder(nestedAnyDesc)
                .setField(nestedAnyDesc.findFieldByName("record_id"), "rec-7")
                .setField(nestedAnyDesc.findFieldByName("count"), 19L)
                .build();

        ParquetRendererOptions defaults = ParquetRendererOptions.getDefaultInstance();
        RenderFailure failure = catchRenderFailure(() -> provider.check(record, defaults));

        IncompatibilityAssessment assessment =
                provider.assessIncompatibility(record, defaults, failure, () -> false);
        assertThat(assessment.remediable()).isTrue();
        assertThat(assessment.optionField()).isEqualTo("columns");
        assertThat(assessment.compatibleValues()).containsExactly("record_id", "count");
        assertThat(assessment.fieldIncompatibilities()).hasSize(1);
        FieldIncompatibility incomp = assessment.fieldIncompatibilities().getFirst();
        assertThat(incomp.topLevelField()).isEqualTo("envelope");
        assertThat(incomp.fieldPath()).isEqualTo("envelope.inner_any");
    }

    @Test
    void reportsNonRemediableWhenAllColumnsAreAnyOrSourceCarriesIndependentViolations()
            throws Exception {
        ParquetRendererProvider provider = new ParquetRendererProvider();
        ParquetRendererOptions defaults = ParquetRendererOptions.getDefaultInstance();

        // 1. Schema with ONLY Any fields has zero compatible columns.
        DynamicMessage onlyAny = DynamicMessage.getDefaultInstance(onlyAnyDesc);
        RenderFailure onlyAnyFailure = catchRenderFailure(() -> provider.check(onlyAny, defaults));
        IncompatibilityAssessment onlyAnyAssessment =
                provider.assessIncompatibility(onlyAny, defaults, onlyAnyFailure, () -> false);
        assertThat(onlyAnyAssessment.remediable()).isFalse();
        assertThat(onlyAnyAssessment.compatibleValues()).isEmpty();
        assertThat(onlyAnyAssessment.fieldIncompatibilities())
                .extracting(FieldIncompatibility::topLevelField)
                .containsExactly("primary", "secondary");

        // 2. Source violating required rule on doc_id stays non-remediable even with scalar fields.
        DynamicMessage invalidRequired = DynamicMessage.newBuilder(mixedAnyDesc)
                .setField(mixedAnyDesc.findFieldByName("title"), "missing-doc-id")
                .build();
        RenderFailure invalidFailure =
                catchRenderFailure(() -> provider.check(invalidRequired, defaults));
        IncompatibilityAssessment invalidAssessment = provider.assessIncompatibility(
                invalidRequired, defaults, invalidFailure, () -> false);
        assertThat(invalidAssessment.remediable()).isFalse();
        assertThat(invalidAssessment.compatibleValues()).isEmpty();

        // 3. Source carrying unknown wire fields stays non-remediable.
        UnknownFieldSet unknown = UnknownFieldSet.newBuilder()
                .addField(99, UnknownFieldSet.Field.newBuilder().addVarint(1L).build())
                .build();
        DynamicMessage withUnknown = DynamicMessage.newBuilder(mixedAnyDesc)
                .setField(mixedAnyDesc.findFieldByName("doc_id"), "doc-unknown")
                .setUnknownFields(unknown)
                .build();
        RenderFailure unknownFailure =
                catchRenderFailure(() -> provider.check(withUnknown, defaults));
        IncompatibilityAssessment unknownAssessment = provider.assessIncompatibility(
                withUnknown, defaults, unknownFailure, () -> false);
        assertThat(unknownAssessment.remediable()).isFalse();
        assertThat(unknownAssessment.compatibleValues()).isEmpty();
    }

    @Test
    void reportsInvalidSuppliedOptionsWithoutBlamingSchemaColumns() throws Exception {
        ParquetRendererProvider provider = new ParquetRendererProvider();
        DynamicMessage record = DynamicMessage.newBuilder(mixedAnyDesc)
                .setField(mixedAnyDesc.findFieldByName("doc_id"), "doc-31")
                .setField(mixedAnyDesc.findFieldByName("title"), "Summary")
                .build();

        // Evaluated options of the wrong message type fail options validation.
        DynamicMessage wrongOptions = DynamicMessage.newBuilder(mixedAnyDesc)
                .setField(mixedAnyDesc.findFieldByName("doc_id"), "doc-31")
                .build();
        RenderFailure failure = catchRenderFailure(() -> provider.check(record, wrongOptions));
        IncompatibilityAssessment assessment =
                provider.assessIncompatibility(record, wrongOptions, failure, () -> false);
        assertThat(assessment.remediable()).isFalse();
        assertThat(assessment.compatibleValues()).isEmpty();
        assertThat(assessment.fieldIncompatibilities()).hasSize(1);
        FieldIncompatibility incomp = assessment.fieldIncompatibilities().getFirst();
        assertThat(incomp.fieldPath()).isEqualTo("options");
        assertThat(incomp.reason()).contains("does not match capability options");
    }

    private static RenderFailure catchRenderFailure(ThrowingRunnable action) {
        try {
            action.run();
        } catch (RenderFailure expected) {
            return expected;
        } catch (Exception unexpected) {
            throw new AssertionError("Expected RenderFailure", unexpected);
        }
        throw new AssertionError("Expected RenderFailure, but check succeeded");
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static Map<String, FileDescriptor> linkDescriptorSet(FileDescriptorSet set)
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
            Map<String, FileDescriptor> built)
            throws Exception {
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
}
