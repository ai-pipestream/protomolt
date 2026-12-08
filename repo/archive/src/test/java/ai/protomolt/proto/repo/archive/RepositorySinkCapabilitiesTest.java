package ai.protomolt.proto.repo.archive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.emit.renderer.RenderFailure;
import ai.protomolt.proto.emit.renderer.RendererProvider;
import ai.protomolt.proto.emit.v1.RendererCapability;
import ai.protomolt.proto.repo.archive.v1.VersioningPolicy;
import ai.protomolt.proto.repo.sink.v1.ListSaveAsCapabilitiesRequest;
import ai.protomolt.proto.repo.sink.v1.ListSaveAsCapabilitiesResponse;
import ai.protomolt.proto.repo.sink.v1.ProcessingStateSource;
import ai.protomolt.proto.repo.sink.v1.SaveAsCandidateOptions;
import ai.protomolt.proto.repo.sink.v1.SaveAsCapability;
import ai.protomolt.proto.repo.sink.v1.SaveAsCompatibilityStatus;
import ai.protomolt.proto.repo.sink.v1.SaveAsFieldIncompatibility;
import ai.protomolt.proto.repo.sink.v1.SinkSource;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import java.io.OutputStream;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link RepositorySinkCapabilities} and options-aware
 * {@link RepositorySink#listSaveAsCapabilities}.
 */
class RepositorySinkCapabilitiesTest {
    private static final Clock FIXED_CLOCK =
            Clock.fixed(Instant.parse("2026-11-14T00:00:00Z"), ZoneOffset.UTC);
    private static final String PROVIDER_ID = "columnar.test.v1";

    private ManagedChannel dummyChannel;
    private Descriptor optionsDesc;

    @BeforeEach
    void setUp() throws Exception {
        dummyChannel = InProcessChannelBuilder.forName("sink-cap-test").directExecutor().build();
        optionsDesc = buildColumnOptionsDescriptor();
    }

    @AfterEach
    void tearDown() {
        dummyChannel.shutdownNow();
    }

    @Test
    void evaluatesDefaultOptionsRemediationAndCandidateOptionsForDocumentWithAnyFields() {
        RendererProvider columnarProvider = columnarTestProvider(PROVIDER_ID, optionsDesc);
        RepositorySinkRenderers renderers =
                RepositorySinkRenderers.of(List.of(columnarProvider), Set.of(PROVIDER_ID));

        Document docWithAny = Document.newBuilder()
                .setDocId("doc-any-1")
                .setSearchMetadata(SearchMetadata.newBuilder().setTitle("Report"))
                .setStructuredData(Any.newBuilder()
                        .setTypeUrl("type.googleapis.com/example.Payload")
                        .setValue(ByteString.copyFromUtf8("opaque")))
                .build();
        SinkSource source = processingStateSource("acct-1", docWithAny);

        try (RepositorySink sink = newSink(renderers)) {
            // 1. Default options: INCOMPATIBLE because Document declares Any columns, with
            // structured column-exclusion remediation.
            ListSaveAsCapabilitiesResponse defaultResp = sink.listSaveAsCapabilities(
                    ListSaveAsCapabilitiesRequest.newBuilder().setSource(source).build());
            SaveAsCapability defaultCap = defaultResp.getCapabilities(0);
            assertThat(defaultCap.getStatus())
                    .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE);
            assertThat(defaultCap.getIncompatibilityReason()).contains("google.protobuf.Any");
            assertThat(defaultCap.hasOptionRemediation()).isTrue();
            assertThat(defaultCap.getOptionRemediation().getRemediable()).isTrue();
            assertThat(defaultCap.getOptionRemediation().getOptionField()).isEqualTo("columns");
            assertThat(defaultCap.getOptionRemediation().getCompatibleValuesList())
                    .contains("doc_id", "search_metadata")
                    .doesNotContain("structured_data");
            assertThat(defaultCap.getOptionRemediation().getFieldIncompatibilitiesList())
                    .extracting(SaveAsFieldIncompatibility::getTopLevelField)
                    .contains("structured_data");

            // 2. Candidate options excluding Any fields -> COMPATIBLE.
            DynamicMessage validColumnsOpts = DynamicMessage.newBuilder(optionsDesc)
                    .addRepeatedField(optionsDesc.findFieldByName("columns"), "doc_id")
                    .addRepeatedField(optionsDesc.findFieldByName("columns"), "search_metadata")
                    .build();
            ListSaveAsCapabilitiesResponse excludedResp = sink.listSaveAsCapabilities(
                    ListSaveAsCapabilitiesRequest.newBuilder()
                            .setSource(source)
                            .addCandidateOptions(SaveAsCandidateOptions.newBuilder()
                                    .setProviderId(PROVIDER_ID)
                                    .setOptionsType(optionsDesc.getFullName())
                                    .setOptions(validColumnsOpts.toByteString()))
                            .build());
            SaveAsCapability compatibleCap = excludedResp.getCapabilities(0);
            assertThat(compatibleCap.getStatus())
                    .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_COMPATIBLE);
            assertThat(compatibleCap.getIncompatibilityReason()).isEmpty();
            assertThat(compatibleCap.hasOptionRemediation()).isFalse();

            // 3. Candidate options retaining structured_data -> INCOMPATIBLE.
            DynamicMessage stillIncludingAny = DynamicMessage.newBuilder(optionsDesc)
                    .addRepeatedField(optionsDesc.findFieldByName("columns"), "doc_id")
                    .addRepeatedField(optionsDesc.findFieldByName("columns"), "structured_data")
                    .build();
            ListSaveAsCapabilitiesResponse includedResp = sink.listSaveAsCapabilities(
                    ListSaveAsCapabilitiesRequest.newBuilder()
                            .setSource(source)
                            .addCandidateOptions(SaveAsCandidateOptions.newBuilder()
                                    .setProviderId(PROVIDER_ID)
                                    .setOptions(stillIncludingAny.toByteString()))
                            .build());
            assertThat(includedResp.getCapabilities(0).getStatus())
                    .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE);
        }
    }

    @Test
    void truncatesOversizedCompatibleValuesWhileKeepingFieldDiagnostics() throws Exception {
        DescriptorProto.Builder wideRecord = DescriptorProto.newBuilder().setName("WideRecord");
        for (int i = 0; i < 513; i++) {
            wideRecord.addField(FieldDescriptorProto.newBuilder()
                    .setName("col_" + i)
                    .setNumber(i + 1)
                    .setLabel(Label.LABEL_OPTIONAL)
                    .setType(Type.TYPE_STRING));
        }
        wideRecord.addField(FieldDescriptorProto.newBuilder()
                .setName("opaque")
                .setNumber(514)
                .setLabel(Label.LABEL_OPTIONAL)
                .setType(Type.TYPE_MESSAGE)
                .setTypeName(".google.protobuf.Any"));
        Descriptor wideDesc = FileDescriptor.buildFrom(
                        FileDescriptorProto.newBuilder()
                                .setName("test/wide_record.proto")
                                .setPackage("test.wide.v1")
                                .setSyntax("proto3")
                                .addMessageType(wideRecord)
                                .addDependency("google/protobuf/any.proto")
                                .build(),
                        new FileDescriptor[] {Any.getDescriptor().getFile()})
                .findMessageTypeByName("WideRecord");

        RendererProvider columnarProvider = columnarTestProvider(PROVIDER_ID, optionsDesc);
        RepositorySinkRenderers renderers =
                RepositorySinkRenderers.of(List.of(columnarProvider), Set.of(PROVIDER_ID));
        SinkSource source =
                processingStateSource("acct-1", DynamicMessage.getDefaultInstance(wideDesc));

        try (RepositorySink sink = newSink(renderers)) {
            ListSaveAsCapabilitiesResponse resp = sink.listSaveAsCapabilities(
                    ListSaveAsCapabilitiesRequest.newBuilder().setSource(source).build());
            SaveAsCapability cap = resp.getCapabilities(0);
            assertThat(cap.getStatus())
                    .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE);
            assertThat(cap.hasOptionRemediation()).isTrue();
            assertThat(cap.getOptionRemediation().getRemediable()).isTrue();
            assertThat(cap.getOptionRemediation().getOptionField()).isEqualTo("columns");
            assertThat(cap.getOptionRemediation().getCompatibleValuesList()).hasSize(512);
            assertThat(cap.getOptionRemediation().getFieldIncompatibilitiesList())
                    .extracting(SaveAsFieldIncompatibility::getTopLevelField)
                    .containsExactly("opaque");
        }
    }

    @Test
    void rejectsInvalidCandidateOptionsEnvelopesWithInvalidArgument() {
        RendererProvider columnarProvider = columnarTestProvider(PROVIDER_ID, optionsDesc);
        RepositorySinkRenderers renderers =
                RepositorySinkRenderers.of(List.of(columnarProvider), Set.of(PROVIDER_ID));
        SinkSource source = processingStateSource(
                "acct-1", SearchMetadata.newBuilder().setTitle("Valid").build());

        try (RepositorySink sink = newSink(renderers)) {
            // Unknown provider_id
            assertInvalidArgument(() -> sink.listSaveAsCapabilities(
                    ListSaveAsCapabilitiesRequest.newBuilder()
                            .setSource(source)
                            .addCandidateOptions(SaveAsCandidateOptions.newBuilder()
                                    .setProviderId("unknown.provider"))
                            .build()));

            // Duplicate provider_id
            assertInvalidArgument(() -> sink.listSaveAsCapabilities(
                    ListSaveAsCapabilitiesRequest.newBuilder()
                            .setSource(source)
                            .addCandidateOptions(
                                    SaveAsCandidateOptions.newBuilder().setProviderId(PROVIDER_ID))
                            .addCandidateOptions(
                                    SaveAsCandidateOptions.newBuilder().setProviderId(PROVIDER_ID))
                            .build()));

            // Mismatched options_type
            assertInvalidArgument(() -> sink.listSaveAsCapabilities(
                    ListSaveAsCapabilitiesRequest.newBuilder()
                            .setSource(source)
                            .addCandidateOptions(SaveAsCandidateOptions.newBuilder()
                                    .setProviderId(PROVIDER_ID)
                                    .setOptionsType("google.protobuf.Empty"))
                            .build()));

            // Malformed binary protobuf wire bytes in options
            assertInvalidArgument(() -> sink.listSaveAsCapabilities(
                    ListSaveAsCapabilitiesRequest.newBuilder()
                            .setSource(source)
                            .addCandidateOptions(SaveAsCandidateOptions.newBuilder()
                                    .setProviderId(PROVIDER_ID)
                                    .setOptions(ByteString.copyFrom(new byte[] {0x0A, 0x32})))
                            .build()));
        }
    }

    private RepositorySink newSink(RepositorySinkRenderers renderers) {
        ArchiveBindings bindings = (acct, name) -> Optional.of(new ArchiveBinding(
                acct, name, "ds-archive", "", VersioningPolicy.VERSIONING_POLICY_RETAINED));
        DocumentArchive archive = new DocumentArchive(dummyChannel, bindings, FIXED_CLOCK);
        return new RepositorySink(
                archive,
                new RenditionUploads(archive, dummyChannel),
                new RenditionReads(archive),
                renderers,
                FIXED_CLOCK);
    }

    private static void assertInvalidArgument(Runnable call) {
        assertThatThrownBy(call::run)
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(ex -> assertThat(((StatusRuntimeException) ex).getStatus().getCode())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    private static SinkSource processingStateSource(String accountId, Message payload) {
        var closure = DescriptorFingerprints.closure(payload.getDescriptorForType());
        return SinkSource.newBuilder()
                .setProcessingState(ProcessingStateSource.newBuilder()
                        .setAccountId(accountId)
                        .setMessageType(payload.getDescriptorForType().getFullName())
                        .setSchemaFingerprint(DescriptorFingerprints.fingerprint(closure))
                        .setDescriptors(closure.toByteString())
                        .setPayload(payload.toByteString()))
                .build();
    }

    private static Descriptor buildColumnOptionsDescriptor() throws Exception {
        FileDescriptorProto file = FileDescriptorProto.newBuilder()
                .setName("test/columnar_options.proto")
                .setPackage("test.columnar.v1")
                .setSyntax("proto3")
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("ColumnarOptions")
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("columns")
                                .setNumber(1)
                                .setLabel(Label.LABEL_REPEATED)
                                .setType(Type.TYPE_STRING)))
                .build();
        return FileDescriptor.buildFrom(file, new FileDescriptor[0])
                .findMessageTypeByName("ColumnarOptions");
    }

    private static RendererProvider columnarTestProvider(String providerId, Descriptor optsDesc) {
        RendererCapability capability = RendererCapability.newBuilder()
                .setProviderId(providerId)
                .setProviderVersion("1.0")
                .setSourceProfile("protobuf.single_message")
                .setMediaType("application/vnd.apache.parquet")
                .setExtension("parquet")
                .setOptionsType(optsDesc.getFullName())
                .setOptionsFingerprint(DescriptorFingerprints.fingerprintOf(optsDesc))
                .setLossDescription("Columnar test projection.")
                .setMaxInputBytes(4 * 1024 * 1024)
                .setMaxOutputBytes(4 * 1024 * 1024)
                .build();
        return new RendererProvider() {
            @Override
            public RendererCapability capability() {
                return capability;
            }

            @Override
            public Descriptor optionsDescriptor() {
                return optsDesc;
            }

            @Override
            public void check(Message input, Message options) throws RenderFailure {
                @SuppressWarnings("unchecked")
                List<String> selected =
                        (List<String>) options.getField(optsDesc.findFieldByName("columns"));
                Set<String> keep = new HashSet<>(selected);
                for (var field : input.getDescriptorForType().getFields()) {
                    if (!keep.isEmpty() && !keep.contains(field.getName())) {
                        continue;
                    }
                    if (containsAny(field)) {
                        throw new RenderFailure(
                                RenderFailure.Kind.UNSUPPORTED,
                                "Opaque google.protobuf.Any field '" + field.getName() + "'");
                    }
                }
            }

            @Override
            public IncompatibilityAssessment assessIncompatibility(
                    Message input,
                    Message evaluatedOptions,
                    RenderFailure failure,
                    Cancellation cancellation)
                    throws RenderFailure {
                cancellation.check();
                List<String> compatible = new ArrayList<>();
                List<FieldIncompatibility> incompatible = new ArrayList<>();
                for (var field : input.getDescriptorForType().getFields()) {
                    if (containsAny(field)) {
                        incompatible.add(new FieldIncompatibility(
                                "columns",
                                field.getName(),
                                field.getName(),
                                "Opaque google.protobuf.Any field '" + field.getName() + "'"));
                    } else {
                        compatible.add(field.getName());
                    }
                }
                if (incompatible.isEmpty() || compatible.isEmpty()) {
                    return new IncompatibilityAssessment(false, "", List.of(), incompatible);
                }
                return new IncompatibilityAssessment(true, "columns", compatible, incompatible);
            }

            @Override
            public void render(
                    Message input,
                    Message options,
                    OutputStream output,
                    Cancellation cancellation) {
                throw new UnsupportedOperationException();
            }

            private boolean containsAny(com.google.protobuf.Descriptors.FieldDescriptor field) {
                return field.getJavaType()
                                == com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE
                        && "google.protobuf.Any".equals(field.getMessageType().getFullName());
            }
        };
    }
}
