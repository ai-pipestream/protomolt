package ai.protomolt.proto.repo.service;

import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.anyCarrierDesc;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.buildLineItem;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.buildObservation;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.emptyDesc;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.invoiceDesc;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.linkDescriptorSet;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.onlyAnyDesc;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.readAllGroups;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.recursiveDesc;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.emit.parquet.ParquetRendererProvider;
import ai.protomolt.proto.emit.parquet.v1.ParquetMaskStrategy;
import ai.protomolt.proto.emit.parquet.v1.ParquetRendererOptions;
import ai.protomolt.proto.emit.renderer.RendererProvider;
import ai.protomolt.proto.repo.archive.RepositorySinkRenderers;
import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.RenditionDescriptor;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.ObservationInput;
import ai.protomolt.proto.repo.sink.v1.CancelRepositorySinkJobRequest;
import ai.protomolt.proto.repo.sink.v1.ConversionSpec;
import ai.protomolt.proto.repo.sink.v1.GetRepositorySinkJobRequest;
import ai.protomolt.proto.repo.sink.v1.ListRenditionProvenanceRequest;
import ai.protomolt.proto.repo.sink.v1.ListRenditionProvenanceResponse;
import ai.protomolt.proto.repo.sink.v1.ListSaveAsCapabilitiesRequest;
import ai.protomolt.proto.repo.sink.v1.ListSaveAsCapabilitiesResponse;
import ai.protomolt.proto.repo.sink.v1.PublishRepositorySinkRequest;
import ai.protomolt.proto.repo.sink.v1.PublishRepositorySinkResponse;
import ai.protomolt.proto.repo.sink.v1.RenditionProvenance;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkJob;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkJobState;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkServiceGrpc;
import ai.protomolt.proto.repo.sink.v1.SaveAsCandidateOptions;
import ai.protomolt.proto.repo.sink.v1.SaveAsCapability;
import ai.protomolt.proto.repo.sink.v1.SaveAsCompatibilityStatus;
import ai.protomolt.proto.repo.sink.v1.SaveAsFieldIncompatibility;
import ai.protomolt.proto.repo.sink.v1.SinkDestination;
import ai.protomolt.proto.repo.sink.v1.SinkSource;
import ai.protomolt.proto.repo.v1.NodeAddress;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * End-to-end public {@code Save as...} Parquet rendition qualification suite over
 * {@link RepoServices}, PostgreSQL 19, LocalStack S3, gRPC, and the Connect HTTP gateway.
 */
@Testcontainers
class ParquetSaveAsRenditionIT extends ParquetSaveAsRenditionSupport {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");

    @Container
    static final LocalStackContainer LOCALSTACK =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
                    .withServices("s3");

    @BeforeAll
    static void compileTestProtos() throws Exception {
        ParquetSaveAsTestSchemas.compile();
    }

    @BeforeEach
    void setUp() {
        bootHost(new StorageCoords(
                new LedgerConfig(
                        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()),
                LOCALSTACK.getEndpoint().toString(),
                LOCALSTACK.getRegion(),
                LOCALSTACK.getAccessKey(),
                LOCALSTACK.getSecretKey()));
    }

    @AfterEach
    void tearDown() {
        shutdownHost();
    }

    @Test
    void capabilityDiscoveryAndSaveAsParquetOverGrpcAndConnectPreserveProvenanceAndSourceState(
            @TempDir Path dir) throws Exception {
        EntryAddress obsEntry = entry("obs-entry-1");
        DynamicMessage obsPayload = buildObservation(new ObservationInput(
                "obs-77",
                Long.MIN_VALUE,
                -1L,
                null,
                "scientist@example.com",
                "sec-xyz-999"));

        PublishRepositorySinkResponse seeded =
                as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .publishRepositorySink(PublishRepositorySinkRequest.newBuilder()
                                .setOperationId("seed-obs-1")
                                .setSource(processingSource(obsPayload, "run-obs-1", "capture"))
                                .setDestination(SinkDestination.newBuilder()
                                        .setAddress(obsEntry)
                                        .setRendition(RenditionDescriptor.newBuilder()
                                                .setName("state")
                                                .setMediaType("application/x-protobuf")))
                                .build());
        assertThat(seeded.getJob().getProvenance().getAuthoritativeProtobuf()).isTrue();
        byte[] originalSourceBytes = readAllRenditionBytes(obsEntry, "state");
        assertThat(originalSourceBytes).isEqualTo(obsPayload.toByteArray());

        SinkSource obsRepoSource = archiveRenditionSource(obsEntry, "state");
        SaveAsCapability singleCap = verifyObservationCapabilities(obsRepoSource);

        publishAndVerifyObservationParquet(obsEntry, obsRepoSource, singleCap, dir);

        ListRenditionProvenanceResponse provList =
                as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .listRenditionProvenance(ListRenditionProvenanceRequest.newBuilder()
                                .setAddress(obsEntry)
                                .build());
        assertThat(provList.getCurrentEntryVersion()).isEqualTo(2L);
        assertThat(provList.getEntriesList()).hasSize(2);
        assertThat(readAllRenditionBytes(obsEntry, "state")).isEqualTo(originalSourceBytes);

        SinkSource derivedParquetAsSource = archiveRenditionSource(obsEntry, "observation_parquet");
        assertThatThrownBy(() -> as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                .listSaveAsCapabilities(ListSaveAsCapabilitiesRequest.newBuilder()
                        .setSource(derivedParquetAsSource)
                        .build()))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(ex -> assertThat(((StatusRuntimeException) ex).getStatus().getCode())
                        .isIn(Status.Code.FAILED_PRECONDITION, Status.Code.INVALID_ARGUMENT));
    }

    @Test
    void unpackedAnyOccurrenceIsCompatibleWhileOpaqueAnyRecursiveAndEmptySourcesReportIncompatible(
            @TempDir Path dir) throws Exception {
        NodeAddress docAddress = saveObservationCarrierDocument("doc-any-occurrence-1");

        SinkSource wholeCoreDocSource = documentCoreSource(docAddress, "");
        ListSaveAsCapabilitiesResponse coreCaps =
                as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .listSaveAsCapabilities(ListSaveAsCapabilitiesRequest.newBuilder()
                                .setSource(wholeCoreDocSource)
                                .build());
        assertThat(findCapability(coreCaps, ParquetRendererProvider.PROVIDER_ID).getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE);

        SinkSource unpackedOccurrenceSource = documentCoreSource(docAddress, "structured_data");
        ListSaveAsCapabilitiesResponse unpackedCaps =
                as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .listSaveAsCapabilities(ListSaveAsCapabilitiesRequest.newBuilder()
                                .setSource(unpackedOccurrenceSource)
                                .build());
        SaveAsCapability unpackedParquetCap =
                findCapability(unpackedCaps, ParquetRendererProvider.PROVIDER_ID);
        assertThat(unpackedParquetCap.getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_COMPATIBLE);

        EntryAddress targetEntry = entry("unpacked-any-target");
        ParquetRendererOptions removePiiOpts = ParquetRendererOptions.newBuilder()
                .addMaskedSensitivityClasses("pii")
                .setMaskStrategy(ParquetMaskStrategy.PARQUET_MASK_STRATEGY_REMOVE)
                .build();
        PublishRepositorySinkResponse unpackedPublished =
                as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .publishRepositorySink(PublishRepositorySinkRequest.newBuilder()
                                .setOperationId("publish-unpacked-any-parquet")
                                .setSource(unpackedOccurrenceSource)
                                .setConversion(conversionSpecFrom(
                                        unpackedParquetCap.getCapability(), removePiiOpts, "", ""))
                                .setDestination(SinkDestination.newBuilder()
                                        .setAddress(targetEntry)
                                        .setCreateOnly(true)
                                        .setRendition(RenditionDescriptor.newBuilder()
                                                .setName("structured_parquet")
                                                .setMediaType("application/vnd.apache.parquet")))
                                .build());
        assertThat(unpackedPublished.getJob().getProvenance().getSourceOccurrenceFieldPath())
                .isEqualTo("structured_data");

        Path unpackedParquetFile = dir.resolve("unpacked-occurrence.parquet");
        Files.write(
                unpackedParquetFile,
                readAllRenditionBytes(targetEntry, "structured_parquet"));
        Group unpackedRow = readAllGroups(unpackedParquetFile).getFirst();
        assertThat(unpackedRow.getString("obs_id", 0)).isEqualTo("obs-from-any");
        assertThat(unpackedRow.getString("comment", 0)).isEqualTo("unpacked-any-note");
        assertThat(unpackedRow.getString("contact_email", 0)).isEmpty();

        DynamicMessage recursiveMsg = DynamicMessage.newBuilder(recursiveDesc)
                .setField(recursiveDesc.findFieldByName("label"), "root")
                .build();
        assertIncompatibleProcessingSource(recursiveMsg, "Recursive message schema");
        assertIncompatibleProcessingSource(
                DynamicMessage.getDefaultInstance(emptyDesc), "zero columns");
        DynamicMessage anyCarrierMsg = DynamicMessage.newBuilder(anyCarrierDesc)
                .setField(anyCarrierDesc.findFieldByName("carrier_id"), "c-1")
                .build();
        assertIncompatibleProcessingSource(anyCarrierMsg, "google.protobuf.Any");
    }

    @Test
    void optionsAwareCapabilityDiscoveryRemediatesAnyColumnsAndPublishesSelectedSubsetOverGrpcAndConnect(
            @TempDir Path dir) throws Exception {
        Descriptor anyFieldDesc = anyCarrierDesc.findFieldByName("raw_any").getMessageType();
        DynamicMessage rawAny = DynamicMessage.newBuilder(anyFieldDesc)
                .setField(anyFieldDesc.findFieldByName("type_url"), "type.googleapis.com/opaque.Ext")
                .setField(anyFieldDesc.findFieldByName("value"), ByteString.copyFromUtf8("opaque"))
                .build();
        DynamicMessage carrier = DynamicMessage.newBuilder(anyCarrierDesc)
                .setField(anyCarrierDesc.findFieldByName("carrier_id"), "carrier-alpha")
                .setField(anyCarrierDesc.findFieldByName("title"), "Projected Without Any")
                .setField(anyCarrierDesc.findFieldByName("raw_any"), rawAny)
                .build();
        SinkSource carrierSource = processingSource(carrier, "run-any-remediation", "inspect");

        ListSaveAsCapabilitiesResponse defaultCaps =
                as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .listSaveAsCapabilities(ListSaveAsCapabilitiesRequest.newBuilder()
                                .setSource(carrierSource)
                                .build());
        SaveAsCapability defaultParquet =
                findCapability(defaultCaps, ParquetRendererProvider.PROVIDER_ID);
        assertThat(defaultParquet.getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE);
        assertThat(defaultParquet.getOptionRemediation().getRemediable()).isTrue();
        assertThat(defaultParquet.getOptionRemediation().getOptionField()).isEqualTo("columns");
        assertThat(defaultParquet.getOptionRemediation().getCompatibleValuesList())
                .containsExactly("carrier_id", "title");
        assertThat(defaultParquet.getOptionRemediation().getFieldIncompatibilitiesList())
                .extracting(SaveAsFieldIncompatibility::getTopLevelField)
                .containsExactly("raw_any");

        ParquetRendererOptions validSubset = ParquetRendererOptions.newBuilder()
                .addAllColumns(defaultParquet.getOptionRemediation().getCompatibleValuesList())
                .build();
        HttpResponse<byte[]> connectValid = connectUnary(
                READER_TOKEN,
                RepositorySinkServiceGrpc.getListSaveAsCapabilitiesMethod().getFullMethodName(),
                ListSaveAsCapabilitiesRequest.newBuilder()
                        .setSource(carrierSource)
                        .addCandidateOptions(SaveAsCandidateOptions.newBuilder()
                                .setProviderId(ParquetRendererProvider.PROVIDER_ID)
                                .setOptionsType(ParquetRendererOptions.getDescriptor().getFullName())
                                .setOptions(validSubset.toByteString()))
                        .build());
        assertThat(connectValid.statusCode()).isEqualTo(200);
        SaveAsCapability remediatedCap = findCapability(
                ListSaveAsCapabilitiesResponse.parseFrom(connectValid.body()),
                ParquetRendererProvider.PROVIDER_ID);
        assertThat(remediatedCap.getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_COMPATIBLE);

        verifyNonRemediableAndInvalidColumnCandidates(carrierSource);

        EntryAddress target = entry("remediated-any-carrier");
        PublishRepositorySinkResponse published =
                as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .publishRepositorySink(PublishRepositorySinkRequest.newBuilder()
                                .setOperationId("publish-remediated-any-carrier")
                                .setSource(carrierSource)
                                .setConversion(conversionSpecFrom(
                                        remediatedCap.getCapability(), validSubset, "no-any-v1", ""))
                                .setDestination(SinkDestination.newBuilder()
                                        .setAddress(target)
                                        .setCreateOnly(true)
                                        .setRendition(RenditionDescriptor.newBuilder()
                                                .setName("parquet")
                                                .setMediaType("application/vnd.apache.parquet")))
                                .build());
        assertThat(published.getJob().getState())
                .isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);

        Path outFile = dir.resolve("remediated-any-carrier.parquet");
        Files.write(outFile, readAllRenditionBytes(target, "parquet"));
        try (ParquetFileReader footer = ParquetFileReader.open(new LocalInputFile(outFile))) {
            MessageType schema = footer.getFooter().getFileMetaData().getSchema();
            assertThat(schema.containsField("carrier_id")).isTrue();
            assertThat(schema.containsField("title")).isTrue();
            assertThat(schema.containsField("raw_any")).isFalse();
        }
        Group row = readAllGroups(outFile).getFirst();
        assertThat(row.getString("carrier_id", 0)).isEqualTo("carrier-alpha");
        assertThat(row.getString("title", 0)).isEqualTo("Projected Without Any");
    }

    @Test
    void declaredRepeatedProjectionRendersMultiRowParquetAndRefusalsCommitZeroArtifacts(
            @TempDir Path dir) throws Exception {
        EntryAddress invoiceEntry = entry("invoice-entry-1");
        FieldDescriptor lineItemsField = invoiceDesc.findFieldByName("line_items");
        DynamicMessage validInvoice = DynamicMessage.newBuilder(invoiceDesc)
                .setField(invoiceDesc.findFieldByName("invoice_id"), "inv-2026-01")
                .addRepeatedField(
                        lineItemsField, buildLineItem("SKU-ALPHA", 3L, "alice@example.com"))
                .addRepeatedField(
                        lineItemsField, buildLineItem("SKU-BETA", 9L, "bob@example.com"))
                .build();

        as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                .publishRepositorySink(PublishRepositorySinkRequest.newBuilder()
                        .setOperationId("seed-invoice-1")
                        .setSource(processingSource(validInvoice, "run-inv-1", "ingest"))
                        .setDestination(SinkDestination.newBuilder()
                                .setAddress(invoiceEntry)
                                .setRendition(RenditionDescriptor.newBuilder()
                                        .setName("state")
                                        .setMediaType("application/x-protobuf")))
                        .build());

        SinkSource invoiceSource = archiveRenditionSource(invoiceEntry, "state");
        SaveAsCapability batchCap = verifyAndPublishInvoiceBatch(invoiceEntry, invoiceSource, dir);
        verifyInvoiceValidationAndLimitRefusals(invoiceSource, batchCap, lineItemsField);
        verifyCooperativeRenderCancellation(invoiceSource);
    }

    private void verifyNonRemediableAndInvalidColumnCandidates(SinkSource carrierSource) {
        ParquetRendererOptions withAny = ParquetRendererOptions.newBuilder()
                .addColumns("carrier_id")
                .addColumns("raw_any")
                .build();
        ListSaveAsCapabilitiesResponse stillIncompatible =
                as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .listSaveAsCapabilities(ListSaveAsCapabilitiesRequest.newBuilder()
                                .setSource(carrierSource)
                                .addCandidateOptions(SaveAsCandidateOptions.newBuilder()
                                        .setProviderId(ParquetRendererProvider.PROVIDER_ID)
                                        .setOptions(withAny.toByteString()))
                                .build());
        assertThat(findCapability(stillIncompatible, ParquetRendererProvider.PROVIDER_ID).getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE);

        SinkSource onlyAnySource = processingSource(
                DynamicMessage.getDefaultInstance(onlyAnyDesc), "run-only-any", "inspect");
        ListSaveAsCapabilitiesResponse onlyAnyCaps =
                as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .listSaveAsCapabilities(ListSaveAsCapabilitiesRequest.newBuilder()
                                .setSource(onlyAnySource)
                                .build());
        SaveAsCapability onlyAnyParquet =
                findCapability(onlyAnyCaps, ParquetRendererProvider.PROVIDER_ID);
        assertThat(onlyAnyParquet.getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE);
        assertThat(onlyAnyParquet.getOptionRemediation().getRemediable()).isFalse();
        assertThat(onlyAnyParquet.getOptionRemediation().getCompatibleValuesList()).isEmpty();
    }

    private SaveAsCapability verifyObservationCapabilities(SinkSource obsRepoSource)
            throws Exception {
        ListSaveAsCapabilitiesResponse grpcCaps =
                as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .listSaveAsCapabilities(ListSaveAsCapabilitiesRequest.newBuilder()
                                .setSource(obsRepoSource)
                                .build());
        SaveAsCapability singleCap = findCapability(grpcCaps, ParquetRendererProvider.PROVIDER_ID);
        assertThat(singleCap.getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_COMPATIBLE);
        assertThat(singleCap.getCapability().getMediaType())
                .isEqualTo("application/vnd.apache.parquet");
        assertThat(singleCap.getCapability().getExtension()).isEqualTo("parquet");

        FileDescriptorSet optionsClosure =
                FileDescriptorSet.parseFrom(singleCap.getOptionsDescriptors());
        Map<String, FileDescriptor> linkedOptions = linkDescriptorSet(optionsClosure);
        Descriptor linkedOptsDesc = linkedOptions.values().stream()
                .flatMap(fd -> fd.getMessageTypes().stream())
                .filter(d -> d.getFullName().equals(singleCap.getCapability().getOptionsType()))
                .findFirst()
                .orElseThrow();
        assertThat(DescriptorFingerprints.fingerprintOf(linkedOptsDesc))
                .isEqualTo(singleCap.getCapability().getOptionsFingerprint());

        SaveAsCapability batchCapOnObs = findCapability(grpcCaps, BATCH_PROVIDER_ID);
        assertThat(batchCapOnObs.getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE);
        assertThat(batchCapOnObs.getIncompatibilityReason())
                .contains("expects source type 'pq.saveas.it.InvoiceDocument'");

        HttpResponse<byte[]> connectCapsResp = connectUnary(
                READER_TOKEN,
                RepositorySinkServiceGrpc.getListSaveAsCapabilitiesMethod().getFullMethodName(),
                ListSaveAsCapabilitiesRequest.newBuilder().setSource(obsRepoSource).build());
        assertThat(connectCapsResp.statusCode()).isEqualTo(200);
        SaveAsCapability connectSingleCap = findCapability(
                ListSaveAsCapabilitiesResponse.parseFrom(connectCapsResp.body()),
                ParquetRendererProvider.PROVIDER_ID);
        assertThat(connectSingleCap.getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_COMPATIBLE);
        return singleCap;
    }

    private void publishAndVerifyObservationParquet(
            EntryAddress obsEntry, SinkSource obsRepoSource, SaveAsCapability singleCap, Path dir)
            throws Exception {
        ParquetRendererOptions saveOptions = ParquetRendererOptions.newBuilder()
                .addColumns("obs_id")
                .addColumns("high_counter")
                .addColumns("max_counter")
                .addColumns("comment")
                .addColumns("contact_email")
                .addColumns("secret_token")
                .addColumns("status")
                .addColumns("recorded_at")
                .addColumns("attributes")
                .addMaskedSensitivityClasses("pii")
                .addMaskedSensitivityClasses("secret")
                .setMaskStrategy(ParquetMaskStrategy.PARQUET_MASK_STRATEGY_REDACT)
                .setMappingId("obs-columnar-v1")
                .setPolicyId("public-redacted")
                .build();

        ConversionSpec conversion = conversionSpecFrom(
                singleCap.getCapability(), saveOptions, "obs-columnar-v1", "public-redacted");
        PublishRepositorySinkRequest publishParquetReq = PublishRepositorySinkRequest.newBuilder()
                .setOperationId("publish-obs-parquet-1")
                .setSource(obsRepoSource)
                .setConversion(conversion)
                .setDestination(SinkDestination.newBuilder()
                        .setAddress(obsEntry)
                        .setExpectedDestinationVersion(1L)
                        .setRendition(RenditionDescriptor.newBuilder()
                                .setName("observation_parquet")
                                .setMediaType("application/vnd.apache.parquet")))
                .build();

        HttpResponse<byte[]> connectPublishResp = connectUnary(
                WRITER_TOKEN,
                RepositorySinkServiceGrpc.getPublishRepositorySinkMethod().getFullMethodName(),
                publishParquetReq);
        assertThat(connectPublishResp.statusCode()).isEqualTo(200);
        PublishRepositorySinkResponse published =
                PublishRepositorySinkResponse.parseFrom(connectPublishResp.body());
        assertThat(published.getJob().getState())
                .isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);

        RenditionProvenance prov = published.getJob().getProvenance();
        assertThat(prov.getDestinationVersion()).isEqualTo(2L);
        assertThat(prov.getSourceRevision()).isEqualTo(1L);
        assertThat(prov.getAuthoritativeProtobuf()).isFalse();
        assertThat(prov.getProviderId()).isEqualTo(ParquetRendererProvider.PROVIDER_ID);
        assertThat(prov.getProviderVersion()).isEqualTo(ParquetRendererProvider.PROVIDER_VERSION);
        assertThat(prov.getSourceProfile())
                .isEqualTo(ParquetRendererProvider.SINGLE_DOCUMENT_SOURCE_PROFILE);
        assertThat(prov.getOptionsType())
                .isEqualTo(ParquetRendererOptions.getDescriptor().getFullName());
        assertThat(prov.getOptionsFingerprint())
                .isEqualTo(singleCap.getCapability().getOptionsFingerprint());
        assertThat(prov.getOptionsSha256()).hasSize(64);
        assertThat(prov.getMappingId()).isEqualTo("obs-columnar-v1");
        assertThat(prov.getPolicyId()).isEqualTo("public-redacted");
        assertThat(prov.getOutputMediaType()).isEqualTo("application/vnd.apache.parquet");
        assertThat(prov.getLossDescription()).contains("non-authoritative").contains("UINT_64");

        Path parquetFile = dir.resolve("observation.parquet");
        Files.write(parquetFile, readAllRenditionBytes(obsEntry, "observation_parquet"));
        try (ParquetFileReader footer = ParquetFileReader.open(new LocalInputFile(parquetFile))) {
            MessageType schema = footer.getFooter().getFileMetaData().getSchema();
            assertThat(schema.containsField("unprojected_detail")).isFalse();
            assertThat(schema.getType("high_counter").getLogicalTypeAnnotation())
                    .isEqualTo(LogicalTypeAnnotation.intType(64, false));
            assertThat(schema.getType("max_counter").getLogicalTypeAnnotation())
                    .isEqualTo(LogicalTypeAnnotation.intType(64, false));
        }

        List<Group> rows = readAllGroups(parquetFile);
        assertThat(rows).hasSize(1);
        Group row = rows.getFirst();
        assertThat(row.getString("obs_id", 0)).isEqualTo("obs-77");
        assertThat(Long.toUnsignedString(row.getLong("high_counter", 0)))
                .isEqualTo("9223372036854775808");
        assertThat(Long.toUnsignedString(row.getLong("max_counter", 0)))
                .isEqualTo("18446744073709551615");
        assertThat(row.getFieldRepetitionCount("comment")).isZero();
        assertThat(row.getString("contact_email", 0)).isEqualTo("***");
        assertThat(row.getString("secret_token", 0)).isEqualTo("***");
        assertThat(row.getBinary("status", 0).toStringUsingUTF8())
                .isEqualTo("EXPORT_STATUS_VERIFIED");
        assertThat(row.getLong("recorded_at", 0)).isEqualTo(1_720_000_000_000_789L);
        assertThat(row.getBinary("attributes", 0).toStringUsingUTF8())
                .contains("\"site\":\"alpha\"");
    }

    private SaveAsCapability verifyAndPublishInvoiceBatch(
            EntryAddress invoiceEntry, SinkSource invoiceSource, Path dir) throws Exception {
        ListSaveAsCapabilitiesResponse caps =
                as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .listSaveAsCapabilities(ListSaveAsCapabilitiesRequest.newBuilder()
                                .setSource(invoiceSource)
                                .build());
        assertThat(findCapability(caps, ParquetRendererProvider.PROVIDER_ID).getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_COMPATIBLE);
        SaveAsCapability batchCap = findCapability(caps, BATCH_PROVIDER_ID);
        assertThat(batchCap.getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_COMPATIBLE);

        ParquetRendererOptions maskPii = ParquetRendererOptions.newBuilder()
                .addMaskedSensitivityClasses("pii")
                .build();
        PublishRepositorySinkResponse batchPublished =
                as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .publishRepositorySink(PublishRepositorySinkRequest.newBuilder()
                                .setOperationId("publish-invoice-lines-parquet")
                                .setSource(invoiceSource)
                                .setConversion(conversionSpecFrom(
                                        batchCap.getCapability(), maskPii, "invoice-lines-v1", ""))
                                .setDestination(SinkDestination.newBuilder()
                                        .setAddress(invoiceEntry)
                                        .setExpectedDestinationVersion(1L)
                                        .setRendition(RenditionDescriptor.newBuilder()
                                                .setName("line_items_parquet")
                                                .setMediaType("application/vnd.apache.parquet")))
                                .build());
        assertThat(batchPublished.getJob().getProvenance().getDestinationVersion()).isEqualTo(2L);
        assertThat(batchPublished.getJob().getProvenance().getAuthoritativeProtobuf()).isFalse();

        Path linesParquet = dir.resolve("line-items.parquet");
        Files.write(linesParquet, readAllRenditionBytes(invoiceEntry, "line_items_parquet"));
        List<Group> rows = readAllGroups(linesParquet);
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).getString("sku", 0)).isEqualTo("SKU-ALPHA");
        assertThat(rows.get(0).getLong("units", 0)).isEqualTo(3L);
        assertThat(rows.get(0).getString("buyer_email", 0)).isEqualTo("***");
        assertThat(rows.get(1).getString("sku", 0)).isEqualTo("SKU-BETA");
        assertThat(rows.get(1).getLong("units", 0)).isEqualTo(9L);
        return batchCap;
    }

    private void verifyInvoiceValidationAndLimitRefusals(
            SinkSource invoiceSource, SaveAsCapability batchCap, FieldDescriptor lineItemsField) {
        DynamicMessage badRowInvoice = DynamicMessage.newBuilder(invoiceDesc)
                .setField(invoiceDesc.findFieldByName("invoice_id"), "inv-bad-row")
                .addRepeatedField(
                        lineItemsField, buildLineItem("SKU-OK", 2L, "alice@example.com"))
                .addRepeatedField(
                        lineItemsField, buildLineItem("SKU-ZERO", 0L, "bob@example.com"))
                .build();
        EntryAddress badTarget = entry("bad-invoice-target");
        assertThatThrownBy(() -> as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                .publishRepositorySink(PublishRepositorySinkRequest.newBuilder()
                        .setOperationId("publish-bad-invoice-lines")
                        .setSource(processingSource(badRowInvoice, "run-bad-1", "ingest"))
                        .setConversion(conversionSpecFrom(
                                batchCap.getCapability(),
                                ParquetRendererOptions.getDefaultInstance(),
                                "",
                                ""))
                        .setDestination(SinkDestination.newBuilder()
                                .setAddress(badTarget)
                                .setCreateOnly(true)
                                .setRendition(RenditionDescriptor.newBuilder()
                                        .setName("lines")
                                        .setMediaType("application/vnd.apache.parquet")))
                        .build()))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(ex -> assertThat(((StatusRuntimeException) ex).getStatus().getCode())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT));
        assertEntryDoesNotExist(badTarget);

        ParquetRendererOptions tinyCapOptions =
                ParquetRendererOptions.newBuilder().setMaxOutputBytes(64L).build();
        EntryAddress limitTarget = entry("limit-exceeded-target");
        assertThatThrownBy(() -> as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                .publishRepositorySink(PublishRepositorySinkRequest.newBuilder()
                        .setOperationId("publish-limit-exceeded")
                        .setSource(invoiceSource)
                        .setConversion(conversionSpecFrom(
                                batchCap.getCapability(), tinyCapOptions, "", ""))
                        .setDestination(SinkDestination.newBuilder()
                                .setAddress(limitTarget)
                                .setCreateOnly(true)
                                .setRendition(RenditionDescriptor.newBuilder()
                                        .setName("lines")
                                        .setMediaType("application/vnd.apache.parquet")))
                        .build()))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(ex -> assertThat(((StatusRuntimeException) ex).getStatus().getCode())
                        .isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
        RepositorySinkJob limitJob =
                as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .getRepositorySinkJob(GetRepositorySinkJobRequest.newBuilder()
                                .setAccountId(accountId)
                                .setOperationId("publish-limit-exceeded")
                                .build())
                        .getJob();
        assertThat(limitJob.getState())
                .isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_FAILED);
        assertThat(limitJob.getBytesCommitted()).isZero();
        assertEntryDoesNotExist(limitTarget);
    }

    private void verifyCooperativeRenderCancellation(SinkSource invoiceSource) throws Exception {
        CountDownLatch enteredRender = new CountDownLatch(1);
        RendererProvider cancellableParquet =
                cancellableParquetWrapper("ai.protomolt.emit.parquet.it.cancellable", enteredRender);
        services.withRenderers(RepositorySinkRenderers.of(
                List.of(cancellableParquet),
                Set.of(cancellableParquet.capability().getProviderId())));

        EntryAddress cancelledTarget = entry("cancelled-parquet-target");
        String cancelOpId = "publish-cancelled-parquet";
        as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                .publishRepositorySink(PublishRepositorySinkRequest.newBuilder()
                        .setOperationId(cancelOpId)
                        .setAsync(true)
                        .setSource(invoiceSource)
                        .setConversion(conversionSpecFrom(
                                cancellableParquet.capability(),
                                ParquetRendererOptions.getDefaultInstance(),
                                "",
                                ""))
                        .setDestination(SinkDestination.newBuilder()
                                .setAddress(cancelledTarget)
                                .setCreateOnly(true)
                                .setRendition(RenditionDescriptor.newBuilder()
                                        .setName("cancelled_parquet")
                                        .setMediaType("application/vnd.apache.parquet")))
                        .build());
        assertThat(enteredRender.await(10, TimeUnit.SECONDS)).isTrue();

        as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                .cancelRepositorySinkJob(CancelRepositorySinkJobRequest.newBuilder()
                        .setAccountId(accountId)
                        .setOperationId(cancelOpId)
                        .build());

        RepositorySinkJob cancelledJob = awaitTerminalJob(READER_TOKEN, cancelOpId);
        assertThat(cancelledJob.getState())
                .isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_CANCELLED);
        assertThat(cancelledJob.getBytesCommitted()).isZero();
        assertEntryDoesNotExist(cancelledTarget);
    }
}
