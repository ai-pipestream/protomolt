package ai.protomolt.proto.repo.service;

import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.buildObservation;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.invoiceDesc;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.invoiceLineProjection;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.itFile;
import static ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.observationDesc;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.authz.AccessPolicy;
import ai.protomolt.proto.authz.AccessPolicyCallers;
import ai.protomolt.proto.authz.AccountBinding;
import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.authz.AccountBindings;
import ai.protomolt.proto.authz.AclIdentity;
import ai.protomolt.proto.authz.IntakeWriterScope;
import ai.protomolt.proto.authz.Principal;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.emit.parquet.ParquetRendererProvider;
import ai.protomolt.proto.emit.parquet.v1.ParquetRendererOptions;
import ai.protomolt.proto.emit.renderer.RenderFailure;
import ai.protomolt.proto.emit.renderer.RendererProvider;
import ai.protomolt.proto.emit.v1.RendererCapability;
import ai.protomolt.proto.http.connect.ConnectGateway;
import ai.protomolt.proto.repo.archive.ArchiveCoordinates;
import ai.protomolt.proto.repo.archive.RepositorySinkRenderers;
import ai.protomolt.proto.repo.archive.v1.Archive;
import ai.protomolt.proto.repo.archive.v1.ArchiveServiceGrpc;
import ai.protomolt.proto.repo.archive.v1.CreateArchiveRequest;
import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.GetEntryManifestRequest;
import ai.protomolt.proto.repo.archive.v1.ReadRenditionRequest;
import ai.protomolt.proto.repo.archive.v1.ReadRenditionResponse;
import ai.protomolt.proto.repo.archive.v1.RenditionDescriptor;
import ai.protomolt.proto.repo.archive.v1.VersioningPolicy;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.service.ParquetSaveAsTestSchemas.ObservationInput;
import ai.protomolt.proto.repo.sink.v1.ArchiveRenditionSource;
import ai.protomolt.proto.repo.sink.v1.ConversionSpec;
import ai.protomolt.proto.repo.sink.v1.DocumentPartSource;
import ai.protomolt.proto.repo.sink.v1.GetRepositorySinkJobRequest;
import ai.protomolt.proto.repo.sink.v1.ListSaveAsCapabilitiesRequest;
import ai.protomolt.proto.repo.sink.v1.ListSaveAsCapabilitiesResponse;
import ai.protomolt.proto.repo.sink.v1.ProcessingStateSource;
import ai.protomolt.proto.repo.sink.v1.PublishRepositorySinkRequest;
import ai.protomolt.proto.repo.sink.v1.RepositoryRevisionSource;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkJob;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkJobState;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkServiceGrpc;
import ai.protomolt.proto.repo.sink.v1.SaveAsCapability;
import ai.protomolt.proto.repo.sink.v1.SaveAsCompatibilityStatus;
import ai.protomolt.proto.repo.sink.v1.SinkDestination;
import ai.protomolt.proto.repo.sink.v1.SinkSource;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.CreateDriveRequest;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveType;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.RevisionSelector;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentResponse;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.WriteAction;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.AbstractStub;
import io.grpc.stub.MetadataUtils;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Booted-host lifecycle and gRPC/Connect request helpers for {@link ParquetSaveAsRenditionIT}.
 */
abstract class ParquetSaveAsRenditionSupport {

    static final HttpClient HTTP = HttpClient.newHttpClient();
    static final String OPERATOR = "synthetic-parquet-it-operator-token";
    static final String READER_TOKEN = "synthetic-parquet-it-reader-token";
    static final String WRITER_TOKEN = "synthetic-parquet-it-writer-token";
    static final String ARCHIVE = "parquet-archive";
    static final String ARCHIVE_DRIVE = "parquet-archive-drive";
    static final String DEFAULT_DATASOURCE = "ds-archive";
    static final String BATCH_PROVIDER_ID = "ai.protomolt.emit.parquet.it.batch_items";

    String accountId;
    RepoServices services;
    ManagedChannel repoChannel;
    String httpBase;

    record StorageCoords(
            LedgerConfig ledger,
            String s3Endpoint,
            String s3Region,
            String s3AccessKey,
            String s3SecretKey) {}

    void bootHost(StorageCoords coords) {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        accountId = "pq-it-acct-" + suffix;
        String prefix = "it-pq-" + suffix;
        RepoServiceConfig repoConfig = new RepoServiceConfig(
                        0,
                        coords.ledger(),
                        coords.s3Endpoint(),
                        coords.s3Region(),
                        coords.s3AccessKey(),
                        coords.s3SecretKey(),
                        prefix,
                        0,
                        null,
                        null,
                        0,
                        0L)
                .withManagedStorage(
                        new ManagedStoragePolicy(prefix + "-orig", prefix + "-realm", true));

        AccessPolicyCallers accessPolicy = new AccessPolicyCallers(AccessPolicy.newBuilder()
                .addPrincipals(principal("reader", READER_TOKEN))
                .addPrincipals(principal("writer", WRITER_TOKEN))
                .build());

        ParquetRendererProvider batchProjected = ParquetRendererProvider.projectedRepeated(
                BATCH_PROVIDER_ID,
                "pq.saveas.it.InvoiceDocument#line_items",
                invoiceDesc,
                invoiceDesc.findFieldByName("line_items"),
                invoiceLineProjection);
        List<RendererProvider> providers = new ArrayList<>();
        providers.add(new ParquetRendererProvider());
        providers.add(batchProjected);
        RepositorySinkRenderers renderers = RepositorySinkRenderers.of(
                providers, Set.of(ParquetRendererProvider.PROVIDER_ID, BATCH_PROVIDER_ID));

        services = RepoServices.build(repoConfig)
                .withAdmittedSchemas(List.of(itFile))
                .withAccountBindings(AccountBindingResolver.of(defaultAccountBindings()))
                .withRenderers(renderers);

        assertThat(RepoServices.defaultSaveAsRenderers().registry().capabilities())
                .extracting(RendererCapability::getProviderId)
                .containsExactly(ParquetRendererProvider.PROVIDER_ID);

        int grpcPort = services.startNetty(0, OPERATOR, accessPolicy).getPort();
        UploadHttpServer http = services.startHttp(
                0,
                OPERATOR,
                RepositoryConsole.notConfigured(),
                Map.of(),
                RepoServices.requestCallers(OPERATOR, accessPolicy, Optional.empty()));
        httpBase = "http://127.0.0.1:" + http.port();
        repoChannel = NettyChannelBuilder.forAddress("127.0.0.1", grpcPort)
                .usePlaintext()
                .maxInboundMessageSize(10 * 1024 * 1024)
                .build();

        as(OPERATOR, DriveServiceGrpc.newBlockingStub(repoChannel))
                .createDrive(CreateDriveRequest.newBuilder()
                        .setName(ARCHIVE_DRIVE)
                        .setAccountId(accountId)
                        .setDriveType(DriveType.DRIVE_TYPE_CUSTOM)
                        .build());
        as(OPERATOR, ArchiveServiceGrpc.newBlockingStub(repoChannel))
                .createArchive(CreateArchiveRequest.newBuilder()
                        .setArchive(Archive.newBuilder()
                                .setName(ARCHIVE)
                                .setAccountId(accountId)
                                .setDriveName(ARCHIVE_DRIVE)
                                .setVersioning(VersioningPolicy.VERSIONING_POLICY_RETAINED))
                        .build());
    }

    void shutdownHost() {
        if (repoChannel != null) {
            repoChannel.shutdownNow();
            repoChannel = null;
        }
        if (services != null) {
            services.close();
            services = null;
        }
    }

    NodeAddress saveObservationCarrierDocument(String entryId) throws Exception {
        EntryAddress docBackingEntry = entry(entryId);
        NodeAddress docAddress = ArchiveCoordinates.address(docBackingEntry);
        DynamicMessage obs = buildObservation(new ObservationInput(
                "obs-from-any", 42L, 84L, "unpacked-any-note", "user@example.com", null));
        Any packedObs = Any.newBuilder()
                .setTypeUrl("type.googleapis.com/" + observationDesc.getFullName())
                .setValue(obs.toByteString())
                .build();
        Document v2Doc = Document.newBuilder()
                .setDocId(docBackingEntry.getEntryId())
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(accountId)
                        .setDatasourceId(DEFAULT_DATASOURCE)
                        .setSecurity(DocumentSecurity.newBuilder()
                                .addPermissions(AccessRule.newBuilder()
                                        .setIdentityType("group")
                                        .setIdentity("pq-team")
                                        .setAccess(Access.ACCESS_READ))))
                .setSearchMetadata(SearchMetadata.newBuilder().setTitle("Telemetry Carrier"))
                .setStructuredData(packedObs)
                .build();
        SaveDocumentResponse savedDoc =
                as(OPERATOR, DocumentServiceGrpc.newBlockingStub(repoChannel))
                        .saveDocument(SaveDocumentRequest.newBuilder()
                                .setOperationId("save-v2-doc-" + entryId)
                                .setTarget(DocumentTarget.newBuilder().setAddress(docAddress))
                                .setExpected(ExpectedRevision.newBuilder().setNone(true))
                                .setDocument(v2Doc)
                                .addWrites(PartWrite.newBuilder()
                                        .setSelector(PartSelector.newBuilder()
                                                .setPart(DocumentPart.DOCUMENT_PART_CORE))
                                        .setAction(WriteAction.WRITE_ACTION_PUT))
                                .setOwner(SaveOwner.newBuilder()
                                        .setIntake(IntakeOrigin.newBuilder()
                                                .setDatasourceId(DEFAULT_DATASOURCE)))
                                .setDrive(ARCHIVE_DRIVE)
                                .build());
        assertThat(savedDoc.getAccession().getRevision()).isEqualTo(1L);
        return docAddress;
    }

    static SinkSource documentCoreSource(NodeAddress docAddress, String occurrencePath) {
        DocumentPartSource.Builder partSource = DocumentPartSource.newBuilder()
                .setAddress(docAddress)
                .setRevision(RevisionSelector.newBuilder().setRevision(1L))
                .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE));
        if (!occurrencePath.isEmpty()) {
            partSource.setOccurrenceFieldPath(occurrencePath);
        }
        return SinkSource.newBuilder()
                .setRepositoryRevision(
                        RepositoryRevisionSource.newBuilder().setDocumentPart(partSource))
                .build();
    }

    void assertIncompatibleProcessingSource(
            DynamicMessage message, String expectedReasonSubstring) {
        SinkSource src = processingSource(
                message, "run-incompat-" + UUID.randomUUID(), "probe");
        ListSaveAsCapabilitiesResponse caps =
                as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                        .listSaveAsCapabilities(ListSaveAsCapabilitiesRequest.newBuilder()
                                .setSource(src)
                                .build());
        SaveAsCapability cap = findCapability(caps, ParquetRendererProvider.PROVIDER_ID);
        assertThat(cap.getStatus())
                .isEqualTo(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE);
        assertThat(cap.getIncompatibilityReason()).contains(expectedReasonSubstring);

        EntryAddress neverCreated = entry("never-created-" + UUID.randomUUID());
        assertThatThrownBy(() -> as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                .publishRepositorySink(PublishRepositorySinkRequest.newBuilder()
                        .setOperationId("refused-" + UUID.randomUUID())
                        .setSource(src)
                        .setConversion(conversionSpecFrom(
                                cap.getCapability(),
                                ParquetRendererOptions.getDefaultInstance(),
                                "",
                                ""))
                        .setDestination(SinkDestination.newBuilder()
                                .setAddress(neverCreated)
                                .setCreateOnly(true)
                                .setRendition(RenditionDescriptor.newBuilder()
                                        .setName("parquet")
                                        .setMediaType("application/vnd.apache.parquet")))
                        .build()))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(ex -> assertThat(((StatusRuntimeException) ex).getStatus().getCode())
                        .isEqualTo(Status.Code.FAILED_PRECONDITION));
        assertEntryDoesNotExist(neverCreated);
    }

    void assertEntryDoesNotExist(EntryAddress address) {
        assertThatThrownBy(() -> as(READER_TOKEN, ArchiveServiceGrpc.newBlockingStub(repoChannel))
                .getEntryManifest(GetEntryManifestRequest.newBuilder()
                        .setAddress(address)
                        .build()))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(ex -> assertThat(((StatusRuntimeException) ex).getStatus().getCode())
                        .isEqualTo(Status.Code.NOT_FOUND));
    }

    static RendererProvider cancellableParquetWrapper(
            String providerId, CountDownLatch enteredRender) {
        ParquetRendererProvider delegate = new ParquetRendererProvider();
        RendererCapability cap = delegate.capability().toBuilder()
                .setProviderId(providerId)
                .build();
        return new RendererProvider() {
            @Override
            public RendererCapability capability() {
                return cap;
            }

            @Override
            public Descriptor optionsDescriptor() {
                return delegate.optionsDescriptor();
            }

            @Override
            public void check(Message input, Message options) throws RenderFailure {
                delegate.check(input, options);
            }

            @Override
            public void render(
                    Message input,
                    Message options,
                    OutputStream output,
                    Cancellation cancellation) throws IOException {
                enteredRender.countDown();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (System.nanoTime() < deadline) {
                    cancellation.check();
                    try {
                        Thread.sleep(20L);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new RenderFailure(
                                RenderFailure.Kind.CANCELLED, "Render interrupted", interrupted);
                    }
                }
                delegate.render(input, options, output, cancellation);
            }
        };
    }

    static ConversionSpec conversionSpecFrom(
            RendererCapability cap,
            ParquetRendererOptions options,
            String mappingId,
            String policyId) {
        ConversionSpec.Builder builder = ConversionSpec.newBuilder()
                .setProviderId(cap.getProviderId())
                .setProviderVersion(cap.getProviderVersion())
                .setSourceProfile(cap.getSourceProfile())
                .setMediaType(cap.getMediaType())
                .setExtension(cap.getExtension())
                .setOptionsType(cap.getOptionsType())
                .setOptionsFingerprint(cap.getOptionsFingerprint())
                .setOptions(options.toByteString());
        if (!mappingId.isEmpty()) {
            builder.setMappingId(mappingId);
        }
        if (!policyId.isEmpty()) {
            builder.setPolicyId(policyId);
        }
        return builder.build();
    }

    static SaveAsCapability findCapability(
            ListSaveAsCapabilitiesResponse response, String providerId) {
        return response.getCapabilitiesList().stream()
                .filter(c -> c.getCapability().getProviderId().equals(providerId))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "Missing capability " + providerId + " in " + response.getCapabilitiesList()));
    }

    SinkSource archiveRenditionSource(EntryAddress address, String renditionName) {
        return SinkSource.newBuilder()
                .setRepositoryRevision(RepositoryRevisionSource.newBuilder()
                        .setArchiveRendition(ArchiveRenditionSource.newBuilder()
                                .setAddress(address)
                                .setRendition(RenditionDescriptor.newBuilder()
                                        .setName(renditionName))))
                .build();
    }

    SinkSource processingSource(
            DynamicMessage message, String runId, String stepName) {
        Descriptor desc = message.getDescriptorForType();
        FileDescriptorSet closure = DescriptorFingerprints.closure(desc);
        return SinkSource.newBuilder()
                .setProcessingState(ProcessingStateSource.newBuilder()
                        .setAccountId(accountId)
                        .setMessageType(desc.getFullName())
                        .setSchemaFingerprint(DescriptorFingerprints.fingerprint(closure))
                        .setDescriptors(closure.toByteString())
                        .setPayload(message.toByteString())
                        .setRunId(runId)
                        .setStepName(stepName))
                .build();
    }

    private AccountBindings defaultAccountBindings() {
        AclIdentity group = AclIdentity.newBuilder()
                .setIdentityType("group")
                .setIdentity("pq-team")
                .build();
        AccountBinding reader = AccountBinding.newBuilder()
                .setPrincipal("reader")
                .addAccountIds(accountId)
                .addAclIdentities(group)
                .build();
        AccountBinding writer = AccountBinding.newBuilder()
                .setPrincipal("writer")
                .addAccountIds(accountId)
                .addAclIdentities(group)
                .addIntakeWriters(IntakeWriterScope.newBuilder()
                        .setAccountId(accountId)
                        .setDatasourceId(DEFAULT_DATASOURCE)
                        .setAllowCreate(true))
                .build();
        return AccountBindings.newBuilder()
                .addBindings(reader)
                .addBindings(writer)
                .build();
    }

    RepositorySinkJob awaitTerminalJob(String token, String operationId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            RepositorySinkJob job = as(token, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                    .getRepositorySinkJob(GetRepositorySinkJobRequest.newBuilder()
                            .setAccountId(accountId)
                            .setOperationId(operationId)
                            .build())
                    .getJob();
            if (job.getState() != RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_QUEUED
                    && job.getState() != RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_RUNNING) {
                return job;
            }
            Thread.sleep(25L);
        }
        throw new AssertionError("Timed out waiting for terminal job state: " + operationId);
    }

    byte[] readAllRenditionBytes(EntryAddress address, String renditionName) {
        Iterator<ReadRenditionResponse> frames =
                as(OPERATOR, ArchiveServiceGrpc.newBlockingStub(repoChannel))
                        .readRendition(ReadRenditionRequest.newBuilder()
                                .setAddress(address)
                                .setRendition(renditionName)
                                .build());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        while (frames.hasNext()) {
            ReadRenditionResponse frame = frames.next();
            if (frame.hasData()) {
                out.writeBytes(frame.getData().toByteArray());
            }
        }
        return out.toByteArray();
    }

    HttpResponse<byte[]> connectUnary(String token, String procedure, Message request)
            throws Exception {
        HttpRequest httpReq = HttpRequest.newBuilder(
                        URI.create(httpBase + ConnectGateway.PATH + "/" + procedure))
                .header("Content-Type", ConnectGateway.UNARY_CONTENT_TYPE)
                .header("Connect-Protocol-Version", "1")
                .header("Authorization", "Bearer " + token)
                .POST(HttpRequest.BodyPublishers.ofByteArray(request.toByteArray()))
                .build();
        return HTTP.send(httpReq, HttpResponse.BodyHandlers.ofByteArray());
    }

    EntryAddress entry(String entryId) {
        return EntryAddress.newBuilder()
                .setAccountId(accountId)
                .setArchive(ARCHIVE)
                .setEntryId(entryId)
                .build();
    }

    private static Principal principal(String name, String credential) {
        return Principal.newBuilder()
                .setName(name)
                .addCredentialSha256(AccessPolicyCallers.sha256Hex(credential))
                .addScopes("artifact-access")
                .build();
    }

    static <S extends AbstractStub<S>> S as(String credential, S stub) {
        Metadata headers = new Metadata();
        headers.put(Metadata.Key.of("api_token", Metadata.ASCII_STRING_MARSHALLER), credential);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    }
}
