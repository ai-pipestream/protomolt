package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.authz.*;
import ai.protomolt.proto.authz.grpc.ApiTokenServerInterceptor;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.repo.archive.*;
import ai.protomolt.proto.repo.archive.RepositorySink;
import ai.protomolt.proto.repo.archive.v1.*;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.sink.v1.*;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.v1.CreateDriveRequest;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveType;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.UploadDocumentResponse;
import com.google.protobuf.ByteString;
import io.grpc.*;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.*;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Host integration tests for {@code RepositorySinkSettlement} provenance recovery: crashed retries
 * on {@link VersioningPolicy#VERSIONING_POLICY_NONE} archives after a superseding write, and async
 * lost-upload-reply reconciliation under a scoped writer's captured identity and document read ACL.
 */
@Testcontainers
class RepositorySinkSettlementProvenanceIT {
    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");
    @Container
    static final LocalStackContainer LOCALSTACK =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8")).withServices("s3");

    private static final String OPERATOR = "synthetic-settle-prov-operator";
    private static final String READER_TOKEN = "synthetic-settle-prov-reader";
    private static final String WRITER_TOKEN = "synthetic-settle-prov-writer";
    private static final String ARCHIVE_NONE = "settle-archive-none";
    private static final String ARCHIVE_DRIVE = "settle-archive-drive";
    private static final ByteString SEARCH_CLOSURE =
            DescriptorFingerprints.closure(SearchMetadata.getDescriptor()).toByteString();
    private static final String SEARCH_FP =
            DescriptorFingerprints.fingerprintOf(SearchMetadata.getDescriptor());

    private String accountId;
    private AccessPolicyCallers accessPolicy;
    private final AtomicReference<AccountBindings> liveBindings = new AtomicReference<>();
    private RepoServices services;
    private ManagedChannel repoChannel;

    @BeforeEach
    void setUp() {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        accountId = "sink-settle-acct-" + suffix;
        String prefix = "it-settle-" + suffix;
        RepoServiceConfig repoConfig = new RepoServiceConfig(
                0, new LedgerConfig(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()),
                LOCALSTACK.getEndpoint().toString(), LOCALSTACK.getRegion(),
                LOCALSTACK.getAccessKey(), LOCALSTACK.getSecretKey(), prefix, 0, null, null, 0, 0L)
                .withManagedStorage(new ManagedStoragePolicy(prefix + "-orig", prefix + "-realm", true));
        accessPolicy = new AccessPolicyCallers(AccessPolicy.newBuilder()
                .addPrincipals(principal("reader", READER_TOKEN))
                .addPrincipals(principal("writer", WRITER_TOKEN)).build());
        liveBindings.set(bindingsWithWriterGroup(true));

        services = RepoServices.build(repoConfig)
                .withAccountBindings(auth -> AccountBindingResolver.of(liveBindings.get()).bindingOf(auth))
                .withRenderers(RepositorySinkRenderers.none());
        int port = services.startNetty(0, OPERATOR, accessPolicy).getPort();
        repoChannel = NettyChannelBuilder.forAddress("127.0.0.1", port)
                .usePlaintext().maxInboundMessageSize(10 * 1024 * 1024).build();

        as(OPERATOR, DriveServiceGrpc.newBlockingStub(repoChannel)).createDrive(
                CreateDriveRequest.newBuilder().setName(ARCHIVE_DRIVE).setAccountId(accountId)
                        .setDriveType(DriveType.DRIVE_TYPE_CUSTOM).build());
        as(OPERATOR, ArchiveServiceGrpc.newBlockingStub(repoChannel)).createArchive(
                CreateArchiveRequest.newBuilder().setArchive(Archive.newBuilder()
                        .setName(ARCHIVE_NONE).setAccountId(accountId).setDriveName(ARCHIVE_DRIVE)
                        .setVersioning(VersioningPolicy.VERSIONING_POLICY_NONE)).build());
    }

    @AfterEach
    void tearDown() {
        if (repoChannel != null) repoChannel.shutdownNow();
        if (services != null) services.close();
    }

    @Test
    void crashedRetrySettlesWithCommittedRevisionOneProvenanceUnderVersioningPolicyNoneAfterSupersedingWrite()
            throws Exception {
        var directStore = new JdbcRepositorySinkJobStore(services.ledgerDataSource());
        EntryAddress dest = entry("settle-provenance-superseded");
        String opId = "op-settle-prov-1";

        PublishRepositorySinkResponse first = as(WRITER_TOKEN,
                RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                .publishRepositorySink(protobufRequest(opId, dest, "Initial Settle", false));
        RenditionProvenance committedProv = first.getJob().getProvenance();
        assertThat(first.getJob().getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);
        assertThat(committedProv.getDestinationVersion()).isEqualTo(1L);

        PublishRepositorySinkResponse second = as(WRITER_TOKEN,
                RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                .publishRepositorySink(protobufRequest(
                        "op-settle-prov-2", dest, "Superseding Longer Payload At Revision Two", false));
        assertThat(second.getJob().getDestinationVersion()).isEqualTo(2L);
        assertThat(as(READER_TOKEN, ArchiveServiceGrpc.newBlockingStub(repoChannel))
                .getEntryManifest(GetEntryManifestRequest.newBuilder().setAddress(dest).build())
                .getManifest().getVersion()).isEqualTo(2L);

        var stored = directStore.find(accountId, opId).orElseThrow();
        RenditionProvenance pendingRetry = committedProv.toBuilder()
                .setOutputSha256("f".repeat(64))
                .setBytesRendered(committedProv.getBytesRendered() + 19)
                .setBytesCommitted(0).setDestinationVersion(0).build();
        RepositorySinkJob retryJob = stored.job().toBuilder()
                .setState(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_RUNNING)
                .setBytesRendered(pendingRetry.getBytesRendered())
                .clearBytesCommitted()
                .clearDestinationVersion()
                .clearEntryUuid()
                .clearRootChecksum()
                .clearReplayed()
                .clearProvenance()
                .build();
        try (var conn = services.ledgerDataSource().getConnection();
                var ps = conn.prepareStatement("""
                        UPDATE sink_jobs
                           SET state = 'REPOSITORY_SINK_JOB_STATE_RUNNING',
                               job_pb = ?, pending_provenance_pb = ?, lease_expires_at = ?
                         WHERE account_id = ? AND operation_id = ?
                        """)) {
            ps.setBytes(1, retryJob.toByteArray());
            ps.setBytes(2, pendingRetry.toByteArray());
            ps.setTimestamp(3, Timestamp.from(Instant.EPOCH));
            ps.setString(4, accountId);
            ps.setString(5, opId);
            assertThat(ps.executeUpdate()).isEqualTo(1);
        }
        var crashed = directStore.find(accountId, opId).orElseThrow();
        assertThat(crashed.job().getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_RUNNING);
        assertThat(crashed.job().hasProvenance()).isFalse();
        assertThat(crashed.job().getBytesCommitted()).isZero();
        assertThat(crashed.job().getDestinationVersion()).isZero();
        assertThat(crashed.pendingProvenance().getOutputSha256()).isEqualTo("f".repeat(64));

        RepositorySinkJob settled = as(READER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                .getRepositorySinkJob(GetRepositorySinkJobRequest.newBuilder()
                        .setAccountId(accountId).setOperationId(opId).build()).getJob();
        assertMatchesCommitted(settled, committedProv);
        assertThat(settled.getEntryUuid()).isEqualTo(first.getJob().getEntryUuid());
        assertThat(settled.getRootChecksum()).isEqualTo(first.getJob().getRootChecksum());
        assertThat(settled.getReplayed()).isTrue();
    }

    @Test
    void asyncLostUploadReplyBindsScopedWriterIdentityAndEnforcesDocumentReadAcl() throws Exception {
        var directStore = new JdbcRepositorySinkJobStore(services.ledgerDataSource());
        List<RepositoryCaller> postDropGetDocCallers = new CopyOnWriteArrayList<>();
        AtomicBoolean dropNextSavedReply = new AtomicBoolean();
        AtomicBoolean recordingPostDropReads = new AtomicBoolean();
        AtomicReference<Runnable> onAfterOutcomeLookup = new AtomicReference<>();

        try (FaultedSinkHarness harness = openFaultedSinkHarness(
                postDropGetDocCallers, dropNextSavedReply, recordingPostDropReads, onAfterOutcomeLookup)) {
            EntryAddress allowedDest = entry("lost-reply-allowed");
            String allowedOp = "op-lost-reply-allowed";
            recordingPostDropReads.set(false);
            dropNextSavedReply.set(true);
            as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(harness.channel))
                    .publishRepositorySink(protobufRequest(allowedOp, allowedDest, "Scoped Writer Commit", true));

            RepositorySinkJob settledAllowed = awaitTerminalInStore(directStore, allowedOp);
            assertThat(settledAllowed.getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);
            assertThat(settledAllowed.getDestinationVersion()).isEqualTo(1L);
            assertThat(settledAllowed.getReplayed()).isTrue();
            assertThat(postDropGetDocCallers).singleElement().satisfies(caller -> {
                assertThat(caller.processAuthority()).isFalse();
                assertThat(caller.principalName()).isEqualTo("writer");
            });

            postDropGetDocCallers.clear();
            recordingPostDropReads.set(false);
            EntryAddress revokedDest = entry("lost-reply-acl-revoked");
            String revokedOp = "op-lost-reply-revoked";
            onAfterOutcomeLookup.set(() -> liveBindings.set(bindingsWithWriterGroup(false)));
            dropNextSavedReply.set(true);
            as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(harness.channel))
                    .publishRepositorySink(protobufRequest(revokedOp, revokedDest, "Revoked Read Group", true));

            RepositorySinkJob failedRead = awaitTerminalInStore(directStore, revokedOp);
            assertThat(postDropGetDocCallers).singleElement().satisfies(caller -> {
                assertThat(caller.processAuthority()).isFalse();
                assertThat(caller.principalName()).isEqualTo("writer");
            });
            assertThat(failedRead.getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_FAILED);

            RepositorySinkJob reconciledByReader = as(READER_TOKEN,
                    RepositorySinkServiceGrpc.newBlockingStub(harness.channel))
                    .getRepositorySinkJob(GetRepositorySinkJobRequest.newBuilder()
                            .setAccountId(accountId).setOperationId(revokedOp).build()).getJob();
            assertThat(reconciledByReader.getState())
                    .isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);
            assertThat(reconciledByReader.getDestinationVersion()).isEqualTo(1L);
        }
    }

    private static void assertMatchesCommitted(RepositorySinkJob settled, RenditionProvenance committedProv) {
        assertThat(settled.getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);
        assertThat(settled.getDestinationVersion()).isEqualTo(1L);
        assertThat(settled.hasProvenance()).isTrue();
        assertThat(settled.getProvenance().getDestinationVersion()).isEqualTo(1L);
        assertThat(settled.getBytesRendered()).isEqualTo(committedProv.getBytesRendered());
        assertThat(settled.getProvenance().getBytesRendered()).isEqualTo(committedProv.getBytesRendered());
        assertThat(settled.getBytesCommitted()).isEqualTo(committedProv.getBytesCommitted());
        assertThat(settled.getProvenance().getBytesCommitted()).isEqualTo(committedProv.getBytesCommitted());
        assertThat(settled.getProvenance().getOutputSha256()).isEqualTo(committedProv.getOutputSha256());
    }

    private FaultedSinkHarness openFaultedSinkHarness(
            List<RepositoryCaller> postDropGetDocCallers,
            AtomicBoolean dropNextSavedReply,
            AtomicBoolean recordingPostDropReads,
            AtomicReference<Runnable> onAfterOutcomeLookup) throws Exception {
        var catalog = services.v2Composition().catalog();
        var callerBindings = new RepoCallerBindings();
        callerBindings.use(auth -> AccountBindingResolver.of(liveBindings.get()).bindingOf(auth));
        callerBindings.provisionWriters(new RepoBindingWriters(() -> catalog));

        Channel baseChannel = new RenditionUploads(services.documentArchive()).channel();
        Channel faultedChannel = ClientInterceptors.intercept(baseChannel, uploadDropAndReadObserver(
                postDropGetDocCallers, dropNextSavedReply, recordingPostDropReads, onAfterOutcomeLookup));
        DocumentArchive faultArchive = new DocumentArchive(faultedChannel,
                (acct, name) -> Optional.of(new ArchiveBinding(
                        acct, name, "ds-archive", ARCHIVE_DRIVE, VersioningPolicy.VERSIONING_POLICY_NONE)),
                Clock.systemUTC());
        var sinkAuth = new RepoSinkAuthorization(callerBindings, () -> catalog);
        RepositorySink faultSink = new RepositorySink(
                faultArchive, new RenditionUploads(faultArchive, faultedChannel),
                new RenditionReads(faultArchive), RepositorySinkRenderers::none,
                new JdbcRepositorySinkJobStore(services.ledgerDataSource()),
                sinkAuth, () -> RepositorySink.LeaseConfig.DEFAULT, Clock.systemUTC());

        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name)
                .intercept(new ApiTokenServerInterceptor(OPERATOR, accessPolicy))
                .addService(ServerInterceptors.intercept(
                        new RepositorySinkGrpcService(faultSink), sinkAuth.serverInterceptor()))
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        return new FaultedSinkHarness(faultSink, server, channel);
    }

    private record FaultedSinkHarness(RepositorySink sink, Server server, ManagedChannel channel)
            implements AutoCloseable {
        @Override
        public void close() {
            channel.shutdownNow();
            server.shutdownNow();
            sink.close();
        }
    }

    private static ClientInterceptor uploadDropAndReadObserver(
            List<RepositoryCaller> postDropGetDocCallers,
            AtomicBoolean dropNextSavedReply,
            AtomicBoolean recordingPostDropReads,
            AtomicReference<Runnable> onAfterOutcomeLookup) {
        return new ClientInterceptor() {
            @Override
            public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                    MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
                String full = method.getFullMethodName();
                if (full.endsWith("/GetOperationOutcome") && recordingPostDropReads.get()) {
                    return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
                        @Override
                        public void start(Listener<RespT> listener, Metadata headers) {
                            super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<>(listener) {
                                @Override
                                public void onClose(Status status, Metadata trailers) {
                                    Runnable hook = onAfterOutcomeLookup.getAndSet(null);
                                    if (hook != null) hook.run();
                                    super.onClose(status, trailers);
                                }
                            }, headers);
                        }
                    };
                }
                if (full.endsWith("/GetDocument") && recordingPostDropReads.get()) {
                    RepositoryCaller current = ArchiveCallerHandoff.REPOSITORY_CALLER.get();
                    postDropGetDocCallers.add(current != null
                            ? current
                            : new RepositoryCaller("operator-missing-handoff", true));
                }
                if (full.endsWith("/UploadDocument") && dropNextSavedReply.compareAndSet(true, false)) {
                    return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
                        @Override
                        public void start(Listener<RespT> listener, Metadata headers) {
                            super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<>(listener) {
                                private boolean swallowed;

                                @Override
                                public void onMessage(RespT message) {
                                    if (message instanceof UploadDocumentResponse resp && resp.hasSaved()) {
                                        swallowed = true;
                                        recordingPostDropReads.set(true);
                                        return;
                                    }
                                    super.onMessage(message);
                                }

                                @Override
                                public void onClose(Status status, Metadata trailers) {
                                    if (swallowed && status.isOk()) {
                                        super.onClose(Status.UNAVAILABLE
                                                .withDescription("Simulated dropped UploadDocument commit reply"), trailers);
                                        return;
                                    }
                                    super.onClose(status, trailers);
                                }
                            }, headers);
                        }
                    };
                }
                return next.newCall(method, callOptions);
            }
        };
    }

    private PublishRepositorySinkRequest protobufRequest(
            String opId, EntryAddress dest, String title, boolean async) {
        SearchMetadata record = SearchMetadata.newBuilder().setTitle(title).build();
        return PublishRepositorySinkRequest.newBuilder().setOperationId(opId).setAsync(async)
                .setSource(SinkSource.newBuilder().setProcessingState(ProcessingStateSource.newBuilder()
                        .setAccountId(accountId).setMessageType(SearchMetadata.getDescriptor().getFullName())
                        .setSchemaFingerprint(SEARCH_FP).setDescriptors(SEARCH_CLOSURE)
                        .setPayload(record.toByteString()).setRunId("run-settle").setStepName("seed")))
                .setDestination(SinkDestination.newBuilder().setAddress(dest)
                        .setRendition(RenditionDescriptor.newBuilder()
                                .setName("state").setMediaType(RepositorySink.PROTOBUF_MEDIA_TYPE)))
                .build();
    }

    private AccountBindings bindingsWithWriterGroup(boolean writerHasGroup) {
        AclIdentity group = AclIdentity.newBuilder().setIdentityType("group").setIdentity("sink-team").build();
        AccountBinding.Builder writer = AccountBinding.newBuilder()
                .setPrincipal("writer").addAccountIds(accountId)
                .addIntakeWriters(IntakeWriterScope.newBuilder()
                        .setAccountId(accountId).setDatasourceId("ds-archive").setAllowCreate(true));
        if (writerHasGroup) writer.addAclIdentities(group);
        return AccountBindings.newBuilder()
                .addBindings(AccountBinding.newBuilder().setPrincipal("reader")
                        .addAccountIds(accountId).addAclIdentities(group))
                .addBindings(writer)
                .build();
    }

    private RepositorySinkJob awaitTerminalInStore(JdbcRepositorySinkJobStore store, String opId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            var found = store.find(accountId, opId).orElse(null);
            if (found != null
                    && found.job().getState() != RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_QUEUED
                    && found.job().getState() != RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_RUNNING) {
                return found.job();
            }
            Thread.sleep(25L);
        }
        throw new AssertionError("Timed out waiting for terminal job state: " + opId);
    }

    private EntryAddress entry(String entryId) {
        return EntryAddress.newBuilder().setAccountId(accountId).setArchive(ARCHIVE_NONE).setEntryId(entryId).build();
    }

    private static Principal principal(String name, String credential) {
        return Principal.newBuilder().setName(name)
                .addCredentialSha256(AccessPolicyCallers.sha256Hex(credential)).addScopes("artifact-access").build();
    }

    private static <S extends AbstractStub<S>> S as(String credential, S stub) {
        Metadata headers = new Metadata();
        headers.put(Metadata.Key.of("api_token", Metadata.ASCII_STRING_MARSHALLER), credential);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    }
}
