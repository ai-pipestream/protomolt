package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.authz.*;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.emit.renderer.RenderFailure;
import ai.protomolt.proto.emit.renderer.RendererProvider;
import ai.protomolt.proto.emit.v1.RendererCapability;
import ai.protomolt.proto.repo.archive.RepositorySink;
import ai.protomolt.proto.repo.archive.RepositorySinkRenderers;
import ai.protomolt.proto.repo.archive.v1.*;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.sink.v1.*;
import ai.protomolt.proto.repo.v1.CreateDriveRequest;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveType;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Empty;
import com.google.protobuf.Message;
import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Host integration tests verifying that a {@code RepositorySinkService} retry whose upload replays
 * an earlier attempt's commit records the committed rendition's provenance and byte counts,
 * including under {@link VersioningPolicy#VERSIONING_POLICY_NONE} after a superseding write.
 */
@Testcontainers
class RepositorySinkRetryProvenanceIT {
    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");
    @Container
    static final LocalStackContainer LOCALSTACK =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8")).withServices("s3");

    private static final String OPERATOR = "synthetic-retry-prov-operator";
    private static final String READER_TOKEN = "synthetic-retry-prov-reader";
    private static final String WRITER_TOKEN = "synthetic-retry-prov-writer";
    private static final String ARCHIVE_RETAINED = "retry-archive-retained";
    private static final String ARCHIVE_NONE = "retry-archive-none";
    private static final String ARCHIVE_DRIVE = "retry-archive-drive";
    private static final String ATTEMPT_ONE_SUFFIX = "<!-- a1 -->\n";
    private static final String ATTEMPT_TWO_SUFFIX = "<!-- attempt-two-longer-payload -->\n";
    private static final ByteString SEARCH_CLOSURE =
            DescriptorFingerprints.closure(SearchMetadata.getDescriptor()).toByteString();
    private static final String SEARCH_FP =
            DescriptorFingerprints.fingerprintOf(SearchMetadata.getDescriptor());

    private String accountId;
    private RepoServiceConfig repoConfig;
    private AccessPolicyCallers accessPolicy;
    private AccountBindings accountBindings;
    private RepoServices services;
    private ManagedChannel repoChannel;

    @BeforeEach
    void setUp() {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        accountId = "sink-retry-acct-" + suffix;
        String prefix = "it-retry-" + suffix;
        repoConfig = new RepoServiceConfig(
                0, new LedgerConfig(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()),
                LOCALSTACK.getEndpoint().toString(), LOCALSTACK.getRegion(),
                LOCALSTACK.getAccessKey(), LOCALSTACK.getSecretKey(), prefix, 0, null, null, 0, 0L)
                .withManagedStorage(new ManagedStoragePolicy(prefix + "-orig", prefix + "-realm", true));
        accessPolicy = new AccessPolicyCallers(AccessPolicy.newBuilder()
                .addPrincipals(principal("reader", READER_TOKEN))
                .addPrincipals(principal("writer", WRITER_TOKEN)).build());
        accountBindings = buildAccountBindings();
        services = RepoServices.build(repoConfig)
                .withAccountBindings(AccountBindingResolver.of(accountBindings))
                .withRenderers(RepositorySinkRenderers.none());
        int port = services.startNetty(0, OPERATOR, accessPolicy).getPort();
        repoChannel = NettyChannelBuilder.forAddress("127.0.0.1", port)
                .usePlaintext().maxInboundMessageSize(10 * 1024 * 1024).build();
        as(OPERATOR, DriveServiceGrpc.newBlockingStub(repoChannel)).createDrive(
                CreateDriveRequest.newBuilder().setName(ARCHIVE_DRIVE).setAccountId(accountId)
                        .setDriveType(DriveType.DRIVE_TYPE_CUSTOM).build());
        createArchive(ARCHIVE_RETAINED, VersioningPolicy.VERSIONING_POLICY_RETAINED);
        createArchive(ARCHIVE_NONE, VersioningPolicy.VERSIONING_POLICY_NONE);
    }

    @AfterEach
    void tearDown() {
        if (repoChannel != null) repoChannel.shutdownNow();
        if (services != null) services.close();
    }

    @Test
    void retryRenderingDifferentLengthBytesRecordsAttemptOneCommittedProvenance() throws Exception {
        var directStore = new JdbcRepositorySinkJobStore(services.ledgerDataSource());
        var renders = new AtomicInteger();
        var renderer = distinctAttemptLengthRenderer(renders, null, null);
        var mounted = mountRenderer(renderer);
        EntryAddress dest = entry(ARCHIVE_RETAINED, "retry-different-bytes");
        String opId = "op-retry-different-bytes";
        PublishRepositorySinkRequest request = markdownRequest(opId, dest, renderer.capability(), "Retry Bytes");

        try (PeerHost instanceB = bootPeerHost(mounted);
                Connection holder = services.ledgerDataSource().getConnection()) {
            String outcomeTable = lockOutcomeTable(holder);
            try {
                as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel)).publishRepositorySink(request);
                awaitPreCommitAndBlockedLeaseExpiry(holder, outcomeTable, directStore, opId);
                var peerWriter = as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(instanceB.channel))
                        .withDeadlineAfter(10, TimeUnit.SECONDS);
                RepositorySinkJob fenced = peerWriter.getRepositorySinkJob(GetRepositorySinkJobRequest.newBuilder()
                        .setAccountId(accountId).setOperationId(opId).build()).getJob();
                assertThat(fenced.getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_FAILED);
                assertThat(fenced.getFailure().getReasonCode()).isEqualTo("COMMIT_NOT_RECORDED");
                peerWriter.publishRepositorySink(request);
                awaitRenderCount(renders, 2);
            } finally {
                holder.rollback();
            }
            assertThat(awaitCommittedVersion(dest)).isEqualTo(1L);
            RepositorySinkJob terminal = awaitTerminalJobOn(instanceB.channel, WRITER_TOKEN, opId);
            byte[] committedBytes = readAllRenditionBytes(dest, "readme_md");
            assertThat(new String(committedBytes, StandardCharsets.UTF_8))
                    .contains(ATTEMPT_ONE_SUFFIX).doesNotContain(ATTEMPT_TWO_SUFFIX);
            assertCommittedProvenanceMatches(terminal, committedBytes);
        }
    }

    @Test
    void replayedRetrySucceedsUnderVersioningPolicyNoneAfterSupersedingWriteByScopedWriter() throws Exception {
        var directStore = new JdbcRepositorySinkJobStore(services.ledgerDataSource());
        var renders = new AtomicInteger();
        var attemptTwoEntered = new CountDownLatch(1);
        var releaseAttemptTwo = new CountDownLatch(1);
        var renderer = distinctAttemptLengthRenderer(renders, attemptTwoEntered, releaseAttemptTwo);
        var mounted = mountRenderer(renderer);
        EntryAddress dest = entry(ARCHIVE_NONE, "retry-superseded-none");
        String opId = "op-retry-superseded-v1";
        PublishRepositorySinkRequest request = markdownRequest(opId, dest, renderer.capability(), "Initial Title");
        byte[] expectedAttemptOneBytes = ("# Initial Title\n" + ATTEMPT_ONE_SUFFIX).getBytes(StandardCharsets.UTF_8);

        try (PeerHost instanceB = bootPeerHost(mounted);
                Connection holder = services.ledgerDataSource().getConnection()) {
            String outcomeTable = lockOutcomeTable(holder);
            var peerWriter = as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(instanceB.channel))
                    .withDeadlineAfter(10, TimeUnit.SECONDS);
            try {
                as(WRITER_TOKEN, RepositorySinkServiceGrpc.newBlockingStub(repoChannel)).publishRepositorySink(request);
                awaitPreCommitAndBlockedLeaseExpiry(holder, outcomeTable, directStore, opId);
                RepositorySinkJob fenced = peerWriter.getRepositorySinkJob(GetRepositorySinkJobRequest.newBuilder()
                        .setAccountId(accountId).setOperationId(opId).build()).getJob();
                assertThat(fenced.getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_FAILED);
                peerWriter.publishRepositorySink(request);
                assertThat(attemptTwoEntered.await(10, TimeUnit.SECONDS)).isTrue();
            } finally {
                holder.rollback();
            }
            assertThat(awaitCommittedVersion(dest)).isEqualTo(1L);
            PublishRepositorySinkResponse superseding = as(WRITER_TOKEN,
                    RepositorySinkServiceGrpc.newBlockingStub(repoChannel))
                    .publishRepositorySink(markdownRequest(
                                    "op-superseding-v2", dest, renderer.capability(), "Superseding Version Two")
                            .toBuilder().setAsync(false).build());
            assertThat(superseding.getJob().getDestinationVersion()).isEqualTo(2L);
            assertThat(awaitCommittedVersion(dest)).isEqualTo(2L);
            releaseAttemptTwo.countDown();
            RepositorySinkJob terminal = awaitTerminalJobOn(instanceB.channel, WRITER_TOKEN, opId);
            assertCommittedProvenanceMatches(terminal, expectedAttemptOneBytes);
        } finally {
            releaseAttemptTwo.countDown();
        }
    }

    private static void assertCommittedProvenanceMatches(RepositorySinkJob terminal, byte[] expectedBytes)
            throws Exception {
        assertThat(terminal.getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);
        assertThat(terminal.getDestinationVersion()).isEqualTo(1L);
        assertThat(terminal.getReplayed()).isTrue();
        assertThat(terminal.getProvenance().getReplayed()).isTrue();
        assertThat(terminal.getBytesRendered()).isEqualTo(expectedBytes.length);
        assertThat(terminal.getProvenance().getBytesRendered()).isEqualTo(expectedBytes.length);
        assertThat(terminal.getBytesCommitted()).isEqualTo(expectedBytes.length);
        assertThat(terminal.getProvenance().getBytesCommitted()).isEqualTo(expectedBytes.length);
        assertThat(terminal.getProvenance().getOutputSha256())
                .isEqualTo(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(expectedBytes)));
    }

    private RepositorySinkRenderers mountRenderer(RendererProvider renderer) {
        RepositorySinkRenderers mounted = RepositorySinkRenderers.of(
                List.of(renderer), Set.of(renderer.capability().getProviderId()));
        services.withRenderers(mounted).withSinkLeaseConfig(new RepositorySink.LeaseConfig(
                Duration.ofMillis(1500), Duration.ofSeconds(30), Duration.ofMillis(100)));
        return mounted;
    }

    private static RendererProvider distinctAttemptLengthRenderer(
            AtomicInteger renders, CountDownLatch attemptTwoEntered, CountDownLatch releaseAttemptTwo) {
        RendererCapability capability = RendererCapability.newBuilder()
                .setProviderId("it.retry.markdown.v1").setProviderVersion("1.0.0")
                .setSourceProfile(SearchMetadata.getDescriptor().getFullName())
                .setMediaType("text/markdown").setExtension("md")
                .setOptionsType(Empty.getDescriptor().getFullName())
                .setOptionsFingerprint(DescriptorFingerprints.fingerprintOf(Empty.getDescriptor()))
                .setMaxInputBytes(1024 * 1024).setMaxOutputBytes(1024 * 1024)
                .setLossDescription("Projects SearchMetadata title into Markdown.").build();
        return new RendererProvider() {
            @Override public RendererCapability capability() { return capability; }
            @Override public Descriptor optionsDescriptor() { return Empty.getDescriptor(); }
            @Override
            public void check(Message input, Message options) throws RenderFailure {
                if (!SearchMetadata.getDescriptor().getFullName().equals(input.getDescriptorForType().getFullName())) {
                    throw new RenderFailure(RenderFailure.Kind.UNSUPPORTED, "Requires SearchMetadata");
                }
            }
            @Override
            public void render(Message input, Message options, OutputStream output, Cancellation cancellation)
                    throws IOException, RenderFailure {
                int attempt = renders.incrementAndGet();
                String title = (String) input.getField(input.getDescriptorForType().findFieldByName("title"));
                if (attempt == 2 && attemptTwoEntered != null && releaseAttemptTwo != null) {
                    attemptTwoEntered.countDown();
                    awaitGate(releaseAttemptTwo);
                }
                String suffix = attempt == 1 ? ATTEMPT_ONE_SUFFIX : ATTEMPT_TWO_SUFFIX;
                output.write(("# " + title + "\n" + suffix).getBytes(StandardCharsets.UTF_8));
            }
        };
    }

    private static void awaitGate(CountDownLatch gate) throws RenderFailure {
        try {
            if (!gate.await(15, TimeUnit.SECONDS)) {
                throw new RenderFailure(RenderFailure.Kind.LIMIT, "Attempt 2 latch timed out");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new RenderFailure(RenderFailure.Kind.CANCELLED, "Interrupted", interrupted);
        }
    }

    private PublishRepositorySinkRequest markdownRequest(
            String opId, EntryAddress dest, RendererCapability cap, String title) {
        SearchMetadata record = SearchMetadata.newBuilder().setTitle(title).build();
        return PublishRepositorySinkRequest.newBuilder().setOperationId(opId).setAsync(true)
                .setSource(SinkSource.newBuilder().setProcessingState(ProcessingStateSource.newBuilder()
                        .setAccountId(accountId).setMessageType(SearchMetadata.getDescriptor().getFullName())
                        .setSchemaFingerprint(SEARCH_FP).setDescriptors(SEARCH_CLOSURE)
                        .setPayload(record.toByteString()).setRunId("run-retry").setStepName("render")))
                .setConversion(ConversionSpec.newBuilder().setProviderId(cap.getProviderId())
                        .setProviderVersion(cap.getProviderVersion()).setSourceProfile(cap.getSourceProfile())
                        .setMediaType(cap.getMediaType()).setExtension(cap.getExtension())
                        .setOptionsType(cap.getOptionsType()).setOptionsFingerprint(cap.getOptionsFingerprint()))
                .setDestination(SinkDestination.newBuilder().setAddress(dest)
                        .setRendition(RenditionDescriptor.newBuilder().setName("readme_md").setMediaType("text/markdown")))
                .build();
    }

    private void createArchive(String name, VersioningPolicy policy) {
        as(OPERATOR, ArchiveServiceGrpc.newBlockingStub(repoChannel)).createArchive(
                CreateArchiveRequest.newBuilder().setArchive(Archive.newBuilder()
                        .setName(name).setAccountId(accountId).setDriveName(ARCHIVE_DRIVE).setVersioning(policy)).build());
    }

    private PeerHost bootPeerHost(RepositorySinkRenderers renderers) {
        RepoServices peer = RepoServices.build(repoConfig)
                .withAccountBindings(AccountBindingResolver.of(accountBindings))
                .withRenderers(renderers).withSinkLeaseConfig(RepositorySink.LeaseConfig.DEFAULT);
        int port = peer.startNetty(0, OPERATOR, accessPolicy).getPort();
        return new PeerHost(peer, NettyChannelBuilder.forAddress("127.0.0.1", port)
                .usePlaintext().maxInboundMessageSize(10 * 1024 * 1024).build());
    }

    private record PeerHost(RepoServices services, ManagedChannel channel) implements AutoCloseable {
        @Override public void close() { channel.shutdownNow(); services.close(); }
    }

    private AccountBindings buildAccountBindings() {
        AclIdentity group = AclIdentity.newBuilder().setIdentityType("group").setIdentity("sink-team").build();
        return AccountBindings.newBuilder()
                .addBindings(AccountBinding.newBuilder().setPrincipal("reader")
                        .addAccountIds(accountId).addAclIdentities(group))
                .addBindings(AccountBinding.newBuilder().setPrincipal("writer")
                        .addAccountIds(accountId).addAclIdentities(group)
                        .addIntakeWriters(IntakeWriterScope.newBuilder()
                                .setAccountId(accountId).setDatasourceId("ds-archive").setAllowCreate(true)))
                .build();
    }

    private static String lockOutcomeTable(Connection holder) throws Exception {
        String table;
        try (Statement st = holder.createStatement();
                ResultSet rs = st.executeQuery(
                        "SELECT schemaname FROM pg_tables WHERE tablename = 'catalog_operation_outcomes'")) {
            assertThat(rs.next()).isTrue();
            table = rs.getString(1) + ".catalog_operation_outcomes";
        }
        holder.setAutoCommit(false);
        try (Statement lock = holder.createStatement()) {
            lock.execute("LOCK TABLE " + table + " IN EXCLUSIVE MODE");
        }
        return table;
    }

    private static void awaitRenderCount(AtomicInteger renders, int expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (renders.get() < expected && System.nanoTime() < deadline) Thread.sleep(25L);
        assertThat(renders.get()).isGreaterThanOrEqualTo(expected);
    }

    private void awaitPreCommitAndBlockedLeaseExpiry(
            Connection holder, String outcomeTable, JdbcRepositorySinkJobStore store, String opId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try (PreparedStatement waiting = holder.prepareStatement(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = ?::regclass AND NOT granted)")) {
            waiting.setString(1, outcomeTable);
            while (System.nanoTime() < deadline) {
                var stored = store.find(accountId, opId).orElse(null);
                if (stored != null && stored.pendingProvenance() != null) {
                    try (ResultSet rs = waiting.executeQuery()) {
                        rs.next();
                        if (rs.getBoolean(1) && !stored.lease().isActiveAt(Instant.now())) return;
                    }
                }
                Thread.sleep(25L);
            }
        }
        throw new AssertionError("Owner did not block inside commit with an expired lease: " + opId);
    }

    private long awaitCommittedVersion(EntryAddress address) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            try {
                return as(READER_TOKEN, ArchiveServiceGrpc.newBlockingStub(repoChannel))
                        .getEntryManifest(GetEntryManifestRequest.newBuilder().setAddress(address).build())
                        .getManifest().getVersion();
            } catch (StatusRuntimeException notYet) {
                if (notYet.getStatus().getCode() != Status.Code.NOT_FOUND) throw notYet;
                Thread.sleep(25L);
            }
        }
        throw new AssertionError("Timed out waiting for committed entry version");
    }

    private RepositorySinkJob awaitTerminalJobOn(ManagedChannel ch, String token, String opId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            RepositorySinkJob job = as(token, RepositorySinkServiceGrpc.newBlockingStub(ch))
                    .getRepositorySinkJob(GetRepositorySinkJobRequest.newBuilder()
                            .setAccountId(accountId).setOperationId(opId).build()).getJob();
            if (job.getState() != RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_QUEUED
                    && job.getState() != RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_RUNNING) return job;
            Thread.sleep(25L);
        }
        throw new AssertionError("Timed out waiting for terminal job state: " + opId);
    }

    private byte[] readAllRenditionBytes(EntryAddress address, String renditionName) {
        Iterator<ReadRenditionResponse> frames = as(READER_TOKEN, ArchiveServiceGrpc.newBlockingStub(repoChannel))
                .readRendition(ReadRenditionRequest.newBuilder().setAddress(address).setRendition(renditionName).build());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        while (frames.hasNext()) {
            ReadRenditionResponse frame = frames.next();
            if (frame.hasData()) out.writeBytes(frame.getData().toByteArray());
        }
        return out.toByteArray();
    }

    private EntryAddress entry(String archive, String entryId) {
        return EntryAddress.newBuilder().setAccountId(accountId).setArchive(archive).setEntryId(entryId).build();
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
