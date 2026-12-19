package ai.protomolt.proto.graph.worker;

import static ai.protomolt.proto.graph.worker.GraphWorkerTestFixtures.address;
import static ai.protomolt.proto.graph.worker.GraphWorkerTestFixtures.docWithPayload;
import static ai.protomolt.proto.graph.worker.GraphWorkerTestFixtures.saveCreate;
import static ai.protomolt.proto.graph.worker.GraphWorkerTestFixtures.schemaResolver;
import static ai.protomolt.proto.graph.worker.GraphWorkerTestFixtures.staticLink;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.authz.AuthenticatedCaller;
import ai.protomolt.proto.authz.CredentialBinding;
import ai.protomolt.proto.authz.grpc.CallerContexts;
import ai.protomolt.proto.graph.GraphControlPlaneAuthorizer;
import ai.protomolt.proto.graph.GrpcGraphProvider;
import ai.protomolt.proto.graph.JenaGraphProvider;
import ai.protomolt.proto.graph.JenaGrpcDatasetService;
import ai.protomolt.proto.graph.SnapshotProjector;
import ai.protomolt.proto.graph.SnapshotProjector.View;
import ai.protomolt.proto.graph.SparqlDatasetAuthorizer;
import ai.protomolt.proto.graph.SparqlDatasetAuthorizer.CallerGraphPolicy;
import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadResult;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.graph.worker.GraphBackfillCoordinator.BackfillReport;
import ai.protomolt.proto.graph.worker.GraphProjectionWorker.EventEnvelope;
import ai.protomolt.proto.graph.worker.GraphProjectionWorker.StepOutcome;
import ai.protomolt.proto.graph.worker.GraphWorkerTestFixtures.MemoryStack;
import ai.protomolt.proto.graph.worker.KafkaGraphProjectionLoop.KafkaConfig;
import ai.protomolt.proto.graph.worker.RetainedRevisionReader.Config;
import ai.protomolt.proto.graph.worker.RetainedRevisionReader.DocumentReadPort;
import ai.protomolt.proto.repo.accession.AccessionGrpcService;
import ai.protomolt.proto.repo.accession.DocumentDeletes;
import ai.protomolt.proto.repo.accession.DocumentLists;
import ai.protomolt.proto.repo.accession.DocumentPurges;
import ai.protomolt.proto.repo.accession.DocumentReads;
import ai.protomolt.proto.repo.accession.DocumentSaves;
import ai.protomolt.proto.repo.accession.OutboxRelay;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.catalog.CatalogConfig;
import ai.protomolt.proto.repo.catalog.PostgresCatalog;
import ai.protomolt.proto.repo.service.KafkaOutboxPublisher;
import ai.protomolt.proto.repo.spi.PurgeAuthorization;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.spi.RepositoryCredentialBinding;
import ai.protomolt.proto.repo.stack.Stack;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.Principal;
import ai.protomolt.proto.repo.v2.Accessioned;
import ai.protomolt.proto.repo.v2.ChangeKind;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartChange;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.StackRecord;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import ai.protomolt.proto.repo.v2.WriteAction;
import ai.protomolt.proto.repo.v2.WriterCredential;
import ai.protomolt.proto.repo.v2.WriterGrant;
import ai.protomolt.proto.skos.SkosConverter;
import ai.protomolt.proto.types.ConceptScheme;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.MetadataUtils;
import java.io.ByteArrayInputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.common.TopicPartition;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * End-to-end integration qualification for the live Outbox/Kafka graph projection worker,
 * revision-zero purge fencing, high-water-mark backfill convergence, and dataset-restricted
 * SPARQL {@code skos:broader*} authorization over PostgreSQL, Redpanda, TDB2, and live Netty
 * {@code RdfDatasetService} gRPC endpoints.
 */
@Testcontainers
class KafkaGraphProjectionWorkerIT {
    private static final Context.Key<String> PROJECTOR_PRINCIPAL = Context.key("test-projector-principal");
    private static final Metadata.Key<String> PROJECTOR_HEADER =
            Metadata.Key.of("x-test-projector", Metadata.ASCII_STRING_MARSHALLER);
    private static final String PROJECTOR = "graph-projector";

    private static ServerInterceptor projectorAuthentication() {
        return new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                String principal = headers.get(PROJECTOR_HEADER);
                Context ctx = principal == null
                        ? Context.current()
                        : Context.current().withValue(PROJECTOR_PRINCIPAL, principal);
                return Contexts.interceptCall(ctx, call, headers, next);
            }
        };
    }


    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");

    @Container
    static final RedpandaContainer REDPANDA = new RedpandaContainer(
            DockerImageName.parse(System.getProperty(
                    "protomolt.test.redpanda.image",
                    "docker.redpanda.com/redpandadata/redpanda:v26.3.2")));

    private static final AtomicInteger DB_SEQ = new AtomicInteger();
    private static final String ISSUER = "graph-it-issuer";
    private static final String SCHEME_IRI = "https://example.org/taxonomy/ai";
    private static final String CITES_PREDICATE = "https://example.org/vocab/cites";
    private static final String SKOS_BROADER = "http://www.w3.org/2004/02/skos/core#broader";

    @TempDir
    Path tempDir;

    private String account;
    private String topic;
    private PostgresCatalog catalog;
    private Server repoServer;
    private ManagedChannel repoChannel;
    private DocumentServiceGrpc.DocumentServiceBlockingStub documentService;
    private SkosConverter skosConverter;

    @BeforeEach
    void openEnvironment() throws Exception {
        account = "acct-" + UUID.randomUUID();
        topic = "doc-events-" + UUID.randomUUID();
        UUID adminCredId = UUID.randomUUID();

        String dbName = "graph_worker_" + DB_SEQ.incrementAndGet() + "_" + System.nanoTime();
        try (var conn = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())) {
            conn.createStatement().execute("CREATE DATABASE " + dbName);
        }
        String baseJdbc = POSTGRES.getJdbcUrl();
        int slash = baseJdbc.lastIndexOf('/');
        String dbUrl = baseJdbc.substring(0, slash + 1) + dbName;

        catalog = new PostgresCatalog(
                new CatalogConfig(dbUrl, POSTGRES.getUsername(), POSTGRES.getPassword(), 4));
        String stackId = catalog.registerStack(StackRecord.newBuilder()
                .setStackId("mem-stack-" + UUID.randomUUID())
                .setProvider("memory")
                .setEndpoint("memory://local")
                .setNamespace("it")
                .build());
        Stack memStack = new MemoryStack(stackId);
        DocumentSaves.Drives drives = new DocumentSaves.Drives("default", Map.of("default", memStack));

        DocumentSchemaAdmission.Limits limits = DocumentSchemaAdmission.Limits.SERVICE_DEFAULTS;
        DocumentSaves saves = new DocumentSaves(
                catalog, drives, schemaResolver(), limits, bytes -> () -> {}, Clock.systemUTC());
        DocumentReads reads = new DocumentReads(catalog, drives, limits, bytes -> () -> {});
        DocumentDeletes deletes = new DocumentDeletes(catalog, Clock.systemUTC());
        DocumentLists lists = new DocumentLists(catalog);
        DocumentPurges purges = new DocumentPurges(
                catalog,
                drives,
                (caller, acct) -> new PurgeAuthorization.Decision(true, true),
                Clock.systemUTC());

        catalog.registerCredential(ISSUER, adminCredId, "graph-admin");
        catalog.installGrant(WriterGrant.newBuilder()
                .setGrantId("intake-grant-" + UUID.randomUUID())
                .setAccountId(account)
                .setCredential(WriterCredential.newBuilder()
                        .setIssuer(ISSUER)
                        .setCredentialId(adminCredId.toString()))
                .setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds-1"))
                .setAllowCreate(true)
                .build());

        RepositoryCaller repoAdmin = new RepositoryCaller(
                "graph-admin",
                false,
                Set.of(account),
                Set.of(Principal.newBuilder()
                        .setIdentityType("service")
                        .setIdentity("graph-admin")
                        .build()),
                Optional.of(new RepositoryCredentialBinding(ISSUER, adminCredId, 1L)));
        Caller authzCaller = Caller.scoped("graph-admin", Set.of());
        AuthenticatedCaller auth = new AuthenticatedCaller(
                authzCaller, Optional.of(new CredentialBinding(ISSUER, adminCredId, 1L)));

        AccessionGrpcService grpcService = new AccessionGrpcService(
                saves, reads, deletes, lists, purges, ignored -> repoAdmin);
        String serverName = "repo-doc-svc-" + UUID.randomUUID();
        repoServer = InProcessServerBuilder.forName(serverName)
                .directExecutor()
                .addService(ServerInterceptors.intercept(grpcService, new ServerInterceptor() {
                    @Override
                    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                            ServerCall<ReqT, RespT> call,
                            Metadata headers,
                            ServerCallHandler<ReqT, RespT> next) {
                        Context ctx = Context.current()
                                .withValue(CallerContexts.CALLER, authzCaller)
                                .withValue(CallerContexts.AUTHENTICATED_CALLER, auth);
                        return Contexts.interceptCall(ctx, call, headers, next);
                    }
                }))
                .build()
                .start();
        repoChannel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
        documentService = DocumentServiceGrpc.newBlockingStub(repoChannel);
        skosConverter = new SkosConverter("ai-taxonomy", SCHEME_IRI, Map.of());
    }

    @AfterEach
    void closeEnvironment() {
        if (repoChannel != null) {
            repoChannel.shutdownNow();
        }
        if (repoServer != null) {
            repoServer.shutdownNow();
        }
        if (catalog != null) {
            catalog.close();
        }
    }

    @Test
    void cancellationAfterPollingLeavesTheRecordAvailableToTheSameLoop() throws Exception {
        NodeAddress article = address(account, "retry-article");
        documentService.saveDocument(saveCreate("retry-create", article, docWithPayload(
                account, "retry-article", "Retry article", null, List.of())));
        assertThat(relayAllPendingToKafka()).isOne();

        KafkaConfig cfg = KafkaConfig.registryFree(REDPANDA.getBootstrapServers(), topic, "retry-group");
        try (var provider = JenaGraphProvider.createInMemory(
                        JenaGraphProvider.defaultCapabilities("retry-test"));
                var loop = new KafkaGraphProjectionLoop(
                        new GraphProjectionWorker(buildRetainedReader(), provider), cfg)) {
            assertThatThrownBy(() -> {
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (System.nanoTime() < deadline) {
                    // Allow the poll, then cancel before the first returned record is projected.
                    AtomicInteger checks = new AtomicInteger();
                    loop.pollOnce(Duration.ofMillis(500), () -> checks.getAndIncrement() > 0);
                }
            }).isInstanceOfSatisfying(GraphProviderException.class,
                    error -> assertThat(error.code()).isEqualTo(Status.Code.CANCELLED));

            assertThat(loop.pollOnce(Duration.ofSeconds(5), Cancellation.NONE)).isOne();
            assertThat(provider.readGraph(new GraphReadSelection.TargetGraph(
                    GraphTargetSpec.namedGraph(SnapshotProjector.graphIri(article, View.LINKS)), true),
                    Cancellation.NONE).exists()).isTrue();
        }
    }

    @Test
    void quietBackfillScanPersistsHighWaterOffsetSoLiveLoopResumesWithoutReplayingHistory()
            throws Exception {
        NodeAddress first = address(account, "quiet-doc-1");
        NodeAddress second = address(account, "quiet-doc-2");
        documentService.saveDocument(saveCreate("op-q1", first, docWithPayload(
                account, "quiet-doc-1", "Quiet 1", null, List.of())));
        documentService.saveDocument(saveCreate("op-q2", second, docWithPayload(
                account, "quiet-doc-2", "Quiet 2", null, List.of())));
        assertThat(relayAllPendingToKafka()).isEqualTo(2);

        Path quietTdb2Dir = Files.createDirectories(tempDir.resolve("quiet-backfill-tdb2"));
        RetainedRevisionReader reader = buildRetainedReader();
        try (JenaGraphProvider target = JenaGraphProvider.openTdb2(
                quietTdb2Dir, JenaGraphProvider.defaultCapabilities("apache-jena-tdb2"))) {
            var worker = new GraphProjectionWorker(reader, target);
            var coordinator = new GraphBackfillCoordinator(worker);
            BackfillReport report = coordinator.backfillFromKafka(
                    KafkaConfig.registryFree(REDPANDA.getBootstrapServers(), topic, "quiet-bf"),
                    false,
                    null,
                    Cancellation.NONE);
            assertThat(report.scannedDocuments()).isEqualTo(2);
            assertThat(report.replayedFeedEvents()).isZero();
            assertThat(report.highWaterOffsets()).containsEntry(0, 2L);
            assertThat(target.partitionCheckpoint(topic, 0)).isEqualTo(OptionalLong.of(2L));
            var processedEvents = new GraphReadSelection.QuadPattern(
                    new RdfTerm.Iri(SnapshotProjector.CONTROL_GRAPH), null,
                    new RdfTerm.Iri(SnapshotProjector.NS + "eventProcessed"), null);
            assertThat(target.readGraph(processedEvents, Cancellation.NONE).quads()).isEmpty();

            KafkaConfig liveCfg = KafkaConfig.registryFree(
                    REDPANDA.getBootstrapServers(), topic, "quiet-live-" + UUID.randomUUID());
            try (KafkaGraphProjectionLoop loop = new KafkaGraphProjectionLoop(worker, liveCfg)) {
                // Live loop resumes from persisted offset 2 and does not replay offsets 0 and 1:
                // the only record it ever projects is the new one at offset 2.
                NodeAddress third = address(account, "quiet-doc-3");
                documentService.saveDocument(saveCreate("op-q3", third, docWithPayload(
                        account, "quiet-doc-3", "Quiet 3", null, List.of())));
                assertThat(relayAllPendingToKafka()).isOne();

                int received = 0;
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (received == 0 && System.nanoTime() < deadline) {
                    received += loop.pollOnce(Duration.ofMillis(400), Cancellation.NONE);
                }
                assertThat(received).isOne();
                assertThat(target.partitionCheckpoint(topic, 0)).isEqualTo(OptionalLong.of(3L));
                assertThat(target.readGraph(processedEvents, Cancellation.NONE).quads()).hasSize(1);
            }
        }
    }

    @Test
    void aGraphCheckpointBelowTheRetainedLogFailsWithDataLossInsteadOfSkippingAhead() throws Exception {
        for (int i = 1; i <= 3; i++) {
            NodeAddress doc = address(account, "retained-doc-" + i);
            documentService.saveDocument(saveCreate("op-r" + i, doc, docWithPayload(
                    account, "retained-doc-" + i, "Retained " + i, null, List.of())));
        }
        assertThat(relayAllPendingToKafka()).isEqualTo(3);
        TopicPartition partition = new TopicPartition(topic, 0);
        try (Admin admin = Admin.create(Map.<String, Object>of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, REDPANDA.getBootstrapServers()))) {
            // Retention removed offsets 0 and 1 while the projector was down.
            admin.deleteRecords(Map.of(partition, RecordsToDelete.beforeOffset(2L))).all().get(30, TimeUnit.SECONDS);
        }

        Path dir = Files.createDirectories(tempDir.resolve("retention-tdb2"));
        try (JenaGraphProvider target = JenaGraphProvider.openTdb2(
                dir, JenaGraphProvider.defaultCapabilities("apache-jena-tdb2"))) {
            // The graph last checkpointed offset 1, behind the new log start 2.
            target.advancePartitionCheckpoint(topic, 0, 1L, Cancellation.NONE);
            var worker = new GraphProjectionWorker(buildRetainedReader(), target);
            KafkaConfig cfg = KafkaConfig.registryFree(
                    REDPANDA.getBootstrapServers(), topic, "retention-" + UUID.randomUUID());

            try (KafkaGraphProjectionLoop loop = new KafkaGraphProjectionLoop(worker, cfg)) {
                RuntimeException failure = null;
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                while (failure == null && System.nanoTime() < deadline) {
                    try {
                        assertThat(loop.pollOnce(Duration.ofMillis(400), Cancellation.NONE)).isZero();
                    } catch (RuntimeException e) {
                        failure = e;
                    }
                }
                assertThat(graphCause(failure).code()).isEqualTo(Status.Code.DATA_LOSS);
            }
            assertThatThrownBy(() -> new GraphBackfillCoordinator(worker)
                            .backfillFromKafka(cfg, true, null, Cancellation.NONE))
                    .satisfies(error -> assertThat(graphCause(error).code()).isEqualTo(Status.Code.DATA_LOSS));

            // Nothing was projected past the gap and the checkpoint did not move.
            assertThat(target.partitionCheckpoint(topic, 0)).isEqualTo(OptionalLong.of(1L));
            assertThat(target.readGraph(new GraphReadSelection.QuadPattern(
                            new RdfTerm.Iri(SnapshotProjector.CONTROL_GRAPH), null,
                            new RdfTerm.Iri(SnapshotProjector.NS + "eventProcessed"), null),
                    Cancellation.NONE).quads()).isEmpty();
        }
    }

    private static GraphProviderException graphCause(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof GraphProviderException gpe) {
                return gpe;
            }
        }
        throw new AssertionError("No GraphProviderException in the cause chain", failure);
    }

    @Test
    void liveKafkaWorkerProjectsToTdb2AndNettyGrpcEnforcesPurgeFencesAndDatasetScopedBroaderQueries()
            throws Exception {
        NodeAddress schemeDoc = address(account, "doc-scheme");
        NodeAddress articleA = address(account, "doc-article-a");
        NodeAddress articleB = address(account, "doc-article-b");

        // 1. Save a SKOS ConceptScheme document with skos:broader hierarchy: ml -> deep-learning.
        ConceptScheme taxonomy = skosConverter.read(
                new ByteArrayInputStream(("""
                        @prefix skos: <http://www.w3.org/2004/02/skos/core#> .
                        <%s> a skos:ConceptScheme ; skos:prefLabel "AI Taxonomy"@en .
                        <%s/ml> a skos:Concept ; skos:inScheme <%s> ; skos:prefLabel "Machine Learning"@en .
                        <%s/dl> a skos:Concept ; skos:inScheme <%s> ; skos:broader <%s/ml> ; skos:prefLabel "Deep Learning"@en .
                        """.formatted(SCHEME_IRI, SCHEME_IRI, SCHEME_IRI, SCHEME_IRI, SCHEME_IRI, SCHEME_IRI))
                        .getBytes(StandardCharsets.UTF_8)),
                SkosConverter.Format.TURTLE);
        documentService.saveDocument(saveCreate("op-scheme-1", schemeDoc, docWithPayload(
                account, "doc-scheme", "AI Scheme", Any.pack(taxonomy), List.of())));

        // 2. Save articleA linking to schemeDoc, and articleB linking to articleA.
        documentService.saveDocument(saveCreate("op-a-1", articleA, docWithPayload(
                account, "doc-article-a", "Article A", null, List.of(staticLink(schemeDoc)))));
        documentService.saveDocument(saveCreate("op-b-1", articleB, docWithPayload(
                account, "doc-article-b", "Article B", null, List.of(staticLink(articleA)))));

        // Relay all 3 accessions to Redpanda via KafkaOutboxPublisher.
        relayAllPendingToKafka();

        // Start BOTH a local TDB2 provider AND a live Netty gRPC RdfDatasetService provider.
        Path localTdb2Dir = Files.createDirectories(tempDir.resolve("worker-local-tdb2"));
        Path remoteTdb2Dir = Files.createDirectories(tempDir.resolve("worker-remote-tdb2"));
        GraphProviderCapabilities remoteCaps =
                JenaGraphProvider.defaultCapabilities("apache-jena-grpc");
        String schemeGraph = SnapshotProjector.graphIri(schemeDoc, View.SCHEME);
        String articleAGraph = SnapshotProjector.graphIri(articleA, View.LINKS);
        String articleBGraph = SnapshotProjector.graphIri(articleB, View.LINKS);
        var authorizedGraphs = new AtomicReference<>(
                Set.of(schemeGraph, articleAGraph));

        try (JenaGraphProvider localTdb2 = JenaGraphProvider.openTdb2(
                        localTdb2Dir, JenaGraphProvider.defaultCapabilities("apache-jena-tdb2"));
                JenaGraphProvider serverBacking = JenaGraphProvider.openTdb2(remoteTdb2Dir, remoteCaps);
                JenaGrpcDatasetService grpcDatasetSvc = new JenaGrpcDatasetService(
                        serverBacking,
                        callCtx -> authorizedGraphs.get(),
                        GraphControlPlaneAuthorizer.fromContextKey(PROJECTOR_PRINCIPAL, PROJECTOR::equals))) {

            // Stand-in for the mTLS check that identifies the projector in a deployment: only its
            // calls reach the control plane that publication needs; queries stay caller-scoped.
            Server nettyServer = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .addService(ServerInterceptors.intercept(grpcDatasetSvc, projectorAuthentication()))
                    .build()
                    .start();
            Metadata projectorHeaders = new Metadata();
            projectorHeaders.put(PROJECTOR_HEADER, PROJECTOR);
            ManagedChannel nettyChannel = NettyChannelBuilder.forAddress("127.0.0.1", nettyServer.getPort())
                    .usePlaintext()
                    .intercept(MetadataUtils.newAttachHeadersInterceptor(projectorHeaders))
                    .build();

            try (GrpcGraphProvider remoteGrpc = new GrpcGraphProvider(
                    remoteCaps, nettyChannel, true, Duration.ofSeconds(15))) {

                RetainedRevisionReader reader = buildRetainedReader();
                consumeFromKafkaUntilCount(
                        new GraphProjectionWorker(reader, localTdb2), "group-local", 3);
                consumeFromKafkaUntilCount(
                        new GraphProjectionWorker(reader, remoteGrpc), "group-remote", 3);

                // Verify both TDB2 and remote Netty RdfDatasetService hold scheme, links, and concepts views.
                for (GraphProvider target : List.of(localTdb2, remoteGrpc)) {
                    assertThat(target.readGraph(
                                    new GraphReadSelection.TargetGraph(
                                            GraphTargetSpec.namedGraph(
                                                    SnapshotProjector.graphIri(schemeDoc, View.SCHEME)),
                                            true),
                                    Cancellation.NONE)
                            .triples()).isNotEmpty();
                    assertThat(target.readGraph(
                                    new GraphReadSelection.TargetGraph(
                                            GraphTargetSpec.namedGraph(
                                                    SnapshotProjector.graphIri(articleA, View.LINKS)),
                                            true),
                                    Cancellation.NONE)
                            .triples()).isNotEmpty();
                }

                // 3. Verify dataset-restricted skos:broader* SPARQL query + immediate ACL revocation on remoteGrpc.
                CallerGraphPolicy<String> policy = callerId -> authorizedGraphs.get();

                var broaderRows = (SparqlQueryResult.Select) SparqlDatasetAuthorizer.executeScoped(
                        "reader-1",
                        policy,
                        true,
                        "SELECT ?broader WHERE { <" + SCHEME_IRI + "/dl> <" + SKOS_BROADER + ">* ?broader }",
                        call -> remoteGrpc.query(call, Cancellation.NONE));
                assertThat(broaderRows.rows())
                        .extracting(r -> ((RdfTerm.Iri) r.get("broader")).iri())
                        .containsExactlyInAnyOrder(SCHEME_IRI + "/dl", SCHEME_IRI + "/ml");

                // Reader-1 is NOT authorized for articleBGraph -> GRAPH <articleBGraph> fails PERMISSION_DENIED.
                assertThatThrownBy(() -> SparqlDatasetAuthorizer.executeScoped(
                                "reader-1",
                                policy,
                                true,
                                "SELECT ?t WHERE { GRAPH <" + articleBGraph + "> { ?s <"
                                        + CITES_PREDICATE + "> ?t } }",
                                call -> remoteGrpc.query(call, Cancellation.NONE)))
                        .isInstanceOf(GraphProviderException.class)
                        .satisfies(e -> assertThat(((GraphProviderException) e).code())
                                .isEqualTo(Status.Code.PERMISSION_DENIED));

                // Revoke schemeGraph -> immediate effect on next request (0 broader matches).
                authorizedGraphs.set(Set.of(articleAGraph));
                var afterRevoke = (SparqlQueryResult.Select) SparqlDatasetAuthorizer.executeScoped(
                        "reader-1",
                        policy,
                        true,
                        "SELECT ?broader WHERE { <" + SCHEME_IRI + "/dl> <" + SKOS_BROADER + ">+ ?broader }",
                        call -> remoteGrpc.query(call, Cancellation.NONE));
                assertThat(afterRevoke.rows()).isEmpty();

                // 4. Administratively PURGE articleB -> relay PurgeMarked & PurgeCompleted -> verify permanent fence.
                documentService.purgeDocument(PurgeDocumentRequest.newBuilder()
                        .setPurgeId("purge-article-b")
                        .setAddress(articleB)
                        .build());
                int purgeEvents = relayAllPendingToKafka();
                assertThat(purgeEvents).isGreaterThanOrEqualTo(1);

                consumeFromKafkaUntilCount(
                        new GraphProjectionWorker(reader, localTdb2), "group-local", purgeEvents);
                consumeFromKafkaUntilCount(
                        new GraphProjectionWorker(reader, remoteGrpc), "group-remote", purgeEvents);

                for (GraphProvider target : List.of(localTdb2, remoteGrpc)) {
                    assertThat(target.isPurgeFenced(SnapshotProjector.graphIri(articleB))).isTrue();
                    assertThat(target.readGraph(
                                    new GraphReadSelection.TargetGraph(
                                            GraphTargetSpec.namedGraph(articleBGraph), false),
                                    Cancellation.NONE)
                            .exists()).isFalse();

                    // Replay a delayed historical Accessioned event for purged articleB -> SKIPPED_FENCED.
                    DocumentEvent delayedHistorical = DocumentEvent.newBuilder()
                            .setEventId("delayed-replay-" + UUID.randomUUID())
                            .setAddress(articleB)
                            .setRevision(1L)
                            .setOperationId("op-b-1")
                            .setOccurredAt(Timestamp.newBuilder().setSeconds(1L))
                            .setAccessioned(Accessioned.newBuilder()
                                    .setValidationStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                                    .addChanges(PartChange.newBuilder()
                                            .setSelector(PartSelector.newBuilder()
                                                    .setPart(DocumentPart.DOCUMENT_PART_CORE))
                                            .setKind(ChangeKind.CHANGE_KIND_ADDED)
                                            .setSha256("a".repeat(64))))
                            .build();
                    StepOutcome fencedOutcome = new GraphProjectionWorker(reader, target)
                            .process(EventEnvelope.direct(delayedHistorical), Cancellation.NONE);
                    assertThat(fencedOutcome).isEqualTo(StepOutcome.SKIPPED_FENCED);
                    assertThat(target.readGraph(
                                    new GraphReadSelection.TargetGraph(
                                            GraphTargetSpec.namedGraph(articleBGraph), false),
                                    Cancellation.NONE)
                            .exists()).isFalse();
                }

                // 5. High-Water-Mark + Replay Backfill Convergence under concurrent updates & deletes!
                NodeAddress articleC = address(account, "doc-article-c");
                documentService.saveDocument(saveCreate("op-c-1", articleC, docWithPayload(
                        account, "doc-article-c", "Article C v1", null, List.of())));
                relayAllPendingToKafka();

                Path rebuiltTdb2Dir = Files.createDirectories(tempDir.resolve("rebuilt-backfill-tdb2"));
                try (JenaGraphProvider rebuilt = JenaGraphProvider.openTdb2(
                        rebuiltTdb2Dir, JenaGraphProvider.defaultCapabilities("apache-jena-tdb2"))) {
                    GraphBackfillCoordinator backfill = new GraphBackfillCoordinator(
                            new GraphProjectionWorker(reader, rebuilt));

                    // Mid-scan hook mutates articleA to rev 2 and tombstones articleC at rev 2 concurrently!
                    Runnable concurrentMutationsDuringScan = () -> {
                        documentService.saveDocument(SaveDocumentRequest.newBuilder()
                                .setOperationId("op-a-2")
                                .setTarget(DocumentTarget.newBuilder().setAddress(articleA))
                                .setExpected(ExpectedRevision.newBuilder().setRevision(1L))
                                .setOwner(SaveOwner.newBuilder()
                                        .setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds-1")))
                                .setDocument(docWithPayload(
                                        account,
                                        "doc-article-a",
                                        "Article A v2 Concurrent",
                                        null,
                                        List.of(staticLink(schemeDoc))))
                                .addWrites(PartWrite.newBuilder()
                                        .setSelector(PartSelector.newBuilder()
                                                .setPart(DocumentPart.DOCUMENT_PART_CORE))
                                        .setAction(WriteAction.WRITE_ACTION_PUT))
                                .build());
                        documentService.deleteDocument(DeleteDocumentRequest.newBuilder()
                                .setOperationId("op-c-del-2")
                                .setAddress(articleC)
                                .setExpected(ExpectedRevision.newBuilder().setRevision(1L))
                                .setReason("superseded during backfill")
                                .build());
                        try {
                            relayAllPendingToKafka();
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    };

                    BackfillReport report = backfill.backfillFromKafka(
                            KafkaConfig.registryFree(REDPANDA.getBootstrapServers(), topic, "backfill-grp"),
                            true,
                            concurrentMutationsDuringScan,
                            Cancellation.NONE);
                    assertThat(report.scannedDocuments()).isGreaterThanOrEqualTo(3);
                    assertThat(report.replayedFeedEvents()).isGreaterThanOrEqualTo(5);

                    // Bring live localTdb2 up to date with the concurrent events and compare datasets!
                    consumeFromKafkaUntilCount(
                            new GraphProjectionWorker(reader, localTdb2), "group-local", 3);

                    assertSameUserGraphs(localTdb2, rebuilt, List.of(schemeDoc, articleA, articleB, articleC));
                }
            } finally {
                nettyChannel.shutdownNow();
                nettyServer.shutdownNow();
                nettyServer.awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    private void assertSameUserGraphs(
            GraphProvider live, GraphProvider rebuilt, List<NodeAddress> documents) {
        for (NodeAddress doc : documents) {
            assertThat(rebuilt.isPurgeFenced(SnapshotProjector.graphIri(doc)))
                    .isEqualTo(live.isPurgeFenced(SnapshotProjector.graphIri(doc)));
            for (View view : View.values()) {
                String viewIri = SnapshotProjector.graphIri(doc, view);
                GraphReadResult liveRead = live.readGraph(
                        new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(viewIri), false),
                        Cancellation.NONE);
                GraphReadResult rebuiltRead = rebuilt.readGraph(
                        new GraphReadSelection.TargetGraph(GraphTargetSpec.namedGraph(viewIri), false),
                        Cancellation.NONE);
                assertThat(rebuiltRead.exists()).as("exists for " + viewIri).isEqualTo(liveRead.exists());
                assertThat(new LinkedHashSet<>(rebuiltRead.triples()))
                        .as("triples for " + viewIri)
                        .isEqualTo(new LinkedHashSet<>(liveRead.triples()));
            }
        }
    }

    private RetainedRevisionReader buildRetainedReader() {
        Config cfg = new Config(
                "graph-map-v1",
                Map.of("references", CITES_PREDICATE),
                Set.of(account),
                catalog::artifact,
                addr -> "doc-scheme".equals(addr.getDocId()) ? skosConverter : null);
        return new RetainedRevisionReader(DocumentReadPort.overGrpc(documentService), cfg);
    }

    private int relayAllPendingToKafka() throws Exception {
        try (KafkaOutboxPublisher publisher =
                new KafkaOutboxPublisher(REDPANDA.getBootstrapServers(), topic)) {
            return new OutboxRelay(catalog, publisher).relayOnce(100);
        }
    }

    private void consumeFromKafkaUntilCount(
            GraphProjectionWorker worker, String groupId, int expectedCount) {
        KafkaConfig cfg = KafkaConfig.registryFree(REDPANDA.getBootstrapServers(), topic, groupId);
        int total = 0;
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        try (KafkaGraphProjectionLoop loop = new KafkaGraphProjectionLoop(worker, cfg)) {
            while (total < expectedCount && System.nanoTime() < deadline) {
                total += loop.pollOnce(Duration.ofMillis(400), Cancellation.NONE);
            }
        }
        // Exact: a redelivered or unexpected record would push the total past the expected count.
        assertThat(total).as("Kafka records projected for group " + groupId).isEqualTo(expectedCount);
    }
}
