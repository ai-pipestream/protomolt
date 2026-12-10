package ai.protomolt.proto.graph.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.authz.AuthenticatedCaller;
import ai.protomolt.proto.authz.Caller;
import ai.protomolt.proto.authz.CredentialBinding;
import ai.protomolt.proto.authz.grpc.CallerContexts;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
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
import ai.protomolt.proto.repo.admission.BuiltinDocumentSchema;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.catalog.CatalogConfig;
import ai.protomolt.proto.repo.catalog.PostgresCatalog;
import ai.protomolt.proto.repo.service.KafkaOutboxPublisher;
import ai.protomolt.proto.repo.spi.PurgeAuthorization;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.spi.RepositoryCredentialBinding;
import ai.protomolt.proto.repo.stack.Stack;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentLink;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.Principal;
import ai.protomolt.proto.repo.v1.PublicationSchemaCondition;
import ai.protomolt.proto.repo.v1.RepositorySchemaAsset;
import ai.protomolt.proto.repo.v1.SchemaCompilationOrigin;
import ai.protomolt.proto.repo.v1.SchemaCompilationProvenance;
import ai.protomolt.proto.repo.v1.SchemaCompilerEvidence;
import ai.protomolt.proto.repo.v1.SchemaToolIdentity;
import ai.protomolt.proto.repo.v1.SearchMetadata;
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
import ai.protomolt.proto.repo.v2.StackRef;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import ai.protomolt.proto.repo.v2.WriteAction;
import ai.protomolt.proto.repo.v2.WriterCredential;
import ai.protomolt.proto.repo.v2.WriterGrant;
import ai.protomolt.proto.skos.SkosConverter;
import ai.protomolt.proto.types.ConceptScheme;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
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
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Duration;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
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

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");

    @Container
    static final RedpandaContainer REDPANDA = new RedpandaContainer(
            DockerImageName.parse(System.getProperty(
                    "protomolt.test.redpanda.image",
                    "docker.redpanda.com/redpandadata/redpanda:v26.3.1")));

    private static final AtomicInteger DB_SEQ = new AtomicInteger();
    private static final String ISSUER = "graph-it-issuer";
    private static final String SCHEME_IRI = "https://example.org/taxonomy/ai";
    private static final String CITES_PREDICATE = "https://example.org/vocab/cites";
    private static final String SKOS_BROADER = "http://www.w3.org/2004/02/skos/core#broader";

    @TempDir
    Path tempDir;

    private String account;
    private String topic;
    private UUID adminCredId;
    private PostgresCatalog catalog;
    private DocumentSaves saves;
    private DocumentReads reads;
    private DocumentDeletes deletes;
    private DocumentLists lists;
    private DocumentPurges purges;
    private Server repoServer;
    private ManagedChannel repoChannel;
    private DocumentServiceGrpc.DocumentServiceBlockingStub documentService;
    private SkosConverter skosConverter;

    @BeforeEach
    void openEnvironment() throws Exception {
        account = "acct-" + UUID.randomUUID();
        topic = "doc-events-" + UUID.randomUUID();
        adminCredId = UUID.randomUUID();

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
        saves = new DocumentSaves(
                catalog, drives, schemaResolver(), limits, bytes -> () -> {}, Clock.systemUTC());
        reads = new DocumentReads(catalog, drives, limits, bytes -> () -> {});
        deletes = new DocumentDeletes(catalog, Clock.systemUTC());
        lists = new DocumentLists(catalog);
        purges = new DocumentPurges(
                catalog,
                drives,
                (caller, acct) -> new PurgeAuthorization.Decision(true, true),
                Clock.systemUTC());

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
        Caller authzCaller = new Caller("graph-admin", false, Set.of(account), Set.of());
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
    void liveKafkaWorkerProjectsToTdb2AndNettyGrpcEnforcesPurgeFencesAndDatasetScopedBroaderQueries()
            throws Exception {
        NodeAddress schemeDoc = address("doc-scheme");
        NodeAddress articleA = address("doc-article-a");
        NodeAddress articleB = address("doc-article-b");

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
                "doc-scheme", "AI Scheme", Any.pack(taxonomy), List.of())));

        // 2. Save articleA linking to schemeDoc, and articleB linking to articleA.
        documentService.saveDocument(saveCreate("op-a-1", articleA, docWithPayload(
                "doc-article-a", "Article A", null, List.of(staticLink("references", schemeDoc)))));
        documentService.saveDocument(saveCreate("op-b-1", articleB, docWithPayload(
                "doc-article-b", "Article B", null, List.of(staticLink("references", articleA)))));

        // Relay all 3 accessions to Redpanda via KafkaOutboxPublisher.
        relayAllPendingToKafka();

        // Start BOTH a local TDB2 provider AND a live Netty gRPC RdfDatasetService provider.
        Path localTdb2Dir = Files.createDirectories(tempDir.resolve("worker-local-tdb2"));
        Path remoteTdb2Dir = Files.createDirectories(tempDir.resolve("worker-remote-tdb2"));
        GraphProviderCapabilities remoteCaps =
                JenaGraphProvider.defaultCapabilities("apache-jena-grpc");

        try (JenaGraphProvider localTdb2 = JenaGraphProvider.openTdb2(
                        localTdb2Dir, JenaGraphProvider.defaultCapabilities("apache-jena-tdb2"));
                JenaGraphProvider serverBacking = JenaGraphProvider.openTdb2(remoteTdb2Dir, remoteCaps);
                JenaGrpcDatasetService grpcDatasetSvc = new JenaGrpcDatasetService(serverBacking)) {

            Server nettyServer = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .addService(grpcDatasetSvc)
                    .build()
                    .start();
            ManagedChannel nettyChannel = NettyChannelBuilder.forAddress("127.0.0.1", nettyServer.getPort())
                    .usePlaintext()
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
                String schemeGraph = SnapshotProjector.graphIri(schemeDoc, View.SCHEME);
                String articleAGraph = SnapshotProjector.graphIri(articleA, View.LINKS);
                String articleBGraph = SnapshotProjector.graphIri(articleB, View.LINKS);
                var authorizedGraphs = new AtomicReference<>(
                        Set.of(schemeGraph, articleAGraph));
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
                NodeAddress articleC = address("doc-article-c");
                documentService.saveDocument(saveCreate("op-c-1", articleC, docWithPayload(
                        "doc-article-c", "Article C v1", null, List.of())));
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
                                        "doc-article-a",
                                        "Article A v2 Concurrent",
                                        null,
                                        List.of(staticLink("references", schemeDoc))))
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
        assertThat(total).as("Kafka records projected for group " + groupId).isGreaterThanOrEqualTo(expectedCount);
    }

    private NodeAddress address(String docId) {
        return NodeAddress.newBuilder()
                .setAccountId(account)
                .setGraphId("intake:" + account)
                .setGraphAddressId("ds-1")
                .setDocId(docId)
                .build();
    }

    private Document docWithPayload(
            String docId, String title, Any structuredPayload, List<DocumentLink> links) {
        Document.Builder b = Document.newBuilder()
                .setDocId(docId)
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(account)
                        .setDatasourceId("ds-1")
                        .setSecurity(DocumentSecurity.newBuilder()
                                .addPermissions(AccessRule.newBuilder()
                                        .setIdentityType("service")
                                        .setIdentity("graph-admin")
                                        .setAccess(Access.ACCESS_READ))
                                .addPermissions(AccessRule.newBuilder()
                                        .setIdentityType("service")
                                        .setIdentity("graph-admin")
                                        .setAccess(Access.ACCESS_WRITE))))
                .setSearchMetadata(SearchMetadata.newBuilder().setTitle(title))
                .addAllLinks(links);
        if (structuredPayload != null) {
            b.setStructuredData(structuredPayload);
        }
        return b.build();
    }

    private static DocumentLink staticLink(String relation, NodeAddress target) {
        return DocumentLink.newBuilder()
                .setRelation(relation)
                .setTarget(target)
                .build();
    }

    private static SaveDocumentRequest saveCreate(
            String operationId, NodeAddress address, Document doc) {
        return SaveDocumentRequest.newBuilder()
                .setOperationId(operationId)
                .setTarget(DocumentTarget.newBuilder().setAddress(address))
                .setExpected(ExpectedRevision.newBuilder().setNone(true))
                .setOwner(SaveOwner.newBuilder()
                        .setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds-1")))
                .setDocument(doc)
                .addWrites(PartWrite.newBuilder()
                        .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .setAction(WriteAction.WRITE_ACTION_PUT))
                .build();
    }

    private static DocumentSchemaAdmission.Resolver schemaResolver() {
        String schemeUrl = "type.googleapis.com/" + ConceptScheme.getDescriptor().getFullName();
        DocumentSchemaAdmission.Definition schemeDef =
                BuiltinDocumentSchema.definition(ConceptScheme.getDescriptor());
        var docClosure = DescriptorFingerprints.closure(Document.getDescriptor());
        var docBytes = docClosure.toByteString();
        String docUrl = "type.googleapis.com/" + Document.getDescriptor().getFullName();
        DocumentSchemaAdmission.Definition docDef = new DocumentSchemaAdmission.Definition(
                RepositorySchemaAsset.newBuilder()
                        .setTypeUrl(docUrl)
                        .setArtifactSha256(DocumentSaves.sha256(docBytes))
                        .setSchema(PublicationSchemaCondition.newBuilder()
                                .setTypeName(Document.getDescriptor().getFullName())
                                .setDescriptorFingerprint(DescriptorFingerprints.fingerprint(docClosure)))
                        .setCompilation(SchemaCompilationProvenance.newBuilder()
                                .setOrigin(SchemaCompilationOrigin.SCHEMA_COMPILATION_ORIGIN_IMPORTED_DESCRIPTOR)
                                .setEvidence(SchemaCompilerEvidence.SCHEMA_COMPILER_EVIDENCE_UNKNOWN)
                                .setUnknownCompilerReason("packaged repository schema")
                                .setAdmissionRuntime(SchemaToolIdentity.newBuilder()
                                        .setName("protobuf-java")
                                        .setVersion("test")))
                        .build(),
                docBytes,
                Optional.empty());
        return sel -> schemeUrl.equals(sel.typeUrl()) ? schemeDef
                : docUrl.equals(sel.typeUrl()) ? docDef : null;
    }

    private static final class MemoryStack implements Stack {
        private final String stackId;
        private final Map<String, byte[]> blobs = new ConcurrentHashMap<>();
        private final AtomicInteger seq = new AtomicInteger();

        private MemoryStack(String stackId) {
            this.stackId = stackId;
        }

        @Override
        public String stackId() {
            return stackId;
        }

        @Override
        public StackRef put(InputStream body, long length) throws IOException {
            byte[] bytes = body.readAllBytes();
            if (bytes.length != length) {
                throw new IOException("Expected " + length + " bytes, got " + bytes.length);
            }
            return put(bytes);
        }

        @Override
        public StackRef put(byte[] body) {
            byte[] copy = body.clone();
            String key = "obj-" + seq.incrementAndGet();
            blobs.put(key, copy);
            return StackRef.newBuilder()
                    .setStackId(stackId)
                    .setKey(key)
                    .setLength(copy.length)
                    .setSha256(sha256(copy))
                    .build();
        }

        @Override
        public InputStream open(StackRef ref) throws IOException {
            byte[] data = blobs.get(ref.getKey());
            if (data == null) {
                throw new IOException("Missing stack object: " + ref.getKey());
            }
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream openRange(StackRef ref, long offset, long length) throws IOException {
            byte[] data = blobs.get(ref.getKey());
            if (data == null) {
                throw new IOException("Missing stack object: " + ref.getKey());
            }
            return new ByteArrayInputStream(data, (int) offset, (int) length);
        }

        @Override
        public long head(StackRef ref) throws IOException {
            byte[] data = blobs.get(ref.getKey());
            if (data == null) {
                throw new IOException("Missing stack object: " + ref.getKey());
            }
            return data.length;
        }

        @Override
        public void delete(StackRef ref) {
            blobs.remove(ref.getKey());
        }

        private static String sha256(byte[] data) {
            try {
                return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }
    }
}
