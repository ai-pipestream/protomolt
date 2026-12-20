package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.DocumentCoordinate;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PublicationIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PurgeFenceIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.RevisionSpec;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.ViewSnapshot;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.graph.v1.GraphPublicationOutcome;
import ai.protomolt.proto.graph.v1.GraphPublicationReceipt;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies O(1) bounded control-graph point reads and transactional deltas in
 * {@link JenaPublicationEngine} over a live Netty {@link JenaGrpcDatasetService}
 * backed by persistent TDB2 under a tight 4,096-byte request cap.
 */
class NettyGrpcPublicationBoundedIT {

    private static final int TIGHT_REQUEST_BYTES = 4096;
    private static final int SEQUENTIAL_EVENTS = 45;
    private static final String TOPIC = "bounded-outbox";

    @TempDir
    Path tempDir;

    @Test
    void publishesOverFortySequentialCheckpointedEventsRestartAndLatePurgeUnderTightRequestCap()
            throws Exception {
        Path tdb2Dir = Files.createDirectories(tempDir.resolve("bounded-pub-tdb2"));
        GraphProviderCapabilities tightCaps = JenaGraphProvider.defaultCapabilities("apache-jena-grpc")
                .toBuilder()
                .setMaxRequestBytes(TIGHT_REQUEST_BYTES)
                .build();

        // Phase 1: publish 45 sequential checkpointed events across documents under a 4,096-byte cap.
        try (Endpoint endpoint = Endpoint.open(tdb2Dir, tightCaps)) {
            for (int i = 1; i <= SEQUENTIAL_EVENTS; i++) {
                String docId = "doc-" + i;
                DocumentCoordinate doc = new DocumentCoordinate("acct-1", "intake:acct-1", "ds-1", docId);
                String guardIri = "https://example.org/docs/" + docId;
                String linksIri = guardIri + ":links";
                ViewSnapshot linksView = new ViewSnapshot(
                        "links",
                        linksIri,
                        guardIri,
                        Set.of("cites->https://example.org/cites"),
                        List.of(new RdfTriple(
                                new RdfTerm.Iri(guardIri),
                                new RdfTerm.Iri("https://example.org/title"),
                                RdfTerm.Literal.string("Document " + i))));
                PublicationIntent intent = new PublicationIntent(
                        doc,
                        guardIri,
                        new RevisionSpec(1L, "op-" + i, "map-v1", false, List.of(linksIri)),
                        List.of(linksView),
                        new EventCheckpoint("evt-" + i, TOPIC, 0, i));

                GraphPublicationReceipt receipt = endpoint.client.publishRevision(intent, Cancellation.NONE);
                assertThat(receipt.getOutcome()).isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_REPLACED);
                assertThat(endpoint.client.partitionCheckpoint(TOPIC, 0)).isEqualTo(OptionalLong.of(i));
                assertThat(endpoint.client.isEventProcessed("evt-" + i)).isTrue();
            }
        }

        // Phase 2: restart TDB2 and Netty gRPC server, verify durability, and apply a late purge fence.
        try (Endpoint restarted = Endpoint.open(tdb2Dir, tightCaps)) {
            assertThat(restarted.client.partitionCheckpoint(TOPIC, 0))
                    .isEqualTo(OptionalLong.of(SEQUENTIAL_EVENTS));
            assertThat(restarted.client.isEventProcessed("evt-1")).isTrue();
            assertThat(restarted.client.isEventProcessed("evt-" + SEQUENTIAL_EVENTS)).isTrue();
            assertThat(restarted.client.isEventProcessed("evt-never-seen")).isFalse();

            String targetDocId = "doc-1";
            DocumentCoordinate targetDoc =
                    new DocumentCoordinate("acct-1", "intake:acct-1", "ds-1", targetDocId);
            String targetGuardIri = "https://example.org/docs/" + targetDocId;
            String targetLinksIri = targetGuardIri + ":links";
            long purgeOffset = SEQUENTIAL_EVENTS + 1L;

            GraphPublicationReceipt purgeReceipt = restarted.client.fencePurge(
                    new PurgeFenceIntent(
                            targetDoc,
                            targetGuardIri,
                            "purge-late-1",
                            List.of(targetLinksIri),
                            new EventCheckpoint("evt-purge-late", TOPIC, 0, purgeOffset)),
                    Cancellation.NONE);
            assertThat(purgeReceipt.getOutcome())
                    .isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_PURGE_FENCED);
            assertThat(restarted.client.isPurgeFenced(targetGuardIri)).isTrue();
            assertThat(restarted.client.partitionCheckpoint(TOPIC, 0))
                    .isEqualTo(OptionalLong.of(purgeOffset));

            // Delayed historical publication for the purged document is fenced without exceeding budget.
            ViewSnapshot delayedView = new ViewSnapshot(
                    "links",
                    targetLinksIri,
                    targetGuardIri,
                    Set.of(),
                    List.of(new RdfTriple(
                            new RdfTerm.Iri(targetGuardIri),
                            new RdfTerm.Iri("https://example.org/title"),
                            RdfTerm.Literal.string("Stale"))));
            GraphPublicationReceipt fencedReceipt = restarted.client.publishRevision(
                    new PublicationIntent(
                            targetDoc,
                            targetGuardIri,
                            new RevisionSpec(2L, "op-delayed", "map-v1", false, List.of(targetLinksIri)),
                            List.of(delayedView),
                            new EventCheckpoint("evt-delayed", TOPIC, 0, purgeOffset + 1L)),
                    Cancellation.NONE);
            assertThat(fencedReceipt.getOutcome())
                    .isEqualTo(GraphPublicationOutcome.GRAPH_PUBLICATION_OUTCOME_SKIPPED_FENCED);
            assertThat(restarted.client.partitionCheckpoint(TOPIC, 0))
                    .isEqualTo(OptionalLong.of(purgeOffset + 1L));
        }
    }

    private record Endpoint(
            JenaGraphProvider backing,
            JenaGrpcDatasetService service,
            Server server,
            ManagedChannel channel,
            GrpcGraphProvider client) implements AutoCloseable {

        static Endpoint open(Path tdb2Dir, GraphProviderCapabilities caps) throws Exception {
            JenaGraphProvider backing = JenaGraphProvider.openTdb2(tdb2Dir, caps);
            JenaGrpcDatasetService service = new JenaGrpcDatasetService(
                    backing, SparqlVisibilityResolver.failClosed(), TrustedProjectorHarness.authorizer());
            Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .addService(ServerInterceptors.intercept(service, TrustedProjectorHarness.authenticating()))
                    .build()
                    .start();
            ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
                    .usePlaintext()
                    .intercept(TrustedProjectorHarness.asProjector())
                    .build();
            GrpcGraphProvider client = new GrpcGraphProvider(caps, channel, true, Duration.ofSeconds(15));
            return new Endpoint(backing, service, server, channel, client);
        }

        @Override
        public void close() {
            client.close();
            channel.shutdownNow();
            service.close();
            server.shutdownNow();
            try {
                server.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            backing.close();
        }
    }
}
