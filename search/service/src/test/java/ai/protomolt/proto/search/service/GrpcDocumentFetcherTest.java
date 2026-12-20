package ai.protomolt.proto.search.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v1.NodeAddress;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The fetcher's call-deadline contract over an in-process repo server: a
 * hung repo call surfaces DEADLINE_EXCEEDED inside the deadline instead of
 * parking the caller forever, the one-arg constructor keeps the default
 * deadline, and a missing or non-positive timeout is refused. The server
 * must not use directExecutor(), or deadline cancellation is never
 * delivered to a handler that blocks.
 */
class GrpcDocumentFetcherTest {

    static final Duration CALL_TIMEOUT = Duration.ofMillis(200);
    static final CountDownLatch hung = new CountDownLatch(1);
    static Server server;
    static String target;

    static final class FakeDocumentService extends DocumentServiceGrpc.DocumentServiceImplBase {
        @Override
        public void getDocument(GetDocumentRequest request,
                StreamObserver<GetDocumentResponse> observer) {
            if ("doc-hung".equals(request.getAddress().getDocId())) {
                // Never answers until released: the deadline is the only
                // way out.
                try {
                    hung.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return;
            }
            observer.onNext(GetDocumentResponse.newBuilder()
                    .setDocument(Document.newBuilder()
                            .setDocId(request.getAddress().getDocId())
                            .setSearchMetadata(ai.protomolt.proto.repo.v1.SearchMetadata.newBuilder()
                                    .setBody("Provenance needle 🚀 chunk text.")
                                    .setSourceUri("https://repo.example/" + request.getAddress().getDocId())))
                    .setManifest(ai.protomolt.proto.repo.v2.DocumentManifest.newBuilder()
                            .setAddress(request.getAddress())
                            .setRevision(17L))
                    .setValidation(ai.protomolt.proto.repo.v2.RevisionValidation.newBuilder()
                            .addPartSchemas(ai.protomolt.proto.repo.v2.PartSchemaBinding.newBuilder()
                                    .setPart(ai.protomolt.proto.repo.v2.PartSelector.newBuilder()
                                            .setPart(ai.protomolt.proto.repo.v2.DocumentPart.DOCUMENT_PART_CORE))
                                    .setFragmentSchema(ai.protomolt.proto.repo.v1.RepositorySchemaAssetReference.newBuilder()
                                            .setTypeUrl("type.googleapis.com/ai.protomolt.proto.repo.v1.Document")
                                            .setDescriptorSha256("a".repeat(64)))))
                    .build());
            observer.onCompleted();
        }
    }

    @BeforeAll
    static void startServer() throws Exception {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .addService(new FakeDocumentService())
                .build()
                .start();
        target = "inprocess:" + name;
    }

    @AfterAll
    static void stopServer() {
        hung.countDown();
        server.shutdownNow();
    }

    @Test
    void aHungRepoCallFailsWithDeadlineExceeded() {
        try (GrpcDocumentFetcher fetcher = new GrpcDocumentFetcher(target, CALL_TIMEOUT)) {
            NodeAddress address = NodeAddress.newBuilder().setDocId("doc-hung").build();
            assertTimeoutPreemptively(Duration.ofSeconds(10), () ->
                    assertThatThrownBy(() -> fetcher.fetch(address))
                            .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                                    assertThat(e.getStatus().getCode())
                                            .isEqualTo(Status.Code.DEADLINE_EXCEEDED)));
        }
    }

    @Test
    void theOneArgConstructorFetchesWithItsDefaultDeadline() {
        try (GrpcDocumentFetcher fetcher = new GrpcDocumentFetcher(target)) {
            Document document =
                    fetcher.fetch(NodeAddress.newBuilder().setDocId("doc-1").build());
            assertThat(document.getDocId()).isEqualTo("doc-1");
        }
    }

    @Test
    void aNonPositiveOrMissingTimeoutIsRefused() {
        assertThatThrownBy(() -> new GrpcDocumentFetcher(target, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rpcTimeout");
        assertThatThrownBy(() -> new GrpcDocumentFetcher(target, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rpcTimeout");
        assertThatThrownBy(() -> new GrpcDocumentFetcher(target, Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rpcTimeout");
    }

    @Test
    void aBlankTargetIsRefused() {
        assertThatThrownBy(() -> new GrpcDocumentFetcher(" ", Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("target");
    }

    @Test
    void fetchWithProvenanceCarriesRevisionSchemaDigestAddressAndSourceUriIntoChunkEvidence(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path indexDir) throws Exception {
        NodeAddress address = NodeAddress.newBuilder()
                .setAccountId("acct-1")
                .setGraphId("intake:acct-1")
                .setGraphAddressId("ds-1")
                .setDocId("doc-prov")
                .build();
        ServedMapping served = RepoDocumentMapping.served(SearchServicesTest.policy());
        try (GrpcDocumentFetcher fetcher = new GrpcDocumentFetcher(target);
                var services = SearchServices.build(
                        new SearchServiceConfig(0, indexDir, java.util.Map.of(RepoDocumentMapping.SUBJECT, served))
                                .vectorizing(RepoDocumentMapping.laneVectorization()),
                        fetcher)) {
            String srvName = InProcessServerBuilder.generateName();
            services.startInProcess(srvName);
            var channel = io.grpc.inprocess.InProcessChannelBuilder.forName(srvName).build();
            try {
                ai.protomolt.proto.search.v1.SearchIndexServiceGrpc.newBlockingStub(channel)
                        .indexDocument(ai.protomolt.proto.search.v1.IndexDocumentRequest.newBuilder()
                                .setMappingSubject(RepoDocumentMapping.SUBJECT)
                                .setAddress(address)
                                .build());
                var hits = ai.protomolt.proto.search.v1.SearchServiceGrpc.newBlockingStub(channel)
                        .search(ai.protomolt.proto.search.v1.SearchRequest.newBuilder()
                                .setMappingSubject(RepoDocumentMapping.SUBJECT)
                                .setLane(ai.protomolt.proto.search.v1.SearchLane.SEARCH_LANE_VECTOR)
                                .setQuery("needle")
                                .setK(10)
                                .build())
                        .getHitsList();
                assertThat(hits).hasSize(1);
                var evidence = hits.getFirst().getChunkEvidence();
                assertThat(evidence.getRevision()).isEqualTo(17L);
                assertThat(evidence.getSchemaVersion()).isEqualTo("a".repeat(64));
                assertThat(evidence.getSourceUri()).isEqualTo("https://repo.example/doc-prov");
                assertThat(evidence.getAddress()).isEqualTo(address);
            } finally {
                channel.shutdownNow();
            }
        }
    }

    private static ai.protomolt.proto.repo.v2.PartSchemaBinding schemaBinding(
            ai.protomolt.proto.repo.v2.DocumentPart part, String descriptorSha256) {
        return ai.protomolt.proto.repo.v2.PartSchemaBinding.newBuilder()
                .setPart(ai.protomolt.proto.repo.v2.PartSelector.newBuilder().setPart(part))
                .setFragmentSchema(ai.protomolt.proto.repo.v1.RepositorySchemaAssetReference.newBuilder()
                        .setTypeUrl("type.googleapis.com/example.Fragment")
                        .setDescriptorSha256(descriptorSha256))
                .build();
    }

    @Test
    void schemaVersionIsTheCoreDigestAndNeverAnotherPartsDigest() {
        var core = ai.protomolt.proto.repo.v2.DocumentPart.DOCUMENT_PART_CORE;
        var parsed = ai.protomolt.proto.repo.v2.DocumentPart.DOCUMENT_PART_PARSED;
        var parsedFirst = ai.protomolt.proto.repo.v2.RevisionValidation.newBuilder()
                .addPartSchemas(schemaBinding(parsed, "b".repeat(64)))
                .addPartSchemas(schemaBinding(core, "a".repeat(64)))
                .build();
        assertThat(GrpcDocumentFetcher.extractSchemaVersion(parsedFirst)).isEqualTo("a".repeat(64));

        var parsedOnly = ai.protomolt.proto.repo.v2.RevisionValidation.newBuilder()
                .addPartSchemas(schemaBinding(parsed, "b".repeat(64)))
                .build();
        assertThat(GrpcDocumentFetcher.extractSchemaVersion(parsedOnly)).isNull();

        var blankCore = ai.protomolt.proto.repo.v2.RevisionValidation.newBuilder()
                .addPartSchemas(schemaBinding(core, ""))
                .addPartSchemas(schemaBinding(parsed, "b".repeat(64)))
                .build();
        assertThat(GrpcDocumentFetcher.extractSchemaVersion(blankCore)).isNull();
    }
}
