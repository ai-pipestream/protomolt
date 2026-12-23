package ai.protomolt.proto.search.index.qdrant;

import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import qdrant.Collections.CollectionExists;
import qdrant.Collections.CollectionExistsRequest;
import qdrant.Collections.CollectionExistsResponse;
import qdrant.Collections.CollectionOperationResponse;
import qdrant.Collections.CreateCollection;
import qdrant.Collections.Distance;
import qdrant.CollectionsGrpc;
import qdrant.Common.Filter;
import qdrant.Common.PointId;
import qdrant.JsonWithInt.Value;
import qdrant.Points.DeletePoints;
import qdrant.Points.DenseVector;
import qdrant.Points.NamedVectors;
import qdrant.Points.PointStruct;
import qdrant.Points.PointsOperationResponse;
import qdrant.Points.SearchPoints;
import qdrant.Points.SearchResponse;
import qdrant.Points.UpsertPoints;
import qdrant.Points.Vector;
import qdrant.Points.Vectors;
import qdrant.PointsGrpc;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The sink against a recording in-process gRPC server: request shapes, idempotency, the
 * create-race fallback, and the api-key header.
 */
class QdrantSinkTest {

    private static final Metadata.Key<String> API_KEY =
            Metadata.Key.of(QdrantSink.API_KEY_HEADER, Metadata.ASCII_STRING_MARSHALLER);

    private final FakeCollections collections = new FakeCollections();
    private final FakePoints points = new FakePoints();
    private final RecordingHeaders headers = new RecordingHeaders();

    private Server server;
    private ManagedChannel channel;
    private QdrantSink sink;

    @BeforeEach
    void startServer() throws Exception {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .addService(collections)
                .addService(points)
                .intercept(headers)
                .directExecutor()
                .build()
                .start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        sink = new QdrantSink(channel);
    }

    @AfterEach
    void stopServer() {
        sink.close(); // caller-owned channel: must stay open
        channel.shutdownNow();
        server.shutdownNow();
    }

    @Test
    void ensureCollectionCreatesWithNamedVectors() {
        assertThat(sink.ensureCollection("chunks", Map.of("mini", 384, "e5", 768))).isTrue();

        assertThat(collections.existsChecks).containsExactly("chunks");
        assertThat(collections.creates).hasSize(1);
        CreateCollection create = collections.creates.get(0);
        assertThat(create.getCollectionName()).isEqualTo("chunks");
        Map<String, qdrant.Collections.VectorParams> params =
                create.getVectorsConfig().getParamsMap().getMapMap();
        assertThat(params.keySet()).containsExactlyInAnyOrder("mini", "e5");
        assertThat(params.get("mini").getSize()).isEqualTo(384);
        assertThat(params.get("e5").getSize()).isEqualTo(768);
        assertThat(params.get("mini").getDistance()).isEqualTo(Distance.Cosine);
    }

    @Test
    void ensureCollectionHonorsSpecDistances() {
        assertThat(sink.ensureCollection("chunks", List.of(
                new QdrantVectorSpec("mini", 384, Distance.Euclid),
                QdrantVectorSpec.cosine("e5", 768)))).isTrue();

        Map<String, qdrant.Collections.VectorParams> params =
                collections.creates.get(0).getVectorsConfig().getParamsMap().getMapMap();
        assertThat(params.get("mini").getDistance()).isEqualTo(Distance.Euclid);
        assertThat(params.get("e5").getDistance()).isEqualTo(Distance.Cosine);
    }

    @Test
    void ensureCollectionLeavesAnExistingCollectionUntouched() {
        collections.exists.set(true);

        assertThat(sink.ensureCollection("chunks", Map.of("mini", 384))).isFalse();
        assertThat(collections.creates).isEmpty();
    }

    @Test
    void ensureCollectionCreateRaceCountsAsExisting() {
        collections.failCreateWithAlreadyExists.set(true);

        assertThat(sink.ensureCollection("chunks", Map.of("mini", 384))).isFalse();
    }

    @Test
    void ensureCollectionPropagatesOtherFailures() {
        collections.failCreateWithUnavailable.set(true);

        assertThatThrownBy(() -> sink.ensureCollection("chunks", Map.of("mini", 384)))
                .isInstanceOf(io.grpc.StatusRuntimeException.class)
                .satisfies(e -> assertThat(((io.grpc.StatusRuntimeException) e).getStatus().getCode())
                        .isEqualTo(Status.Code.UNAVAILABLE));
    }

    @Test
    void collectionCreationRequiresAnExplicitMetric() {
        PointStruct point = point("p-1", "mini", 3);

        assertThatThrownBy(() -> sink.ensureCollectionForPoints("chunks", List.of(point)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Points do not carry similarity");
        assertThat(collections.existsChecks).isEmpty();
        assertThat(sink.ensureCollection("chunks", List.of(QdrantVectorSpec.cosine("mini", 3)))).isTrue();
        assertThat(collections.creates.get(0).getVectorsConfig().getParamsMap().getMapMap()
                .get("mini").getSize()).isEqualTo(3);

        // An empty batch is a no-op.
        assertThat(sink.ensureCollectionForPoints("other", List.of())).isFalse();
        assertThat(collections.existsChecks).containsExactly("chunks");
    }

    @Test
    void upsertWaitsAndSendsEveryPoint() {
        List<PointStruct> batch = List.of(point("p-1", "mini", 2), point("p-2", "mini", 2));

        sink.upsert("chunks", batch);

        assertThat(points.upserts).hasSize(1);
        UpsertPoints request = points.upserts.get(0);
        assertThat(request.getCollectionName()).isEqualTo("chunks");
        assertThat(request.getWait()).isTrue();
        assertThat(request.getPointsList()).containsExactlyElementsOf(batch);

        // An empty batch sends nothing.
        sink.upsert("chunks", List.of());
        assertThat(points.upserts).hasSize(1);
    }

    @Test
    void searchNamesTheVectorAndAsksForPayload() {
        sink.search("chunks", "mini", List.of(0.1f, 0.2f), 5);

        SearchPoints request = points.searches.get(0);
        assertThat(request.getCollectionName()).isEqualTo("chunks");
        assertThat(request.getVectorName()).isEqualTo("mini");
        assertThat(request.getVectorList()).containsExactly(0.1f, 0.2f);
        assertThat(request.getLimit()).isEqualTo(5);
        assertThat(request.getWithPayload().getEnable()).isTrue();
    }

    @Test
    void searchWithoutVectorNameOmitsIt() {
        sink.search("chunks", null, List.of(0.1f), 1);
        assertThat(points.searches.get(0).hasVectorName()).isFalse();
    }

    @Test
    void apiKeyTravelsAsMetadata() {
        QdrantSink keyed = new QdrantSink(channel, false, "secret-key");

        keyed.upsert("chunks", List.of(point("p-1", "mini", 1)));

        assertThat(headers.apiKeys).containsExactly("secret-key");
    }

    @Test
    void closeShutsDownNowWhenOwnedChannelDoesNotTerminateInTime() {
        AtomicBoolean shutdownCalled = new AtomicBoolean();
        AtomicBoolean shutdownNowCalled = new AtomicBoolean();
        ManagedChannel nonTerminating = new ManagedChannel() {
            @Override
            public ManagedChannel shutdown() {
                shutdownCalled.set(true);
                return this;
            }

            @Override
            public boolean isShutdown() {
                return shutdownCalled.get() || shutdownNowCalled.get();
            }

            @Override
            public boolean isTerminated() {
                return false;
            }

            @Override
            public ManagedChannel shutdownNow() {
                shutdownNowCalled.set(true);
                return this;
            }

            @Override
            public boolean awaitTermination(long timeout, java.util.concurrent.TimeUnit unit) {
                return false;
            }

            @Override
            public <RequestT, ResponseT> io.grpc.ClientCall<RequestT, ResponseT> newCall(
                    io.grpc.MethodDescriptor<RequestT, ResponseT> methodDescriptor,
                    io.grpc.CallOptions callOptions) {
                throw new UnsupportedOperationException();
            }

            @Override
            public String authority() {
                return "localhost:6334";
            }
        };
        QdrantSink owned = new QdrantSink(nonTerminating, true, "");
        owned.close();
        assertThat(shutdownCalled).isTrue();
        assertThat(shutdownNowCalled).isTrue();
    }

    @Test
    void replaceChunksUpsertsNewPointsThenDeletesStalePointsOfTheSourceExceptTheNewIds() {
        String docId = "urn:qdrant:corpus/2026:doc \"1\"";
        NodeAddress address = NodeAddress.newBuilder()
                .setAccountId("acct").setGraphId("g").setGraphAddressId("src-a").setDocId(docId)
                .build();
        String sourceKey = ChunkEvidences.sourceKey(address, docId);
        PointStruct first = chunkPoint("00000000-0000-0000-0000-000000000001", docId, sourceKey);
        PointStruct second = chunkPoint("00000000-0000-0000-0000-000000000002", docId, sourceKey);

        sink.replaceChunks("chunks", address, docId, List.of(first, second));

        assertThat(points.operations).containsExactly("upsert", "delete");
        assertThat(points.upserts).singleElement().satisfies(up -> {
            assertThat(up.getWait()).isTrue();
            assertThat(up.getPointsList()).containsExactly(first, second);
        });
        assertThat(points.deletes).singleElement().satisfies(del -> {
            assertThat(del.getCollectionName()).isEqualTo("chunks");
            assertThat(del.getWait()).isTrue();
            Filter filter = del.getPoints().getFilter();
            assertThat(filter.getMustList()).singleElement().satisfies(must -> {
                assertThat(must.getField().getKey()).isEqualTo(ChunkEvidences.SOURCE_KEY_FIELD);
                assertThat(must.getField().getMatch().getKeyword()).isEqualTo(sourceKey);
            });
            assertThat(filter.getMustNotList()).singleElement()
                    .satisfies(mustNot -> assertThat(mustNot.getHasId().getHasIdList())
                            .containsExactly(first.getId(), second.getId()));
        });
    }

    @Test
    void replaceChunksLeavesTheOldPointsAloneWhenTheUpsertFails() {
        String docId = "doc-upsert-fails";
        String sourceKey = ChunkEvidences.sourceKey((NodeAddress) null, docId);
        PointStruct point = chunkPoint("00000000-0000-0000-0000-000000000009", docId, sourceKey);
        points.failUpserts = true;

        assertThatThrownBy(() -> sink.replaceChunks("chunks", null, docId, List.of(point)))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode())
                        .isEqualTo(Status.Code.UNAVAILABLE));

        assertThat(points.operations).containsExactly("upsert");
        assertThat(points.deletes).isEmpty();
    }

    @Test
    void replaceChunksWithEmptyListDeletesEveryPointOfTheSourceWithoutUpserting() {
        sink.replaceChunks("chunks", null, "doc-empty-1", List.of());

        assertThat(points.operations).containsExactly("delete");
        assertThat(points.upserts).isEmpty();
        Filter filter = points.deletes.getFirst().getPoints().getFilter();
        assertThat(filter.getMustNotList()).isEmpty();
        assertThat(filter.getMustList()).singleElement()
                .satisfies(must -> assertThat(must.getField().getMatch().getKeyword())
                        .isEqualTo(ChunkEvidences.sourceKey((NodeAddress) null, "doc-empty-1")));
    }

    @Test
    void replaceChunksRefusesMismatchedDocIdOrSourceKeyBeforeAnyEngineCall() {
        PointStruct mismatchedDoc = point("00000000-0000-0000-0000-000000000002", "mini", 2)
                .toBuilder()
                .putPayload(ChunkEvidences.DOC_ID_FIELD,
                        Value.newBuilder().setStringValue("other-doc").build())
                .putPayload(ChunkEvidences.SOURCE_KEY_FIELD,
                        Value.newBuilder().setStringValue(
                                ChunkEvidences.sourceKey((NodeAddress) null, "target-doc")).build())
                .build();
        PointStruct mismatchedSource = point("00000000-0000-0000-0000-000000000003", "mini", 2)
                .toBuilder()
                .putPayload(ChunkEvidences.DOC_ID_FIELD,
                        Value.newBuilder().setStringValue("target-doc").build())
                .putPayload(ChunkEvidences.SOURCE_KEY_FIELD,
                        Value.newBuilder().setStringValue("wrong-source-key").build())
                .build();

        assertThatThrownBy(() ->
                sink.replaceChunks("chunks", null, "target-doc", List.of(mismatchedDoc)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ChunkEvidences.DOC_ID_FIELD);
        assertThatThrownBy(() ->
                sink.replaceChunks("chunks", null, "target-doc", List.of(mismatchedSource)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ChunkEvidences.SOURCE_KEY_FIELD);
        assertThat(points.deletes).isEmpty();
        assertThat(points.upserts).isEmpty();
    }

    private static PointStruct chunkPoint(String uuid, String docId, String sourceKey) {
        return point(uuid, "mini", 2).toBuilder()
                .putPayload(ChunkEvidences.DOC_ID_FIELD,
                        Value.newBuilder().setStringValue(docId).build())
                .putPayload(ChunkEvidences.SOURCE_KEY_FIELD,
                        Value.newBuilder().setStringValue(sourceKey).build())
                .build();
    }

    private static PointStruct point(String uuid, String vectorName, int dims) {
        DenseVector.Builder dense = DenseVector.newBuilder();
        for (int i = 0; i < dims; i++) {
            dense.addData(0.1f * (i + 1));
        }
        return PointStruct.newBuilder()
                .setId(PointId.newBuilder().setUuid(uuid))
                .setVectors(Vectors.newBuilder().setVectors(NamedVectors.newBuilder()
                        .putVectors(vectorName, Vector.newBuilder().setDense(dense).build())))
                .build();
    }

    private static final class FakeCollections extends CollectionsGrpc.CollectionsImplBase {
        final AtomicBoolean exists = new AtomicBoolean();
        final AtomicBoolean failCreateWithAlreadyExists = new AtomicBoolean();
        final AtomicBoolean failCreateWithUnavailable = new AtomicBoolean();
        final List<String> existsChecks = new ArrayList<>();
        final List<CreateCollection> creates = new ArrayList<>();

        @Override
        public void collectionExists(CollectionExistsRequest request,
                                     StreamObserver<CollectionExistsResponse> observer) {
            existsChecks.add(request.getCollectionName());
            observer.onNext(CollectionExistsResponse.newBuilder()
                    .setResult(CollectionExists.newBuilder().setExists(exists.get()))
                    .build());
            observer.onCompleted();
        }

        @Override
        public void create(CreateCollection request,
                           StreamObserver<CollectionOperationResponse> observer) {
            if (failCreateWithAlreadyExists.get()) {
                observer.onError(Status.ALREADY_EXISTS.asRuntimeException());
                return;
            }
            if (failCreateWithUnavailable.get()) {
                observer.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            creates.add(request);
            observer.onNext(CollectionOperationResponse.newBuilder().setResult(true).build());
            observer.onCompleted();
        }
    }

    private static final class FakePoints extends PointsGrpc.PointsImplBase {
        final List<String> operations = new ArrayList<>();
        final List<DeletePoints> deletes = new ArrayList<>();
        final List<UpsertPoints> upserts = new ArrayList<>();
        final List<SearchPoints> searches = new ArrayList<>();
        volatile boolean failUpserts;

        @Override
        public void delete(DeletePoints request,
                           StreamObserver<PointsOperationResponse> observer) {
            operations.add("delete");
            deletes.add(request);
            observer.onNext(PointsOperationResponse.newBuilder().build());
            observer.onCompleted();
        }

        @Override
        public void upsert(UpsertPoints request,
                           StreamObserver<PointsOperationResponse> observer) {
            operations.add("upsert");
            if (failUpserts) {
                observer.onError(
                        Status.UNAVAILABLE.withDescription("upsert refused").asRuntimeException());
                return;
            }
            upserts.add(request);
            observer.onNext(PointsOperationResponse.newBuilder().build());
            observer.onCompleted();
        }

        @Override
        public void search(SearchPoints request, StreamObserver<SearchResponse> observer) {
            searches.add(request);
            observer.onNext(SearchResponse.newBuilder().build());
            observer.onCompleted();
        }
    }

    private static final class RecordingHeaders implements ServerInterceptor {
        final ConcurrentLinkedQueue<String> apiKeys = new ConcurrentLinkedQueue<>();

        @Override
        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                ServerCall<ReqT, RespT> call, Metadata metadata, ServerCallHandler<ReqT, RespT> next) {
            String apiKey = metadata.get(API_KEY);
            if (apiKey != null) {
                apiKeys.add(apiKey);
            }
            return next.startCall(call, metadata);
        }
    }
}
