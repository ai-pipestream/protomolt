package ai.protomolt.proto.search.index.qdrant;

import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.ChunkProvenance;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import qdrant.Collections.CreateCollection;
import qdrant.Collections.CollectionExistsRequest;
import qdrant.Collections.VectorParams;
import qdrant.Collections.VectorParamsMap;
import qdrant.Collections.VectorsConfig;
import qdrant.CollectionsGrpc;
import qdrant.Common.Condition;
import qdrant.Common.FieldCondition;
import qdrant.Common.Filter;
import qdrant.Common.HasIdCondition;
import qdrant.Common.Match;
import qdrant.Common.PointId;
import qdrant.JsonWithInt.Value;
import qdrant.Points.DeletePoints;
import qdrant.Points.PointStruct;
import qdrant.Points.PointsSelector;
import qdrant.Points.SearchPoints;
import qdrant.Points.SearchResponse;
import qdrant.Points.UpsertPoints;
import qdrant.Points.WithPayloadSelector;
import qdrant.PointsGrpc;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Thin gRPC sink for Qdrant: creates collections with named vectors and upserts the
 * {@link PointStruct}s the {@link QdrantPointMapper} produces. Talks to the stock Qdrant
 * gRPC API (vendored protos, port 6334 by default); no Qdrant client dependency.
 *
 * <p>{@link #ensureCollection} is idempotent: an existing collection is left untouched (its
 * vector configuration is neither compared nor updated), a missing one is created with one
 * named vector per {@link QdrantVectorSpec}. A create lost to a concurrent writer counts as
 * already existing.
 *
 * <p>{@link #upsert} sends one {@code Upsert} call with {@code wait=true}, so the write is
 * acknowledged once applied. Point ids come from the mapper and are deterministic, so a
 * re-index overwrites the same points.
 *
 * <p>The sink owns its channel when built from a {@link QdrantConfig}; {@link #close()}
 * shuts only an owned channel down. The sink is safe for concurrent use; the channel
 * multiplexes calls.
 */
public final class QdrantSink implements AutoCloseable {

    /** gRPC metadata header carrying the Qdrant API key: {@value}. */
    public static final String API_KEY_HEADER = "api-key";

    private static final long SHUTDOWN_SECONDS = 5;

    private final ManagedChannel channel;
    private final boolean ownsChannel;
    private final CollectionsGrpc.CollectionsBlockingStub collections;
    private final PointsGrpc.PointsBlockingStub points;

    /**
     * Creates a sink from a {@link QdrantConfig}, connecting eagerly to
     * {@link QdrantConfig#target()} (plaintext unless {@link QdrantConfig#useTls()}). The
     * sink owns the channel; {@link #close()} shuts it down.
     *
     * @param config connection and authentication configuration
     */
    public QdrantSink(QdrantConfig config) {
        this(newChannel(Objects.requireNonNull(config, "config")), true, config.apiKey());
    }

    /**
     * Creates a sink over a caller-owned channel with no API key; {@link #close()} leaves
     * {@code channel} open.
     *
     * @param channel caller-owned gRPC channel connected to Qdrant
     */
    public QdrantSink(ManagedChannel channel) {
        this(channel, false, "");
    }

    // Package-private for tests (header assertions over an in-process channel).
    QdrantSink(ManagedChannel channel, boolean ownsChannel, String apiKey) {
        this.channel = Objects.requireNonNull(channel, "channel");
        this.ownsChannel = ownsChannel;
        CollectionsGrpc.CollectionsBlockingStub collectionsStub = CollectionsGrpc.newBlockingStub(channel);
        PointsGrpc.PointsBlockingStub pointsStub = PointsGrpc.newBlockingStub(channel);
        if (apiKey != null && !apiKey.isEmpty()) {
            Metadata headers = new Metadata();
            headers.put(Metadata.Key.of(API_KEY_HEADER, Metadata.ASCII_STRING_MARSHALLER), apiKey);
            collectionsStub = collectionsStub.withInterceptors(
                    MetadataUtils.newAttachHeadersInterceptor(headers));
            pointsStub = pointsStub.withInterceptors(
                    MetadataUtils.newAttachHeadersInterceptor(headers));
        }
        this.collections = collectionsStub;
        this.points = pointsStub;
    }

    private static ManagedChannel newChannel(QdrantConfig config) {
        ManagedChannelBuilder<?> builder = ManagedChannelBuilder.forTarget(config.target());
        if (config.useTls()) {
            builder.useTransportSecurity();
        } else {
            builder.usePlaintext();
        }
        return builder.build();
    }

    /**
     * Creates the collection if it does not exist, with one named vector per spec. An
     * existing collection is left untouched.
     *
     * @param collection collection name
     * @param vectors named-vector specs (name, size, distance), e.g. from
     *        {@link QdrantPointMapper#vectorSpecs}
     * @return {@code true} when this call created the collection, {@code false} when it
     *         already existed
     * @throws StatusRuntimeException when the server refuses the create or cannot be reached
     */
    public boolean ensureCollection(String collection, Collection<QdrantVectorSpec> vectors) {
        Objects.requireNonNull(collection, "collection");
        Objects.requireNonNull(vectors, "vectors");
        boolean exists = collections.collectionExists(CollectionExistsRequest.newBuilder()
                .setCollectionName(collection)
                .build()).getResult().getExists();
        if (exists) {
            return false;
        }
        VectorParamsMap.Builder paramsMap = VectorParamsMap.newBuilder();
        vectors.forEach(spec -> paramsMap.putMap(spec.name(), VectorParams.newBuilder()
                .setSize(spec.size())
                .setDistance(spec.distance())
                .build()));
        try {
            collections.create(CreateCollection.newBuilder()
                    .setCollectionName(collection)
                    .setVectorsConfig(VectorsConfig.newBuilder().setParamsMap(paramsMap))
                    .build());
            return true;
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.ALREADY_EXISTS) {
                // Create race lost: another writer made the collection between the check and
                // the create.
                return false;
            }
            throw e;
        }
    }

    /**
     * {@link #ensureCollection(String, Collection)} with COSINE vectors sized by name, for
     * callers that already know the sizes.
     *
     * @param collection collection name
     * @param vectorDimensions map of named vector to dimension count
     * @return {@code true} when this call created the collection, {@code false} when it
     *         already existed
     */
    public boolean ensureCollection(String collection, Map<String, Integer> vectorDimensions) {
        Objects.requireNonNull(vectorDimensions, "vectorDimensions");
        List<QdrantVectorSpec> specs = new ArrayList<>(vectorDimensions.size());
        vectorDimensions.forEach((name, size) -> specs.add(QdrantVectorSpec.cosine(name, size)));
        return ensureCollection(collection, specs);
    }

    /**
     * {@link #ensureCollection(String, Collection)} with the named-vector specs derived from
     * the points about to be written, honoring the mapping's VECTOR hint (declared dims and
     * similarity). A nonempty batch requires that hint because PointStruct has no distance
     * declaration. Alternatively pass specs derived from the source Document to
     * {@link #ensureCollection(String, Collection)}. An empty batch creates nothing.
     *
     * @param collection collection name
     * @param pointsBatch points about to be written
     * @param mapping index mapping providing vector dimension and similarity hints
     * @return {@code true} when this call created the collection
     */
    public boolean ensureCollectionForPoints(String collection, List<PointStruct> pointsBatch,
                                             IndexMapping mapping) {
        Objects.requireNonNull(pointsBatch, "pointsBatch");
        if (pointsBatch.isEmpty()) {
            return false;
        }
        return ensureCollection(collection, QdrantPointMapper.vectorSpecs(pointsBatch, mapping));
    }

    /**
     * Empty-batch convenience. Nonempty points alone cannot establish their similarity and
     * are refused; supply a mapping or explicit {@link QdrantVectorSpec}s instead.
     *
     * @param collection collection name
     * @param pointsBatch points about to be written
     * @return {@code true} when this call created the collection
     */
    public boolean ensureCollectionForPoints(String collection, List<PointStruct> pointsBatch) {
        return ensureCollectionForPoints(collection, pointsBatch, null);
    }

    /**
     * Upserts the points in one call with {@code wait=true}. An empty batch sends nothing.
     *
     * @param collection collection name
     * @param pointsBatch points to upsert
     * @throws StatusRuntimeException when the server rejects the write or cannot be reached
     */
    public void upsert(String collection, List<PointStruct> pointsBatch) {
        Objects.requireNonNull(collection, "collection");
        Objects.requireNonNull(pointsBatch, "pointsBatch");
        if (pointsBatch.isEmpty()) {
            return;
        }
        points.upsert(UpsertPoints.newBuilder()
                .setCollectionName(collection)
                .setWait(true)
                .addAllPoints(pointsBatch)
                .build());
    }

    /**
     * Deletes every point in {@code collection} whose payload field
     * {@link ChunkEvidences#DOC_ID_FIELD} equals {@code docId}, waiting for the operation
     * to be applied before returning.
     *
     * @param collection collection name (non-blank)
     * @param docId parent document identifier (non-blank)
     * @throws StatusRuntimeException when Qdrant rejects the delete or cannot be reached
     */
    public void deleteChunksByDocId(String collection, String docId) {
        requireNonBlank(docId, "docId");
        deleteByKeywordPayload(collection, ChunkEvidences.DOC_ID_FIELD, docId);
    }

    /**
     * Deletes every point in {@code collection} whose payload field
     * {@link ChunkEvidences#SOURCE_KEY_FIELD} equals {@code sourceKey}, isolating sibling
     * repository addresses that share a {@code doc_id}.
     *
     * @param collection collection name (non-blank)
     * @param sourceKey deterministic address-scoped source key from
     *        {@link ChunkEvidences#sourceKey} (non-blank)
     * @throws StatusRuntimeException when Qdrant rejects the delete or cannot be reached
     */
    public void deleteChunksBySourceKey(String collection, String sourceKey) {
        requireNonBlank(sourceKey, "sourceKey");
        deleteByKeywordPayload(collection, ChunkEvidences.SOURCE_KEY_FIELD, sourceKey);
    }

    /**
     * Replaces all chunk points for {@code (address, docId)} in {@code collection}. The new
     * points are upserted first, under their deterministic ids, and only then are the stale
     * points removed: every point whose payload {@link ChunkEvidences#SOURCE_KEY_FIELD} equals
     * {@code ChunkEvidences.sourceKey(address, docId)} and whose id is not one of the ids just
     * written. A failed upsert therefore leaves the previous points in place, and a search
     * never observes the source without points in between. Sibling repository addresses
     * sharing {@code docId} carry a different source key and stay intact. An empty
     * {@code pointsBatch} removes every point of that source without issuing an
     * {@code Upsert} call.
     *
     * <p>Points indexed before the source key existed carry no
     * {@link ChunkEvidences#SOURCE_KEY_FIELD} and are not matched; such collections must be
     * rebuilt (see {@code docs/search/indexing.md}).
     *
     * @param collection collection name (non-blank)
     * @param address optional repository address ({@code null} for unaddressed documents)
     * @param docId parent document identifier (non-blank)
     * @param pointsBatch replacement points to upsert
     * @throws StatusRuntimeException when the upsert or the stale-point deletion fails
     * @throws IllegalArgumentException when a point carries another document's
     *         {@link ChunkEvidences#DOC_ID_FIELD} or {@link ChunkEvidences#SOURCE_KEY_FIELD}
     */
    public void replaceChunks(
            String collection, NodeAddress address, String docId, List<PointStruct> pointsBatch) {
        requireNonBlank(collection, "collection");
        requireNonBlank(docId, "docId");
        Objects.requireNonNull(pointsBatch, "pointsBatch");
        String sourceKey = ChunkEvidences.sourceKey(address, docId);
        for (PointStruct point : pointsBatch) {
            Objects.requireNonNull(point, "point");
            ChunkEvidences.requireChunkIdentity(
                    pointRef(point.getId()),
                    docId,
                    stringPayload(point, ChunkEvidences.DOC_ID_FIELD),
                    sourceKey,
                    stringPayload(point, ChunkEvidences.SOURCE_KEY_FIELD));
        }
        upsert(collection, pointsBatch);
        Filter.Builder stale = Filter.newBuilder()
                .addMust(keywordCondition(ChunkEvidences.SOURCE_KEY_FIELD, sourceKey));
        if (!pointsBatch.isEmpty()) {
            HasIdCondition.Builder written = HasIdCondition.newBuilder();
            for (PointStruct point : pointsBatch) {
                written.addHasId(point.getId());
            }
            stale.addMustNot(Condition.newBuilder().setHasId(written));
        }
        deleteByFilter(collection, stale.build());
    }

    /**
     * Maps {@code document} with {@code mapper} (using {@link ChunkProvenance#NONE}) and
     * replaces the unaddressed points of {@code document.getDocId()} through
     * {@link #replaceChunks}.
     *
     * @param collection collection name (non-blank)
     * @param document source repository document
     * @param mapper Qdrant point mapper (validates rules, bindings, and spans before any write)
     * @param mapping parent document mapping
     * @throws MappingException when document validation or point mapping fails
     */
    public void indexChunks(
            String collection,
            Document document,
            QdrantPointMapper mapper,
            IndexMapping mapping) throws MappingException {
        indexChunks(collection, document, mapper, mapping, ChunkProvenance.NONE);
    }

    /**
     * Maps {@code document} with {@code mapper} and {@code provenance}, then hands the
     * projected points to {@link #replaceChunks}: the new points are upserted first and the
     * stale points of {@code (provenance.address(), document.getDocId())} are deleted after.
     * Mapping and validation run before any engine call, so an invalid document leaves the
     * existing points intact.
     *
     * @param collection collection name (non-blank)
     * @param document source repository document
     * @param mapper Qdrant point mapper (validates rules, bindings, and spans before any write)
     * @param mapping parent document mapping
     * @param provenance optional repository provenance
     * @throws MappingException when document validation or point mapping fails
     */
    public void indexChunks(
            String collection,
            Document document,
            QdrantPointMapper mapper,
            IndexMapping mapping,
            ChunkProvenance provenance) throws MappingException {
        requireNonBlank(collection, "collection");
        Objects.requireNonNull(document, "document");
        Objects.requireNonNull(mapper, "mapper");
        Objects.requireNonNull(mapping, "mapping");
        ChunkProvenance effective = provenance == null ? ChunkProvenance.NONE : provenance;
        List<PointStruct> mapped = mapper.map(document, mapping, effective);
        replaceChunks(collection, effective.address(), document.getDocId(), mapped);
    }

    private void deleteByKeywordPayload(String collection, String payloadKey, String value) {
        deleteByFilter(collection, Filter.newBuilder()
                .addMust(keywordCondition(payloadKey, value))
                .build());
    }

    private void deleteByFilter(String collection, Filter filter) {
        requireNonBlank(collection, "collection");
        points.delete(DeletePoints.newBuilder()
                .setCollectionName(collection)
                .setWait(true)
                .setPoints(PointsSelector.newBuilder().setFilter(filter))
                .build());
    }

    private static Condition keywordCondition(String payloadKey, String value) {
        return Condition.newBuilder()
                .setField(FieldCondition.newBuilder()
                        .setKey(payloadKey)
                        .setMatch(Match.newBuilder().setKeyword(value)))
                .build();
    }

    private static String pointRef(PointId id) {
        return id.hasUuid() ? id.getUuid() : Long.toUnsignedString(id.getNum());
    }

    private static String stringPayload(PointStruct point, String key) {
        Value value = point.getPayloadMap().get(key);
        return value != null && value.getKindCase() == Value.KindCase.STRING_VALUE
                ? value.getStringValue()
                : null;
    }

    /**
     * Dense-vector search over one named vector, returning full payloads.
     *
     * @param collection collection name
     * @param vectorName named vector to search (a sanitized model id), or {@code null} for
     *        the collection's default (unnamed) vector
     * @param vector query vector
     * @param limit max number of results
     * @return the Qdrant search response with full payloads
     */
    public SearchResponse search(String collection, String vectorName, List<Float> vector, int limit) {
        Objects.requireNonNull(collection, "collection");
        Objects.requireNonNull(vector, "vector");
        SearchPoints.Builder request = SearchPoints.newBuilder()
                .setCollectionName(collection)
                .addAllVector(vector)
                .setLimit(limit)
                .setWithPayload(WithPayloadSelector.newBuilder().setEnable(true));
        if (vectorName != null) {
            request.setVectorName(vectorName);
        }
        return points.search(request.build());
    }

    /**
     * Dense-vector search projected into the shared {@code ai.protomolt.proto.search.v1.SearchResponse}
     * contract with validated {@code ChunkEvidence} and typed stored fields.
     *
     * @param collection collection name
     * @param vectorName named vector to search, or {@code null} for default vector
     * @param vector query vector
     * @param limit maximum hits to return
     * @param mapping parent document mapping
     * @return typed search response with validated chunk evidence
     * @throws java.io.IOException when stored fields or chunk evidence fail validation
     */
    public ai.protomolt.proto.search.v1.SearchResponse searchHits(
            String collection,
            String vectorName,
            List<Float> vector,
            int limit,
            IndexMapping mapping) throws java.io.IOException {
        Objects.requireNonNull(mapping, "mapping");
        SearchResponse raw = search(collection, vectorName, vector, limit);
        ai.protomolt.proto.search.v1.SearchResponse.Builder response =
                ai.protomolt.proto.search.v1.SearchResponse.newBuilder();
        for (qdrant.Points.ScoredPoint point : raw.getResultList()) {
            response.addHits(QdrantHitProjection.fromScoredPoint(point, mapping, null));
        }
        return response.build();
    }

    /**
     * Embeds {@code request.query()} with {@code embedder}, recalls
     * {@code request.candidates()} points from Qdrant, scores candidate texts
     * with {@code reranker}, and answers the top {@code request.k()} hits carrying
     * separate {@code engine_score} and {@code rerank_score} values alongside
     * validated {@code ChunkEvidence}.
     *
     * @param request rerank query parameters
     * @param mapping parent document mapping
     * @param embedder query embedding provider
     * @param reranker cross-encoder rerank provider
     * @return reranked search response
     * @throws java.io.IOException when stored fields or chunk evidence fail validation
     */
    public ai.protomolt.proto.search.v1.SearchResponse rerankHits(
            QdrantRerankQuery request,
            IndexMapping mapping,
            ai.protomolt.proto.search.embedding.EmbeddingProvider embedder,
            ai.protomolt.proto.search.rerank.RerankProvider reranker)
            throws java.io.IOException {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(mapping, "mapping");
        Objects.requireNonNull(embedder, "embedder");
        Objects.requireNonNull(reranker, "reranker");
        float[] rawVector = embedder.embedQuery(request.query());
        if (rawVector == null || rawVector.length == 0) {
            throw new IllegalStateException("Embedding provider '" + embedder.providerId()
                    + "' returned " + (rawVector == null ? "null" : "an empty") + " query vector");
        }
        List<Float> queryVector = new ArrayList<>(rawVector.length);
        for (int i = 0; i < rawVector.length; i++) {
            if (!Float.isFinite(rawVector[i])) {
                throw new IllegalStateException("Embedding provider '" + embedder.providerId()
                        + "' returned non-finite component " + rawVector[i] + " at index " + i);
            }
            queryVector.add(rawVector[i]);
        }
        List<qdrant.Points.ScoredPoint> recalled = search(
                request.collection(), request.vectorName(), queryVector, request.candidates())
                .getResultList();
        if (recalled.isEmpty()) {
            return ai.protomolt.proto.search.v1.SearchResponse.getDefaultInstance();
        }
        List<String> texts = new ArrayList<>(recalled.size());
        for (qdrant.Points.ScoredPoint point : recalled) {
            texts.add(QdrantHitProjection.extractCandidateText(point, request.textField()));
        }
        List<Double> scores = reranker.score(request.query(), texts);
        if (scores == null || scores.size() != recalled.size()) {
            throw new IllegalStateException("Rerank provider '" + reranker.providerId()
                    + "' returned " + (scores == null ? "null" : scores.size() + " scores")
                    + " for " + recalled.size() + " candidates");
        }
        record ScoredCandidate(qdrant.Points.ScoredPoint point, double rerankScore) {}
        List<ScoredCandidate> ranked = new ArrayList<>(recalled.size());
        for (int i = 0; i < recalled.size(); i++) {
            Double score = scores.get(i);
            if (score == null || !Double.isFinite(score)) {
                throw new IllegalStateException("Rerank provider '" + reranker.providerId()
                        + "' returned invalid score " + score + " at index " + i);
            }
            ranked.add(new ScoredCandidate(recalled.get(i), score));
        }
        ranked.sort(java.util.Comparator.comparingDouble(ScoredCandidate::rerankScore).reversed());
        int limit = Math.min(request.k(), ranked.size());
        ai.protomolt.proto.search.v1.SearchResponse.Builder response =
                ai.protomolt.proto.search.v1.SearchResponse.newBuilder();
        for (int i = 0; i < limit; i++) {
            ScoredCandidate candidate = ranked.get(i);
            response.addHits(QdrantHitProjection.fromScoredPoint(
                    candidate.point(), mapping, candidate.rerankScore()));
        }
        return response.build();
    }

    private static void requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    /** Shuts the channel down when this sink created it; caller-owned channels stay open. */
    @Override
    public void close() {
        if (ownsChannel) {
            channel.shutdown();
            try {
                if (!channel.awaitTermination(SHUTDOWN_SECONDS, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException e) {
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }
}
