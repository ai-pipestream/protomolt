package ai.protomolt.proto.search.index.solr;

import ai.protomolt.proto.http.client.HttpRequests;
import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.rerank.RerankProvider;
import ai.protomolt.proto.search.v1.SearchResponse;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Thin pure-JDK HTTP read side for Solr: executes kNN and lexical queries over
 * Solr's JSON request API ({@code /{collection}/select?wt=json}) and projects
 * document or chunk hits into {@link SearchResponse}.
 *
 * <p>Document queries ({@link #knn(String, String, List, int, IndexMapping)})
 * project scalar stored fields without fabricating chunk or repository lineage.
 * Chunk queries ({@link #searchChunks}, {@link #knnChunks}, and {@link #rerankChunks})
 * decode and validate binary {@code _protomolt_chunk_evidence} and preserve separate
 * {@code engine_score} and {@code rerank_score} values.
 */
public final class SolrSearch implements AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);

    private final String baseUrl;
    private final HttpClient client;
    private final boolean ownsClient;
    private final Duration requestTimeout;

    /**
     * Creates a search client for {@code baseUrl} (for example
     * {@code http://localhost:8983/solr}) with an owned {@link HttpClient}.
     *
     * @param baseUrl Solr base URL
     */
    public SolrSearch(String baseUrl) {
        this(
                Objects.requireNonNull(baseUrl, "baseUrl"),
                HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).build(),
                true,
                REQUEST_TIMEOUT);
    }

    /**
     * Creates a search client over a caller-owned {@link HttpClient}.
     *
     * @param baseUrl Solr base URL
     * @param client caller-supplied HTTP client
     */
    public SolrSearch(String baseUrl, HttpClient client) {
        this(baseUrl, client, false, REQUEST_TIMEOUT);
    }

    SolrSearch(String baseUrl, HttpClient client, boolean ownsClient, Duration requestTimeout) {
        String url = Objects.requireNonNull(baseUrl, "baseUrl");
        this.baseUrl = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        this.client = Objects.requireNonNull(client, "client");
        this.ownsClient = ownsClient;
        this.requestTimeout = requestTimeout;
    }

    /**
     * Executes a Solr query expression against {@code collection} and parses
     * {@code response.docs[]} with {@code fl=*,score}.
     *
     * @param collection Solr collection or core name
     * @param query Solr query string (for example {@code title:runs} or {@code {!knn ...}})
     * @param k maximum hits to return ({@code > 0})
     * @return hits in engine order
     * @throws IOException when the HTTP call fails or Solr returns a malformed body
     */
    public List<SolrHit> select(String collection, String query, int k) throws IOException {
        Objects.requireNonNull(collection, "collection");
        Objects.requireNonNull(query, "query");
        if (collection.isBlank()) {
            throw new IllegalArgumentException("collection must not be blank");
        }
        if (query.isBlank()) {
            throw new IllegalArgumentException("query must not be blank");
        }
        if (k <= 0) {
            throw new IllegalArgumentException("k must be > 0, got " + k);
        }
        Map<String, Object> body = Map.of(
                "query", query,
                "limit", k,
                "fields", List.of("*", "score"));
        HttpResponse<String> response = send(
                "/" + collection + "/select?wt=json", JSON.writeValueAsString(body));
        if (response.statusCode() / 100 != 2) {
            throw new IOException("Solr query on '" + collection + "' returned HTTP "
                    + response.statusCode() + ": " + response.body());
        }
        JsonNode docs = JSON.readTree(response.body()).path("response").path("docs");
        if (!docs.isArray()) {
            throw new IOException("Solr response for '" + collection + "' has no response.docs array");
        }
        List<SolrHit> results = new ArrayList<>(docs.size());
        for (JsonNode doc : docs) {
            if (!doc.isObject()) {
                throw new IOException("Solr doc entry in '" + collection + "' is not a JSON object");
            }
            JsonNode id = doc.path("id");
            JsonNode score = doc.path("score");
            if (!id.isTextual() || id.textValue().isBlank()) {
                throw new IOException("Solr hit in '" + collection + "' requires a non-blank string id");
            }
            if (!score.isNumber() || !Double.isFinite(score.doubleValue())) {
                throw new IOException(
                        "Solr hit '" + id.textValue() + "' requires a finite numeric score");
            }
            Map<String, Object> converted = JSON.convertValue(doc, new TypeReference<>() {});
            Map<String, Object> fields = new LinkedHashMap<>(converted);
            fields.remove("score");
            fields.remove("_version_");
            results.add(new SolrHit(id.textValue(), score.doubleValue(), fields));
        }
        return results;
    }

    /**
     * Runs a Solr {@code {!knn}} query over {@code vectorField} and returns raw
     * {@link SolrHit} records.
     */
    public List<SolrHit> knn(String collection, String vectorField, List<Float> vector, int k)
            throws IOException {
        Objects.requireNonNull(vectorField, "vectorField");
        Objects.requireNonNull(vector, "vector");
        if (vectorField.isBlank()) {
            throw new IllegalArgumentException("vectorField must not be blank");
        }
        if (vector.isEmpty()) {
            throw new IllegalArgumentException("vector must not be empty");
        }
        return select(collection, buildKnnQuery(vectorField, vector, k), k);
    }

    /**
     * Returns document-level kNN hits projected through {@code mapping} without
     * fabricating chunk or repository lineage.
     */
    public SearchResponse knn(
            String collection,
            String vectorField,
            List<Float> vector,
            int k,
            IndexMapping mapping) throws IOException {
        Objects.requireNonNull(mapping, "mapping");
        SearchResponse.Builder response = SearchResponse.newBuilder();
        for (SolrHit hit : knn(collection, vectorField, vector, k)) {
            response.addHits(
                    SolrHitProjection.document(hit.id(), hit.fields(), mapping, hit.score(), null));
        }
        return response.build();
    }

    /**
     * Executes a Solr query expression against a {@link SolrChunkMapper} collection,
     * decoding and validating binary {@code ChunkEvidence} on every returned hit.
     *
     * @param collection Solr collection or core name (non-blank)
     * @param query Solr query string (for example {@code chunk_text:needle} or
     *        {@link SolrSink#exactTermQuery})
     * @param k maximum hits to return ({@code > 0})
     * @param mapping parent document mapping
     * @return typed search response with validated chunk evidence
     * @throws IOException when querying or evidence decoding fails
     */
    public SearchResponse searchChunks(
            String collection,
            String query,
            int k,
            IndexMapping mapping) throws IOException {
        Objects.requireNonNull(mapping, "mapping");
        SearchResponse.Builder response = SearchResponse.newBuilder();
        for (SolrHit hit : select(collection, query, k)) {
            response.addHits(
                    SolrHitProjection.chunk(hit.id(), hit.fields(), mapping, hit.score(), null));
        }
        return response.build();
    }

    /**
     * Returns chunk-level kNN hits from a {@link SolrChunkMapper} collection,
     * decoding and validating binary {@code ChunkEvidence}.
     */
    public SearchResponse knnChunks(
            String collection,
            String vectorField,
            List<Float> vector,
            int k,
            IndexMapping mapping) throws IOException {
        Objects.requireNonNull(mapping, "mapping");
        SearchResponse.Builder response = SearchResponse.newBuilder();
        for (SolrHit hit : knn(collection, vectorField, vector, k)) {
            response.addHits(
                    SolrHitProjection.chunk(hit.id(), hit.fields(), mapping, hit.score(), null));
        }
        return response.build();
    }

    /**
     * Embeds {@code request.query()} with {@code embedder}, recalls
     * {@code request.candidates()} chunk hits via Solr kNN, scores candidate texts
     * with {@code reranker}, and returns the top {@code request.k()} hits carrying
     * both {@code engine_score} and {@code rerank_score} plus validated
     * {@code ChunkEvidence}.
     *
     * @param request chunk rerank query parameters
     * @param mapping parent document mapping
     * @param embedder query embedding provider
     * @param reranker cross-encoder rerank provider
     * @return reranked search response
     * @throws IOException when querying or evidence decoding fails
     */
    public SearchResponse rerankChunks(
            SolrRerankQuery request,
            IndexMapping mapping,
            EmbeddingProvider embedder,
            RerankProvider reranker) throws IOException {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(mapping, "mapping");
        Objects.requireNonNull(embedder, "embedder");
        Objects.requireNonNull(reranker, "reranker");
        List<Float> queryVector = embedQuery(embedder, request.query());
        List<SolrHit> recalled = knn(
                request.collection(), request.vectorField(), queryVector, request.candidates());
        if (recalled.isEmpty()) {
            return SearchResponse.getDefaultInstance();
        }
        List<String> texts = new ArrayList<>(recalled.size());
        for (SolrHit hit : recalled) {
            texts.add(SolrHitProjection.extractCandidateText(hit, request.textField()));
        }
        List<Double> scores = scoreCandidates(reranker, request.query(), recalled, texts);
        record ScoredCandidate(SolrHit hit, double rerankScore) {}
        List<ScoredCandidate> ranked = new ArrayList<>(recalled.size());
        for (int i = 0; i < recalled.size(); i++) {
            ranked.add(new ScoredCandidate(recalled.get(i), scores.get(i)));
        }
        ranked.sort(Comparator.comparingDouble(ScoredCandidate::rerankScore).reversed());
        int limit = Math.min(request.k(), ranked.size());
        SearchResponse.Builder response = SearchResponse.newBuilder();
        for (int i = 0; i < limit; i++) {
            ScoredCandidate candidate = ranked.get(i);
            response.addHits(SolrHitProjection.chunk(
                    candidate.hit().id(),
                    candidate.hit().fields(),
                    mapping,
                    candidate.hit().score(),
                    candidate.rerankScore()));
        }
        return response.build();
    }

    @Override
    public void close() {
        if (ownsClient) {
            client.close();
        }
    }

    private static String buildKnnQuery(String vectorField, List<Float> vector, int k) {
        StringBuilder query = new StringBuilder("{!knn f=")
                .append(vectorField)
                .append(" topK=")
                .append(k)
                .append("}[");
        for (int i = 0; i < vector.size(); i++) {
            Float component = vector.get(i);
            if (component == null || !Float.isFinite(component)) {
                throw new IllegalArgumentException(
                        "non-finite query vector component at index " + i + ": " + component);
            }
            if (i > 0) {
                query.append(", ");
            }
            query.append(component);
        }
        return query.append(']').toString();
    }

    private static List<Float> embedQuery(EmbeddingProvider embedder, String query) {
        float[] raw = embedder.embedQuery(query);
        if (raw == null || raw.length == 0) {
            throw new IllegalStateException("Embedding provider '" + embedder.providerId()
                    + "' returned " + (raw == null ? "null" : "an empty") + " query vector");
        }
        List<Float> vector = new ArrayList<>(raw.length);
        for (int i = 0; i < raw.length; i++) {
            if (!Float.isFinite(raw[i])) {
                throw new IllegalStateException("Embedding provider '" + embedder.providerId()
                        + "' returned non-finite component " + raw[i] + " at index " + i);
            }
            vector.add(raw[i]);
        }
        return vector;
    }

    private static List<Double> scoreCandidates(
            RerankProvider reranker, String query, List<SolrHit> hits, List<String> texts) {
        List<Double> scores = reranker.score(query, texts);
        if (scores == null || scores.size() != hits.size()) {
            throw new IllegalStateException("Rerank provider '" + reranker.providerId()
                    + "' returned " + (scores == null ? "null" : scores.size() + " scores")
                    + " for " + hits.size() + " candidates");
        }
        for (int i = 0; i < scores.size(); i++) {
            Double score = scores.get(i);
            if (score == null || !Double.isFinite(score)) {
                throw new IllegalStateException("Rerank provider '" + reranker.providerId()
                        + "' returned invalid score " + score + " for hit '" + hits.get(i).id() + "'");
            }
        }
        return scores;
    }

    private HttpResponse<String> send(String path, String body) throws IOException {
        HttpRequest request = HttpRequests.newBuilder(URI.create(baseUrl + path))
                .timeout(requestTimeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        try {
            return HttpRequests.sendForString(client, request);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted during POST " + path, e);
        }
    }
}
