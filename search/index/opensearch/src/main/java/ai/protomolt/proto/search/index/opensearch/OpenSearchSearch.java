package ai.protomolt.proto.search.index.opensearch;

import ai.protomolt.proto.http.client.HttpRequests;
import ai.protomolt.proto.search.index.spi.IndexMapping;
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
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Thin HTTP read side for OpenSearch: runs a kNN query against an index and parses the hits.
 * The read-side sibling of {@link OpenSearchSink}, with the same client discipline: plain JSON
 * over {@link java.net.http.HttpClient}, no OpenSearch client dependency, a 10 second connect
 * timeout and a 30 second request timeout.
 *
 * <p>{@link #knn} POSTs {@code /{index}/_search} with a {@code knn} query clause asking for the
 * {@code k} nearest documents and parses {@code hits.hits[]} into {@link OpenSearchHit} records.
 * A non-2xx response surfaces the index name, the status, and the engine's body.
 *
 * <p>The search owns its client unless one is supplied; {@link #close()} closes only an owned
 * client.
 */
public final class OpenSearchSearch implements AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);

    private final String baseUrl;
    private final HttpClient client;
    private final boolean ownsClient;
    private final Duration requestTimeout;

    /**
     * Creates a search for the given base URL, e.g. {@code http://localhost:9200} (no trailing
     * slash required), with its own anonymous {@link HttpClient}.
     *
     * @param baseUrl base URL of the OpenSearch node
     */
    public OpenSearchSearch(String baseUrl) {
        this(
                Objects.requireNonNull(baseUrl, "baseUrl"),
                HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).build(),
                true,
                REQUEST_TIMEOUT);
    }

    /**
     * Creates a search over a caller-supplied client (custom TLS, authenticator, or executor);
     * the caller keeps ownership and {@link #close()} leaves the client open.
     *
     * @param baseUrl base URL of the OpenSearch node
     * @param client HTTP client to send requests through
     */
    public OpenSearchSearch(String baseUrl, HttpClient client) {
        this(baseUrl, client, false, REQUEST_TIMEOUT);
    }

    OpenSearchSearch(String baseUrl, HttpClient client, boolean ownsClient, Duration requestTimeout) {
        String url = Objects.requireNonNull(baseUrl, "baseUrl");
        this.baseUrl = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        this.client = Objects.requireNonNull(client, "client");
        this.ownsClient = ownsClient;
        this.requestTimeout = requestTimeout;
    }

    /**
     * Returns the {@code k} documents of {@code index} nearest {@code vector} on the
     * {@code knn_vector} field named {@code vectorField}, nearest first.
     *
     * @param index index name
     * @param vectorField name of the {@code knn_vector} field to query
     * @param vector the query vector; its length must match the field's dimension
     * @param k how many nearest documents to return
     * @return the hits in engine order (nearest first)
     * @throws IOException when the request fails, or when the engine answers non-2xx — the
     *         message then names the index, the status, and the engine's body
     */
    public List<OpenSearchHit> knn(String index, String vectorField, List<Float> vector, int k)
            throws IOException {
        Objects.requireNonNull(index, "index");
        Objects.requireNonNull(vectorField, "vectorField");
        Objects.requireNonNull(vector, "vector");
        Map<String, Object> body = Map.of(
                "size", k,
                "query", Map.of("knn", Map.of(vectorField, Map.of(
                        "vector", vector, "k", k))));
        HttpResponse<String> response = send("POST", "/" + index + "/_search",
                "application/json", JSON.writeValueAsString(body));
        if (response.statusCode() / 100 != 2) {
            throw new IOException("kNN search on index '" + index + "' returned HTTP "
                    + response.statusCode() + ": " + response.body());
        }
        return parseHits(index, response.body());
    }

    /**
     * Executes an OpenSearch query object against {@code index} and parses up to {@code k}
     * hits from {@code hits.hits[]}.
     *
     * @param index index name (non-blank)
     * @param query OpenSearch query DSL map (for example {@code match} or {@code term})
     * @param k maximum hits to return ({@code > 0})
     * @return hits in engine order
     * @throws IOException when the HTTP request fails or the response body is malformed
     */
    public List<OpenSearchHit> search(String index, Map<String, Object> query, int k)
            throws IOException {
        requireNonBlank(index, "index");
        Objects.requireNonNull(query, "query");
        if (k <= 0) {
            throw new IllegalArgumentException("k must be > 0, got " + k);
        }
        Map<String, Object> body = Map.of("size", k, "query", query);
        HttpResponse<String> response = send("POST", "/" + index + "/_search",
                "application/json", JSON.writeValueAsString(body));
        if (response.statusCode() / 100 != 2) {
            throw new IOException("Search on index '" + index + "' returned HTTP "
                    + response.statusCode() + ": " + response.body());
        }
        return parseHits(index, response.body());
    }

    /** Returns document-level kNN hits with scalar stored fields from the supplied index mapping. */
    public SearchResponse knn(String index, String vectorField, List<Float> vector, int k,
                              IndexMapping mapping) throws IOException {
        Objects.requireNonNull(mapping, "mapping");
        SearchResponse.Builder response = SearchResponse.newBuilder();
        for (OpenSearchHit hit : knn(index, vectorField, vector, k)) {
            response.addHits(OpenSearchHitProjection.document(hit.id(), hit.source(), mapping,
                    hit.score(), null));
        }
        return response.build();
    }

    /**
     * Returns chunk-level kNN hits from an {@link OpenSearchChunkMapper} index,
     * decoding and validating binary {@code ChunkEvidence} and typed stored fields.
     *
     * @param index chunk index name
     * @param vectorField {@code knn_vector} field name
     * @param vector query vector
     * @param k maximum hits to return
     * @param mapping parent document mapping
     * @return typed search response with validated chunk evidence
     * @throws IOException when querying or evidence decoding fails
     */
    public SearchResponse knnChunks(
            String index,
            String vectorField,
            List<Float> vector,
            int k,
            IndexMapping mapping) throws IOException {
        Objects.requireNonNull(mapping, "mapping");
        SearchResponse.Builder response = SearchResponse.newBuilder();
        for (OpenSearchHit hit : knn(index, vectorField, vector, k)) {
            response.addHits(OpenSearchHitProjection.chunk(
                    hit.id(), hit.source(), mapping, hit.score(), null));
        }
        return response.build();
    }

    /**
     * Executes an OpenSearch query DSL clause against an {@link OpenSearchChunkMapper} index,
     * decoding and validating binary {@code ChunkEvidence} and typed stored fields on each hit.
     *
     * @param index chunk index name (non-blank)
     * @param query OpenSearch query DSL map
     * @param k maximum hits to return ({@code > 0})
     * @param mapping parent document mapping
     * @return typed search response with validated chunk evidence
     * @throws IOException when querying or evidence decoding fails
     */
    public SearchResponse searchChunks(
            String index,
            Map<String, Object> query,
            int k,
            IndexMapping mapping) throws IOException {
        Objects.requireNonNull(mapping, "mapping");
        SearchResponse.Builder response = SearchResponse.newBuilder();
        for (OpenSearchHit hit : search(index, query, k)) {
            response.addHits(OpenSearchHitProjection.chunk(
                    hit.id(), hit.source(), mapping, hit.score(), null));
        }
        return response.build();
    }

    /**
     * Executes a lexical {@code match} query on {@code field} against an
     * {@link OpenSearchChunkMapper} index, decoding and validating binary {@code ChunkEvidence}.
     *
     * @param index chunk index name (non-blank)
     * @param field analyzed text field name (for example {@code chunk_text})
     * @param queryText lexical query text (non-blank)
     * @param k maximum hits to return ({@code > 0})
     * @param mapping parent document mapping
     * @return typed search response with validated chunk evidence
     * @throws IOException when querying or evidence decoding fails
     */
    public SearchResponse searchChunks(
            String index,
            String field,
            String queryText,
            int k,
            IndexMapping mapping) throws IOException {
        requireNonBlank(field, "field");
        requireNonBlank(queryText, "queryText");
        return searchChunks(index, Map.of("match", Map.of(field, queryText)), k, mapping);
    }

    /** Closes the underlying {@link HttpClient} when this search created it. */
    @Override
    public void close() {
        if (ownsClient) {
            client.close();
        }
    }

    private static List<OpenSearchHit> parseHits(String index, String responseBody)
            throws IOException {
        JsonNode hits = JSON.readTree(responseBody).path("hits").path("hits");
        if (!hits.isArray()) {
            throw new IOException("OpenSearch response for '" + index + "' has no hits.hits array");
        }
        List<OpenSearchHit> results = new ArrayList<>(hits.size());
        for (JsonNode hit : hits) {
            JsonNode id = hit.path("_id");
            JsonNode score = hit.path("_score");
            if (!id.isTextual() || id.textValue().isBlank()) {
                throw new IOException("OpenSearch hit in '" + index + "' requires a nonblank string _id");
            }
            if (!score.isNumber() || !Double.isFinite(score.doubleValue())) {
                throw new IOException("OpenSearch hit '" + id.textValue()
                        + "' requires a finite numeric _score");
            }
            JsonNode source = hit.path("_source");
            Map<String, Object> fields = null;
            if (!source.isMissingNode() && !source.isNull()) {
                try {
                    if (!source.isObject()) {
                        throw new IllegalArgumentException(
                                "Expected a JSON object, found " + source.getNodeType());
                    }
                    fields = JSON.convertValue(source, new TypeReference<>() {});
                } catch (IllegalArgumentException e) {
                    throw new IOException(
                            "Invalid _source on OpenSearch hit '" + id.textValue() + "'", e);
                }
            }
            results.add(new OpenSearchHit(id.textValue(), score.doubleValue(), fields));
        }
        return results;
    }

    private static void requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    private HttpResponse<String> send(String method, String path, String contentType, String body)
            throws IOException {
        HttpRequest.Builder request = HttpRequests.newBuilder(URI.create(baseUrl + path))
                .timeout(requestTimeout);
        if (contentType != null) {
            request.header("Content-Type", contentType);
        }
        request.method(method, body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body));
        try {
            return HttpRequests.sendForString(client, request.build());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted during " + method + " " + path, e);
        }
    }
}
