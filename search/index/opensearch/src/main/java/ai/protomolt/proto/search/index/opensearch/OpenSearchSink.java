package ai.protomolt.proto.search.index.opensearch;

import ai.protomolt.proto.http.client.HttpRequests;
import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Thin HTTP sink for OpenSearch: creates an index from an {@link IndexMapping} and writes
 * document maps through the {@code _bulk} endpoint. Talks plain JSON over
 * {@link java.net.http.HttpClient}; no OpenSearch client dependency.
 *
 * <p>{@link #ensureIndex} is idempotent: an existing index is left untouched (its mappings are
 * neither compared nor updated), a missing one is created with the
 * {@link OpenSearchMappingGenerator} output for the mapping plus the {@code index.knn} setting
 * when the mapping carries a {@link IndexFieldKind#VECTOR} field, which the {@code knn_vector}
 * mapping requires. A create lost to a concurrent writer counts as already existing.
 *
 * <p>{@link #bulkWrite} sends one NDJSON {@code index} action per document, with
 * caller-supplied ids or engine-assigned ones. Bulk is not atomic: when the engine reports
 * {@code errors: true}, the accepted documents stay written and the per-item failures are
 * collected into one {@link IOException} naming each failed id with the engine's error type
 * and reason.
 *
 * <p>Pair with {@link OpenSearchDocumentMapper} to produce the document maps. The sink owns
 * its client unless one is supplied; {@link #close()} closes only an owned client.
 */
public final class OpenSearchSink implements AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final OpenSearchMappingGenerator MAPPINGS = new OpenSearchMappingGenerator();
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);

    private final String baseUrl;
    private final HttpClient client;
    private final boolean ownsClient;
    private final Duration requestTimeout;

    /**
     * Creates a sink for the given base URL, e.g. {@code http://localhost:9200} (no trailing
     * slash required), with its own anonymous {@link HttpClient}.
     *
     * @param baseUrl base URL of the OpenSearch node
     */
    public OpenSearchSink(String baseUrl) {
        this(
                Objects.requireNonNull(baseUrl, "baseUrl"),
                HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).build(),
                true,
                REQUEST_TIMEOUT);
    }

    /**
     * Creates a sink over a caller-supplied client (custom TLS, authenticator, or executor);
     * the caller keeps ownership and {@link #close()} leaves the client open.
     *
     * @param baseUrl base URL of the OpenSearch node
     * @param client HTTP client to send requests through
     */
    public OpenSearchSink(String baseUrl, HttpClient client) {
        this(baseUrl, client, false, REQUEST_TIMEOUT);
    }

    OpenSearchSink(String baseUrl, HttpClient client, boolean ownsClient, Duration requestTimeout) {
        String url = Objects.requireNonNull(baseUrl, "baseUrl");
        this.baseUrl = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        this.client = Objects.requireNonNull(client, "client");
        this.ownsClient = ownsClient;
        this.requestTimeout = requestTimeout;
    }

    /**
     * Creates the index for a mapping if it does not exist. An existing index is left untouched.
     *
     * @param index index name
     * @param mapping the index mapping whose generated properties (and {@code index.knn}
     *        setting, when it has a vector field) define the index
     * @return {@code true} when this call created the index, {@code false} when it already existed
     * @throws IOException when the engine refuses the create or cannot be reached
     */
    public boolean ensureIndex(String index, IndexMapping mapping) throws IOException {
        Objects.requireNonNull(index, "index");
        Objects.requireNonNull(mapping, "mapping");
        HttpResponse<String> head = send("HEAD", "/" + index, null, null);
        if (head.statusCode() == 200) {
            return false;
        }
        if (head.statusCode() != 404) {
            throw new IOException("Checking index '" + index + "' returned HTTP " + head.statusCode());
        }
        Map<String, Object> body = new LinkedHashMap<>();
        if (mapping.indexable().stream().anyMatch(field -> field.hint().type() == IndexFieldKind.VECTOR)) {
            // knn_vector mappings fail the index create unless the index enables knn.
            body.put("settings", Map.of("index.knn", true));
        }
        body.put("mappings", MAPPINGS.generate(mapping));
        HttpResponse<String> response = send("PUT", "/" + index,
                "application/json", JSON.writeValueAsString(body));
        if (response.statusCode() / 100 == 2) {
            return true;
        }
        if (alreadyExists(response.body())) {
            // Create race lost: another writer made the index between the check and the PUT.
            return false;
        }
        throw new IOException("Creating index '" + index + "' returned HTTP "
                + response.statusCode() + ": " + response.body());
    }

    /**
     * Creates a chunk-enabled kNN index if it does not exist, configuring
     * {@code index.knn: true} and reserved chunk evidence properties from
     * {@link OpenSearchMappingGenerator#generateChunkMappings}.
     *
     * @param index index name
     * @param mapping parent document mapping
     * @param vectorField {@code knn_vector} field name
     * @param vectorDims positive vector dimensionality
     * @param similarity vector similarity metric
     * @return {@code true} when created, {@code false} when already existing
     * @throws IOException when index creation fails
     */
    public boolean ensureChunkIndex(
            String index,
            IndexMapping mapping,
            String vectorField,
            int vectorDims,
            ai.protomolt.proto.search.index.spi.VectorSimilarity similarity) throws IOException {
        Objects.requireNonNull(index, "index");
        Map<String, Object> chunkMappings =
                MAPPINGS.generateChunkMappings(mapping, vectorField, vectorDims, similarity);
        HttpResponse<String> head = send("HEAD", "/" + index, null, null);
        if (head.statusCode() == 200) {
            return false;
        }
        if (head.statusCode() != 404) {
            throw new IOException("Checking index '" + index + "' returned HTTP " + head.statusCode());
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("settings", Map.of("index.knn", true));
        body.put("mappings", chunkMappings);
        HttpResponse<String> response =
                send("PUT", "/" + index, "application/json", JSON.writeValueAsString(body));
        if (response.statusCode() / 100 == 2) {
            return true;
        }
        if (alreadyExists(response.body())) {
            return false;
        }
        throw new IOException("Creating chunk index '" + index + "' returned HTTP "
                + response.statusCode() + ": " + response.body());
    }

    /**
     * Writes documents under caller-supplied ids in one {@code _bulk} request, in the map's
     * iteration order. An empty map sends nothing.
     *
     * @param index index name
     * @param documentsById document maps keyed by the {@code _id} to write each one under
     * @param refresh when {@code true}, the request carries {@code refresh=true} so the
     *        documents are searchable as soon as the call returns
     * @throws IOException when the request fails, or when any bulk item fails — the message
     *         then lists every failed id with the engine's error type and reason
     */
    public void bulkWrite(String index, Map<String, Map<String, Object>> documentsById, boolean refresh)
            throws IOException {
        Objects.requireNonNull(index, "index");
        Objects.requireNonNull(documentsById, "documentsById");
        if (documentsById.isEmpty()) {
            return;
        }
        StringBuilder body = new StringBuilder();
        for (Map.Entry<String, Map<String, Object>> entry : documentsById.entrySet()) {
            appendAction(body, entry.getKey(), entry.getValue());
        }
        executeBulk(index, body.toString(), refresh, documentsById.size());
    }

    /**
     * Writes documents with engine-assigned ids in one {@code _bulk} request. Use
     * {@link #bulkWrite(String, Map, boolean)} when ids must be deterministic. An empty list
     * sends nothing.
     *
     * @param index index name
     * @param documents document maps, written in list order
     * @param refresh when {@code true}, the request carries {@code refresh=true} so the
     *        documents are searchable as soon as the call returns
     * @throws IOException when the request fails, or when any bulk item fails — the message
     *         then lists every failed id with the engine's error type and reason
     */
    public void bulkWrite(String index, List<Map<String, Object>> documents, boolean refresh)
            throws IOException {
        Objects.requireNonNull(index, "index");
        Objects.requireNonNull(documents, "documents");
        if (documents.isEmpty()) {
            return;
        }
        StringBuilder body = new StringBuilder();
        for (Map<String, Object> document : documents) {
            appendAction(body, null, document);
        }
        executeBulk(index, body.toString(), refresh, documents.size());
    }

    /**
     * Deletes every chunk document in {@code index} whose {@link ChunkEvidences#DOC_ID_FIELD}
     * matches {@code docId} via {@code _delete_by_query?conflicts=abort}.
     *
     * @param index chunk index name (non-blank)
     * @param docId parent document identifier (non-blank)
     * @param refresh when {@code true}, appends {@code refresh=true} so deleted chunks
     *        disappear from search before the call returns
     * @return number of deleted chunk documents reported by OpenSearch
     * @throws IOException when the HTTP call fails, times out, encounters version conflicts,
     *         or reports shard/item failures
     */
    public long deleteChunksByDocId(String index, String docId, boolean refresh) throws IOException {
        requireNonBlank(docId, "docId");
        return deleteByTerm(index, ChunkEvidences.DOC_ID_FIELD, docId, refresh);
    }

    /**
     * Deletes every chunk document in {@code index} whose
     * {@link ChunkEvidences#SOURCE_KEY_FIELD} matches {@code sourceKey} via
     * {@code _delete_by_query?conflicts=abort}, isolating sibling repository addresses
     * that share a {@code doc_id}.
     *
     * @param index chunk index name (non-blank)
     * @param sourceKey deterministic address-scoped source key from
     *        {@link ChunkEvidences#sourceKey} (non-blank)
     * @param refresh when {@code true}, appends {@code refresh=true}
     * @return number of deleted chunk documents reported by OpenSearch
     * @throws IOException when the HTTP call fails, times out, encounters version conflicts,
     *         or reports shard/item failures
     */
    public long deleteChunksBySourceKey(String index, String sourceKey, boolean refresh)
            throws IOException {
        requireNonBlank(sourceKey, "sourceKey");
        return deleteByTerm(index, ChunkEvidences.SOURCE_KEY_FIELD, sourceKey, refresh);
    }

    /**
     * Replaces all chunk documents for {@code (address, docId)} in {@code index}. The new
     * chunks are bulk-written first, under their deterministic ids, and only then are the
     * stale chunks removed: every document whose {@link ChunkEvidences#SOURCE_KEY_FIELD}
     * equals {@code ChunkEvidences.sourceKey(address, docId)} and whose {@code _id} is not
     * one of the ids just written. A failed write therefore leaves the previous chunks in
     * place, and a search never observes the source without chunks in between. Sibling
     * repository addresses sharing {@code docId} carry a different source key and stay
     * intact. An empty {@code chunksById} map removes every chunk of that source without
     * issuing a {@code _bulk} request.
     *
     * <p>Chunks indexed before the source key existed carry no
     * {@link ChunkEvidences#SOURCE_KEY_FIELD} and are not matched; such indexes must be
     * rebuilt (see {@code docs/search/indexing.md}).
     *
     * @param index chunk index name (non-blank)
     * @param address optional repository address ({@code null} for unaddressed documents)
     * @param docId parent document identifier (non-blank)
     * @param chunksById new chunk document maps keyed by deterministic storage id
     * @param refresh when {@code true}, also refreshes after the stale delete
     * @throws IOException when bulk indexing or the stale-chunk deletion fails
     * @throws IllegalArgumentException when a chunk carries another document's
     *         {@link ChunkEvidences#DOC_ID_FIELD} or {@link ChunkEvidences#SOURCE_KEY_FIELD}
     */
    public void replaceChunks(
            String index,
            NodeAddress address,
            String docId,
            Map<String, Map<String, Object>> chunksById,
            boolean refresh) throws IOException {
        requireNonBlank(index, "index");
        requireNonBlank(docId, "docId");
        Objects.requireNonNull(chunksById, "chunksById");
        String sourceKey = ChunkEvidences.sourceKey(address, docId);
        for (Map.Entry<String, Map<String, Object>> entry : chunksById.entrySet()) {
            requireNonBlank(entry.getKey(), "chunk storage id");
            Map<String, Object> chunk = Objects.requireNonNull(entry.getValue(), "chunk document");
            ChunkEvidences.requireChunkIdentity(
                    entry.getKey(),
                    docId,
                    chunk.get(ChunkEvidences.DOC_ID_FIELD),
                    sourceKey,
                    chunk.get(ChunkEvidences.SOURCE_KEY_FIELD));
        }
        bulkWrite(index, chunksById, false);
        // Delete-by-query snapshots searchable segments. Older writes can still be pending
        // on shards untouched by this bulk, including when the replacement is empty.
        refreshBeforeSweep(index);
        Map<String, Object> bySourceKey =
                Map.of("term", Map.of(ChunkEvidences.SOURCE_KEY_FIELD, sourceKey));
        Map<String, Object> staleQuery = chunksById.isEmpty()
                ? bySourceKey
                : Map.of("bool", Map.of(
                        "filter", List.of(bySourceKey),
                        "must_not", List.of(Map.of("ids",
                                Map.of("values", List.copyOf(chunksById.keySet()))))));
        deleteByQuery(index, staleQuery,
                "stale chunks of " + ChunkEvidences.SOURCE_KEY_FIELD + " '" + sourceKey + "'",
                refresh);
    }

    /**
     * Maps {@code request.document()} with {@code mapper} and {@code request.provenance()},
     * then hands the projected chunks to {@link #replaceChunks}: the new chunks are written
     * first and the stale chunks of {@code (provenance.address(), docId)} are deleted after.
     * Mapping and validation run before any engine call, so an invalid document leaves the
     * existing chunks intact.
     *
     * @param mapper chunk mapper (validates bindings, spans, and vector hints before any write)
     * @param request chunk index request parameters
     * @throws MappingException when document validation or chunk projection fails
     * @throws IOException when bulk indexing or stale-chunk deletion fails
     */
    public void indexChunks(OpenSearchChunkMapper mapper, OpenSearchChunkIndexRequest request)
            throws MappingException, IOException {
        Objects.requireNonNull(mapper, "mapper");
        Objects.requireNonNull(request, "request");
        Map<String, Map<String, Object>> chunksById =
                mapper.mapChunks(request.document(), request.mapping(), request.provenance());
        replaceChunks(
                request.index(),
                request.provenance().address(),
                request.document().getDocId(),
                chunksById,
                request.refresh());
    }

    private long deleteByTerm(String index, String field, String term, boolean refresh)
            throws IOException {
        return deleteByQuery(
                index,
                Map.of("term", Map.of(field, term)),
                field + " '" + term + "'",
                refresh);
    }

    /**
     * Runs {@code _delete_by_query?conflicts=abort} and refuses every anomaly the engine can
     * report inside a 2xx response: a timeout, version conflicts, shard failures, or a body
     * without the {@code deleted} count.
     */
    private long deleteByQuery(
            String index, Map<String, Object> query, String what, boolean refresh)
            throws IOException {
        requireNonBlank(index, "index");
        String path = "/" + index + "/_delete_by_query?conflicts=abort"
                + (refresh ? "&refresh=true" : "");
        String context = "Delete-by-query on index '" + index + "' for " + what;
        HttpResponse<String> response = send(
                "POST", path, "application/json", JSON.writeValueAsString(Map.of("query", query)));
        if (response.statusCode() / 100 != 2) {
            throw new IOException(context + " returned HTTP " + response.statusCode() + ": "
                    + response.body());
        }
        JsonNode result = JSON.readTree(response.body());
        if (result.path("timed_out").asBoolean()) {
            throw new IOException(context + " timed out");
        }
        long conflicts = result.path("version_conflicts").asLong();
        if (conflicts > 0) {
            throw new IOException(context + " encountered " + conflicts + " version conflicts");
        }
        JsonNode failures = result.path("failures");
        if (failures.isArray() && !failures.isEmpty()) {
            throw new IOException(context + " reported failures: " + failures);
        }
        JsonNode deleted = result.path("deleted");
        if (!deleted.isIntegralNumber()) {
            throw new IOException(context + " returned no 'deleted' count: " + response.body());
        }
        return deleted.asLong();
    }

    /** Closes the underlying {@link HttpClient} when this sink created it. */
    @Override
    public void close() {
        if (ownsClient) {
            client.close();
        }
    }

    private void refreshBeforeSweep(String index) throws IOException {
        HttpResponse<String> response = send("POST", "/" + index + "/_refresh", null, null);
        if (response.statusCode() / 100 != 2) {
            throw new IOException("Refresh of index '" + index + "' returned HTTP " + response.statusCode());
        }
        JsonNode shards = JSON.readTree(response.body()).path("_shards");
        if (!shards.path("failed").isIntegralNumber() || shards.path("failed").longValue() != 0
                || !shards.path("successful").isIntegralNumber() || shards.path("successful").longValue() < 1) {
            throw new IOException("Refresh of index '" + index + "' was not confirmed: " + shards);
        }
    }

    // ---------------------------------------------------------------- bulk protocol

    /** Action line ({@code {"index": {"_id": id}}}, id omitted when null) plus source line. */
    private static void appendAction(StringBuilder body, String id, Map<String, Object> document)
            throws IOException {
        body.append(JSON.writeValueAsString(
                        Map.of("index", id == null ? Map.of() : Map.of("_id", id))))
                .append('\n')
                .append(JSON.writeValueAsString(document))
                .append('\n');
    }

    private void executeBulk(String index, String ndjson, boolean refresh, int documentCount)
            throws IOException {
        String path = "/" + index + "/_bulk" + (refresh ? "?refresh=true" : "");
        HttpResponse<String> response = send("POST", path, "application/x-ndjson", ndjson);
        if (response.statusCode() / 100 != 2) {
            throw new IOException("Bulk write to index '" + index + "' returned HTTP "
                    + response.statusCode() + ": " + response.body());
        }
        JsonNode result = JSON.readTree(response.body());
        if (!result.path("errors").isBoolean()) {
            throw new IOException("Missing bulk acknowledgement for index '" + index + "'");
        }
        if (!result.path("errors").booleanValue()) {
            JsonNode items = result.path("items");
            if (!items.isArray() || items.size() != documentCount) {
                throw new IOException("Incomplete bulk acknowledgement for index '" + index + "'");
            }
            for (JsonNode wrapper : items) {
                JsonNode item = wrapper.path("index");
                JsonNode status = item.path("status");
                if (!status.isIntegralNumber() || status.longValue() / 100 != 2 || item.hasNonNull("error")) {
                    throw new IOException("Invalid bulk acknowledgement for index '" + index + "': " + item);
                }
            }
            return;
        }
        List<String> failures = new ArrayList<>();
        for (JsonNode wrapper : result.path("items")) {
            JsonNode item = wrapper.path("index"); // only index actions are sent
            JsonNode error = item.path("error");
            if (error.isMissingNode() || error.isNull()) {
                continue;
            }
            failures.add(item.path("_id").asText() + ": " + error.path("type").asText()
                    + ": " + error.path("reason").asText());
        }
        throw new IOException("Bulk write to index '" + index + "' failed for " + failures.size()
                + " of " + documentCount + " documents: " + String.join("; ", failures));
    }

    // ---------------------------------------------------------------- HTTP plumbing

    private static String requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    private static boolean alreadyExists(String body) {
        try {
            return "resource_already_exists_exception".equals(
                    JSON.readTree(body).path("error").path("type").asText());
        } catch (IOException e) {
            return false;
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
