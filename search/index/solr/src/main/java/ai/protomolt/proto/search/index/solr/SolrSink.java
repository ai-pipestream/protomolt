package ai.protomolt.proto.search.index.solr;

import ai.protomolt.proto.http.client.HttpRequests;
import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.VectorSimilarity;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.StringWriter;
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
 * Thin pure-JDK HTTP write and schema client for Solr: applies managed-schema definitions,
 * writes document batches, and replaces a document's chunk entries in one update request
 * that adds the new chunks and then removes the stale ones with an injection-safe exact-term
 * delete-by-query scoped to {@link ChunkEvidences#SOURCE_KEY_FIELD}.
 *
 * <p>The sink owns its {@link HttpClient} unless one is supplied; {@link #close()} closes
 * only an owned client.
 */
public final class SolrSink implements AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final SolrSchemaGenerator SCHEMAS = new SolrSchemaGenerator();
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);

    private enum SchemaIdempotency {
        NONE,
        IGNORE_ALREADY_EXISTS,
        IGNORE_NOT_FOUND
    }

    private final String baseUrl;
    private final HttpClient client;
    private final boolean ownsClient;
    private final Duration requestTimeout;

    /**
     * Creates a sink for {@code baseUrl} (for example {@code http://localhost:8983/solr})
     * with an owned {@link HttpClient}.
     *
     * @param baseUrl Solr base URL
     */
    public SolrSink(String baseUrl) {
        this(
                Objects.requireNonNull(baseUrl, "baseUrl"),
                HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).build(),
                true,
                REQUEST_TIMEOUT);
    }

    /**
     * Creates a sink over a caller-owned {@link HttpClient}.
     *
     * @param baseUrl Solr base URL
     * @param client caller-supplied HTTP client
     */
    public SolrSink(String baseUrl, HttpClient client) {
        this(baseUrl, client, false, REQUEST_TIMEOUT);
    }

    SolrSink(String baseUrl, HttpClient client, boolean ownsClient, Duration requestTimeout) {
        String url = Objects.requireNonNull(baseUrl, "baseUrl");
        this.baseUrl = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        this.client = Objects.requireNonNull(client, "client");
        this.ownsClient = ownsClient;
        this.requestTimeout = requestTimeout;
    }

    /**
     * Builds an injection-safe Solr {@code {!term}} query matching {@code term} literally on
     * {@code field} without invoking Lucene query-parser tokenization, escaping, or operators.
     *
     * @param field Solr field name (must contain only ASCII letters, digits, {@code _},
     *        {@code -}, or {@code .})
     * @param term exact term value to match (non-empty)
     * @return Solr local-params {@code {!term}} expression
     */
    public static String exactTermQuery(String field, String term) {
        requireSafeFieldName(field);
        Objects.requireNonNull(term, "term");
        if (term.isEmpty()) {
            throw new IllegalArgumentException("term must not be empty");
        }
        return "{!term f=" + field + "}" + term;
    }

    /**
     * Applies {@code schema} idempotently to {@code collection} via Solr's Schema API.
     *
     * @param collection Solr collection or core name (non-blank)
     * @param schema generated managed-schema definitions
     * @throws IOException when Solr rejects a schema command or cannot be reached
     */
    public void applySchema(String collection, SolrSchemaGenerator.SolrSchema schema)
            throws IOException {
        requireNonBlank(collection, "collection");
        Objects.requireNonNull(schema, "schema");
        String schemaPath = "/" + collection + "/schema";
        for (Map<String, Object> fieldType : schema.fieldTypes()) {
            postSchemaCommand(
                    schemaPath,
                    Map.of("add-field-type", fieldType),
                    SchemaIdempotency.IGNORE_ALREADY_EXISTS);
        }
        for (Map<String, Object> field : schema.fields()) {
            postSchemaCommand(
                    schemaPath,
                    Map.of("add-field", field),
                    SchemaIdempotency.IGNORE_ALREADY_EXISTS);
        }
        if (!schema.copyFields().isEmpty()) {
            JsonNode existing = getJson("/" + collection + "/schema/copyfields").path("copyFields");
            for (Map<String, Object> copyField : schema.copyFields()) {
                for (JsonNode entry : existing) {
                    if (entry.path("source").asText().equals(copyField.get("source"))
                            && entry.path("dest").asText().equals(copyField.get("dest"))) {
                        postSchemaCommand(
                                schemaPath,
                                Map.of("delete-copy-field", Map.of(
                                        "source", copyField.get("source"),
                                        "dest", copyField.get("dest"))),
                                SchemaIdempotency.IGNORE_NOT_FOUND);
                    }
                }
                postSchemaCommand(
                        schemaPath, Map.of("add-copy-field", copyField), SchemaIdempotency.NONE);
            }
        }
    }

    /**
     * Generates and applies the managed-schema definitions required by {@link SolrChunkMapper}
     * for {@code collection}.
     *
     * @param collection Solr collection or core name (non-blank)
     * @param mapping parent document mapping
     * @param vectorField {@code DenseVectorField} name (non-blank)
     * @param vectorDims positive vector dimensionality
     * @param similarity vector similarity metric
     * @throws IOException when schema application fails
     */
    public void ensureChunkSchema(
            String collection,
            IndexMapping mapping,
            String vectorField,
            int vectorDims,
            VectorSimilarity similarity) throws IOException {
        SolrSchemaGenerator.SolrSchema schema =
                SCHEMAS.generateChunkSchema(mapping, vectorField, vectorDims, similarity);
        applySchema(collection, schema);
    }

    /**
     * Writes {@code documents} to {@code collection} via {@code /{collection}/update}.
     * An empty list sends no HTTP request.
     *
     * @param collection Solr collection or core name (non-blank)
     * @param documents Solr input document maps
     * @param commit when {@code true}, appends {@code commit=true}
     * @throws IOException when Solr rejects the update or cannot be reached
     */
    public void write(String collection, List<Map<String, Object>> documents, boolean commit)
            throws IOException {
        requireNonBlank(collection, "collection");
        Objects.requireNonNull(documents, "documents");
        if (documents.isEmpty()) {
            return;
        }
        postUpdate(collection, JSON.writeValueAsString(documents), commit);
    }

    /**
     * Deletes every chunk document in {@code collection} whose
     * {@link ChunkEvidences#DOC_ID_FIELD} equals {@code docId} using an injection-safe
     * {@code {!term}} delete-by-query.
     *
     * @param collection Solr collection or core name (non-blank)
     * @param docId parent document identifier (non-blank)
     * @param commit when {@code true}, appends {@code commit=true}
     * @throws IOException when Solr rejects the delete or cannot be reached
     */
    public void deleteChunksByDocId(String collection, String docId, boolean commit)
            throws IOException {
        requireNonBlank(collection, "collection");
        requireNonBlank(docId, "docId");
        String query = exactTermQuery(ChunkEvidences.DOC_ID_FIELD, docId);
        postUpdate(collection, deleteCommand(query), commit);
    }

    /**
     * Deletes every chunk document in {@code collection} whose
     * {@link ChunkEvidences#SOURCE_KEY_FIELD} equals {@code sourceKey}, isolating sibling
     * repository addresses that share a {@code doc_id}.
     *
     * @param collection Solr collection or core name (non-blank)
     * @param sourceKey deterministic address-scoped source key from
     *        {@link ChunkEvidences#sourceKey} (non-blank)
     * @param commit when {@code true}, appends {@code commit=true}
     * @throws IOException when Solr rejects the delete or cannot be reached
     */
    public void deleteChunksBySourceKey(String collection, String sourceKey, boolean commit)
            throws IOException {
        requireNonBlank(collection, "collection");
        requireNonBlank(sourceKey, "sourceKey");
        String query = exactTermQuery(ChunkEvidences.SOURCE_KEY_FIELD, sourceKey);
        postUpdate(collection, deleteCommand(query), commit);
    }

    /**
     * Replaces all chunk documents for {@code (address, docId)} in {@code collection} with one
     * {@code /update} request that first adds {@code chunkDocuments} and then deletes the stale
     * chunks: every document whose {@link ChunkEvidences#SOURCE_KEY_FIELD} equals
     * {@code ChunkEvidences.sourceKey(address, docId)} and whose {@code id} is not one of the
     * ids just added. Solr applies the commands of one request in order and the commit covers
     * both, so a search never observes the source without chunks, and a rejected add aborts
     * the request before the delete runs. Sibling repository addresses sharing {@code docId}
     * carry a different source key and stay intact. An empty {@code chunkDocuments} list
     * sends only the delete.
     *
     * <p>Chunks indexed before the source key existed carry no
     * {@link ChunkEvidences#SOURCE_KEY_FIELD} and are not matched; such collections must be
     * rebuilt (see {@code docs/search/indexing.md}).
     *
     * @param collection Solr collection or core name (non-blank)
     * @param address optional repository address ({@code null} for unaddressed documents)
     * @param docId parent document identifier (non-blank)
     * @param chunkDocuments replacement chunk document maps, each carrying a non-blank
     *        {@code id} without commas, quotes, backslashes or whitespace
     * @param commit when {@code true}, commits the replacement before returning
     * @throws IOException when Solr rejects the update or cannot be reached
     * @throws IllegalArgumentException when a chunk lacks a usable {@code id} or carries
     *         another document's {@link ChunkEvidences#DOC_ID_FIELD} or
     *         {@link ChunkEvidences#SOURCE_KEY_FIELD}
     */
    public void replaceChunks(
            String collection,
            NodeAddress address,
            String docId,
            List<Map<String, Object>> chunkDocuments,
            boolean commit) throws IOException {
        requireNonBlank(collection, "collection");
        requireNonBlank(docId, "docId");
        Objects.requireNonNull(chunkDocuments, "chunkDocuments");
        String sourceKey = ChunkEvidences.sourceKey(address, docId);
        List<String> ids = new ArrayList<>(chunkDocuments.size());
        for (Map<String, Object> chunk : chunkDocuments) {
            Objects.requireNonNull(chunk, "chunk document");
            String id = requireIdTerm(chunk.get("id"));
            ChunkEvidences.requireChunkIdentity(
                    id,
                    docId,
                    chunk.get(ChunkEvidences.DOC_ID_FIELD),
                    sourceKey,
                    chunk.get(ChunkEvidences.SOURCE_KEY_FIELD));
            ids.add(id);
        }
        postUpdate(collection, replaceCommands(chunkDocuments, staleChunkQuery(sourceKey, ids)),
                commit);
    }

    /**
     * Delete-by-query selecting the chunks of {@code sourceKey} except {@code keptIds}:
     * {@code {!term}} on the source key alone when nothing is kept, otherwise a
     * {@code {!bool}} query whose {@code must_not} is a {@code {!terms f=id}} list of the kept
     * ids. Each id has passed {@link #requireIdTerm}, so the list needs no quoting.
     */
    static String staleChunkQuery(String sourceKey, List<String> keptIds) {
        String bySourceKey = exactTermQuery(ChunkEvidences.SOURCE_KEY_FIELD, sourceKey);
        if (keptIds.isEmpty()) {
            return bySourceKey;
        }
        return "{!bool must='" + bySourceKey + "' must_not='{!terms f=id}"
                + String.join(",", keptIds) + "'}";
    }

    /**
     * Serializes a JSON update body with one {@code add} command per document followed by
     * one {@code delete} command, in that order. Solr's JSON update format repeats the
     * {@code add} key, which a {@link Map} cannot express.
     */
    private static String replaceCommands(List<Map<String, Object>> documents, String deleteQuery)
            throws IOException {
        StringWriter out = new StringWriter();
        try (JsonGenerator json = JSON.createGenerator(out)) {
            json.writeStartObject();
            for (Map<String, Object> document : documents) {
                json.writeFieldName("add");
                json.writeStartObject();
                json.writeFieldName("doc");
                JSON.writeValue(json, document);
                json.writeEndObject();
            }
            json.writeFieldName("delete");
            json.writeStartObject();
            json.writeStringField("query", deleteQuery);
            json.writeEndObject();
            json.writeEndObject();
        }
        return out.toString();
    }

    /**
     * Maps {@code request.document()} with {@code mapper} and {@code request.provenance()},
     * then hands the projected chunks to {@link #replaceChunks}, which adds them and deletes
     * the stale chunks of {@code (provenance.address(), docId)} in one request. Mapping and
     * validation run before any engine call, so an invalid document leaves the existing
     * chunks intact.
     *
     * @param mapper chunk mapper (validates bindings, spans, and vector hints before any write)
     * @param request chunk index request parameters
     * @throws MappingException when document validation or chunk projection fails
     * @throws IOException when Solr rejects the update or cannot be reached
     */
    public void indexChunks(SolrChunkMapper mapper, SolrChunkIndexRequest request)
            throws MappingException, IOException {
        Objects.requireNonNull(mapper, "mapper");
        Objects.requireNonNull(request, "request");
        List<Map<String, Object>> chunkDocs =
                mapper.mapChunks(request.document(), request.mapping(), request.provenance());
        replaceChunks(
                request.collection(),
                request.provenance().address(),
                request.document().getDocId(),
                chunkDocs,
                request.commit());
    }

    @Override
    public void close() {
        if (ownsClient) {
            client.close();
        }
    }

    private static String deleteCommand(String query) throws IOException {
        return JSON.writeValueAsString(Map.of("delete", Map.of("query", query)));
    }

    /** Posts an already serialized JSON update body to {@code /{collection}/update}. */
    private void postUpdate(String collection, String jsonBody, boolean commit) throws IOException {
        String path = "/" + collection + "/update" + (commit ? "?commit=true" : "");
        HttpResponse<String> response = send("POST", path, jsonBody);
        if (response.statusCode() / 100 != 2) {
            throw new IOException("Solr update on '" + collection + "' returned HTTP "
                    + response.statusCode() + ": " + response.body());
        }
        JsonNode root = parseJsonResponse(path, response);
        if (!root.path("error").isMissingNode() && !root.path("error").isNull()) {
            throw new IOException("Solr update on '" + collection + "' reported error: "
                    + response.body());
        }
        JsonNode status = root.path("responseHeader").path("status");
        if (status.isNumber() && status.intValue() != 0) {
            throw new IOException("Solr update on '" + collection + "' returned non-zero status "
                    + status.intValue() + ": " + response.body());
        }
    }

    private void postSchemaCommand(String path, Object payload, SchemaIdempotency idempotency)
            throws IOException {
        HttpResponse<String> response = send("POST", path, JSON.writeValueAsString(payload));
        int statusCode = response.statusCode();
        if (statusCode != 200 && statusCode != 400) {
            throw new IOException("Solr schema command on '" + path + "' returned HTTP "
                    + statusCode + ": " + response.body());
        }
        JsonNode root = parseJsonResponse(path, response);
        boolean noErrors = (root.path("errors").isMissingNode() || root.path("errors").isEmpty())
                && (root.path("error").isMissingNode() || root.path("error").isNull());
        JsonNode headerStatus = root.path("responseHeader").path("status");
        boolean statusZero = !headerStatus.isNumber() || headerStatus.intValue() == 0;
        if (statusCode == 200 && noErrors && statusZero) {
            return;
        }
        if (isIdempotentSchemaError(root, idempotency)) {
            return;
        }
        throw new IOException("Solr schema command on '" + path + "' returned HTTP "
                + statusCode + ": " + response.body());
    }

    private static boolean isIdempotentSchemaError(JsonNode root, SchemaIdempotency idempotency) {
        if (idempotency == SchemaIdempotency.NONE) {
            return false;
        }
        JsonNode errors = root.path("errors");
        if (!errors.isArray() || errors.isEmpty()) {
            // Solr 10 wraps Schema API command errors inside error.details[].errorMessages[].
            errors = root.path("error").path("details");
        }
        if (!errors.isArray() || errors.isEmpty()) {
            return false;
        }
        String expectedToken = idempotency == SchemaIdempotency.IGNORE_ALREADY_EXISTS
                ? "already exists"
                : "not found";
        for (JsonNode entry : errors) {
            JsonNode messages = entry.path("errorMessages");
            if (!messages.isArray() || messages.isEmpty()) {
                return false;
            }
            for (JsonNode message : messages) {
                if (!message.isTextual() || !message.asText().contains(expectedToken)) {
                    return false;
                }
            }
        }
        return true;
    }

    private JsonNode getJson(String path) throws IOException {
        HttpResponse<String> response = send("GET", path, null);
        if (response.statusCode() / 100 != 2) {
            throw new IOException("Solr GET '" + path + "' returned HTTP "
                    + response.statusCode() + ": " + response.body());
        }
        return parseJsonResponse(path, response);
    }

    private static JsonNode parseJsonResponse(String path, HttpResponse<String> response)
            throws IOException {
        try {
            return JSON.readTree(response.body());
        } catch (IOException e) {
            throw new IOException("Solr response from '" + path + "' (HTTP "
                    + response.statusCode() + ") is not valid JSON: " + response.body(), e);
        }
    }

    private HttpResponse<String> send(String method, String path, String body) throws IOException {
        HttpRequest.Builder builder = HttpRequests.newBuilder(URI.create(baseUrl + path))
                .timeout(requestTimeout);
        if (body != null) {
            builder.header("Content-Type", "application/json");
        }
        builder.method(method, body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body));
        try {
            return HttpRequests.sendForString(client, builder.build());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted during " + method + " " + path, e);
        }
    }

    /**
     * Returns {@code id} as the {@code id} field value of a chunk document, refusing values
     * that the {@code {!terms f=id}} exclusion list or its enclosing {@code {!bool}} local
     * params could not carry literally: non-strings, blanks, commas, quotes, backslashes and
     * whitespace. Mapped chunks use {@link ChunkEvidences#storageKey} hex ids, which pass.
     */
    private static String requireIdTerm(Object id) {
        if (!(id instanceof String value) || value.isBlank()) {
            throw new IllegalArgumentException("Chunk document needs a non-blank string 'id'; got "
                    + id);
        }
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch == ',' || ch == '\'' || ch == '"' || ch == '\\' || Character.isWhitespace(ch)) {
                throw new IllegalArgumentException(
                        "Unsupported character '" + ch + "' in chunk id '" + value + "'");
            }
        }
        return value;
    }

    private static void requireSafeFieldName(String field) {
        requireNonBlank(field, "field");
        for (int i = 0; i < field.length(); i++) {
            char ch = field.charAt(i);
            boolean allowed = (ch >= 'A' && ch <= 'Z')
                    || (ch >= 'a' && ch <= 'z')
                    || (ch >= '0' && ch <= '9')
                    || ch == '_'
                    || ch == '-'
                    || ch == '.';
            if (!allowed) {
                throw new IllegalArgumentException(
                        "Unsupported character '" + ch + "' in Solr field name '" + field + "'");
            }
        }
    }

    private static void requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
