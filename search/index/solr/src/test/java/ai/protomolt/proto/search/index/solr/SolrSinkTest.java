package ai.protomolt.proto.search.index.solr;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.ResolvedFieldHint;
import ai.protomolt.proto.search.index.spi.VectorSimilarity;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SolrSinkTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private HttpServer server;
    private String baseUrl;
    private RecordingSolrHandler fake;

    @BeforeEach
    void startServer() throws IOException {
        fake = new RecordingSolrHandler();
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/solr/", fake);
        server.start();
        baseUrl = "http://localhost:" + server.getAddress().getPort() + "/solr";
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void exactTermQueryPreservesColonsQuotesSpacesSlashesBracesAndOperatorsLiterally() {
        String trickyDocId = "urn:tenant/2026 \"quoted\" 'single' {brace} doc/1 OR *:*";
        String query = SolrSink.exactTermQuery(ChunkEvidences.DOC_ID_FIELD, trickyDocId);

        assertThat(query).isEqualTo("{!term f=_protomolt_doc_id}" + trickyDocId);

        assertThatThrownBy(() -> SolrSink.exactTermQuery("bad}field", "doc-1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported character");
        assertThatThrownBy(() -> SolrSink.exactTermQuery("bad field", "doc-1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported character");
        assertThatThrownBy(() -> SolrSink.exactTermQuery(ChunkEvidences.DOC_ID_FIELD, ""))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void replaceChunksSendsSourceKeyTermDeleteBeforeAddingNewChunkDocumentsWithSingleCommit()
            throws IOException {
        String docId = "urn:tenant:alpha/2026 \"doc\" {brace} 1";
        NodeAddress address = NodeAddress.newBuilder()
                .setAccountId("acct").setGraphId("g").setGraphAddressId("src-a").setDocId(docId)
                .build();
        String sourceKey = ChunkEvidences.sourceKey(address, docId);
        List<Map<String, Object>> chunks = List.of(Map.of(
                "id", "key-0",
                ChunkEvidences.DOC_ID_FIELD, docId,
                ChunkEvidences.SOURCE_KEY_FIELD, sourceKey,
                ChunkEvidences.CHUNK_ID_FIELD, docId + "#aaaaaaaaaaaa#0",
                ChunkEvidences.CHUNK_TEXT_FIELD, "fresh chunk"));

        try (SolrSink sink = new SolrSink(baseUrl)) {
            sink.replaceChunks("protomolt", address, docId, chunks, true);
        }

        assertThat(fake.requests).hasSize(2);
        RecordingSolrHandler.RecordedRequest deleteReq = fake.requests.get(0);
        assertThat(deleteReq.path()).isEqualTo("/solr/protomolt/update");
        assertThat(deleteReq.query()).isNull();
        JsonNode deleteJson = JSON.readTree(deleteReq.body());
        assertThat(deleteJson.path("delete").path("query").asText())
                .isEqualTo("{!term f=_protomolt_source_key}" + sourceKey);

        RecordingSolrHandler.RecordedRequest addReq = fake.requests.get(1);
        assertThat(addReq.path()).isEqualTo("/solr/protomolt/update");
        assertThat(addReq.query()).isEqualTo("commit=true");
        JsonNode addJson = JSON.readTree(addReq.body());
        assertThat(addJson.isArray()).isTrue();
        assertThat(addJson).hasSize(1);
        assertThat(addJson.get(0).path(ChunkEvidences.DOC_ID_FIELD).asText()).isEqualTo(docId);
        assertThat(addJson.get(0).path(ChunkEvidences.SOURCE_KEY_FIELD).asText())
                .isEqualTo(sourceKey);
    }

    @Test
    void replaceChunksWithEmptyListCommitsSourceKeyDeleteWithoutSendingDocumentArray()
            throws IOException {
        String docId = "urn:empty/doc:1";
        String expectedSourceKey = ChunkEvidences.sourceKey((NodeAddress) null, docId);
        try (SolrSink sink = new SolrSink(baseUrl)) {
            sink.replaceChunks("protomolt", docId, List.of(), true);
        }

        assertThat(fake.requests).singleElement().satisfies(req -> {
            assertThat(req.path()).isEqualTo("/solr/protomolt/update");
            assertThat(req.query()).isEqualTo("commit=true");
            JsonNode body = JSON.readTree(req.body());
            assertThat(body.path("delete").path("query").asText())
                    .isEqualTo("{!term f=_protomolt_source_key}" + expectedSourceKey);
        });
    }

    @Test
    void replaceChunksRefusesMismatchedDocIdOrSourceKeyBeforeIssuingDelete() {
        List<Map<String, Object>> mismatchedDoc = List.of(Map.of(
                "id", "key-0",
                ChunkEvidences.DOC_ID_FIELD, "other-doc",
                ChunkEvidences.SOURCE_KEY_FIELD,
                ChunkEvidences.sourceKey((NodeAddress) null, "target-doc")));
        List<Map<String, Object>> mismatchedSource = List.of(Map.of(
                "id", "key-0",
                ChunkEvidences.DOC_ID_FIELD, "target-doc",
                ChunkEvidences.SOURCE_KEY_FIELD, "wrong-source-key"));

        try (SolrSink sink = new SolrSink(baseUrl)) {
            assertThatThrownBy(() ->
                    sink.replaceChunks("protomolt", "target-doc", mismatchedDoc, true))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(ChunkEvidences.DOC_ID_FIELD);
            assertThatThrownBy(() ->
                    sink.replaceChunks("protomolt", "target-doc", mismatchedSource, true))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(ChunkEvidences.SOURCE_KEY_FIELD);
        }
        assertThat(fake.requests).isEmpty();
    }

    @Test
    void ensureChunkSchemaRefusesHttp404CollectionNotFoundAndMissingFieldTypeErrors()
            throws IOException {
        IndexMapping mapping = new IndexMapping("test.Doc", List.of(
                new IndexMapping.IndexedField("title", "title",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT))));

        try (SolrSink sink = new SolrSink(baseUrl)) {
            // Plain-text / HTML 404 carrying "Collection not found" must NEVER be swallowed.
            fake.status = 404;
            fake.responseBody = "<html><body>HTTP ERROR 404 Collection not found: missing</body></html>";
            assertThatThrownBy(() -> sink.ensureChunkSchema(
                    "missing", mapping, "chunk_vec", 4, VectorSimilarity.COSINE))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("404")
                    .hasMessageContaining("/missing/schema");

            // JSON 404 carrying "not found" must also fail loudly.
            fake.status = 404;
            fake.responseBody = "{\"error\":{\"msg\":\"Collection not found: missing\",\"code\":404}}";
            assertThatThrownBy(() -> sink.ensureChunkSchema(
                    "missing", mapping, "chunk_vec", 4, VectorSimilarity.COSINE))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("404");

            // Schema API 400 where add-field references an unknown fieldType ("not found") must fail.
            fake.status = 400;
            fake.responseBody = "{\"responseHeader\":{\"status\":400},\"errors\":["
                    + "{\"add-field\":{\"name\":\"title\"},"
                    + "\"errorMessages\":[\"Field 'title': Field type 'custom_missing' not found.\\n\"]}]}";
            SolrSchemaGenerator.SolrSchema singleField = new SolrSchemaGenerator.SolrSchema(
                    List.of(),
                    List.of(Map.of("name", "title", "type", "custom_missing")),
                    List.of());
            assertThatThrownBy(() -> sink.applySchema("protomolt", singleField))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("custom_missing")
                    .hasMessageContaining("not found");

            // Idempotent re-add ("already exists" inside errors[] or Solr 10 error.details[]) succeeds.
            fake.status = 400;
            fake.responseBody = "{\"responseHeader\":{\"status\":400},\"errors\":["
                    + "{\"add-field\":{\"name\":\"title\"},"
                    + "\"errorMessages\":[\"Field 'title' already exists.\\n\"]}]}";
            sink.applySchema("protomolt", singleField);

            fake.status = 400;
            fake.responseBody = "{\"responseHeader\":{\"status\":400},\"error\":{\"details\":["
                    + "{\"add-field\":{\"name\":\"title\"},"
                    + "\"errorMessages\":[\"Field 'title' already exists.\\n\"]}],\"code\":400}}";
            sink.applySchema("protomolt", singleField);
        }
    }

    @Test
    void deleteChunksByDocIdSurfacesHttpNonJsonAndSolrBodyErrors() {
        try (SolrSink sink = new SolrSink(baseUrl)) {
            fake.status = 400;
            fake.responseBody = "{\"error\":{\"msg\":\"undefined field _protomolt_doc_id\"}}";
            assertThatThrownBy(() -> sink.deleteChunksByDocId("protomolt", "doc-1", true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("400")
                    .hasMessageContaining("undefined field");

            fake.status = 200;
            fake.responseBody = "{\"responseHeader\":{\"status\":500}}";
            assertThatThrownBy(() -> sink.deleteChunksByDocId("protomolt", "doc-1", true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("non-zero status 500");

            fake.status = 200;
            fake.responseBody = "<html>bad gateway</html>";
            assertThatThrownBy(() -> sink.deleteChunksByDocId("protomolt", "doc-1", true))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("not valid JSON");
        }
    }

    private static final class RecordingSolrHandler implements HttpHandler {

        private record RecordedRequest(String method, String path, String query, String body) {}

        private final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
        private volatile int status = 200;
        private volatile String responseBody = "{\"responseHeader\":{\"status\":0}}";

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            requests.add(new RecordedRequest(
                    exchange.getRequestMethod(),
                    exchange.getRequestURI().getPath(),
                    exchange.getRequestURI().getQuery(),
                    body));
            byte[] bytes = responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (var out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }
}
