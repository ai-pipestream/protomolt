package ai.protomolt.proto.search.index.opensearch;

import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.ResolvedFieldHint;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.SearchResponse;

import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.rerank.RerankProvider;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link RerankedSemanticSearch} against a fake engine and fixture providers: the kNN list is
 * recalled in engine order, the reranker's scores reorder it, k truncates, and the fail-fast
 * guards name the offending hit id or provider id.
 */
class RerankedSemanticSearchTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private HttpServer server;
    private String baseUrl;
    private FakeSearchHandler fake;

    @BeforeEach
    void startServer() throws IOException {
        fake = new FakeSearchHandler();
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/", fake);
        server.start();
        baseUrl = "http://localhost:" + server.getAddress().getPort();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void rerankScoresReorderTheKnnList() throws IOException {
        fake.respondWithHits(
                hit("a", 0.9, "the dog sat on the mat"),
                hit("b", 0.8, "the cat sat on the mat"),
                hit("c", 0.7, "the puppy played in the garden"));
        RerankedSemanticSearch search = search(
                scoringBy(text -> text.contains("puppy") ? 0.99 : 0.1));

        List<RankedHit> hits = search.search("books", "embedding", "sentence",
                "a young dog", 3, 3);

        // The engine recalled [a, b, c]; the fixture reranker promotes the puppy text to first.
        assertThat(hits).extracting(RankedHit::id).containsExactly("c", "a", "b");
        RankedHit first = hits.get(0);
        assertThat(first.text()).isEqualTo("the puppy played in the garden");
        assertThat(first.relevanceScore()).isEqualTo(0.99);
        assertThat(first.knnScore()).isEqualTo(0.7);
    }

    @Test
    void kTruncatesTheRerankedList() throws IOException {
        fake.respondWithHits(
                hit("a", 0.9, "the dog sat on the mat"),
                hit("b", 0.8, "the cat sat on the mat"),
                hit("c", 0.7, "the puppy played in the garden"));
        RerankedSemanticSearch search = search(
                scoringBy(text -> text.contains("puppy") ? 0.99 : 0.1));

        List<RankedHit> hits = search.search("books", "embedding", "sentence",
                "a young dog", 2, 3);

        assertThat(hits).extracting(RankedHit::id).containsExactly("c", "a");
    }

    @Test
    void candidatesSetTheKnnDepthInTheRequestBody() throws IOException {
        fake.respondWithHits(hit("a", 0.9, "the dog sat on the mat"));
        RerankedSemanticSearch search = search(scoringBy(text -> 0.5));

        search.search("books", "embedding", "sentence", "a young dog", 1, 6);

        JsonNode body = JSON.readTree(fake.requests.get(0).body());
        assertThat(body.path("size").asInt()).isEqualTo(6);
        assertThat(body.path("query").path("knn").path("embedding").path("k").asInt())
                .isEqualTo(6);
    }

    @Test
    void candidatesBelowKFail() {
        RerankedSemanticSearch search = search(scoringBy(text -> 0.5));

        assertThatThrownBy(() -> search.search("books", "embedding", "sentence",
                "a young dog", 4, 3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("candidates")
                .hasMessageContaining("k");
    }

    @Test
    void nonPositiveKFailsBeforeCallingEngine() {
        RerankedSemanticSearch search = search(scoringBy(text -> 0.5));

        assertThatThrownBy(() -> search.search("books", "embedding", "sentence",
                "a young dog", 0, 3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("k must be > 0");
        assertThatThrownBy(() -> search.search("books", "embedding", "sentence",
                "a young dog", -2, 3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("k must be > 0");
        assertThat(fake.requests).isEmpty();
    }

    @Test
    void aHitWithoutTheTextFieldFailsNamingTheId() {
        fake.respondWithHits(
                hit("a", 0.9, "the dog sat on the mat"),
                "{\"_id\":\"b\",\"_score\":0.8,\"_source\":{\"title\":\"no sentence here\"}}");
        RerankedSemanticSearch search = search(scoringBy(text -> 0.5));

        assertThatThrownBy(() -> search.search("books", "embedding", "sentence",
                "a young dog", 2, 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'b'")
                .hasMessageContaining("sentence");
    }

    @Test
    void aShortScoreListFailsNamingTheProvider() {
        fake.respondWithHits(
                hit("a", 0.9, "the dog sat on the mat"),
                hit("b", 0.8, "the cat sat on the mat"),
                hit("c", 0.7, "the puppy played in the garden"));
        RerankedSemanticSearch search = search(scoring(texts -> List.of(0.9, 0.1)));

        assertThatThrownBy(() -> search.search("books", "embedding", "sentence",
                "a young dog", 2, 3))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fixture-reranker")
                .hasMessageContaining("2 scores for 3");
    }

    @Test
    void sourceMetadataStaysWithItsHitThroughRerankingAndTruncation() throws IOException {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("sentence", "a puppy 🐕");
        source.put("revision", 9_007_199_254_740_993L);
        source.put("offsets", List.of(7, 17));
        source.put("lineage", Map.of("source_uri", "urn:source:é", "policy", "exact-policy"));
        source.put("optional_metadata", null);
        fake.respondWithHits(hit("a", 0.9, "dog"),
                JSON.writeValueAsString(Map.of("_id", "b", "_score", 0.8, "_source", source)),
                hit("c", 0.7, "cat"));

        List<RankedHit> hits = search(scoringBy(text -> text.contains("puppy") ? 0.0 : -1.0))
                .search("books", "embedding", "sentence", "young dog", 1, 3);

        assertThat(hits).singleElement().satisfies(hit -> {
            assertThat(hit.id()).isEqualTo("b");
            assertThat(hit.source()).isEqualTo(source);
            assertThat(hit.text()).isEqualTo(source.get("sentence"));
            assertThat(hit.relevanceScore()).isZero();
            assertThat(hit.knnScore()).isEqualTo(0.8);
        });
    }

    @Test
    void sharedResultsCarryTypedFieldsAndSeparateScoresThroughReranking() throws IOException {
        String source = """
                {"sentence":"puppy","revision":9007199254740993,"active":false,
                 "observed":"1969-12-31T23:59:59.123456789Z","blob":"AP8=",
                 "zero":0.0,"ratio":0.1,"other":null,"lineage":{"revision":7},"chunk_id":"untrusted"}
                """;
        fake.respondWithHits(hit("a", 0.9, "dog"),
                "{\"_id\":\"b\",\"_score\":0.1234567890123456,\"_source\":" + source + "}");
        IndexMapping mapping = new IndexMapping("test.Sentence", List.of(
                field("sentence", IndexFieldKind.TEXT), field("revision", IndexFieldKind.INT64),
                field("active", IndexFieldKind.BOOLEAN), field("observed", IndexFieldKind.DATE),
                field("blob", IndexFieldKind.BINARY), field("zero", IndexFieldKind.DOUBLE),
                field("ratio", IndexFieldKind.FLOAT), field("other", IndexFieldKind.TEXT),
                new IndexMapping.IndexedField("chunk_id", "chunk_id",
                        ResolvedFieldHint.builder(IndexFieldKind.KEYWORD).stored(false).build())));
        try (OpenSearchSearch engine = new OpenSearchSearch(baseUrl)) {
            SearchHit recalled = engine.knn("books", "embedding", List.of(1f), 2, mapping).getHits(1);
            assertThat(recalled.hasEngineScore()).isTrue();
            assertThat(recalled.getEngineScore()).isEqualTo(0.1234567890123456);
            assertThat(recalled.getScore()).isEqualTo((float) recalled.getEngineScore());
            assertThat(recalled.hasRerankScore()).isFalse();

            RerankedSemanticSearch semantic = new RerankedSemanticSearch(engine, fixedEmbedder(new float[]{1}),
                    scoringBy(text -> text.equals("puppy") ? 0 : -0.1234567890123456));
            SearchResponse response = semantic.search("books", "embedding", "sentence", "dog", 2, 2, mapping);
            SearchHit first = SearchResponse.parseFrom(response.toByteArray()).getHits(0);
            assertThat(first.getDocId()).isEqualTo("b");
            assertThat(first.getChunkId()).isEmpty();
            assertThat(first.hasChunkEvidence()).isFalse();
            assertThat(first.hasRerankScore()).isTrue();
            assertThat(first.getRerankScore()).isZero();
            assertThat(first.getScore()).isZero();
            assertThat(first.getEngineScore()).isEqualTo(recalled.getEngineScore());
            assertThat(response.getHits(1).getRerankScore()).isEqualTo(-0.1234567890123456);
            assertThat(first.getStoredMap()).containsOnlyKeys("sentence", "revision", "active", "observed",
                    "blob", "zero", "ratio");
            assertThat(first.getStoredOrThrow("sentence").getStringValue()).isEqualTo("puppy");
            assertThat(first.getStoredOrThrow("revision").getInt64Value()).isEqualTo(9007199254740993L);
            assertThat(first.getStoredOrThrow("observed").getTimestampValue().getSeconds()).isEqualTo(-1);
            assertThat(first.getStoredOrThrow("observed").getTimestampValue().getNanos()).isEqualTo(123456789);
            assertThat(first.getStoredOrThrow("blob").getBytesValue().toByteArray()).containsExactly(0, -1);
            assertThat(first.getStoredOrThrow("ratio").getDoubleValue()).isEqualTo((double) 0.1f);
            assertThat(first.getStoredOrThrow("active").hasBoolValue()).isTrue();
            assertThat(first.getStoredOrThrow("zero").hasDoubleValue()).isTrue();
        }
    }

    @Test
    void malformedStoredValuesAndMissingScoresFailWithoutPoisoningTheNextQuery() throws IOException {
        IndexMapping mapping = new IndexMapping("test.Sentence", List.of(field("count", IndexFieldKind.INT64)));
        try (OpenSearchSearch engine = new OpenSearchSearch(baseUrl)) {
            for (String value : List.of("1.5", "9223372036854775808", "[]", "true")) {
                fake.respondWithHits("{\"_id\":\"a\",\"_score\":0,\"_source\":{\"count\":" + value + "}}");
                assertThatThrownBy(() -> engine.knn("books", "embedding", List.of(1f), 1, mapping))
                        .isInstanceOf(IOException.class).hasMessageContaining("count");
            }
            fake.respondWithHits("{\"_id\":\"a\",\"_source\":{}}");
            assertThatThrownBy(() -> engine.knn("books", "embedding", List.of(1f), 1, mapping))
                    .isInstanceOf(IOException.class).hasMessageContaining("_score");
            fake.respondWithHits(hit("a", Double.MAX_VALUE, "text"));
            assertThatThrownBy(() -> engine.knn("books", "embedding", List.of(1f), 1, mapping))
                    .isInstanceOf(IOException.class).hasMessageContaining("overflows");
            fake.respondWithHits(hit("a", 0, "text"));
            SearchHit recovered = engine.knn("books", "embedding", List.of(1f), 1, mapping).getHits(0);
            assertThat(recovered.hasEngineScore()).isTrue();
            assertThat(recovered.getEngineScore()).isZero();
        }
    }

    @Test
    void malformedSourcesAndUnusableMappingsFailAtTheQueryBoundary() throws IOException {
        IndexMapping mapping = new IndexMapping("test.Doc", List.of(field("observed", IndexFieldKind.DATE)));
        try (OpenSearchSearch engine = new OpenSearchSearch(baseUrl)) {
            fake.respondWithHits("{\"_id\":\"a\",\"_score\":0,\"_source\":[]}");
            assertThatThrownBy(() -> engine.knn("books", "embedding", List.of(1f), 1, mapping))
                    .isInstanceOf(IOException.class).hasMessageContaining("'a'").hasMessageContaining("_source")
                    .hasCauseInstanceOf(IllegalArgumentException.class);
            fake.respondWithHits("{\"_id\":\"a\",\"_score\":0,\"_source\":{\"observed\":9223372036854775807}}");
            assertThatThrownBy(() -> engine.knn("books", "embedding", List.of(1f), 1, mapping))
                    .isInstanceOf(IOException.class).hasMessageContaining("'a'").hasMessageContaining("observed")
                    .hasCauseInstanceOf(IllegalArgumentException.class);
            var reserved = new IndexMapping("test.Doc", List.of(field("_protomolt_chunk_evidence", IndexFieldKind.TEXT)));
            assertThatThrownBy(() -> engine.knn("books", "embedding", List.of(1f), 1, reserved))
                    .isInstanceOf(IOException.class).hasMessageContaining("_protomolt_chunk_evidence");
        }
    }

    @Test
    void engineDateFormatOverridesTheSharedDateFormat() throws IOException {
        var hint = ResolvedFieldHint.builder(IndexFieldKind.DATE).dateFormat("epoch_millis")
                .engineParams(Map.of("opensearch.format", "epoch_second")).build();
        var mapping = new IndexMapping("test.Doc", List.of(new IndexMapping.IndexedField("date", "date", hint)));
        var properties = (Map<?, ?>) new OpenSearchMappingGenerator().generate(mapping).get("properties");
        assertThat(((Map<?, ?>) properties.get("date")).get("format")).isEqualTo("epoch_second");
        fake.respondWithHits("{\"_id\":\"a\",\"_score\":0,\"_source\":{\"date\":-123}}");
        try (OpenSearchSearch engine = new OpenSearchSearch(baseUrl)) {
            var date = engine.knn("books", "embedding", List.of(1f), 1, mapping)
                    .getHits(0).getStoredOrThrow("date").getTimestampValue();
            assertThat(date.getSeconds()).isEqualTo(-123);
            assertThat(date.getNanos()).isZero();
        }
    }

    private static IndexMapping.IndexedField field(String name, IndexFieldKind kind) {
        return new IndexMapping.IndexedField(name, name, ResolvedFieldHint.of(kind));
    }

    @Test
    void sourceCopyPreservesNullsAndExistingConstructorRemainsUsable() {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("optional", null);
        RankedHit hit = new RankedHit("a", "text", 0.5, 0.8, source);
        source.clear();
        assertThat(hit.source()).containsKey("optional");
        assertThatThrownBy(() -> hit.source().put("other", "value"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(new RankedHit("a", "text", 0.5, 0.8).source()).isEmpty();
    }

    @Test
    void rankedHitRejectsNullOrBlankIdNullTextAndNonFiniteScores() {
        assertThatThrownBy(() -> new RankedHit(null, "text", 0.5, 0.8))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("id");
        assertThatThrownBy(() -> new RankedHit("   ", "text", 0.5, 0.8))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("id");
        assertThatThrownBy(() -> new RankedHit("a", null, 0.5, 0.8))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("text");
        assertThatThrownBy(() -> new RankedHit("a", "text", Double.NaN, 0.8))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("relevanceScore");
        assertThatThrownBy(() -> new RankedHit("a", "text", Double.POSITIVE_INFINITY, 0.8))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("relevanceScore");
        assertThatThrownBy(() -> new RankedHit("a", "text", 0.5, Double.NEGATIVE_INFINITY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("knnScore");
    }

    @Test
    void rankedHitRejectsNullSourceAndNullOrBlankSourceKeys() {
        assertThatThrownBy(() -> new RankedHit("a", "text", 0.5, 0.8, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("source");

        Map<String, Object> nullKeySource = new LinkedHashMap<>();
        nullKeySource.put(null, "value");
        assertThatThrownBy(() -> new RankedHit("a", "text", 0.5, 0.8, nullKeySource))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("source key");

        Map<String, Object> blankKeySource = new LinkedHashMap<>();
        blankKeySource.put("   ", "value");
        assertThatThrownBy(() -> new RankedHit("a", "text", 0.5, 0.8, blankKeySource))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("source key");
    }

    @Test
    void blankSearchArgumentsFailBeforeCallingEngine() {
        RerankedSemanticSearch search = search(scoringBy(text -> 0.5));

        assertThatThrownBy(() -> search.search("  ", "embedding", "sentence", "young dog", 1, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("index");
        assertThatThrownBy(() -> search.search("books", "", "sentence", "young dog", 1, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("vectorField");
        assertThatThrownBy(() -> search.search("books", "embedding", " ", "young dog", 1, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("textField");
        assertThatThrownBy(() -> search.search("books", "embedding", "sentence", "\t", 1, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("query");
        assertThat(fake.requests).isEmpty();
    }

    @Test
    void nullEmptyOrNonFiniteQueryVectorFailsNamingEmbedder() {
        RerankedSemanticSearch nullVector = new RerankedSemanticSearch(
                new OpenSearchSearch(baseUrl), fixedEmbedder(null), scoringBy(text -> 0.5));
        assertThatThrownBy(() -> nullVector.search("books", "embedding", "sentence", "dog", 1, 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fixture-embedder");

        RerankedSemanticSearch emptyVector = new RerankedSemanticSearch(
                new OpenSearchSearch(baseUrl), fixedEmbedder(new float[0]), scoringBy(text -> 0.5));
        assertThatThrownBy(() -> emptyVector.search("books", "embedding", "sentence", "dog", 1, 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fixture-embedder");

        RerankedSemanticSearch nanVector = new RerankedSemanticSearch(
                new OpenSearchSearch(baseUrl), fixedEmbedder(new float[]{1f, Float.NaN}),
                scoringBy(text -> 0.5));
        assertThatThrownBy(() -> nanVector.search("books", "embedding", "sentence", "dog", 1, 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fixture-embedder");

        assertThat(fake.requests).isEmpty();
    }

    @Test
    void missingOrNullSourceFailsNamingTheHitId() {
        fake.respondWithHits(
                hit("a", 0.9, "the dog sat on the mat"),
                "{\"_id\":\"b\",\"_score\":0.8}");
        RerankedSemanticSearch search = search(scoringBy(text -> 0.5));

        assertThatThrownBy(() -> search.search("books", "embedding", "sentence",
                "a young dog", 2, 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'b'")
                .hasMessageContaining("_source");

        fake.respondWithHits("{\"_id\":\"c\",\"_score\":0.7,\"_source\":null}");
        assertThatThrownBy(() -> search.search("books", "embedding", "sentence",
                "a young dog", 1, 1))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'c'")
                .hasMessageContaining("_source");
    }

    @Test
    void emptyRecallReturnsEmptyUnmodifiableListWithoutCallingReranker() throws IOException {
        AtomicBoolean rerankerCalled = new AtomicBoolean(false);
        RerankedSemanticSearch search = search(scoring(texts -> {
            rerankerCalled.set(true);
            return List.of();
        }));

        List<RankedHit> hits = search.search("books", "embedding", "sentence",
                "a young dog", 2, 3);

        assertThat(hits).isEmpty();
        assertThat(rerankerCalled).isFalse();
        assertThatThrownBy(() -> hits.add(new RankedHit("a", "text", 0.5, 0.8)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void nullExcessNullElementOrNonFiniteRerankerScoresFailNamingProvider() {
        fake.respondWithHits(
                hit("a", 0.9, "the dog sat on the mat"),
                hit("b", 0.8, "the cat sat on the mat"),
                hit("c", 0.7, "the puppy played in the garden"));

        assertThatThrownBy(() -> search(scoring(texts -> null))
                .search("books", "embedding", "sentence", "a young dog", 2, 3))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fixture-reranker");

        assertThatThrownBy(() -> search(scoring(texts -> List.of(0.9, 0.5, 0.1, 0.0)))
                .search("books", "embedding", "sentence", "a young dog", 2, 3))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fixture-reranker")
                .hasMessageContaining("4 scores for 3");

        assertThatThrownBy(() -> search(scoring(texts -> Arrays.asList(0.9, null, 0.1)))
                .search("books", "embedding", "sentence", "a young dog", 2, 3))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fixture-reranker")
                .hasMessageContaining("'b'")
                .hasMessageContaining("index 1");

        assertThatThrownBy(() -> search(scoring(texts -> List.of(0.9, 0.1, Double.NaN)))
                .search("books", "embedding", "sentence", "a young dog", 2, 3))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fixture-reranker")
                .hasMessageContaining("'c'")
                .hasMessageContaining("index 2");
    }

    @Test
    void sourceMetadataStaysAlignedAcrossFullRerankReordering() throws IOException {
        Map<String, Object> sourceA = new LinkedHashMap<>();
        sourceA.put("sentence", "dog");
        sourceA.put("tag", "canine");
        sourceA.put("nullable", null);
        Map<String, Object> sourceB = new LinkedHashMap<>();
        sourceB.put("sentence", "cat");
        sourceB.put("tag", "feline");
        sourceB.put("nested", Map.of("rank", 2));
        Map<String, Object> sourceC = new LinkedHashMap<>();
        sourceC.put("sentence", "puppy");
        sourceC.put("tag", "young-canine");
        sourceC.put("revision", 9_007_199_254_740_993L);

        fake.respondWithHits(
                JSON.writeValueAsString(Map.of("_id", "a", "_score", 0.9, "_source", sourceA)),
                JSON.writeValueAsString(Map.of("_id", "b", "_score", 0.8, "_source", sourceB)),
                JSON.writeValueAsString(Map.of("_id", "c", "_score", 0.7, "_source", sourceC)));

        // Reorder [a, b, c] -> [c, a, b] and verify every hit keeps its own _source and kNN score.
        List<RankedHit> hits = search(scoringBy(text -> switch (text) {
            case "puppy" -> 0.95;
            case "dog" -> 0.50;
            default -> 0.10;
        })).search("books", "embedding", "sentence", "young dog", 3, 3);

        assertThat(hits).extracting(RankedHit::id).containsExactly("c", "a", "b");
        assertThat(hits.get(0).source()).isEqualTo(sourceC);
        assertThat(hits.get(0).knnScore()).isEqualTo(0.7);
        assertThat(hits.get(1).source()).isEqualTo(sourceA);
        assertThat(hits.get(1).knnScore()).isEqualTo(0.9);
        assertThat(hits.get(2).source()).isEqualTo(sourceB);
        assertThat(hits.get(2).knnScore()).isEqualTo(0.8);
        assertThatThrownBy(() -> hits.remove(0))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    // ---- fixtures ----

    private RerankedSemanticSearch search(RerankProvider reranker) {
        return new RerankedSemanticSearch(new OpenSearchSearch(baseUrl), embedder(), reranker);
    }

    /** A two-dimensional fixture embedder; the fake engine ignores the vector anyway. */
    private static EmbeddingProvider embedder() {
        return fixedEmbedder(new float[]{1f, 0f});
    }

    private static EmbeddingProvider fixedEmbedder(float[] vector) {
        return new EmbeddingProvider() {
            @Override
            public String providerId() {
                return "fixture-embedder";
            }

            @Override
            public int dimension() {
                return vector == null ? 0 : vector.length;
            }

            @Override
            public float[] embed(String text) {
                return vector;
            }
        };
    }

    private static RerankProvider scoringBy(Function<String, Double> textScore) {
        return scoring(texts -> {
            List<Double> scores = new ArrayList<>(texts.size());
            for (String text : texts) {
                scores.add(textScore.apply(text));
            }
            return scores;
        });
    }

    private static RerankProvider scoring(Function<List<String>, List<Double>> batchScore) {
        return new RerankProvider() {
            @Override
            public String providerId() {
                return "fixture-reranker";
            }

            @Override
            public List<Double> score(String query, List<String> texts) {
                return batchScore.apply(texts);
            }
        };
    }

    private static String hit(String id, double score, String sentence) {
        return "{\"_id\":\"" + id + "\",\"_score\":" + score
                + ",\"_source\":{\"sentence\":\"" + sentence + "\"}}";
    }

    /**
     * Fake engine: records requests and answers with pinned hit JSON fragments wrapped in a
     * {@code hits.hits} envelope.
     */
    private static final class FakeSearchHandler implements HttpHandler {

        private record RecordedRequest(String method, String path, String body) {
        }

        private final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
        private volatile String responseBody = "{\"hits\":{\"hits\":[]}}";

        private void respondWithHits(String... hits) {
            responseBody = "{\"hits\":{\"hits\":[" + String.join(",", hits) + "]}}";
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            requests.add(new RecordedRequest(exchange.getRequestMethod(),
                    exchange.getRequestURI().getPath(),
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            byte[] bytes = responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (var out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }
}
