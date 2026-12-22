package ai.protomolt.proto.search.index.opensearch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.mapper.ProtoFieldMapperImpl;
import ai.protomolt.proto.repo.semantic.v1.EmbeddingSet;
import ai.protomolt.proto.repo.semantic.v1.Lineage;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.Segment;
import ai.protomolt.proto.repo.semantic.v1.SegmentVector;
import ai.protomolt.proto.repo.semantic.v1.Segmentation;
import ai.protomolt.proto.repo.semantic.v1.SegmentationKind;
import ai.protomolt.proto.repo.semantic.v1.Similarity;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.repo.semantic.v1.TextSource;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.ChunkProvenance;
import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.ResolvedFieldHint;
import ai.protomolt.proto.search.index.spi.VectorSimilarity;
import ai.protomolt.proto.search.rerank.RerankProvider;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.SearchResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OpenSearchChunkSearchTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String SEG_DIGEST = "c".repeat(64);
    private static final String SCHEMA_SHA = "d".repeat(64);
    private static final String BODY =
            "Intro \uD83E\uDDEA first chunk. Second \uD83D\uDC68\u200D\uD83D\uDC69\u200D\uD83D\uDC67\u200D\uD83D\uDC66 puppy span!";

    private HttpServer server;
    private String baseUrl;
    private volatile String responseBody = "{\"hits\":{\"hits\":[]}}";

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/", exchange -> {
            byte[] bytes = responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (var out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        baseUrl = "http://localhost:" + server.getAddress().getPort();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void chunkMapperRecallAndRerankingPreserveExactUtf8SpansProvenanceAndSeparateScores()
            throws Exception {
        String c0Text = "Intro \uD83E\uDDEA first chunk.";
        String c1Text = "Second \uD83D\uDC68\u200D\uD83D\uDC69\u200D\uD83D\uDC67\u200D\uD83D\uDC66 puppy span!";
        int c0End = c0Text.getBytes(StandardCharsets.UTF_8).length;
        int c1Start = c0End + 1;
        int c1End = BODY.getBytes(StandardCharsets.UTF_8).length;

        Document doc = buildUnicodeDocument(c0Text, c1Text, c0End, c1Start, c1End);
        NodeAddress address = NodeAddress.newBuilder()
                .setAccountId("acct").setGraphId("intake:acct")
                .setGraphAddressId("ds").setDocId("doc-os-1")
                .build();
        ChunkProvenance provenance = ChunkProvenance.repository(address, 5L, SCHEMA_SHA);
        IndexMapping mapping = unicodeMapping();

        Map<String, Object> generated = new OpenSearchMappingGenerator()
                .generateChunkMappings(mapping, "chunk_vec", 2, VectorSimilarity.COSINE);
        @SuppressWarnings("unchecked")
        Map<String, Object> props = (Map<String, Object>) generated.get("properties");
        assertThat(props).containsKeys(
                ChunkEvidences.DOC_ID_FIELD,
                ChunkEvidences.SOURCE_KEY_FIELD,
                ChunkEvidences.CHUNK_ID_FIELD,
                ChunkEvidences.EVIDENCE_FIELD,
                ChunkEvidences.CHUNK_TEXT_FIELD,
                "chunk_vec");

        OpenSearchChunkMapper chunkMapper =
                new OpenSearchChunkMapper(new ProtoFieldMapperImpl(new DescriptorRegistry()));
        Map<String, Map<String, Object>> mapped =
                chunkMapper.mapChunks(doc, mapping, provenance);
        assertThat(mapped).hasSize(2);
        assertMultiAddressIsolation(chunkMapper, doc, mapping, address, mapped);

        List<String> hitJson = new ArrayList<>();
        double[] engineScores = {0.88, 0.72};
        int idx = 0;
        for (var entry : mapped.entrySet()) {
            hitJson.add(JSON.writeValueAsString(Map.of(
                    "_id", entry.getKey(),
                    "_score", engineScores[idx++],
                    "_source", entry.getValue())));
        }
        responseBody = "{\"hits\":{\"hits\":[" + String.join(",", hitJson) + "]}}";

        try (OpenSearchSearch engine = new OpenSearchSearch(baseUrl)) {
            SearchResponse recalled =
                    engine.knnChunks("chunks", "chunk_vec", List.of(1f, 0f), 2, mapping);
            assertThat(recalled.getHitsCount()).isEqualTo(2);
            assertThat(recalled.getHits(0).hasRerankScore()).isFalse();
            assertThat(recalled.getHits(0).getEngineScore()).isEqualTo(0.88);

            SearchResponse lexical =
                    engine.searchChunks("chunks", ChunkEvidences.CHUNK_TEXT_FIELD, "puppy", 2, mapping);
            assertThat(lexical.getHitsCount()).isEqualTo(2);
            assertThat(lexical.getHits(0).getDocId()).isEqualTo("doc-os-1");
            assertThat(lexical.getHits(0).hasChunkEvidence()).isTrue();

            RerankedSemanticSearch reranked = new RerankedSemanticSearch(
                    engine, fixedEmbedder(), puppyFirstReranker());
            SearchResponse response = reranked.searchChunks(
                    new OpenSearchChunkQuery("chunks", "chunk_vec", "puppy", 2, 2), mapping);

            SearchHit top = response.getHits(0);
            assertThat(top.getDocId()).isEqualTo("doc-os-1");
            assertThat(top.getChunkId()).isEqualTo("doc-os-1#cccccccccccc#1");
            assertThat(top.getEngineScore()).isEqualTo(0.72);
            assertThat(top.hasRerankScore()).isTrue();
            assertThat(top.getRerankScore()).isEqualTo(0.97);
            assertThat(top.getScore()).isEqualTo(0.97f);
            assertThat(top.getStoredMap())
                    .doesNotContainKeys(
                            ChunkEvidences.EVIDENCE_FIELD,
                            ChunkEvidences.DOC_ID_FIELD,
                            ChunkEvidences.SOURCE_KEY_FIELD,
                            ChunkEvidences.CHUNK_ID_FIELD)
                    .containsKeys("title", "body", "chunk_text");
            assertThat(top.getStoredOrThrow("chunk_text").getStringValue()).isEqualTo(c1Text);

            var evidence = top.getChunkEvidence();
            assertThat(evidence.getOffsetUnit()).isEqualTo(OffsetUnit.OFFSET_UNIT_UTF8_BYTE);
            assertThat(evidence.getStartOffset()).isEqualTo(c1Start);
            assertThat(evidence.getEndOffset()).isEqualTo(c1End);
            assertThat(evidence.getSourceFieldPath()).isEqualTo("search_metadata.body");
            assertThat(evidence.getSourceField()).isEqualTo("body");
            assertThat(evidence.getSourceUri()).isEqualTo("s3://corpus/unicode.md");
            assertThat(evidence.getRevision()).isEqualTo(5L);
            assertThat(evidence.getSchemaVersion()).isEqualTo(SCHEMA_SHA);
            assertThat(evidence.getAddress()).isEqualTo(address);
            assertThat(evidence.getSegmentationId()).isEqualTo("seg-utf8");
            assertThat(ChunkEvidences.sliceSpan(
                    BODY,
                    evidence.getOffsetUnit(),
                    evidence.getStartOffset(),
                    evidence.getEndOffset())).isEqualTo(c1Text);
        }
    }

    private static Document buildUnicodeDocument(
            String c0Text, String c1Text, int c0End, int c1Start, int c1End) {
        byte[] utf8 = BODY.getBytes(StandardCharsets.UTF_8);
        Segmentation segmentation = Segmentation.newBuilder()
                .setSegmentationId("seg-utf8")
                .setContentDigest(SEG_DIGEST)
                .setKind(SegmentationKind.SEGMENTATION_KIND_SENTENCE)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                .setSource(TextSource.newBuilder()
                        .setFieldPath("search_metadata.body")
                        .setBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                                .setUtf8Length(utf8.length)))
                .setLineage(Lineage.newBuilder()
                        .setProducerId("sentence-chunker")
                        .setProducerVersion("1.0")
                        .setConfigId("policy-1"))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-0").setOrdinal(0).setText(c0Text)
                        .setStart(0).setEnd(c0End))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-1").setOrdinal(1).setText(c1Text)
                        .setStart(c1Start).setEnd(c1End))
                .build();
        EmbeddingSet embeddings = EmbeddingSet.newBuilder()
                .setEmbeddingSetId("es-1")
                .setSegmentationId("seg-utf8")
                .setSegmentationDigest(SEG_DIGEST)
                .setModel("bge-small")
                .setDimensions(2)
                .setSimilarity(Similarity.SIMILARITY_COSINE)
                .addVectors(SegmentVector.newBuilder().setSegmentId("s-0").addValues(0.9f).addValues(0.1f))
                .addVectors(SegmentVector.newBuilder().setSegmentId("s-1").addValues(0.7f).addValues(0.3f))
                .build();
        return Document.newBuilder()
                .setDocId("doc-os-1")
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle("Unicode Guide")
                        .setBody(BODY)
                        .setSourceUri("s3://corpus/unicode.md")
                        .addSegmentations(segmentation)
                        .addEmbeddingSets(embeddings))
                .build();
    }

    private static IndexMapping unicodeMapping() {
        return new IndexMapping(Document.getDescriptor().getFullName(), List.of(
                new IndexMapping.IndexedField("search_metadata.title", "title",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT)),
                new IndexMapping.IndexedField("search_metadata.body", "body",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT)),
                new IndexMapping.IndexedField("search_metadata.embedding_sets.vectors.values",
                        "chunk_vec",
                        ResolvedFieldHint.builder(IndexFieldKind.VECTOR).vectorDims(2).build())));
    }

    private static void assertMultiAddressIsolation(
            OpenSearchChunkMapper chunkMapper,
            Document doc,
            IndexMapping mapping,
            NodeAddress address,
            Map<String, Map<String, Object>> mapped) throws Exception {
        var other = address.toBuilder().setGraphAddressId("another-source").build();
        var index = new LinkedHashMap<>(mapped);
        index.putAll(chunkMapper.mapChunks(doc, mapping, ChunkProvenance.repository(other, 20L, SCHEMA_SHA)));
        index.putAll(chunkMapper.mapChunks(doc, mapping, ChunkProvenance.repository(address, 21L, SCHEMA_SHA)));
        assertThat(index).hasSize(4);
        var sources = new ArrayList<NodeAddress>();
        for (var entry : index.entrySet()) {
            var stored = ChunkEvidences.decodeBase64(
                    entry.getValue().get(ChunkEvidences.EVIDENCE_FIELD),
                    entry.getKey().toString());
            sources.add(stored.getAddress());
            assertThat(stored.getRevision()).isEqualTo(stored.getAddress().equals(other) ? 20L : 21L);
        }
        assertThat(sources).containsExactlyInAnyOrder(address, address, other, other);
    }

    @Test
    void chunkSearchRefusesMissingOrMalformedEvidenceWhileDocumentSearchStaysUnfabricated()
            throws Exception {
        IndexMapping mapping = new IndexMapping("test.Doc", List.of(
                new IndexMapping.IndexedField("title", "title",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT))));
        Map<String, Object> plainDoc = new LinkedHashMap<>();
        plainDoc.put("title", "Plain Document");
        plainDoc.put("chunk_id", "untrusted-user-field");
        plainDoc.put("lineage", Map.of("revision", 99));
        responseBody = "{\"hits\":{\"hits\":["
                + JSON.writeValueAsString(Map.of("_id", "plain-1", "_score", 0.5, "_source", plainDoc))
                + "]}}";

        try (OpenSearchSearch engine = new OpenSearchSearch(baseUrl)) {
            SearchHit docHit =
                    engine.knn("docs", "vec", List.of(1f), 1, mapping).getHits(0);
            assertThat(docHit.getDocId()).isEqualTo("plain-1");
            assertThat(docHit.getChunkId()).isEmpty();
            assertThat(docHit.hasChunkEvidence()).isFalse();

            assertThatThrownBy(() -> engine.knnChunks("docs", "vec", List.of(1f), 1, mapping))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining(ChunkEvidences.DOC_ID_FIELD);

            Map<String, Object> corruptChunk = new LinkedHashMap<>();
            corruptChunk.put(ChunkEvidences.DOC_ID_FIELD, "plain-1");
            corruptChunk.put(ChunkEvidences.CHUNK_ID_FIELD, "plain-1#0");
            corruptChunk.put(ChunkEvidences.EVIDENCE_FIELD, "not-valid-base64!!!");
            responseBody = "{\"hits\":{\"hits\":["
                    + JSON.writeValueAsString(
                            Map.of("_id", "plain-1#0", "_score", 0.5, "_source", corruptChunk))
                    + "]}}";
            assertThatThrownBy(() -> engine.knnChunks("docs", "vec", List.of(1f), 1, mapping))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining(ChunkEvidences.EVIDENCE_FIELD);
        }
    }

    private static EmbeddingProvider fixedEmbedder() {
        return new EmbeddingProvider() {
            @Override
            public String providerId() {
                return "fixed";
            }

            @Override
            public int dimension() {
                return 2;
            }

            @Override
            public float[] embed(String text) {
                return new float[] {1f, 0f};
            }
        };
    }

    private static RerankProvider puppyFirstReranker() {
        return new RerankProvider() {
            @Override
            public String providerId() {
                return "puppy-reranker";
            }

            @Override
            public List<Double> score(String query, List<String> texts) {
                return texts.stream().map(t -> t.contains("puppy") ? 0.97 : 0.12).toList();
            }
        };
    }
}
