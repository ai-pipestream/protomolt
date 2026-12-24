package ai.protomolt.proto.search.index.solr;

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
import ai.protomolt.proto.search.index.spi.UpgradeThenCloseServer;
import ai.protomolt.proto.search.index.spi.VectorSimilarity;
import ai.protomolt.proto.search.rerank.RerankProvider;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.SearchResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SolrChunkSearchTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String SEG_DIGEST = "e".repeat(64);
    private static final String SCHEMA_SHA = "f".repeat(64);
    private static final String SOURCE =
            "Cafe\u0301 \uD83E\uDDEA opening sentence. Target \u4E2D\u6587 needle span.";

    private HttpServer server;
    private String baseUrl;
    private volatile String responseBody = "{\"response\":{\"docs\":[]}}";

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/solr/", exchange -> {
            byte[] bytes = responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (var out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        baseUrl = "http://localhost:" + server.getAddress().getPort() + "/solr";
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void hitsAreNotLostToAnUpgradeOfTheConnection() throws IOException {
        try (var solr = new UpgradeThenCloseServer(
                        "{\"response\":{\"docs\":[{\"id\":\"doc-1\",\"score\":0.5}]}}");
                HttpClient shared = HttpClient.newHttpClient();
                SolrSearch search = new SolrSearch(solr.baseUrl());
                SolrSearch searchOverSharedClient = new SolrSearch(solr.baseUrl(), shared)) {
            assertThat(search.select("books", "*:*", 1))
                    .singleElement().extracting(SolrHit::id).isEqualTo("doc-1");
            assertThat(searchOverSharedClient.select("books", "*:*", 1))
                    .singleElement().extracting(SolrHit::id).isEqualTo("doc-1");
        }
    }

    @Test
    void solrChunkSchemaMapperRecallAndRerankingPreserveCodePointOffsetsAndProvenance()
            throws Exception {
        String c0 = "Cafe\u0301 \uD83E\uDDEA opening sentence.";
        String c1 = "Target \u4E2D\u6587 needle span.";
        int cp0End = c0.codePointCount(0, c0.length());
        int cp1Start = cp0End + 1;
        int cp1End = SOURCE.codePointCount(0, SOURCE.length());

        Document doc = buildMultilingualDocument(c0, c1, cp0End, cp1Start, cp1End);
        NodeAddress address = NodeAddress.newBuilder()
                .setAccountId("acct-s").setGraphId("intake:acct-s")
                .setGraphAddressId("ds-s").setDocId("solr-doc-9")
                .build();
        ChunkProvenance provenance = ChunkProvenance.repository(address, 12L, SCHEMA_SHA);
        IndexMapping mapping = multilingualMapping();

        SolrSchemaGenerator.SolrSchema schema = new SolrSchemaGenerator()
                .generateChunkSchema(mapping, "embedding", 2, VectorSimilarity.COSINE);
        assertThat(schema.fields()).extracting(f -> f.get("name"))
                .contains(
                        ChunkEvidences.DOC_ID_FIELD,
                        ChunkEvidences.SOURCE_KEY_FIELD,
                        ChunkEvidences.CHUNK_ID_FIELD,
                        ChunkEvidences.EVIDENCE_FIELD,
                        ChunkEvidences.CHUNK_TEXT_FIELD,
                        "embedding");

        SolrChunkMapper mapper =
                new SolrChunkMapper(new ProtoFieldMapperImpl(new DescriptorRegistry()));
        List<Map<String, Object>> chunkDocs = mapper.mapChunks(doc, mapping, provenance);
        assertThat(chunkDocs).hasSize(2);
        assertMultiAddressIsolation(mapper, doc, mapping, address, chunkDocs);

        List<Map<String, Object>> wireDocs = new ArrayList<>();
        double[] scores = {0.91, 0.64};
        for (int i = 0; i < chunkDocs.size(); i++) {
            Map<String, Object> wire = new LinkedHashMap<>(chunkDocs.get(i));
            // Simulate Solr stock text_general returning single-element lists.
            wire.put("title", List.of(wire.get("title")));
            wire.put("score", scores[i]);
            wireDocs.add(wire);
        }
        responseBody = JSON.writeValueAsString(Map.of("response", Map.of("docs", wireDocs)));

        try (SolrSearch solr = new SolrSearch(baseUrl)) {
            SearchResponse recalled =
                    solr.knnChunks("protomolt", "embedding", List.of(1f, 0f), 2, mapping);
            assertThat(recalled.getHitsCount()).isEqualTo(2);
            assertThat(recalled.getHits(0).hasRerankScore()).isFalse();
            assertThat(recalled.getHits(0).getEngineScore()).isEqualTo(0.91);

            SearchResponse lexical =
                    solr.searchChunks("protomolt", "chunk_text:needle", 2, mapping);
            assertThat(lexical.getHitsCount()).isEqualTo(2);
            assertThat(lexical.getHits(0).getDocId()).isEqualTo("solr-doc-9");
            assertThat(lexical.getHits(0).hasChunkEvidence()).isTrue();

            SearchResponse reranked = solr.rerankChunks(
                    new SolrRerankQuery("protomolt", "embedding", "needle", 2, 2),
                    mapping,
                    fixedEmbedder(),
                    needleFirstReranker());
            SearchHit top = reranked.getHits(0);
            assertThat(top.getDocId()).isEqualTo("solr-doc-9");
            assertThat(top.getChunkId()).isEqualTo("solr-doc-9#eeeeeeeeeeee#1");
            assertThat(top.getEngineScore()).isEqualTo(0.64);
            assertThat(top.getRerankScore()).isEqualTo(0.99);
            assertThat(top.getScore()).isEqualTo(0.99f);
            assertThat(top.getStoredOrThrow("title").getStringValue())
                    .isEqualTo("Solr Multilingual");
            assertThat(top.getStoredOrThrow("chunk_text").getStringValue()).isEqualTo(c1);
            assertThat(top.getStoredMap())
                    .doesNotContainKeys(
                            ChunkEvidences.EVIDENCE_FIELD,
                            ChunkEvidences.DOC_ID_FIELD,
                            ChunkEvidences.SOURCE_KEY_FIELD,
                            ChunkEvidences.CHUNK_ID_FIELD);

            var evidence = top.getChunkEvidence();
            assertThat(evidence.getOffsetUnit()).isEqualTo(OffsetUnit.OFFSET_UNIT_CODE_POINT);
            assertThat(evidence.getStartOffset()).isEqualTo(cp1Start);
            assertThat(evidence.getEndOffset()).isEqualTo(cp1End);
            assertThat(evidence.getRevision()).isEqualTo(12L);
            assertThat(evidence.getSchemaVersion()).isEqualTo(SCHEMA_SHA);
            assertThat(evidence.getSourceUri()).isEqualTo("https://corpus.example/solr-doc-9");
            assertThat(evidence.getAddress()).isEqualTo(address);
            assertThat(ChunkEvidences.sliceSpan(
                    SOURCE,
                    evidence.getOffsetUnit(),
                    evidence.getStartOffset(),
                    evidence.getEndOffset())).isEqualTo(c1);
        }
    }

    private static Document buildMultilingualDocument(
            String c0, String c1, int cp0End, int cp1Start, int cp1End) {
        byte[] utf8 = SOURCE.getBytes(StandardCharsets.UTF_8);
        Segmentation segmentation = Segmentation.newBuilder()
                .setSegmentationId("seg-cp")
                .setContentDigest(SEG_DIGEST)
                .setKind(SegmentationKind.SEGMENTATION_KIND_SENTENCE)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_CODE_POINT)
                .setSource(TextSource.newBuilder()
                        .setFieldPath("search_metadata.body")
                        .setBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                                .setUtf8Length(utf8.length)))
                .setLineage(Lineage.newBuilder()
                        .setProducerId("python-chunker")
                        .setProducerVersion("3.2")
                        .setConfigId("cp-window"))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-0").setOrdinal(0).setText(c0)
                        .setStart(0).setEnd(cp0End))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-1").setOrdinal(1).setText(c1)
                        .setStart(cp1Start).setEnd(cp1End))
                .build();
        EmbeddingSet embeddings = EmbeddingSet.newBuilder()
                .setEmbeddingSetId("es-1")
                .setSegmentationId("seg-cp")
                .setSegmentationDigest(SEG_DIGEST)
                .setModel("e5-base")
                .setDimensions(2)
                .setSimilarity(Similarity.SIMILARITY_COSINE)
                .addVectors(SegmentVector.newBuilder().setSegmentId("s-0").addValues(0.95f).addValues(0.05f))
                .addVectors(SegmentVector.newBuilder().setSegmentId("s-1").addValues(0.65f).addValues(0.35f))
                .build();
        return Document.newBuilder()
                .setDocId("solr-doc-9")
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle("Solr Multilingual")
                        .setBody(SOURCE)
                        .setSourceUri("https://corpus.example/solr-doc-9")
                        .addSegmentations(segmentation)
                        .addEmbeddingSets(embeddings))
                .build();
    }

    private static IndexMapping multilingualMapping() {
        return new IndexMapping(Document.getDescriptor().getFullName(), List.of(
                new IndexMapping.IndexedField("search_metadata.title", "title",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT)),
                new IndexMapping.IndexedField("search_metadata.body", "body",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT)),
                new IndexMapping.IndexedField("search_metadata.embedding_sets.vectors.values",
                        "embedding",
                        ResolvedFieldHint.builder(IndexFieldKind.VECTOR).vectorDims(2).build())));
    }

    private static void assertMultiAddressIsolation(
            SolrChunkMapper mapper,
            Document doc,
            IndexMapping mapping,
            NodeAddress address,
            List<Map<String, Object>> chunkDocs) throws Exception {
        var other = address.toBuilder().setGraphAddressId("another-source").build();
        var index = new LinkedHashMap<Object, Map<String, Object>>();
        chunkDocs.forEach(row -> index.put(row.get("id"), row));
        mapper.mapChunks(doc, mapping, ChunkProvenance.repository(other, 20L, SCHEMA_SHA))
                .forEach(row -> index.put(row.get("id"), row));
        mapper.mapChunks(doc, mapping, ChunkProvenance.repository(address, 21L, SCHEMA_SHA))
                .forEach(row -> index.put(row.get("id"), row));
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
    void solrDocumentHitsNeverFabricateChunkOrRepositoryLineage() throws Exception {
        IndexMapping mapping = new IndexMapping("test.Book", List.of(
                new IndexMapping.IndexedField("title", "title",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT)),
                new IndexMapping.IndexedField("rank", "rank",
                        ResolvedFieldHint.of(IndexFieldKind.INT64))));
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("id", "book-1");
        doc.put("score", 0.75);
        doc.put("title", List.of("The Silent Library"));
        doc.put("rank", 42L);
        doc.put("chunk_id", "untrusted-chunk");
        doc.put("revision", 99L);
        responseBody = JSON.writeValueAsString(Map.of("response", Map.of("docs", List.of(doc))));

        try (SolrSearch solr = new SolrSearch(baseUrl)) {
            SearchHit hit =
                    solr.knn("protomolt", "embedding", List.of(1f, 0f), 1, mapping).getHits(0);
            assertThat(hit.getDocId()).isEqualTo("book-1");
            assertThat(hit.getChunkId()).isEmpty();
            assertThat(hit.hasChunkEvidence()).isFalse();
            assertThat(hit.getEngineScore()).isEqualTo(0.75);
            assertThat(hit.hasRerankScore()).isFalse();
            assertThat(hit.getStoredOrThrow("title").getStringValue())
                    .isEqualTo("The Silent Library");
            assertThat(hit.getStoredOrThrow("rank").getInt64Value()).isEqualTo(42L);

            assertThatThrownBy(() ->
                    solr.knnChunks("protomolt", "embedding", List.of(1f, 0f), 1, mapping))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining(ChunkEvidences.DOC_ID_FIELD);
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

    private static RerankProvider needleFirstReranker() {
        return new RerankProvider() {
            @Override
            public String providerId() {
                return "needle-reranker";
            }

            @Override
            public List<Double> score(String query, List<String> texts) {
                return texts.stream().map(t -> t.contains("needle") ? 0.99 : 0.05).toList();
            }
        };
    }
}
