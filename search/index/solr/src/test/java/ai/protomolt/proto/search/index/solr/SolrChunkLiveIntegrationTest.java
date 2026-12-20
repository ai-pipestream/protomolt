package ai.protomolt.proto.search.index.solr;

import static org.assertj.core.api.Assertions.assertThat;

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
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.SearchResponse;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.solr.SolrContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Live Testcontainers verification of Solr chunk schema generation ({@code BinaryField}
 * {@code _protomolt_chunk_evidence} and {@code DenseVectorField}), chunk indexing,
 * {@code {!knn}} and lexical {@code searchChunks} queries, and address-isolated plus
 * injection-safe {@code {!term}} stale-chunk cleanup when a segmentation digest changes.
 */
@Tag("integration")
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class SolrChunkLiveIntegrationTest {

    @Container
    static final SolrContainer SOLR = new SolrContainer(DockerImageName.parse("solr:latest")) {
        @Override
        protected void configure() {
            super.configure();
            setCommand("-Dsolr.zookeeper.server.enabled=true", "--host", "localhost");
        }
    }
            .withCollection("protomolt_chunks")
            .waitingFor(Wait.forHttp("/solr/admin/info/health?wt=json")
                    .forPort(8983).forStatusCode(200));

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    private static final String COLLECTION = "protomolt_chunks";
    private static final String VECTOR_FIELD = "chunk_vec";
    private static final String MODEL = "e5-base-fixture";
    // Embeds colons, double and single quotes, spaces, slashes, braces, and a boolean wildcard
    // clause so an unescaped delete-by-query would fail parsing or wipe out the bystander doc.
    private static final String DOC_ID =
            "urn:tenant:2026/corpus \"quoted\" 'single' {brace} doc/1 OR *:*";
    private static final String BYSTANDER_DOC_ID = "urn:tenant:2026/corpus/bystander-1";
    private static final String DIGEST_V1 = "1".repeat(64);
    private static final String DIGEST_V2 = "2".repeat(64);
    private static final String SIBLING_DIGEST = "9".repeat(64);
    private static final String BYSTANDER_DIGEST = "3".repeat(64);
    private static final String SCHEMA_SHA = "4".repeat(64);

    private static final String C0_V1 = "Cafe\u0301 \uD83E\uDDEA opening fjord sentence.";
    private static final String C1_V1 = "Obsoletezephyr middle sentence removed on reindex.";
    private static final String C2_V1 = "Legacyquasar closing sentence removed on reindex.";
    private static final String BODY_V1 = C0_V1 + " " + C1_V1 + " " + C2_V1;

    private static final String C0_V2 = "Updated \u4E2D\u6587 single authoritative nebula sentence.";
    private static final String SIBLING_TEXT = "Siblingarchive shared identifier sentence.";
    private static final String BYSTANDER_TEXT = "Bystander aurora borealis reference sentence.";

    private static String baseUrl;
    private static SolrSink sink;
    private static SolrSearch search;
    private static SolrChunkMapper chunkMapper;
    private static IndexMapping mapping;
    private static NodeAddress docAddress;
    private static NodeAddress siblingAddress;
    private static NodeAddress bystanderAddress;

    @BeforeAll
    static void setUp() {
        baseUrl = "http://" + SOLR.getHost() + ":" + SOLR.getSolrPort() + "/solr";
        sink = new SolrSink(baseUrl, HTTP);
        search = new SolrSearch(baseUrl, HTTP);
        chunkMapper = new SolrChunkMapper(new ProtoFieldMapperImpl(new DescriptorRegistry()));
        mapping = new IndexMapping(Document.getDescriptor().getFullName(), List.of(
                new IndexMapping.IndexedField("search_metadata.title", "title",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT)),
                new IndexMapping.IndexedField("search_metadata.body", "body",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT)),
                new IndexMapping.IndexedField("search_metadata.embedding_sets.vectors.values",
                        VECTOR_FIELD,
                        ResolvedFieldHint.builder(IndexFieldKind.VECTOR)
                                .vectorDims(4)
                                .vectorSimilarity(VectorSimilarity.COSINE)
                                .build())));
        docAddress = NodeAddress.newBuilder()
                .setAccountId("acct-solr")
                .setGraphId("intake:acct-solr")
                .setGraphAddressId("corpus/solr")
                .setDocId(DOC_ID)
                .build();
        siblingAddress = docAddress.toBuilder().setGraphAddressId("corpus/sibling").build();
        bystanderAddress = docAddress.toBuilder().setDocId(BYSTANDER_DOC_ID).build();
    }

    @Test
    @Order(1)
    void appliesChunkSchemaWithBinaryEvidenceFieldSourceKeyAndDenseVectorField() throws Exception {
        sink.ensureChunkSchema(COLLECTION, mapping, VECTOR_FIELD, 4, VectorSimilarity.COSINE);
        sink.ensureChunkSchema(COLLECTION, mapping, VECTOR_FIELD, 4, VectorSimilarity.COSINE);

        HttpResponse<String> response = HTTP.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/" + COLLECTION + "/schema/fields"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        JsonNode fields = JSON.readTree(response.body()).path("fields");
        Map<String, String> typesByName = new java.util.LinkedHashMap<>();
        for (JsonNode field : fields) {
            typesByName.put(field.path("name").asText(), field.path("type").asText());
        }
        assertThat(typesByName)
                .containsEntry(ChunkEvidences.EVIDENCE_FIELD, "binary")
                .containsEntry(ChunkEvidences.DOC_ID_FIELD, "string")
                .containsEntry(ChunkEvidences.SOURCE_KEY_FIELD, "string")
                .containsEntry(ChunkEvidences.CHUNK_ID_FIELD, "string")
                .containsEntry(ChunkEvidences.CHUNK_TEXT_FIELD, "text_general")
                .containsEntry(VECTOR_FIELD, "knn_vector_4_cosine");
    }

    @Test
    @Order(2)
    void indexesChunksAndDecodesStoredBinaryFieldEvidenceAcrossKnnAndLexicalSearch()
            throws Exception {
        Document v1 = buildThreeChunkCodePointDocument();
        Document sibling = buildSingleChunkCodePointDocument(
                DOC_ID, "Sibling Solr Doc", "https://corpus.example/sibling-doc-1",
                "seg-sibling", SIBLING_DIGEST, SIBLING_TEXT, 0.5f, 0f, 0f, 0.5f);
        Document bystander = buildSingleChunkCodePointDocument(
                BYSTANDER_DOC_ID, "Bystander Doc", "https://corpus.example/bystander",
                "seg-bystander", BYSTANDER_DIGEST, BYSTANDER_TEXT, 0f, 0f, 0f, 1f);

        sink.indexChunks(chunkMapper, new SolrChunkIndexRequest(
                COLLECTION, v1, mapping,
                ChunkProvenance.repository(docAddress, 11L, SCHEMA_SHA), true));
        sink.indexChunks(chunkMapper, new SolrChunkIndexRequest(
                COLLECTION, sibling, mapping,
                ChunkProvenance.repository(siblingAddress, 25L, SCHEMA_SHA), true));
        sink.indexChunks(chunkMapper, new SolrChunkIndexRequest(
                COLLECTION, bystander, mapping,
                ChunkProvenance.repository(bystanderAddress, 2L, SCHEMA_SHA), true));

        verifyRawBinaryFieldEvidence();

        SearchResponse knn = search.knnChunks(
                COLLECTION, VECTOR_FIELD, List.of(0f, 1f, 0f, 0f), 5, mapping);
        assertThat(knn.getHitsCount()).isEqualTo(5);
        SearchHit knnTop = knn.getHits(0);
        assertThat(knnTop.getDocId()).isEqualTo(DOC_ID);
        assertThat(knnTop.getChunkId()).isEqualTo(DOC_ID + "#" + DIGEST_V1.substring(0, 12) + "#1");
        assertThat(knnTop.getStoredOrThrow(ChunkEvidences.CHUNK_TEXT_FIELD).getStringValue())
                .isEqualTo(C1_V1);
        assertThat(knnTop.getChunkEvidence().getRevision()).isEqualTo(11L);

        SearchResponse lexical = search.searchChunks(
                COLLECTION, "chunk_text:Obsoletezephyr", 10, mapping);
        assertThat(lexical.getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactly(DOC_ID + "#" + DIGEST_V1.substring(0, 12) + "#1");

        SearchResponse reranked = search.rerankChunks(
                new SolrRerankQuery(COLLECTION, VECTOR_FIELD, "quasar", 2, 5),
                mapping,
                fixedQueryEmbedder(1f, 0f, 0f, 0f),
                keywordReranker("Legacyquasar"));
        assertThat(reranked.getHitsCount()).isEqualTo(2);
        assertThat(reranked.getHits(0).getChunkId())
                .isEqualTo(DOC_ID + "#" + DIGEST_V1.substring(0, 12) + "#2");
        assertThat(reranked.getHits(0).getRerankScore()).isEqualTo(0.99);
    }

    private static void verifyRawBinaryFieldEvidence() throws Exception {
        String sourceKey = ChunkEvidences.sourceKey(docAddress, DOC_ID);
        List<SolrHit> rawHits = search.select(
                COLLECTION, SolrSink.exactTermQuery(ChunkEvidences.SOURCE_KEY_FIELD, sourceKey), 10);
        assertThat(rawHits).hasSize(3);
        for (SolrHit rawHit : rawHits) {
            String rawDocId = (String) rawHit.fields().get(ChunkEvidences.DOC_ID_FIELD);
            String rawChunkId = (String) rawHit.fields().get(ChunkEvidences.CHUNK_ID_FIELD);
            ChunkEvidence decoded = ChunkEvidences.checkedForHit(
                    ChunkEvidences.decodeBase64(
                            rawHit.fields().get(ChunkEvidences.EVIDENCE_FIELD), rawHit.id()),
                    rawDocId,
                    rawChunkId);
            assertThat(decoded.getAddress()).isEqualTo(docAddress);
            assertThat(decoded.getRevision()).isEqualTo(11L);
            assertThat(decoded.getSchemaVersion()).isEqualTo(SCHEMA_SHA);
            assertThat(decoded.getSegmentationDigest()).isEqualTo(DIGEST_V1);
            assertThat(decoded.getOffsetUnit()).isEqualTo(OffsetUnit.OFFSET_UNIT_CODE_POINT);
            assertThat(decoded.getSourceFieldPath()).isEqualTo("search_metadata.body");
            assertThat(decoded.getSourceField()).isEqualTo("body");
            assertThat(decoded.getSourceUri()).isEqualTo("https://corpus.example/doc-1");
            String expectedText = String.valueOf(rawHit.fields().get(ChunkEvidences.CHUNK_TEXT_FIELD));
            assertThat(ChunkEvidences.sliceSpan(
                    BODY_V1, decoded.getOffsetUnit(), decoded.getStartOffset(), decoded.getEndOffset()))
                    .isEqualTo(expectedText);
        }
    }

    @Test
    @Order(3)
    void reindexingWithChangedDigestRemovesStaleChunksWhilePreservingSiblingAddressAndBystander()
            throws Exception {
        Document v2 = buildSingleChunkCodePointDocument(
                DOC_ID, "Solr Doc v2", "https://corpus.example/doc-1",
                "seg-v2", DIGEST_V2, C0_V2, 0.7f, 0.7f, 0f, 0f);

        sink.indexChunks(chunkMapper, new SolrChunkIndexRequest(
                COLLECTION, v2, mapping,
                ChunkProvenance.repository(docAddress, 12L, SCHEMA_SHA), true));
        // Indexing the same content again adds the same ids; the delete that follows the adds
        // in the same request must leave them in place.
        sink.indexChunks(chunkMapper, new SolrChunkIndexRequest(
                COLLECTION, v2, mapping,
                ChunkProvenance.repository(docAddress, 12L, SCHEMA_SHA), true));

        String expectedV2ChunkId = DOC_ID + "#" + DIGEST_V2.substring(0, 12) + "#0";
        String expectedSiblingChunkId = DOC_ID + "#" + SIBLING_DIGEST.substring(0, 12) + "#0";
        String expectedBystanderChunkId =
                BYSTANDER_DOC_ID + "#" + BYSTANDER_DIGEST.substring(0, 12) + "#0";

        assertThat(search.searchChunks(
                COLLECTION, "chunk_text:Obsoletezephyr", 10, mapping).getHitsList()).isEmpty();
        assertThat(search.searchChunks(
                COLLECTION, "chunk_text:Legacyquasar", 10, mapping).getHitsList()).isEmpty();
        assertThat(search.searchChunks(
                COLLECTION, "chunk_text:fjord", 10, mapping).getHitsList()).isEmpty();

        // Exact {!term} query for DOC_ID returns v2 AND the sibling address sharing DOC_ID!
        SearchResponse sharedDocChunks = search.searchChunks(
                COLLECTION, SolrSink.exactTermQuery(ChunkEvidences.DOC_ID_FIELD, DOC_ID), 10, mapping);
        assertThat(sharedDocChunks.getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactlyInAnyOrder(expectedV2ChunkId, expectedSiblingChunkId);
        SearchHit siblingHit = sharedDocChunks.getHitsList().stream()
                .filter(hit -> expectedSiblingChunkId.equals(hit.getChunkId()))
                .findFirst()
                .orElseThrow();
        assertThat(siblingHit.getChunkEvidence().getAddress()).isEqualTo(siblingAddress);
        assertThat(siblingHit.getChunkEvidence().getRevision()).isEqualTo(25L);

        // {!knn} query aimed directly at deleted chunk 2's vector returns zero v1 chunks.
        SearchResponse knnAfter = search.knnChunks(
                COLLECTION, VECTOR_FIELD, List.of(0f, 0f, 1f, 0f), 10, mapping);
        assertThat(knnAfter.getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactlyInAnyOrder(
                        expectedV2ChunkId, expectedSiblingChunkId, expectedBystanderChunkId);
    }

    @Test
    @Order(4)
    void zeroChunkReindexPreservesSiblingAndInjectionSafeDeleteByDocIdPreservesBystander()
            throws Exception {
        Document emptyDoc = Document.newBuilder()
                .setDocId(DOC_ID)
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle("Solr Doc Cleared")
                        .setSourceUri("https://corpus.example/doc-1"))
                .build();

        sink.indexChunks(chunkMapper, new SolrChunkIndexRequest(
                COLLECTION, emptyDoc, mapping,
                ChunkProvenance.repository(docAddress, 13L, SCHEMA_SHA), true));

        String expectedSiblingChunkId = DOC_ID + "#" + SIBLING_DIGEST.substring(0, 12) + "#0";
        String expectedBystanderChunkId =
                BYSTANDER_DOC_ID + "#" + BYSTANDER_DIGEST.substring(0, 12) + "#0";

        // Only docAddress was cleared; siblingAddress sharing DOC_ID remains intact.
        assertThat(search.searchChunks(
                COLLECTION, SolrSink.exactTermQuery(ChunkEvidences.DOC_ID_FIELD, DOC_ID), 10, mapping)
                .getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactly(expectedSiblingChunkId);

        // Live {!term f=_protomolt_doc_id} delete on DOC_ID (with colons, quotes, spaces,
        // slashes, {brace}, and "OR *:*") removes siblingAddress without touching bystander!
        sink.deleteChunksByDocId(COLLECTION, DOC_ID, true);
        assertThat(search.searchChunks(
                COLLECTION, SolrSink.exactTermQuery(ChunkEvidences.DOC_ID_FIELD, DOC_ID), 10, mapping)
                .getHitsList()).isEmpty();
        assertThat(search.knnChunks(
                COLLECTION, VECTOR_FIELD, List.of(1f, 0f, 0f, 0f), 10, mapping).getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactly(expectedBystanderChunkId);
    }

    private static Document buildThreeChunkCodePointDocument() {
        byte[] utf8 = BODY_V1.getBytes(StandardCharsets.UTF_8);
        int c0End = C0_V1.codePointCount(0, C0_V1.length());
        int c1Start = c0End + 1;
        int c1End = c1Start + C1_V1.codePointCount(0, C1_V1.length());
        int c2Start = c1End + 1;
        int c2End = BODY_V1.codePointCount(0, BODY_V1.length());

        Segmentation segmentation = Segmentation.newBuilder()
                .setSegmentationId("seg-cp-v1")
                .setContentDigest(DIGEST_V1)
                .setKind(SegmentationKind.SEGMENTATION_KIND_SENTENCE)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_CODE_POINT)
                .setSource(TextSource.newBuilder()
                        .setFieldPath("search_metadata.body")
                        .setBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                                .setUtf8Length(utf8.length)))
                .setLineage(Lineage.newBuilder()
                        .setProducerId("cp-chunker")
                        .setProducerVersion("1.0")
                        .setConfigId("cp-v1"))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-0").setOrdinal(0).setText(C0_V1)
                        .setStart(0).setEnd(c0End))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-1").setOrdinal(1).setText(C1_V1)
                        .setStart(c1Start).setEnd(c1End))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-2").setOrdinal(2).setText(C2_V1)
                        .setStart(c2Start).setEnd(c2End))
                .build();
        EmbeddingSet embeddings = EmbeddingSet.newBuilder()
                .setEmbeddingSetId("es-cp-v1")
                .setSegmentationId("seg-cp-v1")
                .setSegmentationDigest(DIGEST_V1)
                .setModel(MODEL)
                .setDimensions(4)
                .setSimilarity(Similarity.SIMILARITY_COSINE)
                .addVectors(vector("s-0", 1f, 0f, 0f, 0f))
                .addVectors(vector("s-1", 0f, 1f, 0f, 0f))
                .addVectors(vector("s-2", 0f, 0f, 1f, 0f))
                .build();
        return Document.newBuilder()
                .setDocId(DOC_ID)
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle("Solr Doc v1")
                        .setBody(BODY_V1)
                        .setSourceUri("https://corpus.example/doc-1")
                        .addSegmentations(segmentation)
                        .addEmbeddingSets(embeddings))
                .build();
    }

    private static Document buildSingleChunkCodePointDocument(
            String docId,
            String title,
            String sourceUri,
            String segmentationId,
            String digest,
            String bodyText,
            float... values) {
        byte[] utf8 = bodyText.getBytes(StandardCharsets.UTF_8);
        int cpEnd = bodyText.codePointCount(0, bodyText.length());
        Segmentation segmentation = Segmentation.newBuilder()
                .setSegmentationId(segmentationId)
                .setContentDigest(digest)
                .setKind(SegmentationKind.SEGMENTATION_KIND_SENTENCE)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_CODE_POINT)
                .setSource(TextSource.newBuilder()
                        .setFieldPath("search_metadata.body")
                        .setBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                                .setUtf8Length(utf8.length)))
                .setLineage(Lineage.newBuilder()
                        .setProducerId("cp-chunker")
                        .setProducerVersion("2.0")
                        .setConfigId("cp-v2"))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-0").setOrdinal(0).setText(bodyText)
                        .setStart(0).setEnd(cpEnd))
                .build();
        EmbeddingSet embeddings = EmbeddingSet.newBuilder()
                .setEmbeddingSetId("es-" + segmentationId)
                .setSegmentationId(segmentationId)
                .setSegmentationDigest(digest)
                .setModel(MODEL)
                .setDimensions(values.length)
                .setSimilarity(Similarity.SIMILARITY_COSINE)
                .addVectors(vector("s-0", values))
                .build();
        return Document.newBuilder()
                .setDocId(docId)
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle(title)
                        .setBody(bodyText)
                        .setSourceUri(sourceUri)
                        .addSegmentations(segmentation)
                        .addEmbeddingSets(embeddings))
                .build();
    }

    private static SegmentVector vector(String segmentId, float... values) {
        SegmentVector.Builder builder = SegmentVector.newBuilder().setSegmentId(segmentId);
        for (float value : values) {
            builder.addValues(value);
        }
        return builder.build();
    }

    private static EmbeddingProvider fixedQueryEmbedder(float... queryVector) {
        return new EmbeddingProvider() {
            @Override
            public String providerId() {
                return "fixed-solr-live-fixture";
            }

            @Override
            public int dimension() {
                return queryVector.length;
            }

            @Override
            public float[] embed(String text) {
                return queryVector.clone();
            }
        };
    }

    private static RerankProvider keywordReranker(String needle) {
        return new RerankProvider() {
            @Override
            public String providerId() {
                return "keyword-solr-live-fixture";
            }

            @Override
            public List<Double> score(String query, List<String> texts) {
                return texts.stream().map(text -> text.contains(needle) ? 0.99 : 0.05).toList();
            }
        };
    }
}
