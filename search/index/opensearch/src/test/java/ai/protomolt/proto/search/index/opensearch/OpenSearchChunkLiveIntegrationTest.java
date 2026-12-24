package ai.protomolt.proto.search.index.opensearch;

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
import ai.protomolt.proto.search.index.spi.EngineHttpRequests;
import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.ResolvedFieldHint;
import ai.protomolt.proto.search.index.spi.VectorSimilarity;
import ai.protomolt.proto.search.rerank.RerankProvider;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.SearchResponse;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.opensearch.testcontainers.OpenSearchContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Live Testcontainers verification of OpenSearch chunk indexing, binary {@link ChunkEvidence}
 * round-tripping, lexical and kNN chunk queries, and address-isolated stale-chunk cleanup when
 * a document's segmentation digest and segment count change.
 */
@Tag("integration")
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OpenSearchChunkLiveIntegrationTest {

    @Container
    static final OpenSearchContainer<?> OPENSEARCH = new OpenSearchContainer<>(
            DockerImageName.parse(System.getProperty(
                    "protomolt.test.opensearch.image", "opensearchproject/opensearch:3.10.1")));

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    private static final String VECTOR_FIELD = "chunk_vec";
    private static final String MODEL = "bge-small-fixture";
    private static final String DOC_ID = "urn:protomolt:corpus/alpha/2026:doc-1";
    private static final String BYSTANDER_DOC_ID = "urn:protomolt:corpus/alpha/2026:bystander";
    private static final String DIGEST_V1 = "a".repeat(64);
    private static final String DIGEST_V2 = "b".repeat(64);
    private static final String SIBLING_DIGEST = "e".repeat(64);
    private static final String BYSTANDER_DIGEST = "c".repeat(64);
    private static final String SCHEMA_SHA = "d".repeat(64);

    private static final String C0_V1 = "Alpha \uD83E\uDDEA opening glacier paragraph.";
    private static final String C1_V1 = "Obsoletezephyr middle paragraph removed later.";
    private static final String C2_V1 = "Legacyquasar closing paragraph removed later.";
    private static final String BODY_V1 = C0_V1 + " " + C1_V1 + " " + C2_V1;

    private static final String C0_V2 = "Revised \uD83D\uDE80 single authoritative volcano paragraph.";
    private static final String SIBLING_TEXT = "Siblingarchive shared identifier chunk.";
    private static final String BYSTANDER_TEXT = "Bystander coral reef reference chunk.";

    private static String base;
    private static String index;
    private static OpenSearchSink sink;
    private static OpenSearchSearch search;
    private static OpenSearchChunkMapper chunkMapper;
    private static IndexMapping mapping;
    private static NodeAddress docAddress;
    private static NodeAddress siblingAddress;
    private static NodeAddress bystanderAddress;

    @BeforeAll
    static void setUp() {
        base = OPENSEARCH.getHttpHostAddress();
        index = "it-chunks-" + UUID.randomUUID().toString().substring(0, 12);
        sink = new OpenSearchSink(base, HTTP);
        search = new OpenSearchSearch(base, HTTP);
        chunkMapper = new OpenSearchChunkMapper(new ProtoFieldMapperImpl(new DescriptorRegistry()));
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
                .setAccountId("acct-live")
                .setGraphId("intake:acct-live")
                .setGraphAddressId("corpus/alpha")
                .setDocId(DOC_ID)
                .build();
        // Shares the exact same DOC_ID under a distinct graph_address_id coordinate.
        siblingAddress = docAddress.toBuilder().setGraphAddressId("corpus/sibling").build();
        bystanderAddress = docAddress.toBuilder().setDocId(BYSTANDER_DOC_ID).build();
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (index != null) {
            HTTP.send(EngineHttpRequests.newBuilder(URI.create(base + "/" + index))
                    .DELETE().build(), HttpResponse.BodyHandlers.discarding());
        }
    }

    @Test
    @Order(1)
    void createsChunkIndexAndRoundTripsEvidenceAcrossKnnLexicalAndRerankedSearch() throws Exception {
        assertThat(sink.ensureChunkIndex(index, mapping, VECTOR_FIELD, 4, VectorSimilarity.COSINE))
                .isTrue();
        assertThat(sink.ensureChunkIndex(index, mapping, VECTOR_FIELD, 4, VectorSimilarity.COSINE))
                .isFalse();

        Document v1 = buildThreeChunkV1Document();
        Document sibling = buildSingleChunkDocument(
                DOC_ID, "Sibling Guide", "s3://corpus/sibling/doc-1.md",
                "seg-sibling", SIBLING_DIGEST, SIBLING_TEXT, 0.5f, 0f, 0f, 0.5f);
        Document bystander = buildSingleChunkDocument(
                BYSTANDER_DOC_ID, "Bystander Guide", "s3://corpus/bystander.md",
                "seg-bystander", BYSTANDER_DIGEST, BYSTANDER_TEXT, 0f, 0f, 0f, 1f);

        sink.indexChunks(chunkMapper, new OpenSearchChunkIndexRequest(
                index, v1, mapping, ChunkProvenance.repository(docAddress, 5L, SCHEMA_SHA), true));
        sink.indexChunks(chunkMapper, new OpenSearchChunkIndexRequest(
                index, sibling, mapping,
                ChunkProvenance.repository(siblingAddress, 20L, SCHEMA_SHA), true));
        sink.indexChunks(chunkMapper, new OpenSearchChunkIndexRequest(
                index, bystander, mapping,
                ChunkProvenance.repository(bystanderAddress, 1L, SCHEMA_SHA), true));

        verifyRawSourceEvidence();

        SearchResponse knn = search.knnChunks(
                index, VECTOR_FIELD, List.of(0f, 1f, 0f, 0f), 5, mapping);
        assertThat(knn.getHitsCount()).isEqualTo(5);
        SearchHit knnTop = knn.getHits(0);
        assertThat(knnTop.getDocId()).isEqualTo(DOC_ID);
        assertThat(knnTop.getChunkId()).isEqualTo(DOC_ID + "#" + DIGEST_V1.substring(0, 12) + "#1");
        assertThat(knnTop.getStoredOrThrow(ChunkEvidences.CHUNK_TEXT_FIELD).getStringValue())
                .isEqualTo(C1_V1);
        assertThat(knnTop.getChunkEvidence().getRevision()).isEqualTo(5L);

        SearchResponse lexical = search.searchChunks(
                index, ChunkEvidences.CHUNK_TEXT_FIELD, "Obsoletezephyr", 10, mapping);
        assertThat(lexical.getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactly(DOC_ID + "#" + DIGEST_V1.substring(0, 12) + "#1");

        RerankedSemanticSearch reranked = new RerankedSemanticSearch(
                search, fixedQueryEmbedder(1f, 0f, 0f, 0f), keywordReranker("Legacyquasar"));
        SearchResponse rerankedHits = reranked.searchChunks(
                new OpenSearchChunkQuery(index, VECTOR_FIELD, "quasar", 2, 5), mapping);
        assertThat(rerankedHits.getHitsCount()).isEqualTo(2);
        assertThat(rerankedHits.getHits(0).getChunkId())
                .isEqualTo(DOC_ID + "#" + DIGEST_V1.substring(0, 12) + "#2");
        assertThat(rerankedHits.getHits(0).getRerankScore()).isEqualTo(0.98);
    }

    private static void verifyRawSourceEvidence() throws Exception {
        String targetSourceKey = ChunkEvidences.sourceKey(docAddress, DOC_ID);
        List<OpenSearchHit> rawHits = search.search(
                index, Map.of("term", Map.of(ChunkEvidences.SOURCE_KEY_FIELD, targetSourceKey)), 10);
        assertThat(rawHits).hasSize(3);
        for (OpenSearchHit rawHit : rawHits) {
            String rawDocId = (String) rawHit.source().get(ChunkEvidences.DOC_ID_FIELD);
            String rawChunkId = (String) rawHit.source().get(ChunkEvidences.CHUNK_ID_FIELD);
            ChunkEvidence decoded = ChunkEvidences.checkedForHit(
                    ChunkEvidences.decodeBase64(
                            rawHit.source().get(ChunkEvidences.EVIDENCE_FIELD), rawHit.id()),
                    rawDocId,
                    rawChunkId);
            assertThat(decoded.getAddress()).isEqualTo(docAddress);
            assertThat(decoded.getRevision()).isEqualTo(5L);
            assertThat(decoded.getSchemaVersion()).isEqualTo(SCHEMA_SHA);
            assertThat(decoded.getSegmentationDigest()).isEqualTo(DIGEST_V1);
            assertThat(decoded.getOffsetUnit()).isEqualTo(OffsetUnit.OFFSET_UNIT_UTF8_BYTE);
            assertThat(decoded.getSourceFieldPath()).isEqualTo("search_metadata.body");
            assertThat(decoded.getSourceField()).isEqualTo("body");
            assertThat(decoded.getSourceUri()).isEqualTo("s3://corpus/alpha/doc-1.md");
            String expectedSlice = (String) rawHit.source().get(ChunkEvidences.CHUNK_TEXT_FIELD);
            assertThat(ChunkEvidences.sliceSpan(
                    BODY_V1, decoded.getOffsetUnit(), decoded.getStartOffset(), decoded.getEndOffset()))
                    .isEqualTo(expectedSlice);
        }
    }

    @Test
    @Order(2)
    void reindexingWithChangedDigestAndFewerChunksDeletesStaleChunksAndPreservesSiblingAddress()
            throws Exception {
        Document v2 = buildSingleChunkDocument(
                DOC_ID, "Alpha Guide v2", "s3://corpus/alpha/doc-1.md",
                "seg-v2", DIGEST_V2, C0_V2, 0.8f, 0.6f, 0f, 0f);

        sink.indexChunks(chunkMapper, new OpenSearchChunkIndexRequest(
                index, v2, mapping, ChunkProvenance.repository(docAddress, 6L, SCHEMA_SHA), true));
        // Indexing the same content again writes the same ids; the stale sweep that follows
        // the write must leave them in place.
        sink.indexChunks(chunkMapper, new OpenSearchChunkIndexRequest(
                index, v2, mapping, ChunkProvenance.repository(docAddress, 6L, SCHEMA_SHA), true));

        String expectedV2ChunkId = DOC_ID + "#" + DIGEST_V2.substring(0, 12) + "#0";
        String expectedSiblingChunkId = DOC_ID + "#" + SIBLING_DIGEST.substring(0, 12) + "#0";
        String expectedBystanderChunkId =
                BYSTANDER_DOC_ID + "#" + BYSTANDER_DIGEST.substring(0, 12) + "#0";

        assertThat(search.searchChunks(
                index, ChunkEvidences.CHUNK_TEXT_FIELD, "Obsoletezephyr", 10, mapping).getHitsList())
                .isEmpty();
        assertThat(search.searchChunks(
                index, ChunkEvidences.CHUNK_TEXT_FIELD, "Legacyquasar", 10, mapping).getHitsList())
                .isEmpty();
        assertThat(search.searchChunks(
                index, ChunkEvidences.CHUNK_TEXT_FIELD, "glacier", 10, mapping).getHitsList())
                .isEmpty();

        // Both (docAddress, DOC_ID) v2 and (siblingAddress, DOC_ID) share DOC_ID; sibling survived!
        SearchResponse sharedDocIdHits = search.searchChunks(
                index, Map.of("term", Map.of(ChunkEvidences.DOC_ID_FIELD, DOC_ID)), 10, mapping);
        assertThat(sharedDocIdHits.getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactlyInAnyOrder(expectedV2ChunkId, expectedSiblingChunkId);
        SearchHit siblingHit = sharedDocIdHits.getHitsList().stream()
                .filter(hit -> expectedSiblingChunkId.equals(hit.getChunkId()))
                .findFirst()
                .orElseThrow();
        assertThat(siblingHit.getChunkEvidence().getAddress()).isEqualTo(siblingAddress);
        assertThat(siblingHit.getChunkEvidence().getRevision()).isEqualTo(20L);

        // kNN search pointing directly at deleted chunk 2's vector finds zero v1 IDs.
        SearchResponse knnAfter = search.knnChunks(
                index, VECTOR_FIELD, List.of(0f, 0f, 1f, 0f), 10, mapping);
        assertThat(knnAfter.getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactlyInAnyOrder(
                        expectedV2ChunkId, expectedSiblingChunkId, expectedBystanderChunkId);
    }

    @Test
    @Order(3)
    void zeroChunkReindexIsolatesSiblingAddressAndDeleteByDocIdClearsSharedDocIdOnly()
            throws Exception {
        Document emptyDoc = Document.newBuilder()
                .setDocId(DOC_ID)
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle("Alpha Guide Cleared")
                        .setSourceUri("s3://corpus/alpha/doc-1.md"))
                .build();

        sink.indexChunks(chunkMapper, new OpenSearchChunkIndexRequest(
                index, emptyDoc, mapping,
                ChunkProvenance.repository(docAddress, 7L, SCHEMA_SHA), true));

        String expectedSiblingChunkId = DOC_ID + "#" + SIBLING_DIGEST.substring(0, 12) + "#0";
        String expectedBystanderChunkId =
                BYSTANDER_DOC_ID + "#" + BYSTANDER_DIGEST.substring(0, 12) + "#0";

        // Zero-chunk reindex of docAddress removed only docAddress; siblingAddress still answers.
        assertThat(search.searchChunks(
                index, Map.of("term", Map.of(ChunkEvidences.DOC_ID_FIELD, DOC_ID)), 10, mapping)
                .getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactly(expectedSiblingChunkId);

        // Bare deleteChunksByDocId removes remaining chunks for DOC_ID while keeping bystander.
        assertThat(sink.deleteChunksByDocId(index, DOC_ID, true)).isEqualTo(1L);
        assertThat(search.knnChunks(
                index, VECTOR_FIELD, List.of(1f, 0f, 0f, 0f), 10, mapping).getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactly(expectedBystanderChunkId);
    }

    @Test
    @Order(4)
    void aDeferredRefreshCannotResurrectChunksAfterAnEmptyReplacement() throws Exception {
        var settings = EngineHttpRequests.newBuilder(URI.create(base + "/" + index + "/_settings"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"index.refresh_interval\":\"-1\"}"))
                .build();
        assertThat(HTTP.send(settings, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(200);
        sink.indexChunks(chunkMapper, new OpenSearchChunkIndexRequest(index, buildThreeChunkV1Document(),
                mapping, ChunkProvenance.repository(docAddress, 8L, SCHEMA_SHA), false));
        sink.replaceChunks(index, docAddress, DOC_ID, Map.of(), true);
        var refresh = EngineHttpRequests.newBuilder(URI.create(base + "/" + index + "/_refresh"))
                .POST(HttpRequest.BodyPublishers.noBody()).build();
        assertThat(HTTP.send(refresh, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(200);
        assertThat(search.searchChunks(index, Map.of("term", Map.of(ChunkEvidences.DOC_ID_FIELD, DOC_ID)),
                10, mapping).getHitsList()).isEmpty();
    }

    private static Document buildThreeChunkV1Document() {
        byte[] utf8 = BODY_V1.getBytes(StandardCharsets.UTF_8);
        int c0End = C0_V1.getBytes(StandardCharsets.UTF_8).length;
        int c1Start = c0End + 1;
        int c1End = c1Start + C1_V1.getBytes(StandardCharsets.UTF_8).length;
        int c2Start = c1End + 1;
        int c2End = utf8.length;

        Segmentation segmentation = Segmentation.newBuilder()
                .setSegmentationId("seg-v1")
                .setContentDigest(DIGEST_V1)
                .setKind(SegmentationKind.SEGMENTATION_KIND_PARAGRAPH)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                .setSource(TextSource.newBuilder()
                        .setFieldPath("search_metadata.body")
                        .setBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                                .setUtf8Length(utf8.length)))
                .setLineage(Lineage.newBuilder()
                        .setProducerId("paragraph-chunker")
                        .setProducerVersion("1.0")
                        .setConfigId("policy-v1"))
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
                .setEmbeddingSetId("es-v1")
                .setSegmentationId("seg-v1")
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
                        .setTitle("Alpha Guide v1")
                        .setBody(BODY_V1)
                        .setSourceUri("s3://corpus/alpha/doc-1.md")
                        .addSegmentations(segmentation)
                        .addEmbeddingSets(embeddings))
                .build();
    }

    private static Document buildSingleChunkDocument(
            String docId,
            String title,
            String sourceUri,
            String segmentationId,
            String digest,
            String bodyText,
            float... values) {
        byte[] utf8 = bodyText.getBytes(StandardCharsets.UTF_8);
        Segmentation segmentation = Segmentation.newBuilder()
                .setSegmentationId(segmentationId)
                .setContentDigest(digest)
                .setKind(SegmentationKind.SEGMENTATION_KIND_PARAGRAPH)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                .setSource(TextSource.newBuilder()
                        .setFieldPath("search_metadata.body")
                        .setBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                                .setUtf8Length(utf8.length)))
                .setLineage(Lineage.newBuilder()
                        .setProducerId("paragraph-chunker")
                        .setProducerVersion("2.0")
                        .setConfigId("policy-v2"))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("s-0").setOrdinal(0).setText(bodyText)
                        .setStart(0).setEnd(utf8.length))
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
                return "fixed-live-fixture";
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
                return "keyword-live-fixture";
            }

            @Override
            public List<Double> score(String query, List<String> texts) {
                return texts.stream().map(text -> text.contains(needle) ? 0.98 : 0.10).toList();
            }
        };
    }
}
