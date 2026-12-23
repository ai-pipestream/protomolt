package ai.protomolt.proto.search.index.qdrant;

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
import ai.protomolt.proto.search.rerank.RerankProvider;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.SearchResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.nio.charset.StandardCharsets;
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
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import qdrant.JsonWithInt.Value;
import qdrant.Points.PointStruct;
import qdrant.Points.ScoredPoint;

/**
 * Live Testcontainers verification of Qdrant chunk point indexing, binary {@link ChunkEvidence}
 * decoding via {@link ChunkEvidences#checkedForHit}, recall and rerank chunk hits, and
 * address-isolated payload-filter deletion on {@code _protomolt_source_key} when a document's
 * segmentation digest and segment count change.
 */
@Tag("integration")
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class QdrantChunkLiveIntegrationTest {

    @Container
    static final GenericContainer<?> QDRANT = new GenericContainer<>(
            DockerImageName.parse("qdrant/qdrant:v1.18.3"))
            .withExposedPorts(6334);

    private static final String MODEL = "bge-m3-fixture";
    private static final String VECTOR_NAME = QdrantPointMapper.vectorName(MODEL);
    private static final String DOC_ID = "urn:qdrant:corpus/2026:doc \"alpha\" {brace} 1";
    private static final String BYSTANDER_DOC_ID = "urn:qdrant:corpus/2026:bystander";
    private static final String DIGEST_V1 = "5".repeat(64);
    private static final String DIGEST_V2 = "6".repeat(64);
    private static final String SIBLING_DIGEST = "0".repeat(64);
    private static final String BYSTANDER_DIGEST = "7".repeat(64);
    private static final String SCHEMA_SHA = "8".repeat(64);

    private static final String C0_V1 = "First \uD83E\uDDEA granite ridge span.";
    private static final String C1_V1 = "Obsoletezephyr middle valley span removed later.";
    private static final String C2_V1 = "Legacyquasar final canyon span removed later.";
    private static final String BODY_V1 = C0_V1 + " " + C1_V1 + " " + C2_V1;

    private static final String C0_V2 = "Revised \uD83D\uDE80 single basalt plateau span.";
    private static final String SIBLING_TEXT = "Siblingarchive shared identifier span.";
    private static final String BYSTANDER_TEXT = "Bystander marine trench reference span.";

    private static String collection;
    private static ManagedChannel channel;
    private static QdrantSink sink;
    private static QdrantPointMapper mapper;
    private static IndexMapping mapping;
    private static NodeAddress docAddress;
    private static NodeAddress siblingAddress;
    private static NodeAddress bystanderAddress;

    @BeforeAll
    static void setUp() {
        collection = "it-qchunks-" + UUID.randomUUID().toString().substring(0, 12);
        channel = ManagedChannelBuilder
                .forAddress("localhost", QDRANT.getMappedPort(6334))
                .usePlaintext()
                .build();
        sink = new QdrantSink(channel);
        mapper = new QdrantPointMapper(new ProtoFieldMapperImpl(new DescriptorRegistry()));
        mapping = new IndexMapping(Document.getDescriptor().getFullName(), List.of(
                new IndexMapping.IndexedField("search_metadata.title", "title",
                        ResolvedFieldHint.of(IndexFieldKind.KEYWORD)),
                new IndexMapping.IndexedField("search_metadata.body", "body",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT)),
                new IndexMapping.IndexedField("search_metadata.embedding_sets.vectors.values",
                        "embedding",
                        ResolvedFieldHint.builder(IndexFieldKind.VECTOR).vectorDims(4).build())));
        docAddress = NodeAddress.newBuilder()
                .setAccountId("acct-qdrant")
                .setGraphId("intake:acct-qdrant")
                .setGraphAddressId("corpus/qdrant")
                .setDocId(DOC_ID)
                .build();
        siblingAddress = docAddress.toBuilder().setGraphAddressId("corpus/sibling").build();
        bystanderAddress = docAddress.toBuilder().setDocId(BYSTANDER_DOC_ID).build();
    }

    @AfterAll
    static void tearDown() {
        if (sink != null) {
            sink.close();
        }
        if (channel != null) {
            channel.shutdownNow();
        }
    }

    @Test
    @Order(1)
    void indexesChunksAndVerifiesPayloadEvidenceAndRerankedHitsAgainstLiveQdrant()
            throws Exception {
        Document v1 = buildThreeChunkV1Document();
        Document sibling = buildSingleChunkDocument(
                DOC_ID, "Qdrant Sibling", "s3://qdrant/sibling-doc-1.md",
                "rs-sibling", SIBLING_DIGEST, SIBLING_TEXT, 0.5f, 0f, 0f, 0.5f);
        Document bystander = buildSingleChunkDocument(
                BYSTANDER_DOC_ID, "Qdrant Bystander", "s3://qdrant/bystander.md",
                "rs-bystander", BYSTANDER_DIGEST, BYSTANDER_TEXT, 0f, 0f, 0f, 1f);

        List<PointStruct> initialPoints =
                mapper.map(v1, mapping, ChunkProvenance.repository(docAddress, 9L, SCHEMA_SHA));
        assertThat(sink.ensureCollectionForPoints(collection, initialPoints, mapping)).isTrue();

        sink.indexChunks(collection, v1, mapper, mapping,
                ChunkProvenance.repository(docAddress, 9L, SCHEMA_SHA));
        sink.indexChunks(collection, sibling, mapper, mapping,
                ChunkProvenance.repository(siblingAddress, 30L, SCHEMA_SHA));
        sink.indexChunks(collection, bystander, mapper, mapping,
                ChunkProvenance.repository(bystanderAddress, 3L, SCHEMA_SHA));

        verifyRawPointPayloads();

        SearchResponse recalled = sink.searchHits(
                collection, VECTOR_NAME, List.of(0f, 1f, 0f, 0f), 5, mapping);
        assertThat(recalled.getHitsCount()).isEqualTo(5);
        assertThat(recalled.getHits(0).getChunkId())
                .isEqualTo(DOC_ID + "#" + DIGEST_V1.substring(0, 12) + "#1");

        SearchResponse reranked = sink.rerankHits(
                new QdrantRerankQuery(collection, VECTOR_NAME, "canyon", 2, 5),
                mapping,
                fixedQueryEmbedder(1f, 0f, 0f, 0f),
                keywordReranker("Legacyquasar"));
        assertThat(reranked.getHitsCount()).isEqualTo(2);
        assertThat(reranked.getHits(0).getChunkId())
                .isEqualTo(DOC_ID + "#" + DIGEST_V1.substring(0, 12) + "#2");
        assertThat(reranked.getHits(0).getRerankScore()).isEqualTo(0.97);
    }

    private static void verifyRawPointPayloads() throws Exception {
        String targetSourceKey = ChunkEvidences.sourceKey(docAddress, DOC_ID);
        List<ScoredPoint> rawPoints = sink.search(
                collection, VECTOR_NAME, List.of(0.5f, 0.5f, 0.5f, 0.5f), 10).getResultList();
        assertThat(rawPoints).hasSize(5);
        long targetCount = 0;
        for (ScoredPoint point : rawPoints) {
            Map<String, Value> payload = point.getPayloadMap();
            String rawDocId = payload.get(ChunkEvidences.DOC_ID_FIELD).getStringValue();
            String rawSourceKey = payload.get(ChunkEvidences.SOURCE_KEY_FIELD).getStringValue();
            String rawChunkId = payload.get(ChunkEvidences.CHUNK_ID_FIELD).getStringValue();
            ChunkEvidence decoded = ChunkEvidences.checkedForHit(
                    ChunkEvidences.decodeBase64(
                            payload.get(ChunkEvidences.EVIDENCE_FIELD).getStringValue(),
                            point.getId().getUuid()),
                    rawDocId,
                    rawChunkId);
            if (targetSourceKey.equals(rawSourceKey)) {
                targetCount++;
                assertThat(decoded.getAddress()).isEqualTo(docAddress);
                assertThat(decoded.getRevision()).isEqualTo(9L);
                assertThat(decoded.getSchemaVersion()).isEqualTo(SCHEMA_SHA);
                assertThat(decoded.getSegmentationDigest()).isEqualTo(DIGEST_V1);
                String expectedText = payload.get(ChunkEvidences.CHUNK_TEXT_FIELD).getStringValue();
                assertThat(ChunkEvidences.sliceSpan(
                        BODY_V1,
                        decoded.getOffsetUnit(),
                        decoded.getStartOffset(),
                        decoded.getEndOffset())).isEqualTo(expectedText);
            }
        }
        assertThat(targetCount).isEqualTo(3);
    }

    @Test
    @Order(2)
    void reindexingWithChangedDigestAndSegmentationIdDeletesOldChunksAndPreservesSiblingAddress()
            throws Exception {
        // Uses both a new segmentation_id (rs-v2) and fewer segments (3 -> 1) so point UUIDs
        // differ completely from v1; only source-key filter deletion removes v1 points.
        Document v2 = buildSingleChunkDocument(
                DOC_ID, "Qdrant Doc v2", "s3://qdrant/doc-1.md",
                "rs-v2", DIGEST_V2, C0_V2, 0.8f, 0.6f, 0f, 0f);

        sink.indexChunks(collection, v2, mapper, mapping,
                ChunkProvenance.repository(docAddress, 10L, SCHEMA_SHA));
        // Indexing the same content again upserts the same point ids; the stale sweep that
        // follows the upsert must leave them in place.
        sink.indexChunks(collection, v2, mapper, mapping,
                ChunkProvenance.repository(docAddress, 10L, SCHEMA_SHA));

        String expectedV2ChunkId = DOC_ID + "#" + DIGEST_V2.substring(0, 12) + "#0";
        String expectedSiblingChunkId = DOC_ID + "#" + SIBLING_DIGEST.substring(0, 12) + "#0";
        String expectedBystanderChunkId =
                BYSTANDER_DOC_ID + "#" + BYSTANDER_DIGEST.substring(0, 12) + "#0";

        // Query directly toward deleted chunk 2's vector [0, 0, 1, 0]: zero v1 points survive,
        // while siblingAddress (sharing DOC_ID) and bystanderAddress both survive!
        SearchResponse after = sink.searchHits(
                collection, VECTOR_NAME, List.of(0f, 0f, 1f, 0f), 10, mapping);
        assertThat(after.getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactlyInAnyOrder(
                        expectedV2ChunkId, expectedSiblingChunkId, expectedBystanderChunkId);

        SearchHit updated = after.getHitsList().stream()
                .filter(hit -> expectedV2ChunkId.equals(hit.getChunkId()))
                .findFirst()
                .orElseThrow();
        assertThat(updated.getChunkEvidence().getAddress()).isEqualTo(docAddress);
        assertThat(updated.getChunkEvidence().getRevision()).isEqualTo(10L);
        assertThat(updated.getChunkEvidence().getSegmentationDigest()).isEqualTo(DIGEST_V2);

        SearchHit siblingHit = after.getHitsList().stream()
                .filter(hit -> expectedSiblingChunkId.equals(hit.getChunkId()))
                .findFirst()
                .orElseThrow();
        assertThat(siblingHit.getChunkEvidence().getAddress()).isEqualTo(siblingAddress);
        assertThat(siblingHit.getChunkEvidence().getRevision()).isEqualTo(30L);
    }

    @Test
    @Order(3)
    void zeroChunkReindexPreservesSiblingAndDeleteByDocIdRemovesSharedDocIdOnly()
            throws Exception {
        Document emptyDoc = Document.newBuilder()
                .setDocId(DOC_ID)
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle("Qdrant Doc Cleared")
                        .setSourceUri("s3://qdrant/doc-1.md"))
                .build();

        sink.indexChunks(collection, emptyDoc, mapper, mapping,
                ChunkProvenance.repository(docAddress, 11L, SCHEMA_SHA));

        String expectedSiblingChunkId = DOC_ID + "#" + SIBLING_DIGEST.substring(0, 12) + "#0";
        String expectedBystanderChunkId =
                BYSTANDER_DOC_ID + "#" + BYSTANDER_DIGEST.substring(0, 12) + "#0";

        SearchResponse afterZero = sink.searchHits(
                collection, VECTOR_NAME, List.of(1f, 0f, 0f, 0f), 10, mapping);
        assertThat(afterZero.getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactlyInAnyOrder(expectedSiblingChunkId, expectedBystanderChunkId);

        sink.deleteChunksByDocId(collection, DOC_ID);
        SearchResponse afterDocDelete = sink.searchHits(
                collection, VECTOR_NAME, List.of(1f, 0f, 0f, 0f), 10, mapping);
        assertThat(afterDocDelete.getHitsList())
                .extracting(SearchHit::getChunkId)
                .containsExactly(expectedBystanderChunkId);
    }

    private static Document buildThreeChunkV1Document() {
        byte[] utf8 = BODY_V1.getBytes(StandardCharsets.UTF_8);
        int c0End = C0_V1.getBytes(StandardCharsets.UTF_8).length;
        int c1Start = c0End + 1;
        int c1End = c1Start + C1_V1.getBytes(StandardCharsets.UTF_8).length;
        int c2Start = c1End + 1;
        int c2End = utf8.length;

        Segmentation segmentation = Segmentation.newBuilder()
                .setSegmentationId("rs-v1")
                .setContentDigest(DIGEST_V1)
                .setKind(SegmentationKind.SEGMENTATION_KIND_PARAGRAPH)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                .setSource(TextSource.newBuilder()
                        .setFieldPath("search_metadata.body")
                        .setBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                                .setUtf8Length(utf8.length)))
                .setLineage(Lineage.newBuilder()
                        .setProducerId("qdrant-chunker")
                        .setProducerVersion("1.0")
                        .setConfigId("cfg-v1"))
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
                .setSegmentationId("rs-v1")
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
                        .setTitle("Qdrant Doc v1")
                        .setBody(BODY_V1)
                        .setSourceUri("s3://qdrant/doc-1.md")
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
                        .setProducerId("qdrant-chunker")
                        .setProducerVersion("2.0")
                        .setConfigId("cfg-v2"))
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
                return "fixed-qdrant-live-fixture";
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
                return "keyword-qdrant-live-fixture";
            }

            @Override
            public List<Double> score(String query, List<String> texts) {
                return texts.stream().map(text -> text.contains(needle) ? 0.97 : 0.08).toList();
            }
        };
    }
}
