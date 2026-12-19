package ai.protomolt.proto.search.index.qdrant;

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
import ai.protomolt.proto.search.rerank.RerankProvider;
import ai.protomolt.proto.search.v1.SearchHit;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import qdrant.Points.PointStruct;
import qdrant.Points.ScoredPoint;
import qdrant.Points.SearchPoints;
import qdrant.Points.SearchResponse;
import qdrant.PointsGrpc;

class QdrantChunkEvidenceTest {

    private static final String SEG_DIGEST = "1".repeat(64);
    private static final String SCHEMA_SHA = "2".repeat(64);
    private static final String BODY =
            "First \uD83E\uDDEA vector span. Second \uD83D\uDC68\u200D\uD83D\uDC69\u200D\uD83D\uDC67\u200D\uD83D\uDC66 winning chunk.";

    private Server server;
    private ManagedChannel channel;
    private QdrantSink sink;
    private final List<ScoredPoint> stubbedPoints = new ArrayList<>();

    @BeforeEach
    void startInProcessQdrant() throws IOException {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .addService(new PointsGrpc.PointsImplBase() {
                    @Override
                    public void search(
                            SearchPoints request, StreamObserver<SearchResponse> observer) {
                        observer.onNext(SearchResponse.newBuilder()
                                .addAllResult(stubbedPoints)
                                .build());
                        observer.onCompleted();
                    }
                })
                .build()
                .start();
        channel = InProcessChannelBuilder.forName(name).build();
        sink = new QdrantSink(channel);
    }

    @AfterEach
    void stopInProcessQdrant() {
        sink.close();
        channel.shutdownNow();
        server.shutdownNow();
    }

    @Test
    void qdrantPointMapperAndSinkSearchHitsPreserveEvidenceAndSeparateRerankScores()
            throws Exception {
        byte[] utf8 = BODY.getBytes(StandardCharsets.UTF_8);
        String c0 = "First \uD83E\uDDEA vector span.";
        String c1 = "Second \uD83D\uDC68\u200D\uD83D\uDC69\u200D\uD83D\uDC67\u200D\uD83D\uDC66 winning chunk.";
        int c0End = c0.getBytes(StandardCharsets.UTF_8).length;
        int c1Start = c0End + 1;

        Segmentation segmentation = Segmentation.newBuilder()
                .setSegmentationId("rs-qdrant")
                .setContentDigest(SEG_DIGEST)
                .setKind(SegmentationKind.SEGMENTATION_KIND_SENTENCE)
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                .setSource(TextSource.newBuilder()
                        .setFieldPath("search_metadata.body")
                        .setBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                                .setUtf8Length(utf8.length)))
                .setLineage(Lineage.newBuilder()
                        .setProducerId("qdrant-chunker")
                        .setProducerVersion("1.4")
                        .setConfigId("cfg-q"))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("seg-0").setOrdinal(0).setText(c0)
                        .setStart(0).setEnd(c0End))
                .addSegments(Segment.newBuilder()
                        .setSegmentId("seg-1").setOrdinal(1).setText(c1)
                        .setStart(c1Start).setEnd(utf8.length))
                .build();
        EmbeddingSet embeddings = EmbeddingSet.newBuilder()
                .setEmbeddingSetId("es-q")
                .setSegmentationId("rs-qdrant")
                .setSegmentationDigest(SEG_DIGEST)
                .setModel("bge-m3")
                .setDimensions(2)
                .setSimilarity(Similarity.SIMILARITY_COSINE)
                .addVectors(SegmentVector.newBuilder().setSegmentId("seg-0").addValues(0.9f).addValues(0.1f))
                .addVectors(SegmentVector.newBuilder().setSegmentId("seg-1").addValues(0.6f).addValues(0.4f))
                .build();
        Document doc = Document.newBuilder()
                .setDocId("qdoc-7")
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle("Qdrant Evidence")
                        .setBody(BODY)
                        .setSourceUri("s3://qdrant/qdoc-7")
                        .addSegmentations(segmentation)
                        .addEmbeddingSets(embeddings))
                .build();
        NodeAddress address = NodeAddress.newBuilder()
                .setAccountId("acct-q").setGraphId("intake:acct-q")
                .setGraphAddressId("ds-q").setDocId("qdoc-7")
                .build();
        ChunkProvenance provenance = ChunkProvenance.repository(address, 9L, SCHEMA_SHA);
        IndexMapping mapping = new IndexMapping(Document.getDescriptor().getFullName(), List.of(
                new IndexMapping.IndexedField("search_metadata.title", "title",
                        ResolvedFieldHint.of(IndexFieldKind.KEYWORD)),
                new IndexMapping.IndexedField("search_metadata.body", "body",
                        ResolvedFieldHint.of(IndexFieldKind.TEXT))));

        QdrantPointMapper mapper =
                new QdrantPointMapper(new ProtoFieldMapperImpl(new DescriptorRegistry()));
        List<PointStruct> points = mapper.map(doc, mapping, provenance);
        assertThat(points).hasSize(2);
        var other = address.toBuilder().setGraphAddressId("another-source").build();
        var index = new LinkedHashMap<String, PointStruct>();
        points.forEach(point -> index.put(point.getId().getUuid(), point));
        mapper.map(doc, mapping, ChunkProvenance.repository(other, 20L, SCHEMA_SHA))
                .forEach(point -> index.put(point.getId().getUuid(), point));
        mapper.map(doc, mapping, ChunkProvenance.repository(address, 21L, SCHEMA_SHA))
                .forEach(point -> index.put(point.getId().getUuid(), point));
        assertThat(index).hasSize(4);
        var sources = new ArrayList<NodeAddress>();
        for (var entry : index.entrySet()) {
            var stored = ChunkEvidences.decodeBase64(
                    entry.getValue().getPayloadOrThrow(ChunkEvidences.EVIDENCE_FIELD).getStringValue(),
                    entry.getKey().toString());
            sources.add(stored.getAddress());
            assertThat(stored.getRevision()).isEqualTo(stored.getAddress().equals(other) ? 20L : 21L);
        }
        assertThat(sources).containsExactlyInAnyOrder(address, address, other, other);

        stubbedPoints.add(ScoredPoint.newBuilder()
                .setId(points.get(0).getId())
                .setScore(0.85f)
                .putAllPayload(points.get(0).getPayloadMap())
                .build());
        stubbedPoints.add(ScoredPoint.newBuilder()
                .setId(points.get(1).getId())
                .setScore(0.62f)
                .putAllPayload(points.get(1).getPayloadMap())
                .build());

        var recalled = sink.searchHits("col", "bge-m3", List.of(1f, 0f), 2, mapping);
        assertThat(recalled.getHitsCount()).isEqualTo(2);
        assertThat(recalled.getHits(0).hasRerankScore()).isFalse();

        var reranked = sink.rerankHits(
                new QdrantRerankQuery("col", "bge-m3", "winning", 2, 2),
                mapping,
                fixedEmbedder(),
                winningFirstReranker());
        SearchHit top = reranked.getHits(0);
        assertThat(top.getDocId()).isEqualTo("qdoc-7");
        assertThat(top.getChunkId()).isEqualTo("qdoc-7#" + SEG_DIGEST.substring(0, 12) + "#1");
        assertThat(top.getEngineScore()).isEqualTo((double) 0.62f);
        assertThat(top.getRerankScore()).isEqualTo(0.96);
        assertThat(top.getScore()).isEqualTo(0.96f);
        assertThat(top.getStoredOrThrow("title").getStringValue()).isEqualTo("Qdrant Evidence");
        assertThat(top.getStoredOrThrow("chunk_text").getStringValue()).isEqualTo(c1);
        assertThat(top.getStoredMap()).doesNotContainKey(ChunkEvidences.EVIDENCE_FIELD);

        var evidence = top.getChunkEvidence();
        assertThat(evidence.getRevision()).isEqualTo(9L);
        assertThat(evidence.getSchemaVersion()).isEqualTo(SCHEMA_SHA);
        assertThat(evidence.getSourceUri()).isEqualTo("s3://qdrant/qdoc-7");
        assertThat(evidence.getAddress()).isEqualTo(address);
        assertThat(ChunkEvidences.sliceSpan(
                BODY,
                evidence.getOffsetUnit(),
                evidence.getStartOffset(),
                evidence.getEndOffset())).isEqualTo(c1);

        // A stored repeated field is a payload list with no StoredValue arm: it is
        // left out of stored and does not fail the hit.
        IndexMapping withRepeatedStored = new IndexMapping(Document.getDescriptor().getFullName(),
                List.of(mapping.fields().get(0), mapping.fields().get(1),
                        new IndexMapping.IndexedField("search_metadata.title", "title_list",
                                ResolvedFieldHint.of(IndexFieldKind.KEYWORD), true)));
        ScoredPoint withList = stubbedPoints.get(1).toBuilder()
                .putPayload("title_list", qdrant.JsonWithInt.Value.newBuilder()
                        .setListValue(qdrant.JsonWithInt.ListValue.newBuilder()
                                .addValues(qdrant.JsonWithInt.Value.newBuilder().setStringValue("a"))
                                .addValues(qdrant.JsonWithInt.Value.newBuilder().setStringValue("b")))
                        .build())
                .build();
        stubbedPoints.clear();
        stubbedPoints.add(withList);
        SearchHit listHit = sink.searchHits("col", "bge-m3", List.of(1f, 0f), 1, withRepeatedStored)
                .getHits(0);
        assertThat(listHit.getStoredMap()).containsKey("title").doesNotContainKey("title_list");

        // Tampered point without evidence must fail loudly rather than returning unverified hits.
        ScoredPoint stripped = stubbedPoints.get(0).toBuilder()
                .removePayload(ChunkEvidences.EVIDENCE_FIELD)
                .build();
        stubbedPoints.clear();
        stubbedPoints.add(stripped);
        assertThatThrownBy(() -> sink.searchHits("col", "bge-m3", List.of(1f, 0f), 1, mapping))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(ChunkEvidences.EVIDENCE_FIELD);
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

    private static RerankProvider winningFirstReranker() {
        return new RerankProvider() {
            @Override
            public String providerId() {
                return "winning-reranker";
            }

            @Override
            public List<Double> score(String query, List<String> texts) {
                return texts.stream().map(t -> t.contains("winning") ? 0.96 : 0.11).toList();
            }
        };
    }
}
