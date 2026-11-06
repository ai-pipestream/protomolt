package ai.protomolt.proto.search.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.search.v1.IndexDocumentRequest;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.SearchIndexServiceGrpc;
import ai.protomolt.proto.search.v1.SearchLane;
import ai.protomolt.proto.search.v1.SearchRequest;
import ai.protomolt.proto.search.v1.SearchServiceGrpc;
import com.google.protobuf.UnknownFieldSet;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.store.FSDirectory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ChunkEvidenceTest {
    @TempDir Path work;
    static final String SUBJECT = RepoDocumentMapping.SUBJECT;
    static final String BODY = "Café 🚀 needle begins here. Another sentence crosses the valley."
            + " The final sentence fills the archive with bright stars.";

    static Document document(String body) {
        return Document.newBuilder().setDocId("evidence")
                .setSearchMetadata(SearchMetadata.newBuilder().setBody(body)).build();
    }

    static ServedMapping mapping() {
        return RepoDocumentMapping.served(SearchServicesTest.policy());
    }

    LuceneSearchStore open(ServedMapping mapping) {
        return new LuceneSearchStore(work, Map.of(SUBJECT, mapping), null, false,
                RepoDocumentMapping.laneVectorization());
    }

    static SearchRequest query(SearchLane lane) {
        return SearchRequest.newBuilder().setMappingSubject(SUBJECT)
                .setLane(lane).setQuery("needle").setK(100).build();
    }

    @Test
    void grpcIndexAndQueryCarryExactUnicodeSpansAndIndependentScores() throws Exception {
        try (var services = SearchServices.build(new SearchServiceConfig(0, work,
                Map.of(SUBJECT, mapping())).vectorizing(RepoDocumentMapping.laneVectorization()),
                address -> document(BODY))) {
            String name = InProcessServerBuilder.generateName();
            services.startInProcess(name);
            var channel = InProcessChannelBuilder.forName(name).build();
            try {
                SearchIndexServiceGrpc.newBlockingStub(channel).indexDocument(
                        IndexDocumentRequest.newBuilder().setMappingSubject(SUBJECT)
                                .setAddress(NodeAddress.newBuilder().setDocId("evidence")
                                        .setGraphAddressId("ds").setAccountId("acct").setGraphId("g"))
                                .build());
                var stub = SearchServiceGrpc.newBlockingStub(channel);
                var vector = stub.search(query(SearchLane.SEARCH_LANE_VECTOR)).getHitsList();
                assertThat(vector).hasSizeGreaterThan(1);
                for (var hit : vector) {
                    assertEvidence(hit, BODY);
                    assertThat(hit.getEngineScore()).isEqualTo(hit.getScore());
                }
                var lexical = stub.search(query(SearchLane.SEARCH_LANE_LEXICAL)).getHits(0);
                assertThat(lexical.hasChunkEvidence()).isFalse();
                assertThat(lexical.hasEngineScore()).isTrue();
                var hybrid = stub.search(query(SearchLane.SEARCH_LANE_HYBRID)).getHitsList();
                for (var hit : hybrid) {
                    assertThat(hit.hasRerankScore()).isFalse();
                    if (!hit.getChunkId().isEmpty()) {
                        var original = vector.stream().filter(v -> v.getChunkId().equals(hit.getChunkId()))
                                .findFirst().orElseThrow();
                        assertThat(hit.getChunkEvidence()).isEqualTo(original.getChunkEvidence());
                        assertThat(hit.getEngineScore()).isEqualTo(original.getEngineScore());
                        assertThat(hit.getScore()).isNotEqualTo(hit.getEngineScore());
                    }
                }
            } finally {
                channel.shutdownNow();
            }
        }
        try (var reopened = open(mapping())) {
            assertThat(reopened.search(SUBJECT, query(SearchLane.SEARCH_LANE_VECTOR)))
                    .allSatisfy(hit -> assertEvidence(hit, BODY));
            String replacement = "Replacement needle 🚀 text survives.";
            reopened.index(SUBJECT, document(replacement));
            var hits = reopened.search(SUBJECT, query(SearchLane.SEARCH_LANE_VECTOR));
            assertThat(hits).hasSize(1);
            assertEvidence(hits.getFirst(), replacement);
        }
    }

    private static void assertEvidence(SearchHit hit, String source) throws Exception {
        assertThat(hit.hasChunkEvidence()).isTrue();
        var evidence = hit.getChunkEvidence();
        assertThat(evidence.getOffsetUnit()).isEqualTo(OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT);
        assertThat(evidence.getSourceFieldPath()).isEqualTo("search_metadata.body");
        assertThat(evidence.getSourceField()).isEqualTo(RepoDocumentMapping.BODY_FIELD);
        assertThat(source.substring(Math.toIntExact(evidence.getStartOffset()),
                Math.toIntExact(evidence.getEndOffset())))
                .isEqualTo(hit.getStoredOrThrow(LuceneSearchStore.CHUNK_TEXT_FIELD).getStringValue());
        byte[] utf8 = source.getBytes(StandardCharsets.UTF_8);
        assertThat(evidence.getSourceTextBinding().getUtf8Length()).isEqualTo(utf8.length);
        assertThat(evidence.getSourceTextBinding().getResolvedTextSha256())
                .isEqualTo(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(utf8)));
        assertThat(evidence.getLineage().getConfigId()).isEqualTo(SearchServicesTest.policy().digest());
        assertThat(hit.getStoredMap()).doesNotContainKey(ChunkEvidenceProjection.STORED_FIELD);
        assertThat(hit.hasRerankScore()).isFalse();
    }

    @Test
    void transformedCallbackDoesNotClaimTheOriginalDocumentPath() {
        var original = mapping();
        var transformed = new ServedMapping(original.mapping(), original.docIdField(), original.docId(),
                new ServedMapping.ChunkLane(original.chunkLane().policy(), RepoDocumentMapping.BODY_FIELD,
                        ignored -> "A computed needle text."));
        try (var store = open(transformed)) {
            store.index(SUBJECT, document(BODY));
            var hit = store.search(SUBJECT, query(SearchLane.SEARCH_LANE_VECTOR)).getFirst();
            assertThat(hit.getChunkEvidence().hasSourceFieldPath()).isFalse();
            assertThat(hit.getChunkEvidence().hasSourceTextBinding()).isTrue();
        }
    }

    @Test
    void oldStoredHitWithoutEvidenceRemainsReadable() throws Exception {
        seed(null);
        try (var store = open(mapping())) {
            var hits = store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL));
            assertThat(hits).hasSize(1);
            assertThat(hits.getFirst().hasChunkEvidence()).isFalse();
        }
    }

    @Test
    void malformedEvidenceFailsWithCauseAndReindexRepairsIt() throws Exception {
        seed(new byte[] {(byte) 0xff});
        try (var store = open(mapping())) {
            assertThatThrownBy(() -> store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL)))
                    .isInstanceOf(UncheckedIOException.class)
                    .hasCauseInstanceOf(com.google.protobuf.InvalidProtocolBufferException.class);
            store.index(SUBJECT, document(BODY));
            assertThat(store.search(SUBJECT, query(SearchLane.SEARCH_LANE_VECTOR)))
                    .isNotEmpty().allSatisfy(hit -> assertEvidence(hit, BODY));
        }
    }

    @Test
    void unknownEvidenceFieldsSurviveStorageAndFusion() throws Exception {
        var unknown = UnknownFieldSet.newBuilder().addField(101,
                UnknownFieldSet.Field.newBuilder().addVarint(9007199254740993L).build()).build();
        var evidence = ChunkEvidence.newBuilder().setUnknownFields(unknown)
                .setLineage(ai.protomolt.proto.repo.semantic.v1.Lineage.newBuilder()
                        .setProducerId("chunker").setProducerVersion("1").setConfigId("policy"))
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT).setSourceField("body")
                .setSourceTextBinding(ai.protomolt.proto.repo.semantic.v1.SourceTextBinding.newBuilder()
                        .setResolvedTextSha256("a".repeat(64)).setUtf8Length(12)).build();
        seed(evidence.toByteArray());
        try (var store = open(mapping())) {
            var hit = store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL)).getFirst();
            assertThat(hit.getChunkEvidence()).isEqualTo(evidence);
            var fused = SearchQueries.fuse(List.of(hit), List.of(), 1).getFirst();
            assertThat(fused.getChunkEvidence().getUnknownFields()).isEqualTo(unknown);
            assertThat(fused.getEngineScore()).isEqualTo(hit.getEngineScore());
            var measuredZero = SearchQueries.fuse(List.of(hit.toBuilder()
                    .setEngineScore(0).setRerankScore(0).build()), List.of(), 1).getFirst();
            assertThat(measuredZero.hasEngineScore()).isTrue();
            assertThat(measuredZero.getEngineScore()).isZero();
            assertThat(measuredZero.hasRerankScore()).isTrue();
            assertThat(measuredZero.getRerankScore()).isZero();
        }
    }

    @Test
    void syntacticallyValidButIncompleteEvidenceIsRefused() throws Exception {
        seed(new byte[0]);
        try (var store = open(mapping())) {
            assertThatThrownBy(() -> store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL)))
                    .isInstanceOf(UncheckedIOException.class)
                    .hasRootCauseMessage("invalid stored chunk evidence: missing source/unit/lineage or invalid offsets");
        }
    }

    @Test
    void invalidRangesUnitsAndBindingsAreRefusedThroughSearch() throws Exception {
        var valid = ChunkEvidence.newBuilder().setSourceField("body")
                .setLineage(ai.protomolt.proto.repo.semantic.v1.Lineage.newBuilder()
                        .setProducerId("chunker").setProducerVersion("1").setConfigId("policy"))
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT)
                .setSourceTextBinding(ai.protomolt.proto.repo.semantic.v1.SourceTextBinding.newBuilder()
                        .setResolvedTextSha256("a".repeat(64)).setUtf8Length(12)).build();
        for (var invalid : List.of(
                valid.toBuilder().setStartOffset(-1).build(),
                valid.toBuilder().setStartOffset(10).setEndOffset(2).build(),
                valid.toBuilder().setOffsetUnitValue(999).build(),
                valid.toBuilder().clearSourceTextBinding().build(),
                valid.toBuilder().clearLineage().build(),
                valid.toBuilder().setSourceTextBinding(valid.getSourceTextBinding().toBuilder()
                        .setResolvedTextSha256("not-a-digest")).build(),
                valid.toBuilder().setSourceTextBinding(valid.getSourceTextBinding().toBuilder()
                        .setUtf8Length(-1)).build())) {
            seed(invalid.toByteArray());
            try (var store = open(mapping())) {
                assertThatThrownBy(() -> store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL)))
                        .isInstanceOf(UncheckedIOException.class)
                        .hasStackTraceContaining("invalid stored chunk evidence");
            }
        }
    }

    @Test
    void reservedDocumentIdentityFieldIsRefusedBeforeOpeningTheIndex() {
        var original = mapping();
        var invalid = new ServedMapping(original.mapping(), ChunkEvidenceProjection.STORED_FIELD,
                original.docId(), original.chunkLane());
        assertThatThrownBy(() -> open(invalid)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("reserved index field: " + ChunkEvidenceProjection.STORED_FIELD);
    }

    @Test
    void duplicateEvidenceIsRefused() throws Exception {
        var evidence = ChunkEvidenceProjection.source(mapping(), document(BODY), BODY,
                new ai.protomolt.proto.mapper.ProtoFieldMapperImpl(
                        new ai.protomolt.proto.descriptors.DescriptorRegistry()));
        seed(evidence.toByteArray(), true);
        try (var store = open(mapping())) {
            assertThatThrownBy(() -> store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL)))
                    .isInstanceOf(UncheckedIOException.class)
                    .hasRootCauseMessage("duplicate stored chunk evidence");
        }
    }

    @Test
    void overlappingChunksKeepTheirOriginalRanges() {
        // Overlap carries whole trailing sentences within its token budget.
        // Each sentence here is five tokens, so a five-token overlap fits.
        String source = "Alpha has exactly five tokens. Beta has exactly five tokens."
                + " Gamma has exactly five tokens. Delta has exactly five tokens."
                + " Epsilon has exactly five tokens.";
        var policy = SearchServicesTest.policy();
        var chunking = policy.chunking();
        var overlapping = new ai.protomolt.proto.search.index.spi.ChunkingPolicy(
                new ai.protomolt.proto.search.index.spi.ChunkingPolicy.ChunkingSpec(
                        chunking.strategy(), chunking.strategyVersion(), 12, 5, 2, 30,
                        chunking.boundary()), policy.embedding(), "", true);
        try (var store = open(RepoDocumentMapping.served(overlapping))) {
            store.index(SUBJECT, document(source));
            var hits = store.search(SUBJECT, query(SearchLane.SEARCH_LANE_VECTOR)).stream()
                    .sorted(java.util.Comparator.comparingLong(hit -> hit.getChunkEvidence().getStartOffset()))
                    .toList();
            assertThat(hits).hasSizeGreaterThan(1);
            boolean overlaps = false;
            for (int i = 0; i < hits.size(); i++) {
                var evidence = hits.get(i).getChunkEvidence();
                assertThat(source.substring((int) evidence.getStartOffset(), (int) evidence.getEndOffset()))
                        .isEqualTo(hits.get(i).getStoredOrThrow(LuceneSearchStore.CHUNK_TEXT_FIELD).getStringValue());
                if (i > 0 && evidence.getStartOffset() < hits.get(i - 1).getChunkEvidence().getEndOffset()) {
                    overlaps = true;
                }
            }
            assertThat(overlaps).isTrue();
        }
    }

    private void seed(byte[] evidence) throws Exception {
        seed(evidence, false);
    }

    private void seed(byte[] evidence, boolean duplicate) throws Exception {
        try (var directory = FSDirectory.open(work.resolve(SUBJECT));
                var analyzer = new StandardAnalyzer();
                var writer = new IndexWriter(directory, new IndexWriterConfig(analyzer))) {
            writer.deleteAll();
            var child = new org.apache.lucene.document.Document();
            child.add(new StringField("doc_id", "evidence", Field.Store.YES));
            child.add(new StringField(LuceneSearchStore.CHUNK_ID_FIELD, "evidence#legacy#0", Field.Store.YES));
            child.add(new TextField(RepoDocumentMapping.BODY_FIELD, "needle", Field.Store.YES));
            if (evidence != null) child.add(new StoredField(ChunkEvidenceProjection.STORED_FIELD, evidence));
            if (duplicate) child.add(new StoredField(ChunkEvidenceProjection.STORED_FIELD, evidence));
            writer.addDocument(child);
        }
    }
}
