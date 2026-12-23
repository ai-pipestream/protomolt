package ai.protomolt.proto.search.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.mapper.ProtoFieldMapperImpl;
import ai.protomolt.proto.repo.semantic.v1.Lineage;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.search.chunk.Chunk;
import ai.protomolt.proto.search.index.spi.ChunkingPolicy;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.search.v1.IndexDocumentRequest;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.SearchIndexServiceGrpc;
import ai.protomolt.proto.search.v1.SearchLane;
import ai.protomolt.proto.search.v1.SearchRequest;
import ai.protomolt.proto.search.v1.SearchServiceGrpc;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnknownFieldSet;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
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
                        assertThat((double) hit.getScore()).isNotEqualTo(hit.getEngineScore());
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
            reopened.index(SUBJECT, document(replacement),
                    ai.protomolt.proto.search.index.spi.ChunkProvenance.repository(
                            NodeAddress.newBuilder().setDocId("evidence")
                                    .setGraphAddressId("ds").setAccountId("acct").setGraphId("g")
                                    .build(),
                            1L, null));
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
                    .hasCauseInstanceOf(InvalidProtocolBufferException.class);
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
                        .setProducerId("chunker").setProducerVersion("1").setConfigId(SearchServicesTest.policy().digest()))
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
        var valid = validEvidence();
        for (var invalid : List.of(
                valid.toBuilder().setStartOffset(-1).build(),
                valid.toBuilder().setStartOffset(10).setEndOffset(2).build(),
                valid.toBuilder().setStartOffset(0).setEndOffset(13).build(),
                valid.toBuilder().setSourceTextBinding(valid.getSourceTextBinding().toBuilder()
                        .setUtf8Length(0)).setEndOffset(1).build(),
                valid.toBuilder().setOffsetUnit(OffsetUnit.OFFSET_UNIT_UNSPECIFIED).build(),
                valid.toBuilder().setOffsetUnitValue(999).build(),
                valid.toBuilder().setSourceField("   ").build(),
                valid.toBuilder().setSourceFieldPath("   ").build(),
                valid.toBuilder().clearSourceTextBinding().build(),
                valid.toBuilder().clearLineage().build(),
                valid.toBuilder().setLineage(valid.getLineage().toBuilder().setProducerId(" ").build()).build(),
                valid.toBuilder().setLineage(valid.getLineage().toBuilder().setProducerVersion(" ").build()).build(),
                valid.toBuilder().setLineage(valid.getLineage().toBuilder().setConfigId(" ").build()).build(),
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
    void storedEvidenceRequiresAFullPolicyDigest() throws Exception {
        var valid = validEvidence();
        var invalid = valid.toBuilder().setLineage(valid.getLineage().toBuilder()
                .setConfigId("policy")).build();
        seed(invalid.toByteArray());
        try (var store = open(mapping())) {
            assertThatThrownBy(() -> store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL)))
                    .isInstanceOf(UncheckedIOException.class)
                    .hasRootCauseMessage("invalid stored chunk evidence: lineage.config_id must be a SHA-256 hex digest");
        }
    }

    @Test
    void boundaryEvidenceRangesAreAccepted() throws Exception {
        var zeroSpan = validEvidence().toBuilder()
                .setStartOffset(0)
                .setEndOffset(0)
                .setSourceTextBinding(SourceTextBinding.newBuilder()
                        .setResolvedTextSha256("a".repeat(64)).setUtf8Length(0))
                .build();
        var exactEnd = validEvidence().toBuilder()
                .setStartOffset(0)
                .setEndOffset(12)
                .build();
        for (var boundary : List.of(zeroSpan, exactEnd)) {
            seed(boundary.toByteArray());
            try (var store = open(mapping())) {
                var hits = store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL));
                assertThat(hits).hasSize(1);
                assertThat(hits.getFirst().getChunkEvidence()).isEqualTo(boundary);
            }
        }
    }

    @Test
    void reservedFieldsAreRefusedBeforeOpeningTheIndex() {
        var original = mapping();
        var badDocId = new ServedMapping(original.mapping(), ChunkEvidenceProjection.STORED_FIELD,
                original.docId(), original.chunkLane());
        assertThatThrownBy(() -> open(badDocId)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("reserved index field: " + ChunkEvidenceProjection.STORED_FIELD);

        var badSourceField = new ServedMapping(original.mapping(), original.docIdField(),
                original.docId(), new ServedMapping.ChunkLane(original.chunkLane().policy(),
                        ChunkEvidenceProjection.STORED_FIELD, original.chunkLane().sourceText()));
        assertThatThrownBy(() -> open(badSourceField)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("reserved index field: " + ChunkEvidenceProjection.STORED_FIELD);

        var badVectorPolicy = new ChunkingPolicy(
                original.chunkLane().policy().chunking(),
                original.chunkLane().policy().embedding(),
                ChunkEvidenceProjection.STORED_FIELD, true);
        var badVectorField = new ServedMapping(original.mapping(), original.docIdField(),
                original.docId(), new ServedMapping.ChunkLane(badVectorPolicy,
                        original.chunkLane().sourceField(), original.chunkLane().sourceText()));
        assertThatThrownBy(() -> open(badVectorField)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("reserved index field: " + ChunkEvidenceProjection.STORED_FIELD);
    }

    @Test
    void nonBinaryStoredEvidenceIsRefused() throws Exception {
        seedRaw(new StoredField(ChunkEvidenceProjection.STORED_FIELD, "not-binary"),
                "evidence", "evidence#legacy#0");
        try (var store = open(mapping())) {
            assertThatThrownBy(() -> store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL)))
                    .isInstanceOf(UncheckedIOException.class)
                    .hasRootCauseMessage("chunk evidence is not binary protobuf");
        }
    }

    @Test
    void storedEvidenceWithoutChunkIdOrDocIdIsRefused() throws Exception {
        byte[] bytes = validEvidence().toByteArray();
        seedRaw(new StoredField(ChunkEvidenceProjection.STORED_FIELD, bytes), "evidence", null);
        try (var store = open(mapping())) {
            assertThatThrownBy(() -> store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL)))
                    .isInstanceOf(UncheckedIOException.class)
                    .hasRootCauseMessage("stored chunk evidence on hit without chunk_id");
        }
        seedRaw(new StoredField(ChunkEvidenceProjection.STORED_FIELD, bytes), null, "evidence#legacy#0");
        try (var store = open(mapping())) {
            assertThatThrownBy(() -> store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL)))
                    .isInstanceOf(UncheckedIOException.class)
                    .hasRootCauseMessage("stored chunk evidence on hit without doc_id");
        }
    }

    @Test
    void forChunkCarriesTheSha256OfTheChunkText() {
        var mapper = new ProtoFieldMapperImpl(new DescriptorRegistry());
        var sourceEvidence = ChunkEvidenceProjection.source(mapping(), document(BODY), BODY, mapper);
        assertThat(sourceEvidence.hasContentDigest()).isFalse();
        var chunk = new Chunk(0, BODY.substring(0, 4), 0, 4, 1);
        var evidence = ChunkEvidenceProjection.forChunk(sourceEvidence, chunk, BODY);
        assertThat(evidence.getContentDigest())
                .isEqualTo("73473dcc12b763085904a5279d048c4d5b3b008c46f1f32443b99de04aa83a14");
    }

    @Test
    void nullAndMissingLaneProjectionArgumentsFailFast() {
        var mapper = new ProtoFieldMapperImpl(new DescriptorRegistry());
        var served = mapping();
        var doc = document(BODY);
        assertThatThrownBy(() -> ChunkEvidenceProjection.checked(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("chunk evidence must not be null");
        assertThatThrownBy(() -> ChunkEvidenceProjection.source(null, doc, BODY, mapper))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("served mapping must not be null");
        assertThatThrownBy(() -> ChunkEvidenceProjection.source(served, null, BODY, mapper))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("document must not be null");
        assertThatThrownBy(() -> ChunkEvidenceProjection.source(served, doc, null, mapper))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("source text must not be null");
        assertThatThrownBy(() -> ChunkEvidenceProjection.source(served, doc, BODY, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("field mapper must not be null");
        var lexicalOnly = RepoDocumentMapping.served();
        assertThatThrownBy(() -> ChunkEvidenceProjection.source(lexicalOnly, doc, BODY, mapper))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("served mapping has no chunk lane");

        assertThatThrownBy(() -> ChunkEvidenceProjection.requireUnreserved(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("served mapping must not be null");

        var sourceEvidence = ChunkEvidenceProjection.source(served, doc, BODY, mapper);
        var chunk = new Chunk(0, BODY.substring(0, 4), 0, 4, 1);
        assertThatThrownBy(() -> ChunkEvidenceProjection.forChunk(null, chunk, BODY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("source evidence must not be null");
        assertThatThrownBy(() -> ChunkEvidenceProjection.forChunk(sourceEvidence, null, BODY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("chunk must not be null");
        assertThatThrownBy(() -> ChunkEvidenceProjection.forChunk(sourceEvidence, chunk, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("source text must not be null");
        assertThatThrownBy(() -> ChunkEvidenceProjection.forChunk(sourceEvidence, chunk, "hi"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not match source text");
        assertThatThrownBy(() -> ChunkEvidenceProjection.forChunk(sourceEvidence, chunk, "Other text"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not match source text");

        assertThatThrownBy(() -> SearchHitDecoding.fromDocument(null, 1.0f, "doc_id", Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("document must not be null");
        assertThatThrownBy(() -> SearchHitDecoding.fromDocument(
                new org.apache.lucene.document.Document(), 1.0f, " ", Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("docIdField must not be blank");
        assertThatThrownBy(() -> SearchHitDecoding.fromDocument(
                new org.apache.lucene.document.Document(), 1.0f, "doc_id", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("hints must not be null");

        var block = new ArrayList<org.apache.lucene.document.Document>();
        var writeWithoutEmbedder =
                new ChunkEvidenceProjection.ChunkWrite(served, null, mapper, null);
        assertThatThrownBy(() -> new ChunkEvidenceProjection.ChunkWrite(null, null, mapper, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("served mapping must not be null");
        assertThatThrownBy(() -> new ChunkEvidenceProjection.ChunkWrite(served, null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("field mapper must not be null");
        assertThatThrownBy(() -> ChunkEvidenceProjection.appendChunkChildren(
                null, "doc-1", doc, block))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("chunk write context must not be null");
        assertThatThrownBy(() -> ChunkEvidenceProjection.appendChunkChildren(
                writeWithoutEmbedder, " ", doc, block))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("docId must not be blank");
        assertThatThrownBy(() -> ChunkEvidenceProjection.appendChunkChildren(
                writeWithoutEmbedder, "doc-1", doc, block))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("embedding provider must not be null");
        assertThatThrownBy(() -> ChunkEvidenceProjection.appendChunkChildren(
                writeWithoutEmbedder, "doc-1", doc, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("block must not be null");
    }

    @Test
    void aSharedCacheEmbedsTheSameBodyOnceAcrossDocuments() {
        var delegate = new SearchTestProvider();
        var embedded = new ArrayList<String>();
        var counting = new ai.protomolt.proto.search.embedding.EmbeddingProvider() {
            public String providerId() { return delegate.providerId(); }
            public int dimension() { return delegate.dimension(); }
            public float[] embed(String text) {
                embedded.add(text);
                return delegate.embed(text);
            }
        };
        var mapper = new ProtoFieldMapperImpl(new DescriptorRegistry());
        var cache = ai.protomolt.proto.search.chunk.EmbeddingCache.inMemory(64);
        var write = new ChunkEvidenceProjection.ChunkWrite(
                mapping(), counting, mapper, null, cache);

        var first = new ArrayList<org.apache.lucene.document.Document>();
        ChunkEvidenceProjection.appendChunkChildren(write, "doc-a", document(BODY), first);
        int embeddedOnce = embedded.size();
        assertThat(embeddedOnce).isPositive();

        var second = new ArrayList<org.apache.lucene.document.Document>();
        ChunkEvidenceProjection.appendChunkChildren(write, "doc-b", document(BODY), second);
        assertThat(embedded).hasSize(embeddedOnce);
        assertThat(second).hasSameSizeAs(first);
    }

    @Test
    void blankSourceTextDerivesNoChunksAndSingleChunkCoversWholeText() {
        try (var store = open(mapping())) {
            for (String blank : List.of("", "   \n\t ")) {
                var doc = Document.newBuilder().setDocId("blank")
                        .setSearchMetadata(SearchMetadata.newBuilder().setTitle("needle").setBody(blank))
                        .build();
                var result = store.index(SUBJECT, doc);
                assertThat(result.chunksIndexed()).isZero();
                assertThat(result.policyDigest()).isEmpty();
                assertThat(store.search(SUBJECT, query(SearchLane.SEARCH_LANE_VECTOR))).isEmpty();
                var lexicalHits = store.search(SUBJECT, query(SearchLane.SEARCH_LANE_LEXICAL));
                assertThat(lexicalHits).hasSize(1);
                assertThat(lexicalHits.getFirst().hasChunkEvidence()).isFalse();
            }

            String singleSentence = "Exact needle span.";
            var singleResult = store.index(SUBJECT, document(singleSentence));
            assertThat(singleResult.chunksIndexed()).isEqualTo(1);
            var vectorHits = store.search(SUBJECT, query(SearchLane.SEARCH_LANE_VECTOR));
            assertThat(vectorHits).hasSize(1);
            var evidence = vectorHits.getFirst().getChunkEvidence();
            assertThat(evidence.getStartOffset()).isZero();
            assertThat(evidence.getEndOffset()).isEqualTo(singleSentence.length());
            assertThat(singleSentence.substring(0, Math.toIntExact(evidence.getEndOffset())))
                    .isEqualTo(singleSentence);
        }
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

    private static ChunkEvidence validEvidence() {
        return ChunkEvidence.newBuilder().setSourceField("body")
                .setLineage(Lineage.newBuilder()
                        .setProducerId("chunker").setProducerVersion("1").setConfigId(SearchServicesTest.policy().digest()))
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT)
                .setSourceTextBinding(SourceTextBinding.newBuilder()
                        .setResolvedTextSha256("a".repeat(64)).setUtf8Length(12)).build();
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

    private void seedRaw(Field evidenceField, String docId, String chunkId) throws Exception {
        try (var directory = FSDirectory.open(work.resolve(SUBJECT));
                var analyzer = new StandardAnalyzer();
                var writer = new IndexWriter(directory, new IndexWriterConfig(analyzer))) {
            writer.deleteAll();
            var child = new org.apache.lucene.document.Document();
            if (docId != null) child.add(new StringField("doc_id", docId, Field.Store.YES));
            if (chunkId != null) child.add(new StringField(LuceneSearchStore.CHUNK_ID_FIELD, chunkId, Field.Store.YES));
            child.add(new TextField(RepoDocumentMapping.BODY_FIELD, "needle", Field.Store.YES));
            if (evidenceField != null) child.add(evidenceField);
            writer.addDocument(child);
        }
    }
}
