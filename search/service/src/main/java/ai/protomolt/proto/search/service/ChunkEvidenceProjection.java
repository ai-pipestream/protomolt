package ai.protomolt.proto.search.service;

import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.mapper.ProtoFieldMapper;
import ai.protomolt.proto.repo.semantic.v1.Lineage;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.search.chunk.Chunk;
import ai.protomolt.proto.search.chunk.EmbeddingCache;
import ai.protomolt.proto.search.chunk.PolicyDerivation;
import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.index.lucene.LuceneFieldSpecs;
import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.ChunkProvenance;
import ai.protomolt.proto.search.index.spi.MappingValues;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import com.google.protobuf.Message;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;

/**
 * Package-private projection and validation of index-time {@link ChunkEvidence}
 * for {@link LuceneSearchStore}.
 *
 * <p>Projects provenance from the exact source string passed to the chunker,
 * builds Lucene chunk-child documents carrying validated binary protobuf
 * evidence under {@link #STORED_FIELD}, and enforces invariants on read-back.
 */
final class ChunkEvidenceProjection {

    /**
     * Reserved Lucene stored field carrying binary serialized
     * {@link ChunkEvidence} on chunk children: {@value}.
     */
    static final String STORED_FIELD = ChunkEvidences.EVIDENCE_FIELD;

    private static final int POLICY_DIGEST_PREFIX_LENGTH = 12;

    /**
     * Subject-level dependencies for deriving chunk children onto a Lucene block.
     *
     * @param served served subject configuration
     * @param embedder embedding provider for the chunk lane (required when text is non-blank)
     * @param mapper protobuf field mapper for verifying {@code source_field_path}
     * @param provenance optional repository and source provenance
     * @param cache derived chunk vectors shared across writes; null stores nothing
     */
    record ChunkWrite(
            ServedMapping served,
            EmbeddingProvider embedder,
            ProtoFieldMapper mapper,
            ChunkProvenance provenance,
            EmbeddingCache cache) {

        ChunkWrite {
            if (served == null) {
                throw new IllegalArgumentException("served mapping must not be null");
            }
            if (mapper == null) {
                throw new IllegalArgumentException("field mapper must not be null");
            }
            provenance = provenance == null ? ChunkProvenance.NONE : provenance;
            cache = cache == null ? EmbeddingCache.none() : cache;
        }

        ChunkWrite(
                ServedMapping served,
                EmbeddingProvider embedder,
                ProtoFieldMapper mapper,
                ChunkProvenance provenance) {
            this(served, embedder, mapper, provenance, EmbeddingCache.none());
        }
    }

    private ChunkEvidenceProjection() {}

    /**
     * Refuses any subject mapping whose identity field, mapped fields, or
     * chunk-lane fields collide with reserved chunk fields.
     *
     * @param served served subject definition to check
     * @throws IllegalArgumentException when {@code served} is null or declares
     *         {@link #STORED_FIELD}
     */
    static void requireUnreserved(ServedMapping served) {
        if (served == null) {
            throw new IllegalArgumentException("served mapping must not be null");
        }
        ChunkEvidences.requireUnreserved(served.mapping());
        boolean collides = ChunkEvidences.isReservedField(served.docIdField());
        ServedMapping.ChunkLane lane = served.chunkLane();
        if (!collides && lane != null) {
            collides = ChunkEvidences.isReservedField(lane.sourceField())
                    || ChunkEvidences.isReservedField(lane.vectorField());
        }
        if (collides) {
            throw new IllegalArgumentException("reserved index field: " + STORED_FIELD);
        }
    }

    /**
     * Validates a decoded {@link ChunkEvidence} message against structural,
     * range, lineage, provenance, and {@link SourceTextBinding} invariants.
     *
     * @param evidence chunk evidence to validate
     * @return the validated {@code evidence} instance
     * @throws IOException when any invariant or binding rule fails
     * @throws IllegalArgumentException when {@code evidence} is null
     */
    static ChunkEvidence checked(ChunkEvidence evidence) throws IOException {
        return ChunkEvidences.checked(evidence);
    }

    /**
     * Builds source-level {@link ChunkEvidence} (without per-chunk offsets) for
     * the exact text passed to the subject's chunker.
     */
    static ChunkEvidence source(
            ServedMapping served,
            Message document,
            String text,
            ProtoFieldMapper mapper) {
        return source(served, document, text, mapper, ChunkProvenance.NONE);
    }

    /**
     * Builds source-level {@link ChunkEvidence} with optional repository provenance.
     */
    static ChunkEvidence source(
            ServedMapping served,
            Message document,
            String text,
            ProtoFieldMapper mapper,
            ChunkProvenance provenance) {
        if (served == null) {
            throw new IllegalArgumentException("served mapping must not be null");
        }
        if (document == null) {
            throw new IllegalArgumentException("document must not be null");
        }
        if (text == null) {
            throw new IllegalArgumentException("source text must not be null");
        }
        if (mapper == null) {
            throw new IllegalArgumentException("field mapper must not be null");
        }
        ServedMapping.ChunkLane lane = served.chunkLane();
        if (lane == null) {
            throw new IllegalArgumentException("served mapping has no chunk lane");
        }
        byte[] utf8 = text.getBytes(StandardCharsets.UTF_8);
        ChunkEvidence.Builder evidence = ChunkEvidence.newBuilder()
                .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT)
                .setSourceField(lane.sourceField())
                .setSourceTextBinding(SourceTextBinding.newBuilder()
                        .setResolvedTextSha256(ChunkEvidences.sha256Hex(utf8))
                        .setUtf8Length(utf8.length))
                .setLineage(Lineage.newBuilder()
                        .setProducerId(lane.policy().chunking().strategy())
                        .setProducerVersion(
                                Integer.toString(lane.policy().chunking().strategyVersion()))
                        .setConfigId(lane.policy().digest()));
        var fields = served.mapping().indexable().stream()
                .filter(field -> field.fieldName().equals(lane.sourceField()))
                .toList();
        if (fields.size() == 1 && !fields.getFirst().path().isBlank()) {
            String path = fields.getFirst().path();
            try {
                if (text.equals(MappingValues.read(mapper, document, path, true))) {
                    evidence.setSourceFieldPath(path);
                }
            } catch (MappingException e) {
                throw new IllegalArgumentException(
                        "cannot resolve chunk source '" + path + "'", e);
            }
        }
        String docId = served.docId().apply(document);
        ChunkProvenance effective =
                (provenance == null ? ChunkProvenance.NONE : provenance).withDocument(document);
        ChunkEvidences.applyProvenance(evidence, effective, docId);
        return evidence.build();
    }

    /**
     * Specializes source-level evidence with a derived chunk's UTF-16 offset
     * span and verifies the span matches {@code sourceText} before storage.
     */
    static ChunkEvidence forChunk(ChunkEvidence sourceEvidence, Chunk chunk, String sourceText) {
        if (sourceEvidence == null) {
            throw new IllegalArgumentException("source evidence must not be null");
        }
        if (chunk == null) {
            throw new IllegalArgumentException("chunk must not be null");
        }
        if (sourceText == null) {
            throw new IllegalArgumentException("source text must not be null");
        }
        if (chunk.endOffset() > sourceText.length()
                || !sourceText.substring(chunk.startOffset(), chunk.endOffset())
                        .equals(chunk.text())) {
            throw new IllegalArgumentException(
                    "chunk span [" + chunk.startOffset() + ", " + chunk.endOffset()
                            + ") does not match source text");
        }
        ChunkEvidence built = sourceEvidence.toBuilder()
                .setStartOffset(chunk.startOffset())
                .setEndOffset(chunk.endOffset())
                .setContentDigest(ChunkEvidences.sha256Hex(
                        chunk.text().getBytes(StandardCharsets.UTF_8)))
                .build();
        try {
            return checked(built);
        } catch (IOException e) {
            throw new IllegalStateException("constructed invalid chunk evidence", e);
        }
    }

    /**
     * Derives chunk children for {@code document} under {@code write.served()}'s
     * chunk lane and appends them to {@code block}.
     *
     * @param write subject mapping, embedder, field mapper, and provenance
     * @param docId non-blank document identity
     * @param document source protobuf message
     * @param block target Lucene document block receiving chunk children first
     * @return 12-character policy digest prefix, or empty when no chunks derive
     */
    static String appendChunkChildren(
            ChunkWrite write,
            String docId,
            Message document,
            List<Document> block) {
        if (write == null) {
            throw new IllegalArgumentException("chunk write context must not be null");
        }
        if (docId == null || docId.isBlank()) {
            throw new IllegalArgumentException("docId must not be blank");
        }
        if (document == null) {
            throw new IllegalArgumentException("document must not be null");
        }
        if (block == null) {
            throw new IllegalArgumentException("block must not be null");
        }
        ServedMapping served = write.served();
        ServedMapping.ChunkLane lane = served.chunkLane();
        if (lane == null) {
            return "";
        }
        String text = lane.sourceText().apply(document);
        if (text == null || text.isBlank()) {
            return "";
        }
        if (write.embedder() == null) {
            throw new IllegalArgumentException("embedding provider must not be null");
        }
        ChunkEvidence sourceEvidence =
                source(served, document, text, write.mapper(), write.provenance());
        List<PolicyDerivation.DerivedChunk> derived =
                new PolicyDerivation(write.embedder(), write.cache()).derive(text, lane.policy());
        if (derived.isEmpty()) {
            return "";
        }
        String digest = lane.policy().digest().substring(0, POLICY_DIGEST_PREFIX_LENGTH);
        String blockId = LuceneSearchStore.blockId(write.provenance(), docId);
        for (PolicyDerivation.DerivedChunk derivedChunk : derived) {
            Chunk chunk = derivedChunk.chunk();
            Document child = new Document();
            child.add(new StringField(
                    LuceneSearchStore.CHUNK_ID_FIELD,
                    docId + "#" + digest + "#" + chunk.ordinal(),
                    Field.Store.YES));
            child.add(new StringField(served.docIdField(), docId, Field.Store.YES));
            LuceneSearchStore.stampBlockIdentity(child, blockId, write.provenance());
            child.add(new StoredField(
                    STORED_FIELD,
                    forChunk(sourceEvidence, chunk, text).toByteArray()));
            if (lane.policy().storeChunkText()) {
                child.add(new StoredField(LuceneSearchStore.CHUNK_TEXT_FIELD, chunk.text()));
            }
            child.add(new KnnFloatVectorField(
                    lane.vectorField(),
                    derivedChunk.vector(),
                    LuceneFieldSpecs.similarityFunction(lane.policy().embedding().similarity())));
            block.add(child);
        }
        return digest;
    }
}
