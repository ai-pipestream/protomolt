package ai.protomolt.proto.search.service;

import ai.protomolt.proto.formats.Formats;
import ai.protomolt.proto.mapper.MappingException;
import ai.protomolt.proto.mapper.ProtoFieldMapper;
import ai.protomolt.proto.repo.semantic.v1.Lineage;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.search.chunk.Chunk;
import ai.protomolt.proto.search.chunk.PolicyDerivation;
import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.index.lucene.LuceneFieldSpecs;
import ai.protomolt.proto.search.index.spi.MappingValues;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.validate.ProtoValidator;
import com.google.protobuf.Message;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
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
    static final String STORED_FIELD = "_protomolt_chunk_evidence";

    private static final int POLICY_DIGEST_PREFIX_LENGTH = 12;
    private static final ProtoValidator VALIDATOR = ProtoValidator.create();

    private ChunkEvidenceProjection() {}

    /**
     * Refuses any subject mapping whose identity field, mapped fields, or
     * chunk-lane fields collide with the reserved {@link #STORED_FIELD}.
     *
     * @param served served subject definition to check
     * @throws IllegalArgumentException when {@code served} is null or declares
     *         {@link #STORED_FIELD}
     */
    static void requireUnreserved(ServedMapping served) {
        if (served == null) {
            throw new IllegalArgumentException("served mapping must not be null");
        }
        boolean collides = served.docIdField().equals(STORED_FIELD)
                || served.mapping().fields().stream()
                        .anyMatch(field -> field.fieldName().equals(STORED_FIELD));
        ServedMapping.ChunkLane lane = served.chunkLane();
        if (!collides && lane != null) {
            collides = lane.sourceField().equals(STORED_FIELD)
                    || lane.vectorField().equals(STORED_FIELD);
        }
        if (collides) {
            throw new IllegalArgumentException("reserved index field: " + STORED_FIELD);
        }
    }

    /**
     * Validates a decoded {@link ChunkEvidence} message against structural,
     * range, lineage, and {@link SourceTextBinding} invariants.
     *
     * <p>Requires non-negative, non-inverted offsets within
     * {@code source_text_binding.utf8_length} (valid for every defined
     * {@link OffsetUnit}), a defined offset unit, non-blank {@code source_field},
     * non-blank {@code source_field_path} when present, non-blank lineage
     * fields, and a valid {@code source_text_binding}.
     *
     * @param evidence chunk evidence to validate
     * @return the validated {@code evidence} instance
     * @throws IOException when any invariant or binding rule fails
     * @throws IllegalArgumentException when {@code evidence} is null
     */
    static ChunkEvidence checked(ChunkEvidence evidence) throws IOException {
        if (evidence == null) {
            throw new IllegalArgumentException("chunk evidence must not be null");
        }
        if (evidence.getStartOffset() < 0 || evidence.getEndOffset() < evidence.getStartOffset()
                || evidence.getOffsetUnit() == OffsetUnit.OFFSET_UNIT_UNSPECIFIED
                || evidence.getOffsetUnit() == OffsetUnit.UNRECOGNIZED
                || !evidence.hasSourceTextBinding() || evidence.getSourceField().isBlank()
                || !evidence.hasLineage() || evidence.getLineage().getProducerId().isBlank()
                || evidence.getLineage().getProducerVersion().isBlank()
                || (evidence.hasSourceFieldPath() && evidence.getSourceFieldPath().isBlank())) {
            throw new IOException(
                    "invalid stored chunk evidence: missing source/unit/lineage or invalid offsets");
        }
        if (!Formats.isSha256Hex(evidence.getLineage().getConfigId())) {
            throw new IOException("invalid stored chunk evidence: lineage.config_id must be a SHA-256 hex digest");
        }
        var verdict = VALIDATOR.validate(evidence.getSourceTextBinding());
        if (!verdict.valid()) {
            throw new IOException("invalid stored chunk evidence binding: " + verdict.violations());
        }
        if (evidence.getEndOffset() > evidence.getSourceTextBinding().getUtf8Length()) {
            throw new IOException(
                    "invalid stored chunk evidence: end_offset exceeds source utf8_length");
        }
        return evidence;
    }

    /**
     * Builds source-level {@link ChunkEvidence} (without per-chunk offsets) for
     * the exact text passed to the subject's chunker.
     *
     * <p>Records {@link OffsetUnit#OFFSET_UNIT_UTF16_CODE_UNIT}, the SHA-256 and
     * UTF-8 byte length of {@code text}, {@code source_field}, and chunker
     * lineage. Sets {@code source_field_path} only when a unique indexable
     * mapping field for {@code source_field} resolves on {@code document} to a
     * string strictly equal to {@code text}.
     *
     * @param served served subject configuration; must carry a chunk lane
     * @param document source protobuf message being indexed
     * @param text exact source text passed to the chunker
     * @param mapper field mapper used to verify {@code source_field_path}
     * @return source-level chunk evidence ready for per-chunk offset specialization
     * @throws IllegalArgumentException when any argument is null, the mapping
     *         has no chunk lane, or resolving the mapped source path fails
     */
    static ChunkEvidence source(ServedMapping served, Message document, String text,
            ProtoFieldMapper mapper) {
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
                        .setResolvedTextSha256(sha256(utf8))
                        .setUtf8Length(utf8.length))
                .setLineage(Lineage.newBuilder()
                        .setProducerId(lane.policy().chunking().strategy())
                        .setProducerVersion(Integer.toString(lane.policy().chunking().strategyVersion()))
                        .setConfigId(lane.policy().digest()));
        var fields = served.mapping().indexable().stream()
                .filter(field -> field.fieldName().equals(lane.sourceField()))
                .toList();
        // An arbitrary callback may normalize or compose text; only one exact
        // descriptor-mapped string justifies binding a path back into the document.
        if (fields.size() == 1 && !fields.getFirst().path().isBlank()) {
            String path = fields.getFirst().path();
            try {
                if (text.equals(MappingValues.read(mapper, document, path, true))) {
                    evidence.setSourceFieldPath(path);
                }
            } catch (MappingException e) {
                throw new IllegalArgumentException("cannot resolve chunk source '" + path + "'", e);
            }
        }
        return evidence.build();
    }

    /**
     * Specializes source-level evidence with a derived chunk's UTF-16 offset
     * span and verifies the span matches {@code sourceText} before storage.
     *
     * @param sourceEvidence source-level evidence from {@link #source}
     * @param chunk derived chunk carrying half-open UTF-16 offsets
     * @param sourceText complete source text that produced {@code chunk}
     * @return validated chunk-level evidence
     * @throws IllegalArgumentException when any argument is null or the chunk
     *         offsets disagree with {@code sourceText}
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
                || !sourceText.substring(chunk.startOffset(), chunk.endOffset()).equals(chunk.text())) {
            throw new IllegalArgumentException(
                    "chunk span [" + chunk.startOffset() + ", " + chunk.endOffset()
                            + ") does not match source text");
        }
        ChunkEvidence built = sourceEvidence.toBuilder()
                .setStartOffset(chunk.startOffset())
                .setEndOffset(chunk.endOffset())
                .build();
        try {
            return checked(built);
        } catch (IOException e) {
            throw new IllegalStateException("constructed invalid chunk evidence", e);
        }
    }

    /**
     * Derives chunk children for {@code document} under {@code served}'s chunk
     * lane and appends them to {@code block}.
     *
     * <p>Subjects without a chunk lane or documents whose lane text is null or
     * blank produce zero children and return an empty digest.
     *
     * @param served served subject configuration
     * @param docId non-blank document identity
     * @param document source protobuf message
     * @param embedder embedding provider for the chunk lane (required when the
     *        lane produces text)
     * @param mapper field mapper for source-path verification
     * @param block target Lucene document block receiving chunk children first
     * @return 12-character policy digest prefix, or empty when no chunks derive
     * @throws IllegalArgumentException when required arguments are null/blank
     */
    static String appendChunkChildren(
            ServedMapping served,
            String docId,
            Message document,
            EmbeddingProvider embedder,
            ProtoFieldMapper mapper,
            List<Document> block) {
        if (served == null) {
            throw new IllegalArgumentException("served mapping must not be null");
        }
        if (docId == null || docId.isBlank()) {
            throw new IllegalArgumentException("docId must not be blank");
        }
        if (document == null) {
            throw new IllegalArgumentException("document must not be null");
        }
        if (mapper == null) {
            throw new IllegalArgumentException("field mapper must not be null");
        }
        if (block == null) {
            throw new IllegalArgumentException("block must not be null");
        }
        ServedMapping.ChunkLane lane = served.chunkLane();
        if (lane == null) {
            return "";
        }
        String text = lane.sourceText().apply(document);
        if (text == null || text.isBlank()) {
            return "";
        }
        if (embedder == null) {
            throw new IllegalArgumentException("embedding provider must not be null");
        }
        ChunkEvidence sourceEvidence = source(served, document, text, mapper);
        List<PolicyDerivation.DerivedChunk> derived =
                new PolicyDerivation(embedder).derive(text, lane.policy());
        if (derived.isEmpty()) {
            return "";
        }
        String digest = lane.policy().digest().substring(0, POLICY_DIGEST_PREFIX_LENGTH);
        for (PolicyDerivation.DerivedChunk derivedChunk : derived) {
            Chunk chunk = derivedChunk.chunk();
            Document child = new Document();
            child.add(new StringField(
                    LuceneSearchStore.CHUNK_ID_FIELD,
                    docId + "#" + digest + "#" + chunk.ordinal(),
                    Field.Store.YES));
            child.add(new StringField(served.docIdField(), docId, Field.Store.YES));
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

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("JDK SHA-256 is unavailable", e);
        }
    }
}
