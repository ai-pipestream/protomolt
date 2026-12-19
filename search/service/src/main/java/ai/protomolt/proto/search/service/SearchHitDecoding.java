package ai.protomolt.proto.search.service;

import ai.protomolt.proto.search.index.spi.ResolvedFieldHint;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.StoredValue;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.util.BytesRef;

/**
 * Package-private Lucene hit decoding for {@link LuceneSearchStore}.
 *
 * <p>Decodes one stored Lucene {@link Document} into a {@link SearchHit}, typing
 * user-mapped fields through {@link StoredHintDecoding} and validating any
 * stored {@link ChunkEvidence} through {@link ChunkEvidenceProjection}.
 */
final class SearchHitDecoding {

    private SearchHitDecoding() {}

    /**
     * Converts a stored Lucene document and its raw engine score into a
     * {@link SearchHit}.
     *
     * <p>Sets both {@code score} and {@code engine_score} to {@code score} so
     * downstream fusion preserves the original engine score. The reserved
     * {@link ChunkEvidenceProjection#STORED_FIELD} field is decoded into
     * {@code chunk_evidence} and omitted from {@code stored}.
     *
     * @param doc stored Lucene document for the matched hit
     * @param score raw Lucene score for the hit
     * @param docIdField index field carrying the parent document identity
     * @param hints mapping field hints keyed by index field name
     * @return decoded hit with validated chunk evidence when present
     * @throws IOException when stored chunk evidence is non-binary, duplicate,
     *         malformed protobuf, fails invariant validation, or appears on a
     *         hit missing {@code chunk_id} or {@code doc_id}
     * @throws IllegalArgumentException when {@code doc}, {@code hints}, or
     *         {@code docIdField} is null or blank
     */
    static SearchHit fromDocument(
            Document doc,
            float score,
            String docIdField,
            Map<String, ResolvedFieldHint> hints) throws IOException {
        if (doc == null) {
            throw new IllegalArgumentException("document must not be null");
        }
        if (docIdField == null || docIdField.isBlank()) {
            throw new IllegalArgumentException("docIdField must not be blank");
        }
        if (hints == null) {
            throw new IllegalArgumentException("hints must not be null");
        }
        SearchHit.Builder hit = SearchHit.newBuilder()
                .setScore(score)
                .setEngineScore(score);
        for (IndexableField field : doc.getFields()) {
            if (field.name().equals(ChunkEvidenceProjection.STORED_FIELD)) {
                if (hit.hasChunkEvidence()) {
                    throw new IOException("duplicate stored chunk evidence");
                }
                BytesRef bytes = field.binaryValue();
                if (bytes == null) {
                    throw new IOException("chunk evidence is not binary protobuf");
                }
                hit.setChunkEvidence(ChunkEvidenceProjection.checked(
                        ChunkEvidence.parseFrom(
                                ByteBuffer.wrap(bytes.bytes, bytes.offset, bytes.length))));
                continue;
            }
            if (field.name().equals(LuceneSearchStore.BLOCK_ID_FIELD)
                    || field.name().equals(LuceneSearchStore.ADDRESS_FIELD)) {
                continue;
            }
            StoredValue value = StoredHintDecoding.storedValue(hints.get(field.name()), field);
            if (value != null) {
                hit.putStored(field.name(), value);
            }
        }
        var addressBytes = doc.getBinaryValue(LuceneSearchStore.ADDRESS_FIELD);
        if (addressBytes != null) {
            hit.setAddress(ai.protomolt.proto.repo.v1.NodeAddress.parseFrom(
                    java.nio.ByteBuffer.wrap(addressBytes.bytes, addressBytes.offset, addressBytes.length)));
        }
        String docId = doc.get(docIdField);
        String chunkId = doc.get(LuceneSearchStore.CHUNK_ID_FIELD);
        if (hit.hasChunkEvidence()) {
            ai.protomolt.proto.search.index.spi.ChunkEvidences.checkedForHit(
                    hit.getChunkEvidence(), docId, chunkId);
        }
        hit.setDocId(docId == null ? "" : docId);
        if (chunkId != null) {
            hit.setChunkId(chunkId);
        }
        return hit.build();
    }
}
