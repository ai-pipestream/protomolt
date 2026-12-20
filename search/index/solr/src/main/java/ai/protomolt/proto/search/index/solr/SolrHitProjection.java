package ai.protomolt.proto.search.index.solr;

import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.DocumentSegmentChunks;
import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.MapMode;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.StoredValue;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/**
 * Projects Solr document and chunk hits into the shared {@link SearchHit}
 * contract.
 *
 * <p>Plain document hits take {@code doc_id} from Solr {@code id} and never
 * fabricate chunk identity or repository lineage from arbitrary stored fields.
 * Chunk hits decode and validate binary protobuf {@link ChunkEvidence} stored
 * under {@link ChunkEvidences#EVIDENCE_FIELD}.
 */
final class SolrHitProjection {

    private SolrHitProjection() {}

    static SearchHit document(
            String id,
            Map<String, Object> fields,
            IndexMapping mapping,
            double engineScore,
            Double rerankScore) throws IOException {
        if (fields == null) {
            throw new IOException("Solr hit '" + id + "' has no fields");
        }
        SearchHit.Builder hit = scoredBuilder(id, engineScore, rerankScore).setDocId(id);
        populateStoredFields(hit, id, fields, mapping, false);
        return hit.build();
    }

    static SearchHit chunk(
            String id,
            Map<String, Object> fields,
            IndexMapping mapping,
            double engineScore,
            Double rerankScore) throws IOException {
        if (fields == null) {
            throw new IOException("Solr chunk hit '" + id + "' has no fields");
        }
        String docId = requiredString(fields, ChunkEvidences.DOC_ID_FIELD, id);
        String chunkId = requiredString(fields, ChunkEvidences.CHUNK_ID_FIELD, id);
        Object rawEvidence = unwrapSingular(fields.get(ChunkEvidences.EVIDENCE_FIELD));
        ChunkEvidence evidence = ChunkEvidences.checkedForHit(
                ChunkEvidences.decodeBase64(rawEvidence, id), docId, chunkId);
        SearchHit.Builder hit = scoredBuilder(id, engineScore, rerankScore)
                .setDocId(docId)
                .setChunkId(chunkId)
                .setChunkEvidence(evidence);
        populateStoredFields(hit, id, fields, mapping, true);
        Object rawChunkText = unwrapSingular(fields.get(ChunkEvidences.CHUNK_TEXT_FIELD));
        if (!hit.containsStored(ChunkEvidences.CHUNK_TEXT_FIELD)
                && rawChunkText instanceof String chunkText) {
            hit.putStored(ChunkEvidences.CHUNK_TEXT_FIELD,
                    StoredValue.newBuilder().setStringValue(chunkText).build());
        }
        return hit.build();
    }

    static String extractCandidateText(SolrHit hit, String textField) {
        Object value = unwrapSingular(hit.fields().get(textField));
        if (!(value instanceof String text)) {
            throw new IllegalStateException("Solr hit '" + hit.id()
                    + "' has no String field '" + textField + "'; found "
                    + (value == null ? "nothing" : value.getClass().getName()));
        }
        return text;
    }

    private static SearchHit.Builder scoredBuilder(
            String id, double engineScore, Double rerankScore) throws IOException {
        float score = (float) (rerankScore == null ? engineScore : rerankScore);
        if (!Float.isFinite(score)) {
            throw new IOException("Ranking score on Solr hit '" + id + "' overflows SearchHit.score");
        }
        SearchHit.Builder hit = SearchHit.newBuilder()
                .setEngineScore(engineScore)
                .setScore(score);
        if (rerankScore != null) {
            hit.setRerankScore(rerankScore);
        }
        return hit;
    }

    private static String requiredString(
            Map<String, Object> fields, String fieldName, String hitId) throws IOException {
        Object raw = unwrapSingular(fields.get(fieldName));
        if (!(raw instanceof String text) || text.isBlank()) {
            throw new IOException("Solr chunk hit '" + hitId + "' requires non-blank " + fieldName);
        }
        return text;
    }

    /**
     * Solr's stock {@code text_general}/{@code text_en} field types declare
     * {@code multiValued="true"} at the type level unless overridden on the
     * field, returning a single-element array for singular fields.
     */
    private static Object unwrapSingular(Object raw) {
        if (raw instanceof List<?> list && list.size() == 1) {
            return list.getFirst();
        }
        return raw;
    }

    private static void populateStoredFields(
            SearchHit.Builder hit,
            String id,
            Map<String, Object> fields,
            IndexMapping mapping,
            boolean skipSemanticSubtrees) throws IOException {
        for (IndexMapping.IndexedField field : mapping.fields()) {
            if (ChunkEvidences.isReservedField(field.fieldName())) {
                throw new IOException(
                        "Reserved chunk evidence field in mapping: " + field.fieldName());
            }
            if (skipSemanticSubtrees && DocumentSegmentChunks.isSemanticSubtree(field.path())) {
                continue;
            }
            Object value = fields.get(field.fieldName());
            if (!field.stored()
                    || field.hint().isSkip()
                    || field.type() == IndexFieldKind.VECTOR
                    || value == null) {
                continue;
            }
            boolean foldedMap = field.hint().mapMode() == MapMode.JSON;
            try {
                if (field.repeated() && !foldedMap) {
                    throw new IllegalArgumentException(
                            "StoredValue cannot represent repeated values");
                }
                Object scalarInput = unwrapSingular(value);
                if (scalarInput instanceof List<?>) {
                    throw new IllegalArgumentException(
                            "Expected singular stored value but received multi-valued list");
                }
                hit.putStored(field.fieldName(), scalar(field, scalarInput, foldedMap));
            } catch (IllegalArgumentException
                    | ArithmeticException
                    | ClassCastException
                    | DateTimeException e) {
                throw new IOException("Invalid " + field.type() + " stored field '"
                        + field.fieldName() + "' on Solr hit '" + id + "'", e);
            }
        }
    }

    private static StoredValue scalar(
            IndexMapping.IndexedField field, Object value, boolean foldedMap) {
        StoredValue.Builder cell = StoredValue.newBuilder();
        if (foldedMap) {
            return cell.setStringValue((String) value).build();
        }
        return switch (field.type()) {
            case TEXT, KEYWORD -> cell.setStringValue((String) value).build();
            case BOOLEAN -> cell.setBoolValue((Boolean) value).build();
            case INT32 -> cell.setInt64Value(Math.toIntExact(integer(value))).build();
            case INT64 -> cell.setInt64Value(integer(value)).build();
            case FLOAT, DOUBLE -> cell.setDoubleValue(floating(value, field.type())).build();
            case DATE -> {
                Instant instant = OffsetDateTime.parse((String) value).toInstant();
                yield cell.setTimestampValue(Timestamps.checkValid(Timestamp.newBuilder()
                        .setSeconds(instant.getEpochSecond())
                        .setNanos(instant.getNano())
                        .build())).build();
            }
            case BINARY -> cell.setBytesValue(
                    ByteString.copyFrom(Base64.getDecoder().decode((String) value))).build();
            default -> throw new IllegalArgumentException(
                    "StoredValue cannot represent " + field.type());
        };
    }

    private static long integer(Object value) {
        if (value instanceof Integer || value instanceof Long) {
            return ((Number) value).longValue();
        }
        if (value instanceof BigInteger integer) {
            return integer.longValueExact();
        }
        return Long.parseLong((String) value);
    }

    private static double floating(Object value, IndexFieldKind kind) {
        Number number = (Number) value;
        double result = kind == IndexFieldKind.FLOAT ? number.floatValue() : number.doubleValue();
        if (!Double.isFinite(result)) {
            throw new IllegalArgumentException("Non-finite stored number");
        }
        if (!(number instanceof Double || number instanceof Float)
                && new BigDecimal(result).compareTo(new BigDecimal(number.toString())) != 0) {
            throw new IllegalArgumentException(
                    "Stored integer cannot be represented exactly as double");
        }
        return result;
    }
}
