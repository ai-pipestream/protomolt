package ai.protomolt.proto.search.index.qdrant;

import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.DocumentSegmentChunks;
import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.v1.ChunkEvidence;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.StoredValue;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import java.io.IOException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Map;
import qdrant.Common.PointId;
import qdrant.JsonWithInt.Value;
import qdrant.Points.ScoredPoint;

/**
 * Projects Qdrant {@link ScoredPoint} hits into the shared {@link SearchHit}
 * contract with validated binary {@link ChunkEvidence}.
 */
final class QdrantHitProjection {

    private QdrantHitProjection() {}

    static SearchHit fromScoredPoint(
            ScoredPoint point, IndexMapping mapping, Double rerankScore) throws IOException {
        String hitId = describePointId(point.getId());
        double engineScore = point.getScore();
        if (!Double.isFinite(engineScore)) {
            throw new IOException("Qdrant point '" + hitId + "' has non-finite engine score");
        }
        float score = (float) (rerankScore == null ? engineScore : rerankScore);
        if (!Float.isFinite(score)) {
            throw new IOException("Ranking score on Qdrant hit '" + hitId + "' overflows float");
        }
        Map<String, Value> payload = point.getPayloadMap();
        String docId = resolveDocId(payload, hitId);
        String chunkId = requiredString(payload, ChunkEvidences.CHUNK_ID_FIELD, hitId);
        Value rawEvidence = payload.get(ChunkEvidences.EVIDENCE_FIELD);
        Object encodedEvidence = rawEvidence != null
                && rawEvidence.getKindCase() == Value.KindCase.STRING_VALUE
                ? rawEvidence.getStringValue()
                : null;
        ChunkEvidence evidence = ChunkEvidences.checkedForHit(
                ChunkEvidences.decodeBase64(encodedEvidence, hitId), docId, chunkId);
        SearchHit.Builder hit = SearchHit.newBuilder()
                .setDocId(docId)
                .setChunkId(chunkId)
                .setScore(score)
                .setEngineScore(engineScore)
                .setChunkEvidence(evidence);
        if (rerankScore != null) {
            hit.setRerankScore(rerankScore);
        }
        populateStored(hit, hitId, payload, mapping);
        Value chunkText = payload.get(ChunkEvidences.CHUNK_TEXT_FIELD);
        if (!hit.containsStored(ChunkEvidences.CHUNK_TEXT_FIELD)
                && chunkText != null
                && chunkText.getKindCase() == Value.KindCase.STRING_VALUE) {
            hit.putStored(ChunkEvidences.CHUNK_TEXT_FIELD,
                    StoredValue.newBuilder().setStringValue(chunkText.getStringValue()).build());
        }
        return hit.build();
    }

    static String extractCandidateText(ScoredPoint point, String textField) {
        String hitId = describePointId(point.getId());
        Value value = point.getPayloadMap().get(textField);
        if (value == null || value.getKindCase() != Value.KindCase.STRING_VALUE) {
            throw new IllegalStateException("Qdrant point '" + hitId
                    + "' has no string payload field '" + textField + "'");
        }
        return value.getStringValue();
    }

    private static void populateStored(
            SearchHit.Builder hit,
            String hitId,
            Map<String, Value> payload,
            IndexMapping mapping) throws IOException {
        for (IndexMapping.IndexedField field : mapping.fields()) {
            if (ChunkEvidences.isReservedField(field.fieldName())) {
                throw new IOException(
                        "Reserved chunk evidence field in mapping: " + field.fieldName());
            }
            // A repeated field is written as a payload ListValue (filterable in
            // Qdrant), but StoredValue has one scalar arm and no list arm, so it
            // has no stored projection: it is left out of SearchHit.stored, the
            // same as the non-scalar values the point mapper never writes. It is
            // not a reason to fail every hit of a mapping that declares one.
            if (!field.stored()
                    || field.repeated()
                    || field.hint().isSkip()
                    || field.type() == IndexFieldKind.VECTOR
                    || DocumentSegmentChunks.isSemanticSubtree(field.path())) {
                continue;
            }
            Value value = payload.get(field.fieldName());
            if (value == null || value.getKindCase() == Value.KindCase.NULL_VALUE) {
                continue;
            }
            try {
                hit.putStored(field.fieldName(), scalar(field, value));
            } catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
                throw new IOException("Invalid " + field.type() + " stored field '"
                        + field.fieldName() + "' on Qdrant hit '" + hitId + "'", e);
            }
        }
    }

    private static StoredValue scalar(IndexMapping.IndexedField field, Value value) {
        StoredValue.Builder cell = StoredValue.newBuilder();
        return switch (field.type()) {
            case TEXT, KEYWORD -> {
                requireKind(value, Value.KindCase.STRING_VALUE);
                yield cell.setStringValue(value.getStringValue()).build();
            }
            case BOOLEAN -> {
                requireKind(value, Value.KindCase.BOOL_VALUE);
                yield cell.setBoolValue(value.getBoolValue()).build();
            }
            case INT32 -> {
                requireKind(value, Value.KindCase.INTEGER_VALUE);
                yield cell.setInt64Value(Math.toIntExact(value.getIntegerValue())).build();
            }
            case INT64 -> {
                requireKind(value, Value.KindCase.INTEGER_VALUE);
                yield cell.setInt64Value(value.getIntegerValue()).build();
            }
            case FLOAT, DOUBLE -> {
                double num = switch (value.getKindCase()) {
                    case DOUBLE_VALUE -> value.getDoubleValue();
                    case INTEGER_VALUE -> (double) value.getIntegerValue();
                    default -> throw new IllegalArgumentException("Expected numeric payload value");
                };
                double widened = field.type() == IndexFieldKind.FLOAT ? (float) num : num;
                if (!Double.isFinite(widened)) {
                    throw new IllegalArgumentException("Non-finite numeric payload value");
                }
                yield cell.setDoubleValue(widened).build();
            }
            case DATE -> {
                requireKind(value, Value.KindCase.STRING_VALUE);
                Instant instant = OffsetDateTime.parse(value.getStringValue()).toInstant();
                yield cell.setTimestampValue(Timestamps.checkValid(Timestamp.newBuilder()
                        .setSeconds(instant.getEpochSecond())
                        .setNanos(instant.getNano())
                        .build())).build();
            }
            default -> throw new IllegalArgumentException(
                    "StoredValue cannot represent Qdrant " + field.type());
        };
    }

    private static void requireKind(Value value, Value.KindCase expected) {
        if (value.getKindCase() != expected) {
            throw new IllegalArgumentException(
                    "Expected " + expected + " but found " + value.getKindCase());
        }
    }

    private static String resolveDocId(Map<String, Value> payload, String hitId) throws IOException {
        boolean hasReserved = payload.containsKey(ChunkEvidences.DOC_ID_FIELD);
        boolean hasLegacy = payload.containsKey("doc_id");
        if (hasReserved) {
            String reserved = requiredString(payload, ChunkEvidences.DOC_ID_FIELD, hitId);
            if (hasLegacy) {
                String legacy = requiredString(payload, "doc_id", hitId);
                if (!reserved.equals(legacy)) {
                    throw new IOException("Qdrant hit '" + hitId + "' has conflicting "
                            + ChunkEvidences.DOC_ID_FIELD + " '" + reserved
                            + "' and doc_id '" + legacy + "'");
                }
            }
            return reserved;
        }
        return requiredString(payload, "doc_id", hitId);
    }

    private static String requiredString(
            Map<String, Value> payload, String key, String hitId) throws IOException {
        Value value = payload.get(key);
        if (value == null
                || value.getKindCase() != Value.KindCase.STRING_VALUE
                || value.getStringValue().isBlank()) {
            throw new IOException("Qdrant hit '" + hitId + "' requires non-blank " + key);
        }
        return value.getStringValue();
    }

    private static String describePointId(PointId id) {
        return switch (id.getPointIdOptionsCase()) {
            case UUID -> id.getUuid();
            case NUM -> Long.toUnsignedString(id.getNum());
            case POINTIDOPTIONS_NOT_SET -> "(unset)";
        };
    }
}
