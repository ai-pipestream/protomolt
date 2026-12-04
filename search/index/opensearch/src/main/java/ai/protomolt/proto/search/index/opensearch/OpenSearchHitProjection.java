package ai.protomolt.proto.search.index.opensearch;

import ai.protomolt.proto.search.index.spi.IndexFieldKind;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.MapMode;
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
import java.util.Map;

/** Projects external OpenSearch document hits into the scalar cells of the shared contract. */
final class OpenSearchHitProjection {

    private OpenSearchHitProjection() {}

    static SearchHit document(String id, Map<String, Object> source, IndexMapping mapping,
                              double engineScore, Double rerankScore) throws IOException {
        if (source == null) {
            throw new IOException("OpenSearch hit '" + id + "' has no _source");
        }
        float score = (float) (rerankScore == null ? engineScore : rerankScore);
        if (!Float.isFinite(score)) {
            throw new IOException("Ranking score on hit '" + id + "' overflows SearchHit.score");
        }
        SearchHit.Builder hit = SearchHit.newBuilder().setDocId(id).setEngineScore(engineScore)
                .setScore(score);
        if (rerankScore != null) {
            hit.setRerankScore(rerankScore);
        }
        for (IndexMapping.IndexedField field : mapping.fields()) {
            if (field.fieldName().equals("_protomolt_chunk_evidence")) {
                throw new IOException("Reserved chunk evidence field in mapping: " + field.fieldName());
            }
            Object value = source.get(field.fieldName());
            if (!field.stored() || field.hint().isSkip() || field.type() == IndexFieldKind.VECTOR || value == null) {
                continue;
            }
            boolean foldedMap = field.hint().mapMode() == MapMode.JSON;
            try {
                if (field.repeated() && !foldedMap) {
                    throw new IllegalArgumentException("StoredValue cannot represent repeated values");
                }
                hit.putStored(field.fieldName(), scalar(field, value, foldedMap));
            } catch (IllegalArgumentException | ArithmeticException | ClassCastException | DateTimeException e) {
                throw new IOException("Invalid " + field.type() + " stored field '" + field.fieldName()
                        + "' on OpenSearch hit '" + id + "'", e);
            }
        }
        return hit.build();
    }

    private static StoredValue scalar(IndexMapping.IndexedField field, Object value, boolean foldedMap) {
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
                Instant instant = date(field, value);
                yield cell.setTimestampValue(Timestamps.checkValid(Timestamp.newBuilder()
                        .setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build())).build();
            }
            case BINARY -> cell.setBytesValue(ByteString.copyFrom(Base64.getDecoder().decode((String) value))).build();
            default -> throw new IllegalArgumentException("StoredValue cannot represent " + field.type());
        };
    }

    private static Instant date(IndexMapping.IndexedField field, Object value) {
        if (value instanceof String text) {
            return OffsetDateTime.parse(text).toInstant();
        }
        long epoch = integer(value);
        String format = field.hint().engineParams(OpenSearchDocumentMapper.ENGINE_ID)
                .getOrDefault("format", field.hint().dateFormatOverride().orElse("epoch_millis"));
        return switch (format) {
            case "epoch_millis", "strict_date_optional_time||epoch_millis" -> Instant.ofEpochMilli(epoch);
            case "epoch_second", "strict_date_optional_time||epoch_second" -> Instant.ofEpochSecond(epoch);
            default -> throw new IllegalArgumentException("Ambiguous numeric OpenSearch date format");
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
        // OpenSearchDocumentMapper emits the shortest decimal for a protobuf float.
        // Recover that original float before widening into the double-valued cell.
        double result = kind == IndexFieldKind.FLOAT ? number.floatValue() : number.doubleValue();
        if (!Double.isFinite(result)) {
            throw new IllegalArgumentException("Non-finite stored number");
        }
        if (!(number instanceof Double || number instanceof Float)
                && new BigDecimal(result).compareTo(new BigDecimal(number.toString())) != 0) {
            throw new IllegalArgumentException("Stored integer cannot be represented exactly as double");
        }
        return result;
    }
}
