package ai.protomolt.proto.mapper.cel;

import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import dev.cel.common.values.CelByteString;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Converts the Java values a CEL program returns into the values protobuf fields hold:
 * CEL bytes become {@link ByteString}, timestamps become {@link Timestamp}, durations
 * become {@link Duration}, element by element inside lists and maps.
 */
final class CelResultValues {

    private CelResultValues() {
    }

    /**
     * The protobuf form of a CEL result.
     *
     * @param value the CEL result
     * @return the value with CEL runtime types replaced by protobuf types
     */
    static Object toProtobuf(Object value) {
        if (value instanceof CelByteString bytes) {
            return ByteString.copyFrom(bytes.toByteArray());
        }
        if (value instanceof Instant instant) {
            return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano())
                    .build();
        }
        if (value instanceof java.time.Duration duration) {
            return Duration.newBuilder().setSeconds(duration.getSeconds()).setNanos(duration.getNano()).build();
        }
        if (value instanceof List<?> list) {
            List<Object> converted = new ArrayList<>(list.size());
            for (Object item : list) {
                converted.add(toProtobuf(item));
            }
            return converted;
        }
        if (value instanceof Map<?, ?> map) {
            Map<Object, Object> converted = new LinkedHashMap<>();
            map.forEach((key, item) -> converted.put(toProtobuf(key), toProtobuf(item)));
            return converted;
        }
        return value;
    }
}
