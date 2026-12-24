package ai.protomolt.proto.delegation;

import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * Protobuf time conversions shared by the coordinator and its extracted review-runtime and
 * lease-schedule helpers. These are the exact conversions the coordinator has always used;
 * centralizing them keeps every lane on the same millisecond-precision timestamp and
 * nanosecond-precision duration rules.
 */
final class DelegationTimes {

    private DelegationTimes() {
    }

    /** Millisecond-precision protobuf timestamp for one instant. */
    static Timestamp toTimestamp(Instant instant) {
        return Timestamps.fromMillis(instant.toEpochMilli());
    }

    /** Full-precision instant for one protobuf timestamp. */
    static Instant toInstant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    /**
     * The first time from {@code instant} on that the transcript can record. A time that is kept
     * in memory and recorded has to be rounded like this first, or it no longer equals itself
     * after a reload. Rounding up keeps a lease from ending early.
     */
    static Instant recordable(Instant instant) {
        Instant millis = instant.truncatedTo(ChronoUnit.MILLIS);
        return millis.equals(instant) ? instant : millis.plusMillis(1);
    }

    /** Nanosecond-precision protobuf duration for one {@link java.time.Duration}. */
    static Duration toProtoDuration(java.time.Duration duration) {
        return Durations.fromNanos(duration.toNanos());
    }
}
