package ai.protomolt.proto.iggy;

/**
 * Consumer-offset commit timing for an Apache Iggy subscription.
 */
public enum IggyCommitMode {
    /**
     * Commit each record's partition checkpoint explicitly only after the record has been
     * decoded, validated, and delivered to the downstream listener.
     */
    AFTER_DELIVERY,
    /** Commit offsets on read inside the Iggy poll call. */
    ON_READ
}
