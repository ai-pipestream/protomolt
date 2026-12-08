package ai.protomolt.proto.iggy;

/**
 * Initial polling position when opening an Apache Iggy consumer-group subscription.
 */
public enum IggyStartOffset {
    /**
     * Resume from the consumer group's next uncommitted offset on each assigned partition
     * (starting from offset 0 when the group has not yet committed an offset).
     */
    NEXT,
    /** Read from the earliest retained offset (offset 0) on each assigned partition. */
    FIRST,
    /** Read only records appended at or after the tail offset at open time. */
    LAST
}
