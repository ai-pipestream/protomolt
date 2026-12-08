package ai.protomolt.proto.iggy;

/**
 * Topic targeting and idempotent auto-provisioning options for an Apache Iggy publisher
 * or consumer.
 *
 * @param topic the Iggy topic name or numeric identifier
 * @param defaultPartitions partition count used only when creating a missing topic
 * @param autoCreate whether missing stream, topic, or consumer-group metadata should be created
 */
public record IggyTopicSpec(String topic, int defaultPartitions, boolean autoCreate) {

    /** Default partition count when auto-creating a topic. */
    public static final int DEFAULT_PARTITIONS = 1;

    public IggyTopicSpec {
        topic = IggyEndpointConfig.validateIdentifier("topic", topic);
        if (defaultPartitions < 1) {
            throw new IllegalArgumentException("defaultPartitions must be positive: " + defaultPartitions);
        }
    }

    /** Auto-creating topic specification with {@link #DEFAULT_PARTITIONS} partition. */
    public static IggyTopicSpec autoCreated(String topic) {
        return new IggyTopicSpec(topic, DEFAULT_PARTITIONS, true);
    }

    /** Topic specification requiring the stream and topic to exist ahead of time. */
    public static IggyTopicSpec preProvisioned(String topic) {
        return new IggyTopicSpec(topic, DEFAULT_PARTITIONS, false);
    }
}
