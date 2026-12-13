package ai.protomolt.proto.acquire.connector;

import ai.protomolt.proto.iggy.IggyCommitMode;
import ai.protomolt.proto.iggy.IggyEndpointConfig;
import ai.protomolt.proto.iggy.IggyStartOffset;
import ai.protomolt.proto.iggy.IggySubscriptionReader;
import ai.protomolt.proto.iggy.IggyTopicSpec;
import com.google.protobuf.Descriptors.Descriptor;
import java.util.Objects;

/**
 * Typed plan for opening an {@link IggySource} over Apache Iggy's native binary TCP
 * protocol.
 *
 * @param endpoint the Apache Iggy server, credentials, and stream configuration
 * @param subscription the topic, consumer group, initial offset, commit mode, and batch size
 * @param decoder decodes and validates bare protobuf payloads and typed schema-identity headers
 */
public record IggySourcePlan(
        IggyEndpointConfig endpoint,
        IggySubscriptionReader.Spec subscription,
        IggyRecordDecoder decoder) implements SourcePlan {

    public IggySourcePlan {
        Objects.requireNonNull(endpoint, "endpoint");
        Objects.requireNonNull(subscription, "subscription");
        Objects.requireNonNull(decoder, "decoder");
    }

    /**
     * Convenience constructor targeting {@code topic} and {@code consumerGroup} with
     * {@link IggyStartOffset#NEXT}, {@link IggyCommitMode#AFTER_DELIVERY}, auto-created
     * metadata, and strict header/payload validation against {@code expectedType}.
     *
     * @param endpoint the Apache Iggy TCP endpoint and credentials
     * @param topic the Iggy topic name
     * @param consumerGroup the Iggy consumer-group name
     * @param expectedType the expected protobuf message descriptor
     */
    public IggySourcePlan(
            IggyEndpointConfig endpoint,
            String topic,
            String consumerGroup,
            Descriptor expectedType) {
        this(
                endpoint,
                topic,
                consumerGroup,
                IggyRecordDecoder.forDescriptor(Objects.requireNonNull(expectedType, "expectedType")));
    }

    /**
     * Convenience constructor targeting {@code topic} and {@code consumerGroup} with
     * {@link IggyStartOffset#NEXT}, {@link IggyCommitMode#AFTER_DELIVERY}, and a custom
     * {@link IggyRecordDecoder}.
     *
     * @param endpoint the Apache Iggy TCP endpoint and credentials
     * @param topic the Iggy topic name
     * @param consumerGroup the Iggy consumer-group name
     * @param decoder the record decoder
     */
    public IggySourcePlan(
            IggyEndpointConfig endpoint,
            String topic,
            String consumerGroup,
            IggyRecordDecoder decoder) {
        this(
                endpoint,
                new IggySubscriptionReader.Spec(
                        IggyTopicSpec.autoCreated(topic),
                        consumerGroup,
                        IggyStartOffset.NEXT,
                        IggyCommitMode.AFTER_DELIVERY,
                        IggySubscriptionReader.Spec.DEFAULT_BATCH_SIZE),
                decoder);
    }
}
