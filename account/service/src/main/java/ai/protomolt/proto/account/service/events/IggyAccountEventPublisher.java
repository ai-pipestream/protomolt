package ai.protomolt.proto.account.service.events;

import ai.protomolt.proto.account.v1.AccountEvent;
import ai.protomolt.proto.iggy.IggyEndpointConfig;
import ai.protomolt.proto.iggy.IggyEventPublisher;
import ai.protomolt.proto.iggy.IggyTopicSpec;
import java.util.Objects;

/**
 * Native Apache Iggy binary TCP implementation of {@link AccountEventRelay.CloseablePublisher}.
 * Sends bare binary {@link AccountEvent} protobuf payloads with the typed
 * {@code protomolt.schema.v1} user header keyed by {@code account_id}.
 */
public final class IggyAccountEventPublisher implements AccountEventRelay.CloseablePublisher {

    private final IggyEventPublisher<AccountEvent> publisher;

    /**
     * Opens a native Apache Iggy publisher for {@link AccountEvent} records, auto-creating
     * the stream and single-partition topic when absent.
     *
     * @param endpoint the Apache Iggy TCP endpoint and credentials
     * @param topic the account-events topic name
     */
    public IggyAccountEventPublisher(IggyEndpointConfig endpoint, String topic) {
        this(endpoint, IggyTopicSpec.autoCreated(topic));
    }

    /**
     * Opens a native Apache Iggy publisher with explicit topic provisioning rules.
     *
     * @param endpoint the Apache Iggy TCP endpoint and credentials
     * @param topicSpec target topic and auto-provisioning options
     */
    public IggyAccountEventPublisher(IggyEndpointConfig endpoint, IggyTopicSpec topicSpec) {
        this.publisher = new IggyEventPublisher<>(
                Objects.requireNonNull(endpoint, "endpoint"),
                Objects.requireNonNull(topicSpec, "topicSpec"),
                AccountEvent.getDescriptor());
    }

    @Override
    public void publish(String key, AccountEvent event) {
        publisher.publish(key, event);
    }

    @Override
    public void close() {
        publisher.close();
    }
}
