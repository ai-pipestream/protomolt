package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.iggy.IggyEndpointConfig;
import ai.protomolt.proto.iggy.IggyEventPublisher;
import ai.protomolt.proto.iggy.IggyTopicSpec;
import ai.protomolt.proto.repo.accession.OutboxRelay;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import java.util.Objects;

/**
 * The parts-based outbox's native Apache Iggy publisher: sends each {@link DocumentEvent}
 * over Iggy's binary TCP protocol as bare binary protobuf bytes accompanied by the typed
 * {@code protomolt.schema.v1} schema-identity user header and keyed by the event's
 * canonical document address.
 *
 * <p>{@link #publish(String, DocumentEvent)} validates each outbound {@link DocumentEvent}
 * against its declared protobuf schema rules and returns only after the Iggy server
 * acknowledges the write, preserving at-least-once outbox delivery.</p>
 */
public final class IggyOutboxPublisher implements OutboxRelay.Publisher, AutoCloseable {

    private final IggyEventPublisher<DocumentEvent> publisher;

    /**
     * Opens a native TCP publisher targeting {@code topic} on {@code endpoint}, creating
     * the stream and single-partition topic when absent.
     *
     * @param endpoint the Apache Iggy TCP endpoint and credentials
     * @param topic the document-events topic name
     */
    public IggyOutboxPublisher(IggyEndpointConfig endpoint, String topic) {
        this(endpoint, IggyTopicSpec.autoCreated(topic));
    }

    /**
     * Opens a native TCP publisher with explicit topic provisioning rules.
     *
     * @param endpoint the Apache Iggy TCP endpoint and credentials
     * @param topicSpec target topic and auto-provisioning options
     */
    public IggyOutboxPublisher(IggyEndpointConfig endpoint, IggyTopicSpec topicSpec) {
        this.publisher = new IggyEventPublisher<>(
                Objects.requireNonNull(endpoint, "endpoint"),
                Objects.requireNonNull(topicSpec, "topicSpec"),
                DocumentEvent.getDescriptor());
    }

    @Override
    public void publish(String key, DocumentEvent event) {
        publisher.publish(key, event);
    }

    @Override
    public void close() {
        publisher.close();
    }
}
