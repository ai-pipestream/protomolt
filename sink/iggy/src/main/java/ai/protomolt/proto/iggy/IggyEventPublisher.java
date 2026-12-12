package ai.protomolt.proto.iggy;

import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import ai.protomolt.proto.validate.ProtoValidator;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import java.util.List;
import java.util.Objects;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Partitioning;

/**
 * Publishes binary protobuf messages to an Apache Iggy stream and topic over Iggy's
 * native binary TCP protocol.
 *
 * <p>Each published message carries bare protobuf bytes as its payload (never JSON and
 * never Confluent wire framing) and a validated {@link IggySchemaHeader} in the
 * {@link IggySchemaHeaders#SCHEMA_HEADER_KEY} typed user header ({@code HeaderKind.Raw}).
 * Outbound messages are validated against their declared {@code validate.v1} and
 * {@code buf.validate} schema rules before anything is sent on the wire, and
 * {@link #publish(String, Message)} returns only after the Iggy server acknowledges
 * the write.</p>
 *
 * @param <M> the protobuf message type this publisher accepts
 */
public final class IggyEventPublisher<M extends Message> implements AutoCloseable {

    private final IggyEndpointConfig endpoint;
    private final IggyTopicSpec topicSpec;
    private final Descriptor expectedDescriptor;
    private final byte[] encodedSchemaHeader;
    private final FieldDescriptor eventIdField;
    private final ProtoValidator validator;
    private final StreamId streamId;
    private final TopicId topicId;
    private final IggyTcpClient client;

    /**
     * Opens and authenticates a native TCP publisher pinned to {@code expectedDescriptor}
     * with registry-free schema id {@code 0}.
     *
     * @param endpoint the Iggy server, credentials, and stream configuration
     * @param topicSpec the target topic and auto-provisioning behavior
     * @param expectedDescriptor the protobuf contract every published message must conform to
     */
    public IggyEventPublisher(
            IggyEndpointConfig endpoint,
            IggyTopicSpec topicSpec,
            Descriptor expectedDescriptor) {
        this(endpoint, topicSpec, expectedDescriptor, 0);
    }

    /**
     * Opens and authenticates a native TCP publisher pinned to {@code expectedDescriptor}
     * with an explicit unsigned 32-bit {@code schemaId}.
     *
     * @param endpoint the Iggy server, credentials, and stream configuration
     * @param topicSpec the target topic and auto-provisioning behavior
     * @param expectedDescriptor the protobuf contract every published message must conform to
     * @param schemaId unsigned 32-bit schema identifier stamped into {@link IggySchemaHeader}
     */
    public IggyEventPublisher(
            IggyEndpointConfig endpoint,
            IggyTopicSpec topicSpec,
            Descriptor expectedDescriptor,
            int schemaId) {
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.topicSpec = Objects.requireNonNull(topicSpec, "topicSpec");
        this.expectedDescriptor = Objects.requireNonNull(expectedDescriptor, "expectedDescriptor");
        IggySchemaHeader schemaHeader = IggySchemaHeaders.headerFor(expectedDescriptor, schemaId);
        this.encodedSchemaHeader = IggySchemaHeaders.encode(schemaHeader);
        FieldDescriptor candidateEventId = expectedDescriptor.findFieldByName("event_id");
        this.eventIdField = candidateEventId != null
                && !candidateEventId.isRepeated()
                && candidateEventId.getJavaType() == FieldDescriptor.JavaType.STRING
                ? candidateEventId
                : null;
        this.validator = ProtoValidator.create();
        this.streamId = StreamId.of(endpoint.stream());
        this.topicId = TopicId.of(topicSpec.topic());
        IggyTcpClient opened = IggyClients.connectAndLogin(endpoint);
        try {
            IggyClients.ensureStreamAndTopic(opened, endpoint, topicSpec);
            this.client = opened;
        } catch (RuntimeException | Error failure) {
            try {
                opened.close();
            } catch (RuntimeException suppressed) {
                failure.addSuppressed(suppressed);
            }
            throw failure;
        }
    }

    /**
     * Validates {@code event} against its declared protobuf rules, sends its bare binary
     * protobuf bytes with the typed {@link IggySchemaHeader} user header, and returns once
     * the Iggy server acknowledges the batch.
     *
     * @param key optional logical partitioning key (for example canonical address, account id, or job id)
     * @param event the protobuf event message to publish
     */
    public void publish(String key, M event) {
        Objects.requireNonNull(event, "event");
        if (!expectedDescriptor.getFullName().equals(event.getDescriptorForType().getFullName())) {
            throw new IllegalArgumentException("Expected message of type "
                    + expectedDescriptor.getFullName() + " but got "
                    + event.getDescriptorForType().getFullName());
        }
        validator.validate(event).throwIfInvalid();
        byte[] payload = event.toByteArray();
        String eventId = extractEventId(event);
        org.apache.iggy.message.Message wireMessage =
                IggyClients.buildBinaryMessage(payload, encodedSchemaHeader, key, eventId);
        Partitioning partitioning = IggyClients.partitioningForKey(key);
        try {
            client.messages().sendMessages(streamId, topicId, partitioning, List.of(wireMessage));
        } catch (RuntimeException failure) {
            throw IggyClients.wrapRedacted(
                    "Failed to publish " + expectedDescriptor.getFullName() + " to Apache Iggy "
                            + endpoint.stream() + "/" + topicSpec.topic(),
                    endpoint.auth(),
                    failure);
        }
    }

    /** The target topic specification. */
    public IggyTopicSpec topicSpec() {
        return topicSpec;
    }

    @Override
    public void close() {
        client.close();
    }

    private String extractEventId(M event) {
        if (eventIdField == null) {
            return null;
        }
        Object raw = event.getField(eventIdField);
        return raw instanceof String s && !s.isEmpty() ? s : null;
    }
}
