package ai.protomolt.proto.account.service.events;

import ai.protomolt.proto.account.v1.AccountEvent;
import ai.protomolt.proto.kafka.serde.ProtoMoltProtobufSerializer;
import ai.protomolt.proto.kafka.serde.ProtoMoltSerdeConfig;
import com.google.protobuf.Message;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The outbox relay: drains {@code account_events_outbox} through a transport-neutral
 * {@link Publisher} (native Apache Iggy TCP or Apache Kafka). One virtual-thread loop
 * calls {@link #relayOnce(Publisher, int)} forever (see
 * {@code AccountServices.startLifecycle()}); a non-empty drain loops again immediately,
 * an empty one backs off the relay interval.
 *
 * <p>Per claimed record: publish keyed by the {@code account_id} (partition-ordered per
 * account), wait for the broker acknowledgement, then mark the row {@code PUBLISHED}.
 * Publish precedes the {@code PUBLISHED} transition, so a relay crash between the two
 * republishes on restart (at-least-once delivery, with {@code AccountEvent.event_id}
 * as the consumer dedupe key). A failure increments attempts; at
 * {@link AccountEventRecord#MAX_ATTEMPTS} the row lands {@code FAILED} and is never
 * re-enqueued. One bad record never kills the batch.</p>
 */
public final class AccountEventRelay {

    /** Publishes one account event keyed by {@code accountId} and returns once acknowledged. */
    @FunctionalInterface
    public interface Publisher {
        void publish(String key, AccountEvent event) throws Exception;
    }

    /** Closeable {@link Publisher} whose underlying transport client belongs to the service host. */
    public interface CloseablePublisher extends Publisher, AutoCloseable {
        @Override
        void close();
    }

    private static final Logger LOG = LoggerFactory.getLogger(AccountEventRelay.class);

    private final JdbcAccountEventOutbox outbox;

    /**
     * @param outbox the outbox this relay drains
     */
    public AccountEventRelay(JdbcAccountEventOutbox outbox) {
        this.outbox = Objects.requireNonNull(outbox, "outbox");
    }

    /**
     * Drain one batch through the given {@link Publisher}: claim up to {@code batchSize}
     * {@code PENDING} records and publish each.
     *
     * @param publisher the event publisher (Kafka or Apache Iggy)
     * @param batchSize the claim batch size
     * @return how many records this call transitioned to {@code PUBLISHED}
     */
    public int relayOnce(Publisher publisher, int batchSize) {
        Objects.requireNonNull(publisher, "publisher");
        List<AccountEventRecord> batch = outbox.claimBatch(batchSize);
        int published = 0;
        for (AccountEventRecord record : batch) {
            boolean sent = false;
            try {
                AccountEvent event = AccountEvent.parseFrom(record.payload);
                publisher.publish(record.kafkaKey, event);
                sent = true;
                if (outbox.markPublished(record.eventId, Instant.now())) {
                    published++;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return published;
            } catch (Exception e) {
                LOG.warn("Event relay failed for event_id={} type={} (attempt {}): {}",
                        record.eventId, record.eventType, record.attempts + 1, e.getMessage());
                if (!sent) {
                    outbox.markFailed(record, e.getMessage());
                }
            }
        }
        return published;
    }

    /**
     * Drain one batch to an Apache Kafka {@link Producer}. Retained for binary and test
     * compatibility alongside {@link #relayOnce(Publisher, int)}.
     *
     * @param producer the Kafka producer (thread-safe, shared by the loop)
     * @param topic the account-events topic
     * @param batchSize the claim batch size
     * @return how many records this call transitioned to {@code PUBLISHED}
     */
    public int relayOnce(Producer<String, Message> producer, String topic, int batchSize) {
        Objects.requireNonNull(producer, "producer");
        Objects.requireNonNull(topic, "topic");
        return relayOnce(
                (key, event) -> producer.send(new ProducerRecord<>(topic, key, event)).get(),
                batchSize);
    }

    /**
     * The relay's Kafka producer, optionally backed by a Confluent-compatible schema registry.
     *
     * @param bootstrapServers the Kafka bootstrap servers
     * @param schemaRegistryUrl base URL of a Confluent-compatible schema registry, or null/blank
     * @return the configured producer
     */
    public static KafkaProducer<String, Message> newProducer(
            String bootstrapServers, String schemaRegistryUrl) {
        Map<String, Object> serdeConfig = new HashMap<>(Map.of(
                ProtoMoltSerdeConfig.DESCRIPTOR_SET_BASE64, AccountEventFactory.descriptorSetBase64(),
                ProtoMoltSerdeConfig.MESSAGE_TYPE, AccountEvent.getDescriptor().getFullName()));
        if (schemaRegistryUrl != null && !schemaRegistryUrl.isBlank()) {
            serdeConfig.put(ProtoMoltSerdeConfig.SCHEMA_REGISTRY_URL, schemaRegistryUrl);
        }
        ProtoMoltProtobufSerializer valueSerializer = new ProtoMoltProtobufSerializer();
        valueSerializer.configure(serdeConfig, false);
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        return new KafkaProducer<>(props, new StringSerializer(), valueSerializer);
    }
}
