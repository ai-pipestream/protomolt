package ai.protomolt.proto.account.service.events;

import ai.protomolt.proto.account.v1.AccountEvent;
import com.google.protobuf.Message;
import java.util.Objects;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Apache Kafka implementation of {@link AccountEventRelay.CloseablePublisher}.
 */
public final class KafkaAccountEventPublisher implements AccountEventRelay.CloseablePublisher {

    private final Producer<String, Message> producer;
    private final String topic;

    /**
     * Opens a new Kafka account-events publisher.
     *
     * @param bootstrapServers Kafka bootstrap servers
     * @param topic target Kafka topic
     * @param schemaRegistryUrl optional Confluent-compatible schema registry URL
     */
    public KafkaAccountEventPublisher(
            String bootstrapServers, String topic, String schemaRegistryUrl) {
        this(AccountEventRelay.newProducer(bootstrapServers, schemaRegistryUrl), topic);
    }

    /**
     * Wraps an existing Kafka {@link Producer}.
     *
     * @param producer Kafka producer to publish through (closed in {@link #close()})
     * @param topic target Kafka topic
     */
    public KafkaAccountEventPublisher(Producer<String, Message> producer, String topic) {
        this.producer = Objects.requireNonNull(producer, "producer");
        this.topic = Objects.requireNonNull(topic, "topic");
        if (topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
    }

    @Override
    public void publish(String key, AccountEvent event) throws Exception {
        producer.send(new ProducerRecord<>(topic, key, event)).get();
    }

    @Override
    public void close() {
        producer.close();
    }
}
