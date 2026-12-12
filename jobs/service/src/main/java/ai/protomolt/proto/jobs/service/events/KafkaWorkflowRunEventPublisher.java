package ai.protomolt.proto.jobs.service.events;

import ai.protomolt.proto.jobs.v1.WorkflowRunEvent;
import com.google.protobuf.Message;
import java.util.Objects;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Apache Kafka implementation of {@link WorkflowRunEventRelay.CloseablePublisher}.
 */
public final class KafkaWorkflowRunEventPublisher
        implements WorkflowRunEventRelay.CloseablePublisher {

    private final Producer<String, Message> producer;
    private final String topic;

    /**
     * Opens a new Kafka workflow-run-events publisher.
     *
     * @param bootstrapServers Kafka bootstrap servers
     * @param topic target Kafka topic
     * @param schemaRegistryUrl optional Confluent-compatible schema registry URL
     */
    public KafkaWorkflowRunEventPublisher(
            String bootstrapServers, String topic, String schemaRegistryUrl) {
        this(WorkflowRunEventRelay.newProducer(bootstrapServers, schemaRegistryUrl), topic);
    }

    /**
     * Wraps an existing Kafka {@link Producer}.
     *
     * @param producer Kafka producer to publish through (closed in {@link #close()})
     * @param topic target Kafka topic
     */
    public KafkaWorkflowRunEventPublisher(Producer<String, Message> producer, String topic) {
        this.producer = Objects.requireNonNull(producer, "producer");
        this.topic = Objects.requireNonNull(topic, "topic");
        if (topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
    }

    @Override
    public void publish(String key, WorkflowRunEvent event) throws Exception {
        producer.send(new ProducerRecord<>(topic, key, event)).get();
    }

    @Override
    public void close() {
        producer.close();
    }
}
