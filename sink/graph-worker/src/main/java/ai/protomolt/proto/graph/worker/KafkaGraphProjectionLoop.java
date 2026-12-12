package ai.protomolt.proto.graph.worker;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.worker.GraphProjectionWorker.EventEnvelope;
import ai.protomolt.proto.kafka.serde.ProtoMoltProtobufDeserializer;
import ai.protomolt.proto.kafka.serde.ProtoMoltSerdeConfig;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Consumes {@link DocumentEvent} records published with {@code KafkaOutboxPublisher}'s
 * validating protobuf framing, seeking partitions from the target {@code GraphProvider}'s
 * durable control-graph checkpoints and acknowledging Kafka offsets only after graph
 * mutations and checkpoints commit atomically.
 */
public final class KafkaGraphProjectionLoop implements AutoCloseable {
    private final GraphProjectionWorker worker;
    private final KafkaConsumer<String, Message> consumer;
    private final String topic;

    /** Configuration for connecting to a Kafka outbox topic. */
    public record KafkaConfig(
            String bootstrapServers,
            String topic,
            String groupId,
            String schemaRegistryUrl) {
        public KafkaConfig {
            if (bootstrapServers == null || bootstrapServers.isBlank()) {
                throw new IllegalArgumentException("bootstrapServers must not be blank");
            }
            if (topic == null || topic.isBlank()) {
                throw new IllegalArgumentException("topic must not be blank");
            }
            if (groupId == null || groupId.isBlank()) {
                throw new IllegalArgumentException("groupId must not be blank");
            }
        }

        /** Registry-free configuration matching {@code KafkaOutboxPublisher(bootstrapServers, topic)}. */
        public static KafkaConfig registryFree(String bootstrapServers, String topic, String groupId) {
            return new KafkaConfig(bootstrapServers, topic, groupId, null);
        }
    }

    /** Creates a subscribed consumer loop ready to poll and project events. */
    public KafkaGraphProjectionLoop(GraphProjectionWorker worker, KafkaConfig config) {
        this.worker = Objects.requireNonNull(worker, "worker");
        Objects.requireNonNull(config, "config");
        this.topic = config.topic();
        this.consumer = createConsumer(config);
        this.consumer.subscribe(List.of(topic), new CheckpointRebalanceListener());
    }

    /**
     * Polls one batch of Kafka records, commits each record's graph mutation and control-graph
     * checkpoint atomically, and only then commits the processed offsets to Kafka.
     *
     * @param pollTimeout maximum time to wait for records
     * @param cancellation cooperative cancellation token
     * @return number of records processed in this poll
     */
    public int pollOnce(Duration pollTimeout, Cancellation cancellation) {
        Objects.requireNonNull(pollTimeout, "pollTimeout");
        Objects.requireNonNull(cancellation, "cancellation").check();
        ConsumerRecords<String, Message> records = consumer.poll(pollTimeout);
        if (records.isEmpty()) {
            return 0;
        }
        var offsetsToCommit = new HashMap<TopicPartition, OffsetAndMetadata>();
        int processed = 0;
        try {
            for (TopicPartition partition : records.partitions()) {
                for (ConsumerRecord<String, Message> record : records.records(partition)) {
                    cancellation.check();
                    DocumentEvent event = (DocumentEvent) record.value();
                    worker.process(
                            new EventEnvelope(event, record.topic(), record.partition(), record.offset()),
                            cancellation);
                    offsetsToCommit.put(partition, new OffsetAndMetadata(record.offset() + 1L));
                    processed++;
                }
            }
        } catch (RuntimeException failure) {
            // poll advances every assigned position before projection starts. Resume each partition
            // at its first unprocessed record when the caller retries on this consumer.
            for (TopicPartition partition : records.partitions()) {
                OffsetAndMetadata completed = offsetsToCommit.get(partition);
                consumer.seek(partition, completed == null
                        ? records.records(partition).getFirst().offset()
                        : completed.offset());
            }
            throw failure;
        }
        if (!offsetsToCommit.isEmpty()) {
            consumer.commitSync(offsetsToCommit);
        }
        return processed;
    }

    /** Creates a validating {@link KafkaConsumer} matching {@code KafkaOutboxPublisher} framing. */
    static KafkaConsumer<String, Message> createConsumer(KafkaConfig config) {
        var serdeConfig = new HashMap<String, Object>();
        serdeConfig.put(
                ProtoMoltSerdeConfig.DESCRIPTOR_SET_BASE64, documentEventDescriptorSetBase64());
        serdeConfig.put(ProtoMoltSerdeConfig.MESSAGE_TYPE, DocumentEvent.getDescriptor().getFullName());
        serdeConfig.put(ProtoMoltSerdeConfig.VALIDATE_ON_READ, true);
        if (config.schemaRegistryUrl() != null && !config.schemaRegistryUrl().isBlank()) {
            serdeConfig.put(ProtoMoltSerdeConfig.SCHEMA_REGISTRY_URL, config.schemaRegistryUrl());
        }
        ProtoMoltProtobufDeserializer deserializer = new ProtoMoltProtobufDeserializer();
        deserializer.configure(serdeConfig, false);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.groupId());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // Positions come only from graph checkpoints or explicit seeks. A position Kafka no longer
        // holds fails the poll instead of silently jumping to the earliest retained record.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "128");
        return new KafkaConsumer<>(props, new StringDeserializer(), deserializer);
    }

    /** Base64-encoded transitive {@link FileDescriptorSet} closure of {@link DocumentEvent}. */
    public static String documentEventDescriptorSetBase64() {
        Map<String, FileDescriptorProto> files = new LinkedHashMap<>();
        ArrayDeque<FileDescriptor> queue = new ArrayDeque<>(List.of(DocumentEvent.getDescriptor().getFile()));
        while (!queue.isEmpty()) {
            FileDescriptor fd = queue.pop();
            if (files.put(fd.getName(), fd.toProto()) == null) {
                queue.addAll(fd.getDependencies());
            }
        }
        return Base64.getEncoder().encodeToString(
                FileDescriptorSet.newBuilder().addAllFile(files.values()).build().toByteArray());
    }

    @Override
    public void close() {
        consumer.close();
    }

    private final class CheckpointRebalanceListener implements ConsumerRebalanceListener {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            // Graph checkpoints are already committed per record inside the provider transaction.
        }

        /**
         * Seeks each partition to its graph checkpoint. A partition whose checkpoint cannot be
         * read, or lies below the retained log, is paused so no later poll resumes it from Kafka
         * group offsets, and the failure is rethrown from {@code poll}.
         */
        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            RuntimeException failure = null;
            for (TopicPartition tp : partitions) {
                try {
                    OptionalLong saved = worker.provider().partitionCheckpoint(tp.topic(), tp.partition());
                    if (saved.isPresent()) {
                        requireRetained(consumer, tp, saved.getAsLong());
                        consumer.seek(tp, saved.getAsLong());
                    } else {
                        consumer.seekToBeginning(List.of(tp));
                    }
                } catch (RuntimeException seekFailure) {
                    consumer.pause(List.of(tp));
                    if (failure == null) {
                        failure = seekFailure;
                    } else {
                        failure.addSuppressed(seekFailure);
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }

    /**
     * Refuses a graph checkpoint below the partition's log start offset: the events between them
     * were deleted by retention (or the graph was restored from an older backup) and were never
     * projected, so a purge among them would be lost.
     */
    static void requireRetained(KafkaConsumer<?, ?> consumer, TopicPartition tp, long checkpoint) {
        Long logStart = consumer.beginningOffsets(List.of(tp)).get(tp);
        if (logStart == null) {
            throw new GraphProviderException(Status.Code.UNAVAILABLE,
                    "No log start offset is known for " + tp + "; cannot verify graph checkpoint " + checkpoint);
        }
        if (checkpoint < logStart) {
            throw new GraphProviderException(Status.Code.DATA_LOSS,
                    "Graph checkpoint " + checkpoint + " for " + tp + " is below the log start offset "
                            + logStart + ": the events between them are gone and were never projected."
                            + " Rebuild the graph into a fresh dataset and backfill it.");
        }
    }
}
