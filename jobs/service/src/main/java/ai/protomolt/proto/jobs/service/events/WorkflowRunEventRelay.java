package ai.protomolt.proto.jobs.service.events;

import ai.protomolt.proto.jobs.service.store.WorkflowRunEventRecord;
import ai.protomolt.proto.jobs.service.store.WorkflowRunStore;
import ai.protomolt.proto.jobs.v1.WorkflowRunEvent;
import ai.protomolt.proto.kafka.serde.ProtoMoltProtobufSerializer;
import ai.protomolt.proto.kafka.serde.ProtoMoltSerdeConfig;
import com.google.protobuf.Message;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The outbox relay: drains {@code workflow_run_events_outbox} through a transport-neutral
 * {@link Publisher} (native Apache Iggy binary TCP or Apache Kafka). One virtual-thread
 * loop (see {@link #start()}) calls {@link #relayOnce()} forever; a non-empty drain loops
 * again immediately, an empty one backs off the poll interval.
 *
 * <p>Per claimed record: publish keyed by the {@code job_id} (partition-ordered per job),
 * wait for the broker acknowledgement, then mark the row {@code PUBLISHED}. Publish
 * precedes the {@code PUBLISHED} transition, so a relay crash between the two republishes
 * on restart (at-least-once delivery, with {@code WorkflowRunEvent.event_id} as the
 * consumer dedupe key). A failure increments attempts; at
 * {@link WorkflowRunEventRecord#MAX_ATTEMPTS} the row lands {@code FAILED} and is never
 * re-enqueued. One bad record never kills the batch.</p>
 */
public final class WorkflowRunEventRelay implements AutoCloseable {

    /** Publishes one workflow-run lifecycle event keyed by {@code jobId} and returns once acknowledged. */
    @FunctionalInterface
    public interface Publisher {
        void publish(String key, WorkflowRunEvent event) throws Exception;
    }

    /** Closeable {@link Publisher} whose underlying transport client can be owned by the relay or host. */
    public interface CloseablePublisher extends Publisher, AutoCloseable {
        @Override
        void close();
    }

    private static final Logger LOG = LoggerFactory.getLogger(WorkflowRunEventRelay.class);

    private final WorkflowRunStore store;
    private final Publisher publisher;
    private final AutoCloseable ownedResource;
    private final Duration pollInterval;
    private final int batchSize;
    private final ReentrantLock lifecycleLock = new ReentrantLock();

    private volatile boolean closed;
    private Thread thread;

    /**
     * Creates a relay publishing through a transport-neutral {@link Publisher}. The
     * caller retains lifecycle ownership of {@code publisher}.
     *
     * @param store the jobs store whose outbox this relay drains
     * @param publisher the event publisher (Kafka or Apache Iggy)
     * @param pollInterval idle backoff between empty drains
     * @param batchSize the claim batch size per drain
     */
    public WorkflowRunEventRelay(
            WorkflowRunStore store, Publisher publisher, Duration pollInterval, int batchSize) {
        this(store, publisher, null, pollInterval, batchSize);
    }

    /**
     * Creates a relay backed by an Apache Kafka {@link Producer}. Retained for binary and
     * test compatibility; the producer's lifecycle stays with the caller.
     *
     * @param store the jobs store whose outbox this relay drains
     * @param producer the Kafka producer (thread-safe, shared by the loop)
     * @param topic the workflow-run-events topic
     * @param pollInterval idle backoff between empty drains
     * @param batchSize the claim batch size per drain
     */
    public WorkflowRunEventRelay(
            WorkflowRunStore store,
            Producer<String, Message> producer,
            String topic,
            Duration pollInterval,
            int batchSize) {
        this(
                store,
                (key, event) -> producer.send(new ProducerRecord<>(topic, key, event)).get(),
                null,
                pollInterval,
                batchSize);
    }

    private WorkflowRunEventRelay(
            WorkflowRunStore store,
            Publisher publisher,
            AutoCloseable ownedResource,
            Duration pollInterval,
            int batchSize) {
        this.store = Objects.requireNonNull(store, "store");
        this.publisher = Objects.requireNonNull(publisher, "publisher");
        this.ownedResource = ownedResource;
        this.pollInterval = Objects.requireNonNull(pollInterval, "pollInterval");
        this.batchSize = batchSize;
    }

    /**
     * Creates a relay that owns {@code publisher} and closes it when {@link #close()} completes.
     *
     * @param store the jobs store whose outbox this relay drains
     * @param publisher the closeable event publisher owned by this relay
     * @param pollInterval idle backoff between empty drains
     * @param batchSize the claim batch size per drain
     * @return the relay owning {@code publisher}
     */
    public static WorkflowRunEventRelay owning(
            WorkflowRunStore store,
            CloseablePublisher publisher,
            Duration pollInterval,
            int batchSize) {
        Objects.requireNonNull(publisher, "publisher");
        return new WorkflowRunEventRelay(store, publisher, publisher, pollInterval, batchSize);
    }

    /**
     * Start the drain loop on a virtual thread. Calling {@code start()} when the relay is
     * already running or closed is a no-op.
     */
    public void start() {
        lifecycleLock.lock();
        try {
            if (closed || thread != null) {
                return;
            }
            thread = Thread.ofVirtual().name("workflow-run-event-relay").start(() -> {
                while (!closed) {
                    try {
                        if (relayOnce() == 0) {
                            sleep(pollInterval.toMillis());
                        }
                    } catch (RuntimeException e) {
                        LOG.warn("workflow-run-event-relay iteration failed (loop continues): {}",
                                e.getMessage(), e);
                        sleep(1000);
                    }
                }
            });
        } finally {
            lifecycleLock.unlock();
        }
    }

    /**
     * Drain one batch: claim up to {@code batchSize} {@code PENDING} records and publish each.
     *
     * @return how many records this call transitioned to {@code PUBLISHED}
     */
    public int relayOnce() {
        List<WorkflowRunEventRecord> batch = store.pollPendingEvents(batchSize);
        int published = 0;
        for (WorkflowRunEventRecord record : batch) {
            try {
                WorkflowRunEvent event = WorkflowRunEvent.parseFrom(record.payload);
                publisher.publish(record.kafkaKey, event);
                if (store.markEventPublished(record.eventId)) {
                    published++;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                store.markEventFailed(record, e.getMessage());
                return published;
            } catch (Exception e) {
                LOG.warn("Event relay failed for event_id={} type={} (attempt {}): {}",
                        record.eventId, record.eventType, record.attempts + 1, e.getMessage());
                store.markEventFailed(record, e.getMessage());
            }
        }
        return published;
    }

    /**
     * Stop the drain loop. Closes the publisher only when created via {@link #owning};
     * otherwise the publisher or producer lifecycle stays with the caller.
     */
    @Override
    public void close() {
        Thread running;
        boolean shouldCloseOwned;
        lifecycleLock.lock();
        try {
            shouldCloseOwned = !closed;
            closed = true;
            running = thread;
            thread = null;
        } finally {
            lifecycleLock.unlock();
        }
        if (running != null) {
            running.interrupt();
            try {
                running.join(TimeUnit.SECONDS.toMillis(10));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (shouldCloseOwned && ownedResource != null) {
            try {
                ownedResource.close();
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalStateException("Failed to close relay publisher", e);
            }
        }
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
                ProtoMoltSerdeConfig.DESCRIPTOR_SET_BASE64,
                WorkflowRunEventFactory.descriptorSetBase64(),
                ProtoMoltSerdeConfig.MESSAGE_TYPE,
                WorkflowRunEvent.getDescriptor().getFullName()));
        if (schemaRegistryUrl != null && !schemaRegistryUrl.isBlank()) {
            serdeConfig.put(ProtoMoltSerdeConfig.SCHEMA_REGISTRY_URL, schemaRegistryUrl);
        }
        ProtoMoltProtobufSerializer valueSerializer = new ProtoMoltProtobufSerializer();
        valueSerializer.configure(serdeConfig, false);
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        try {
            return new KafkaProducer<>(props, new StringSerializer(), valueSerializer);
        } catch (RuntimeException e) {
            try {
                valueSerializer.close();
            } catch (RuntimeException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
