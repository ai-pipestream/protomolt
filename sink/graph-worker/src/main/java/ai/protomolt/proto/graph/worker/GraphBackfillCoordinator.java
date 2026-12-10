package ai.protomolt.proto.graph.worker;

import ai.protomolt.proto.graph.SnapshotProjector;
import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.worker.GraphProjectionWorker.EventEnvelope;
import ai.protomolt.proto.graph.worker.KafkaGraphProjectionLoop.KafkaConfig;
import ai.protomolt.proto.graph.worker.RetainedRevisionReader.RevisionSnapshot;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import ai.protomolt.proto.repo.v2.DocumentSummary;
import ai.protomolt.proto.repo.v2.ListDocumentsRequest;
import ai.protomolt.proto.repo.v2.ListDocumentsResponse;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;

/**
 * Deterministic high-water-mark + event-feed replay backfill coordinator.
 * <p>
 * Rebuilds a target {@link GraphProvider} dataset so it converges identically with the live
 * {@link DocumentEvent} stream without dropping concurrent updates, resurrecting tombstones
 * or purges, or regressing newer revisions:
 * <ol>
 *   <li>Assigns all topic partitions and records the replay start offsets (earliest retained
 *       offsets when {@code replayFromBeginning} is true so prior purge fences are restored,
 *       otherwise pre-scan partition end offsets).</li>
 *   <li>Paginates {@code DocumentService.ListDocuments(include_tombstoned = true)} across
 *       every configured account and projects each document's observed revision.</li>
 *   <li>Captures post-scan partition {@code highWaterOffsets} ({@code endOffsets}) and replays
 *       every event up to {@code highWaterOffsets} through {@link GraphProjectionWorker},
 *       leaving durable partition checkpoints ready for live {@link KafkaGraphProjectionLoop}
 *       handoff.</li>
 * </ol>
 */
public final class GraphBackfillCoordinator {
    private static final int DEFAULT_PAGE_SIZE = 100;

    /** Summary of a completed deterministic backfill and high-water catch-up run. */
    public record BackfillReport(
            int scannedDocuments,
            int projectedFromScan,
            int replayedFeedEvents,
            Map<Integer, Long> highWaterOffsets) {
        public BackfillReport {
            highWaterOffsets = Map.copyOf(Objects.requireNonNull(highWaterOffsets, "highWaterOffsets"));
        }
    }

    private final GraphProjectionWorker worker;

    /** Constructs a backfill coordinator driving {@code worker}. */
    public GraphBackfillCoordinator(GraphProjectionWorker worker) {
        this.worker = Objects.requireNonNull(worker, "worker");
    }

    /**
     * Executes a full repository scan plus Kafka replay catch-up through the post-scan high-water mark.
     *
     * @param kafkaConfig Kafka topic configuration for capturing watermarks and replaying events
     * @param replayFromBeginning true to replay from partition beginning offsets (reconstructing
     *        historical purge fences), false to replay from pre-scan low-water offsets
     * @param scanHook optional hook invoked mid-scan (for deterministic concurrency tests); may be null
     * @param cancellation cooperative cancellation token
     * @return completed {@link BackfillReport}
     */
    public BackfillReport backfillFromKafka(
            KafkaConfig kafkaConfig,
            boolean replayFromBeginning,
            Runnable scanHook,
            Cancellation cancellation) {
        Objects.requireNonNull(kafkaConfig, "kafkaConfig");
        Objects.requireNonNull(cancellation, "cancellation").check();

        KafkaConfig dedicatedGroup = new KafkaConfig(
                kafkaConfig.bootstrapServers(),
                kafkaConfig.topic(),
                kafkaConfig.groupId() + "-backfill-" + UUID.randomUUID(),
                kafkaConfig.schemaRegistryUrl());

        try (KafkaConsumer<String, Message> consumer =
                KafkaGraphProjectionLoop.createConsumer(dedicatedGroup)) {
            List<TopicPartition> partitions = discoverPartitions(consumer, kafkaConfig.topic());
            consumer.assign(partitions);

            Map<TopicPartition, Long> replayStart = replayFromBeginning
                    ? consumer.beginningOffsets(partitions)
                    : consumer.endOffsets(partitions);

            ScanStats stats = scanAuthorizedAccounts(scanHook, cancellation);

            Map<TopicPartition, Long> highWater = consumer.endOffsets(partitions);
            int replayed = replayWindow(consumer, partitions, replayStart, highWater, cancellation);

            var offsetsByPartition = new LinkedHashMap<Integer, Long>();
            highWater.forEach((tp, hwm) -> offsetsByPartition.put(tp.partition(), hwm));
            return new BackfillReport(
                    stats.scanned(), stats.projected(), replayed, offsetsByPartition);
        }
    }

    /**
     * Executes a repository scan plus an explicit in-memory event-window replay up to a captured
     * high-water mark (for non-Kafka or custom stream transports).
     */
    public BackfillReport backfillWithFeedWindow(
            List<EventEnvelope> windowThroughHighWater,
            Runnable scanHook,
            Cancellation cancellation) {
        Objects.requireNonNull(windowThroughHighWater, "windowThroughHighWater");
        Objects.requireNonNull(cancellation, "cancellation").check();
        ScanStats stats = scanAuthorizedAccounts(scanHook, cancellation);
        int replayed = 0;
        var hwm = new LinkedHashMap<Integer, Long>();
        for (EventEnvelope envelope : windowThroughHighWater) {
            cancellation.check();
            worker.process(envelope, cancellation);
            replayed++;
            if (envelope.topic() != null && !envelope.topic().isEmpty()) {
                hwm.merge(envelope.partition(), envelope.offset() + 1L, Math::max);
            }
        }
        return new BackfillReport(stats.scanned(), stats.projected(), replayed, hwm);
    }

    private record ScanStats(int scanned, int projected) {}

    private ScanStats scanAuthorizedAccounts(Runnable scanHook, Cancellation cancellation) {
        RetainedRevisionReader reader = worker.reader();
        GraphProvider provider = worker.provider();
        int scanned = 0;
        int projected = 0;
        boolean hookInvoked = false;

        for (String accountId : reader.allowedAccounts()) {
            String pageToken = "";
            do {
                cancellation.check();
                ListDocumentsResponse page = reader.readPort().listDocuments(
                        ListDocumentsRequest.newBuilder()
                                .setAccountId(accountId)
                                .setIncludeTombstoned(true)
                                .setPageSize(DEFAULT_PAGE_SIZE)
                                .setPageToken(pageToken)
                                .build());

                for (DocumentSummary summary : page.getDocumentsList()) {
                    cancellation.check();
                    scanned++;
                    String guardIri = SnapshotProjector.graphIri(summary.getAddress());
                    if (provider.isPurgeFenced(guardIri)) {
                        continue;
                    }
                    RevisionSnapshot snap = reader.readRevision(
                            summary.getAddress(),
                            summary.getRevision(),
                            "backfill:" + accountId + ":" + summary.getAddress().getDocId()
                                    + ":" + summary.getRevision(),
                            null,
                            cancellation);
                    if (snap instanceof RevisionSnapshot.Ready ready) {
                        try {
                            provider.publishRevision(ready.intent(), cancellation);
                            projected++;
                        } catch (GraphProviderException gpe) {
                            if (gpe.code() != Status.Code.FAILED_PRECONDITION
                                    || gpe.getMessage() == null
                                    || !gpe.getMessage().startsWith("Stale ")) {
                                throw gpe;
                            }
                            // Target already holds a newer revision; never regress it.
                        }
                    }
                    if (!hookInvoked && scanHook != null) {
                        hookInvoked = true;
                        scanHook.run();
                    }
                }
                pageToken = page.getNextPageToken();
            } while (!pageToken.isEmpty());
        }
        return new ScanStats(scanned, projected);
    }

    private int replayWindow(
            KafkaConsumer<String, Message> consumer,
            List<TopicPartition> partitions,
            Map<TopicPartition, Long> replayStart,
            Map<TopicPartition, Long> highWater,
            Cancellation cancellation) {
        var active = new ArrayList<TopicPartition>();
        for (TopicPartition tp : partitions) {
            long start = worker.provider()
                    .partitionCheckpoint(tp.topic(), tp.partition())
                    .orElse(replayStart.getOrDefault(tp, 0L));
            long end = highWater.getOrDefault(tp, 0L);
            if (start < end) {
                consumer.seek(tp, start);
                active.add(tp);
            } else if (end > 0L) {
                // Durably persist the monotonic partition high-water offset before closing the
                // temporary consumer so live handoff starts at end without replaying old history.
                worker.provider().recordCheckpoint(
                        new EventCheckpoint(
                                "backfill-hwm:" + tp.topic() + ":" + tp.partition() + ":" + end,
                                tp.topic(),
                                tp.partition(),
                                end),
                        cancellation);
                consumer.seek(tp, end);
            }
        }
        if (active.isEmpty()) {
            return 0;
        }

        int replayed = 0;
        while (!active.isEmpty()) {
            cancellation.check();
            var records = consumer.poll(Duration.ofMillis(500));
            for (TopicPartition tp : new ArrayList<>(active)) {
                long targetEnd = highWater.get(tp);
                for (ConsumerRecord<String, Message> record : records.records(tp)) {
                    if (record.offset() >= targetEnd) {
                        break;
                    }
                    DocumentEvent event = (DocumentEvent) record.value();
                    worker.process(
                            new EventEnvelope(event, record.topic(), record.partition(), record.offset()),
                            cancellation);
                    replayed++;
                }
                if (consumer.position(tp) >= targetEnd) {
                    consumer.pause(List.of(tp));
                    active.remove(tp);
                }
            }
        }
        return replayed;
    }

    private static List<TopicPartition> discoverPartitions(
            KafkaConsumer<String, Message> consumer, String topic) {
        List<PartitionInfo> infos = consumer.partitionsFor(topic, Duration.ofSeconds(15));
        if (infos == null || infos.isEmpty()) {
            return List.of(new TopicPartition(topic, 0));
        }
        return infos.stream()
                .map(info -> new TopicPartition(info.topic(), info.partition()))
                .toList();
    }
}
