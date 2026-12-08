package ai.protomolt.proto.iggy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.apache.iggy.client.blocking.reader.PartitionReader;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;

/**
 * Consumer-group reader over an Apache Iggy native binary TCP connection. Wraps Iggy's
 * {@link PartitionReader} so callers poll {@link IggyReceivedRecord} batches and commit
 * per-record checkpoints without exposing third-party SDK types on public signatures.
 */
public final class IggySubscriptionReader implements AutoCloseable {

    /**
     * Subscription parameters for one consumer-group reader.
     *
     * @param topicSpec target topic and auto-provisioning settings
     * @param consumerGroup consumer-group name
     * @param startOffset initial polling strategy
     * @param commitMode checkpoint commit mode
     * @param batchSize maximum records requested per server poll
     */
    public record Spec(
            IggyTopicSpec topicSpec,
            String consumerGroup,
            IggyStartOffset startOffset,
            IggyCommitMode commitMode,
            int batchSize) {

        /** Default maximum records per poll. */
        public static final int DEFAULT_BATCH_SIZE = 64;

        public Spec {
            Objects.requireNonNull(topicSpec, "topicSpec");
            consumerGroup = IggyEndpointConfig.validateIdentifier("consumerGroup", consumerGroup);
            startOffset = startOffset == null ? IggyStartOffset.NEXT : startOffset;
            commitMode = commitMode == null ? IggyCommitMode.AFTER_DELIVERY : commitMode;
            if (batchSize < 1) {
                throw new IllegalArgumentException("batchSize must be positive: " + batchSize);
            }
        }
    }

    private final IggyEndpointConfig endpoint;
    private final Spec spec;
    private final IggyTcpClient client;
    private final PartitionReader reader;

    /**
     * Connects, authenticates, ensures the stream/topic/consumer-group when enabled, and
     * joins the consumer group via {@link PartitionReader}.
     *
     * @param endpoint the Iggy server, credentials, and stream configuration
     * @param spec the topic, consumer group, start offset, and commit policy
     */
    public IggySubscriptionReader(IggyEndpointConfig endpoint, Spec spec) {
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.spec = Objects.requireNonNull(spec, "spec");
        IggyTcpClient openedClient = IggyClients.connectAndLogin(endpoint);
        PartitionReader openedReader = null;
        try {
            IggyClients.ensureStreamAndTopic(openedClient, endpoint, spec.topicSpec());
            IggyClients.ensureConsumerGroup(
                    openedClient, endpoint, spec.topicSpec(), spec.consumerGroup());
            StreamId streamId = StreamId.of(endpoint.stream());
            TopicId topicId = TopicId.of(spec.topicSpec().topic());
            Consumer groupConsumer = Consumer.group(ConsumerId.of(spec.consumerGroup()));
            CommitPolicy commitPolicy = spec.commitMode() == IggyCommitMode.ON_READ
                    ? CommitPolicy.onRead()
                    : CommitPolicy.manual();
            PollOptions pollOptions = PollOptions.defaults()
                    .withCount(spec.batchSize())
                    .withMaxWait(Duration.ofMillis(100))
                    .withCommit(commitPolicy);
            openedReader = PartitionReader.build(openedClient
                    .reader(streamId, topicId, groupConsumer)
                    .start(toPollingStrategy(spec.startOffset()))
                    .options(pollOptions)
                    .retryInterval(Duration.ofMillis(50)));
            this.client = openedClient;
            this.reader = openedReader;
        } catch (RuntimeException | Error failure) {
            if (openedReader != null) {
                try {
                    openedReader.close();
                } catch (RuntimeException suppressed) {
                    failure.addSuppressed(suppressed);
                }
            }
            try {
                openedClient.close();
            } catch (RuntimeException suppressed) {
                failure.addSuppressed(suppressed);
            }
            if (failure instanceof Error err) {
                throw err;
            }
            if (failure instanceof IggyTransportException alreadyTranslated) {
                throw alreadyTranslated;
            }
            throw IggyClients.wrapRedacted(
                    "Failed to open Apache Iggy consumer reader for "
                            + endpoint.stream() + "/" + spec.topicSpec().topic(),
                    endpoint.auth(),
                    failure);
        }
    }

    /**
     * Waits up to {@code timeout} for the next non-empty batch of records.
     *
     * @param timeout maximum wait duration
     * @return the polled batch, or {@link Optional#empty()} when no records arrived in time
     */
    public Optional<List<IggyReceivedRecord>> poll(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        final Optional<PolledMessages> polledOpt;
        try {
            polledOpt = reader.next(timeout);
        } catch (RuntimeException failure) {
            throw IggyClients.wrapRedacted(
                    "Failed while polling Apache Iggy " + endpoint.stream() + "/"
                            + spec.topicSpec().topic(),
                    endpoint.auth(),
                    failure);
        }
        if (polledOpt.isEmpty()) {
            return Optional.empty();
        }
        PolledMessages polled = polledOpt.get();
        List<Message> messages = polled.messages();
        if (messages == null || messages.isEmpty()) {
            return Optional.empty();
        }
        long partitionId = polled.partitionId() == null ? 0L : polled.partitionId();
        List<IggyReceivedRecord> records = new ArrayList<>(messages.size());
        for (int i = 0; i < messages.size(); i++) {
            Message msg = messages.get(i);
            Optional<Checkpoint> checkpoint = polled.checkpointAt(i);
            records.add(new IggyReceivedRecord(
                    partitionId,
                    msg.header().offset(),
                    msg.payload(),
                    IggyClients.extractOptionalRecordKey(msg.userHeaders()),
                    () -> IggySchemaHeaders.decode(
                            IggyClients.extractRawSchemaHeader(msg.userHeaders())),
                    () -> commitCheckpoint(checkpoint)));
        }
        return Optional.of(List.copyOf(records));
    }

    @Override
    public void close() {
        RuntimeException closeFailure = null;
        try {
            reader.close();
        } catch (RuntimeException failure) {
            closeFailure = failure;
        } finally {
            try {
                client.close();
            } catch (RuntimeException failure) {
                if (closeFailure == null) {
                    closeFailure = failure;
                } else {
                    closeFailure.addSuppressed(failure);
                }
            }
        }
        if (closeFailure != null) {
            throw IggyClients.wrapRedacted(
                    "Failed while closing Apache Iggy consumer reader",
                    endpoint.auth(),
                    closeFailure);
        }
    }

    private void commitCheckpoint(Optional<Checkpoint> checkpoint) {
        if (spec.commitMode() != IggyCommitMode.AFTER_DELIVERY || checkpoint.isEmpty()) {
            return;
        }
        try {
            reader.commit(checkpoint.get());
        } catch (RuntimeException failure) {
            throw IggyClients.wrapRedacted(
                    "Failed to commit Apache Iggy consumer checkpoint on "
                            + endpoint.stream() + "/" + spec.topicSpec().topic(),
                    endpoint.auth(),
                    failure);
        }
    }

    private static PollingStrategy toPollingStrategy(IggyStartOffset startOffset) {
        return switch (startOffset) {
            case NEXT -> PollingStrategy.next();
            case FIRST -> PollingStrategy.first();
            case LAST -> PollingStrategy.last();
        };
    }
}
