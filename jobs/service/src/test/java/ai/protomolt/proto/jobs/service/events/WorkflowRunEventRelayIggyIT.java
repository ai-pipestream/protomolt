package ai.protomolt.proto.jobs.service.events;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.iggy.IggySchemaHeaders;
import ai.protomolt.proto.iggy.testing.IggyServerContainer;
import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import ai.protomolt.proto.jobs.service.store.InMemoryWorkflowRunStore;
import ai.protomolt.proto.jobs.service.store.WorkflowRunEventRecord;
import ai.protomolt.proto.jobs.service.store.WorkflowRunRecord;
import ai.protomolt.proto.jobs.v1.WorkflowRunEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Live Testcontainers verification of {@link WorkflowRunEventRelay} and
 * {@link IggyWorkflowRunEventPublisher} publishing {@link WorkflowRunEvent} records to a
 * real {@code apache/iggy} server over native binary TCP
 * (opt-in with {@code PROTOMOLT_INTEGRATION_IGGY=true}).
 */
@Testcontainers
class WorkflowRunEventRelayIggyIT {

    @Container
    static final IggyServerContainer IGGY = new IggyServerContainer();

    @Test
    void relayDrainsWorkflowRunLifecycleEventsToApacheIggyOverPublisherSeam() throws Exception {
        String stream = "jobs-stream-" + UUID.randomUUID();
        String topic = "jobs-events-" + UUID.randomUUID();
        InMemoryWorkflowRunStore store = new InMemoryWorkflowRunStore();

        WorkflowRunRecord first = new WorkflowRunRecord();
        first.jobId = UUID.randomUUID();
        first.workflowName = "embed-text";
        first.workflowDefinition = "{\"name\":\"embed-text\"}";
        first.input = "{\"text\":\"hello\"}";
        first.status = WorkflowRunRecord.STATUS_QUEUED;
        first.maxAttempts = 3;
        first.runAfter = Instant.now();
        WorkflowRunEventRecord acceptedEvent = WorkflowRunEventFactory.accepted(first);
        store.insert(first, acceptedEvent);

        try (WorkflowRunEventRelay relay = WorkflowRunEventRelay.owning(
                store,
                new IggyWorkflowRunEventPublisher(IGGY.endpointConfig(stream), topic),
                Duration.ofMillis(20),
                50)) {
            relay.start();
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (System.nanoTime() < deadline) {
                if (WorkflowRunEventRecord.STATUS_PUBLISHED.equals(store.events().getFirst().status)) {
                    break;
                }
                Thread.sleep(25);
            }
        }
        assertThat(store.events().getFirst().status)
                .isEqualTo(WorkflowRunEventRecord.STATUS_PUBLISHED);

        try (IggyTcpClient rawClient = IGGY.newLoggedInTcpClient()) {
            PolledMessages polled = rawClient.messages().pollMessages(
                    StreamId.of(stream),
                    TopicId.of(topic),
                    Optional.of(0L),
                    Consumer.of(1L),
                    PollingStrategy.first(),
                    10L,
                    false);
            assertThat(polled.messages()).hasSize(1);
            Message wire = polled.messages().getFirst();
            assertThat(wire.payload()).isEqualTo(acceptedEvent.payload);
            WorkflowRunEvent parsed = WorkflowRunEvent.parseFrom(wire.payload());
            assertThat(parsed.getEventId()).isEqualTo(acceptedEvent.eventId.toString());
            assertThat(parsed.getJobId()).isEqualTo(first.jobId.toString());
            assertThat(parsed.getType()).isEqualTo(WorkflowRunEvent.Type.TYPE_ACCEPTED);

            HeaderValue schemaVal = wire.userHeaders()
                    .get(HeaderKey.fromString(IggySchemaHeaders.SCHEMA_HEADER_KEY));
            assertThat(schemaVal).isNotNull();
            assertThat(schemaVal.kind()).isEqualTo(HeaderKind.Raw);
            IggySchemaHeader header = IggySchemaHeaders.decode(schemaVal.asRaw());
            IggySchemaHeaders.verifyMatches(header, WorkflowRunEvent.getDescriptor(), true);
            assertThat(wire.userHeaders()
                            .get(HeaderKey.fromString(IggySchemaHeaders.RECORD_KEY_HEADER_KEY))
                            .asString())
                    .isEqualTo(first.jobId.toString());
        }
    }
}
