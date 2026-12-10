package ai.protomolt.proto.iggy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.iggy.testing.IggyServerContainer;
import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.personalaccesstoken.RawPersonalAccessToken;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Live Testcontainers verification of {@link IggyEventPublisher} and
 * {@link IggySubscriptionReader} over Apache Iggy's native binary TCP transport
 * (opt-in with {@code PROTOMOLT_INTEGRATION_IGGY=true}).
 */
@Testcontainers
class IggyTransportLiveIT {

    @Container
    static final IggyServerContainer IGGY = new IggyServerContainer();

    @Test
    void publishesBareProtobufWithTypedUserHeadersAndResumesCheckpointsAcrossRestart() throws Exception {
        Descriptor eventDescriptor = sampleEventDescriptor();
        String stream = "stream-" + UUID.randomUUID();
        String topic = "events-" + UUID.randomUUID();
        String group = "group-" + UUID.randomUUID();
        IggyEndpointConfig endpoint = IGGY.endpointConfig(stream);
        IggyTopicSpec topicSpec = IggyTopicSpec.autoCreated(topic);

        List<DynamicMessage> sent = new ArrayList<>();
        try (IggyEventPublisher<DynamicMessage> publisher =
                new IggyEventPublisher<>(endpoint, topicSpec, eventDescriptor)) {
            for (int i = 0; i < 4; i++) {
                UUID eventId = UUID.randomUUID();
                DynamicMessage msg = DynamicMessage.newBuilder(eventDescriptor)
                        .setField(eventDescriptor.findFieldByName("event_id"), eventId.toString())
                        .setField(eventDescriptor.findFieldByName("seq"), i)
                        .build();
                sent.add(msg);
                publisher.publish("entity-1", msg);
            }
        }

        // Raw Apache Iggy Java SDK readback: verify bare binary protobuf payload and typed Raw schema header.
        try (IggyTcpClient rawClient = IGGY.newLoggedInTcpClient()) {
            PolledMessages rawPolled = rawClient.messages().pollMessages(
                    StreamId.of(stream),
                    TopicId.of(topic),
                    Optional.of(0L),
                    Consumer.of(1L),
                    PollingStrategy.first(),
                    10L,
                    false);
            assertThat(rawPolled.messages()).hasSize(4);
            org.apache.iggy.message.Message firstRaw = rawPolled.messages().getFirst();
            assertThat(firstRaw.payload())
                    .as("payload on the wire is bare binary protobuf with zero framing prefix")
                    .isEqualTo(sent.getFirst().toByteArray());
            HeaderValue schemaHeaderVal = firstRaw.userHeaders()
                    .get(HeaderKey.fromString(IggySchemaHeaders.SCHEMA_HEADER_KEY));
            assertThat(schemaHeaderVal).isNotNull();
            assertThat(schemaHeaderVal.kind()).isEqualTo(HeaderKind.Raw);
            IggySchemaHeader decodedHeader = IggySchemaHeaders.decode(schemaHeaderVal.asRaw());
            IggySchemaHeaders.verifyMatches(decodedHeader, eventDescriptor, true);
        }

        // Consume first 2 records and commit their checkpoints, then close the reader.
        IggySubscriptionReader.Spec readerSpec = new IggySubscriptionReader.Spec(
                topicSpec, group, IggyStartOffset.NEXT, IggyCommitMode.AFTER_DELIVERY, 2);
        List<Integer> firstSessionSeqs = new ArrayList<>();
        try (IggySubscriptionReader reader = new IggySubscriptionReader(endpoint, readerSpec)) {
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (firstSessionSeqs.size() < 2 && System.nanoTime() < deadline) {
                Optional<List<IggyReceivedRecord>> batch = reader.poll(Duration.ofMillis(200));
                if (batch.isEmpty()) {
                    continue;
                }
                for (IggyReceivedRecord record : batch.get()) {
                    IggySchemaHeaders.verifyMatches(record.schemaHeader(), eventDescriptor, true);
                    DynamicMessage parsed = DynamicMessage.parseFrom(eventDescriptor, record.payload());
                    firstSessionSeqs.add((Integer) parsed.getField(eventDescriptor.findFieldByName("seq")));
                    record.commit();
                    if (firstSessionSeqs.size() == 2) {
                        break;
                    }
                }
            }
        }
        assertThat(firstSessionSeqs).containsExactly(0, 1);

        // Reopen a fresh reader in the same consumer group: it must resume strictly at seq 2, 3.
        List<Integer> resumedSeqs = new ArrayList<>();
        try (IggySubscriptionReader resumed = new IggySubscriptionReader(endpoint, readerSpec)) {
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (resumedSeqs.size() < 2 && System.nanoTime() < deadline) {
                Optional<List<IggyReceivedRecord>> batch = resumed.poll(Duration.ofMillis(200));
                if (batch.isEmpty()) {
                    continue;
                }
                for (IggyReceivedRecord record : batch.get()) {
                    DynamicMessage parsed = DynamicMessage.parseFrom(eventDescriptor, record.payload());
                    resumedSeqs.add((Integer) parsed.getField(eventDescriptor.findFieldByName("seq")));
                    record.commit();
                }
            }
        }
        assertThat(resumedSeqs).containsExactly(2, 3);
    }

    @Test
    void personalAccessTokenAuthenticatesAndBadCredentialsRedactSecret() throws Exception {
        Descriptor eventDescriptor = sampleEventDescriptor();
        String stream = "pat-stream-" + UUID.randomUUID();
        String topic = "pat-events-" + UUID.randomUUID();
        String patName = "pat-" + Long.toUnsignedString(System.nanoTime(), 36);
        String rawToken;
        try (IggyTcpClient admin = IGGY.newLoggedInTcpClient()) {
            RawPersonalAccessToken created =
                    admin.personalAccessTokens().createPersonalAccessToken(patName, Duration.ofMinutes(10));
            rawToken = created.token();
        }

        IggyEndpointConfig patEndpoint = new IggyEndpointConfig(
                IGGY.host(),
                IGGY.tcpPort(),
                IggyAuth.personalAccessToken(rawToken),
                stream,
                IggyTlsConfig.plaintext());
        try (IggyEventPublisher<DynamicMessage> publisher =
                new IggyEventPublisher<>(patEndpoint, IggyTopicSpec.autoCreated(topic), eventDescriptor)) {
            DynamicMessage msg = DynamicMessage.newBuilder(eventDescriptor)
                    .setField(eventDescriptor.findFieldByName("event_id"), UUID.randomUUID().toString())
                    .setField(eventDescriptor.findFieldByName("seq"), 7)
                    .build();
            publisher.publish("pat-key", msg);
        }

        String wrongSecret = "wrong-secret-credential-value";
        IggyEndpointConfig badEndpoint = IggyEndpointConfig.plaintext(
                IGGY.host(), IGGY.tcpPort(), IGGY.username(), wrongSecret, stream);
        assertThatThrownBy(() -> new IggyEventPublisher<>(
                        badEndpoint, IggyTopicSpec.autoCreated(topic), eventDescriptor))
                .isInstanceOf(IggyTransportException.class)
                .satisfies(err -> assertThat(err.getMessage()).doesNotContain(wrongSecret));
    }

    private static Descriptor sampleEventDescriptor() {
        String source = """
                syntax = "proto3";
                package iggy.it.v1;
                message SampleEvent {
                  string event_id = 1;
                  int32 seq = 2;
                }
                """;
        try {
            CompiledProtos compiled = new ProtoSourceCompiler().compile(
                    ProtoSourceSet.builder().add("iggy/it/v1/sample.proto", source, "test").build());
            return compiled.descriptorFor("iggy/it/v1/sample.proto")
                    .orElseThrow()
                    .findMessageTypeByName("SampleEvent");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
