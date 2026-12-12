package ai.protomolt.proto.acquire.connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.iggy.IggyCommitMode;
import ai.protomolt.proto.iggy.IggyEndpointConfig;
import ai.protomolt.proto.iggy.IggyEventPublisher;
import ai.protomolt.proto.iggy.IggySchemaHeaders;
import ai.protomolt.proto.iggy.IggyStartOffset;
import ai.protomolt.proto.iggy.IggySubscriptionReader;
import ai.protomolt.proto.iggy.IggyTopicSpec;
import ai.protomolt.proto.iggy.testing.IggyServerContainer;
import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import java.math.BigInteger;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.MessageId;
import org.apache.iggy.message.Partitioning;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Live Testcontainers verification of {@link IggySource} against a real {@code apache/iggy}
 * server over native binary TCP: ordered delivery through {@link SourcePump}, pause/resume
 * flow control, consumer-group checkpoint persistence across consumer restart, multi-type
 * {@link DescriptorRegistry} decoding, and malformed header/payload refusal
 * (opt-in with {@code PROTOMOLT_INTEGRATION_IGGY=true}).
 */
@Testcontainers
class IggySourceLiveIT {

    @Container
    static final IggyServerContainer IGGY = new IggyServerContainer();

    @Test
    void deliversBareProtobufInOrderPausesResumesAndPersistsOffsetsAcrossRestart()
            throws Exception {
        Descriptor envelope = compileEnvelope();
        String stream = "conn-stream-" + UUID.randomUUID();
        String topic = "conn-topic-" + UUID.randomUUID();
        String group = "conn-group-" + UUID.randomUUID();
        IggyEndpointConfig endpoint = IGGY.endpointConfig(stream);
        IggyTopicSpec topicSpec = IggyTopicSpec.autoCreated(topic);

        publishRange(endpoint, topicSpec, envelope, 0, 5);

        IggySourcePlan smallBatchPlan = new IggySourcePlan(
                endpoint,
                new IggySubscriptionReader.Spec(
                        topicSpec, group, IggyStartOffset.NEXT, IggyCommitMode.AFTER_DELIVERY, 2),
                IggyRecordDecoder.forDescriptor(envelope));

        // First consumer session: read 0..4, pause, publish 5..7, confirm paused holds back, close without resuming!
        try (SourcePump pump = new SourcePump(8)) {
            StreamSource.Handle handle = new IggySource().open(smallBatchPlan, pump);
            pump.attach(handle);
            for (int i = 0; i < 5; i++) {
                Message next = pump.take(Duration.ofSeconds(15));
                assertThat(next).as("record %d arrives", i).isNotNull();
                assertThat(seqOf(next, envelope)).isEqualTo(i);
            }

            handle.pause();
            Thread.sleep(300);
            publishRange(endpoint, topicSpec, envelope, 5, 8);
            assertThat(pump.take(Duration.ofMillis(400)))
                    .as("paused IggySource holds back new records")
                    .isNull();

            handle.resume();
            Message fifth = pump.take(Duration.ofSeconds(15));
            assertThat(fifth).isNotNull();
            assertThat(seqOf(fifth, envelope)).isEqualTo(5);
        }

        // Publish 8..10 while no consumer is running, then restart a fresh IggySource in the same consumer group.
        publishRange(endpoint, topicSpec, envelope, 8, 10);

        try (SourcePump resumedPump = new SourcePump(8)) {
            resumedPump.attach(new IggySource().open(smallBatchPlan, resumedPump));
            for (int expectedSeq = 6; expectedSeq < 10; expectedSeq++) {
                Message next = resumedPump.take(Duration.ofSeconds(15));
                assertThat(next).as("resumed record %d arrives", expectedSeq).isNotNull();
                assertThat(seqOf(next, envelope)).isEqualTo(expectedSeq);
            }
            assertThat(resumedPump.take(Duration.ofMillis(300))).isNull();
        }
    }

    @Test
    void multiTypeRegistryDecoderConsumesHeterogeneousProtobufEventsOnOneTopic() throws Exception {
        CompiledProtos compiled = compileMultiTypes();
        Descriptor alpha = compiled.descriptorFor("connector/iggy/multi.proto")
                .orElseThrow().findMessageTypeByName("Alpha");
        Descriptor beta = compiled.descriptorFor("connector/iggy/multi.proto")
                .orElseThrow().findMessageTypeByName("Beta");

        DescriptorRegistry registry = new DescriptorRegistry(false);
        registry.registerFile(alpha.getFile());

        String stream = "multi-stream-" + UUID.randomUUID();
        String topic = "multi-topic-" + UUID.randomUUID();
        String group = "multi-group-" + UUID.randomUUID();
        IggyEndpointConfig endpoint = IGGY.endpointConfig(stream);
        IggyTopicSpec topicSpec = IggyTopicSpec.autoCreated(topic);

        try (IggyEventPublisher<DynamicMessage> pubAlpha =
                        new IggyEventPublisher<>(endpoint, topicSpec, alpha);
                IggyEventPublisher<DynamicMessage> pubBeta =
                        new IggyEventPublisher<>(endpoint, topicSpec, beta)) {
            pubAlpha.publish("k1", DynamicMessage.newBuilder(alpha)
                    .setField(alpha.findFieldByName("name"), "first-alpha")
                    .build());
            pubBeta.publish("k1", DynamicMessage.newBuilder(beta)
                    .setField(beta.findFieldByName("count"), 42)
                    .build());
        }

        IggySourcePlan plan = new IggySourcePlan(
                endpoint, topic, group, IggyRecordDecoder.forRegistry(registry, true));
        try (SourcePump pump = new SourcePump(4)) {
            pump.attach(new IggySource().open(plan, pump));
            Message first = pump.take(Duration.ofSeconds(15));
            Message second = pump.take(Duration.ofSeconds(15));
            assertThat(first.getDescriptorForType().getFullName()).isEqualTo("connector.iggy.Alpha");
            assertThat(first.getField(alpha.findFieldByName("name"))).isEqualTo("first-alpha");
            assertThat(second.getDescriptorForType().getFullName()).isEqualTo("connector.iggy.Beta");
            assertThat(second.getField(beta.findFieldByName("count"))).isEqualTo(42);
        }
    }

    @Test
    void missingHeaderAndMalformedProtobufFailWithStreamTopicPartitionOffset() throws Exception {
        Descriptor envelope = compileEnvelope();
        String stream = "bad-stream-" + UUID.randomUUID();
        String missingHeaderTopic = "missing-hdr-" + UUID.randomUUID();
        String corruptPayloadTopic = "corrupt-pay-" + UUID.randomUUID();
        IggyEndpointConfig endpoint = IGGY.endpointConfig(stream);

        try (IggyTcpClient raw = IGGY.newLoggedInTcpClient()) {
            raw.streams().createStream(stream);
            raw.topics().createTopic(StreamId.of(stream), missingHeaderTopic, 1L);
            raw.topics().createTopic(StreamId.of(stream), corruptPayloadTopic, 1L);

            // 1. Message with no user headers at all
            byte[] validBytes = DynamicMessage.newBuilder(envelope)
                    .setField(envelope.findFieldByName("doc_id"), "d1")
                    .setField(envelope.findFieldByName("seq"), 1)
                    .build()
                    .toByteArray();
            org.apache.iggy.message.Message headerless = new org.apache.iggy.message.Message(
                    new MessageHeader(
                            BigInteger.ZERO,
                            MessageId.serverGenerated(),
                            BigInteger.ZERO,
                            BigInteger.ZERO,
                            BigInteger.ZERO,
                            0L,
                            (long) validBytes.length,
                            BigInteger.ZERO),
                    validBytes,
                    Map.of());
            raw.messages().sendMessages(
                    StreamId.of(stream),
                    TopicId.of(missingHeaderTopic),
                    Partitioning.balanced(),
                    List.of(headerless));

            // 2. Message with valid schema header but invalid protobuf payload bytes
            IggySchemaHeader validHeader = IggySchemaHeaders.headerFor(envelope);
            byte[] badPayload = new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF};
            org.apache.iggy.message.Message corrupt = new org.apache.iggy.message.Message(
                    new MessageHeader(
                            BigInteger.ZERO,
                            MessageId.serverGenerated(),
                            BigInteger.ZERO,
                            BigInteger.ZERO,
                            BigInteger.ZERO,
                            0L,
                            (long) badPayload.length,
                            BigInteger.ZERO),
                    badPayload,
                    Map.of()).withUserHeaders(Map.of(
                    HeaderKey.fromString(IggySchemaHeaders.SCHEMA_HEADER_KEY),
                    HeaderValue.fromRaw(IggySchemaHeaders.encode(validHeader))));
            raw.messages().sendMessages(
                    StreamId.of(stream),
                    TopicId.of(corruptPayloadTopic),
                    Partitioning.balanced(),
                    List.of(corrupt));
        }

        try (SourcePump pump = new SourcePump(4)) {
            pump.attach(new IggySource().open(
                    new IggySourcePlan(endpoint, missingHeaderTopic, "g1", envelope), pump));
            assertThatThrownBy(() -> pump.take(Duration.ofSeconds(15)))
                    .isInstanceOf(SourceException.class)
                    .hasMessageContaining(stream + "/" + missingHeaderTopic)
                    .hasMessageContaining("@0")
                    .cause()
                    .hasMessageContaining(IggySchemaHeaders.SCHEMA_HEADER_KEY);
            assertThat(pump.isCompleted()).isFalse();
        }

        try (SourcePump pump = new SourcePump(4)) {
            pump.attach(new IggySource().open(
                    new IggySourcePlan(endpoint, corruptPayloadTopic, "g2", envelope), pump));
            assertThatThrownBy(() -> pump.take(Duration.ofSeconds(15)))
                    .isInstanceOf(SourceException.class)
                    .hasMessageContaining(stream + "/" + corruptPayloadTopic)
                    .hasMessageContaining("@0")
                    .cause()
                    .hasMessageContaining("not a valid connector.iggy.Envelope");
            assertThat(pump.isCompleted()).isFalse();
        }
    }

    private static void publishRange(
            IggyEndpointConfig endpoint,
            IggyTopicSpec topicSpec,
            Descriptor envelope,
            int from,
            int to) {
        try (IggyEventPublisher<DynamicMessage> publisher =
                new IggyEventPublisher<>(endpoint, topicSpec, envelope)) {
            for (int i = from; i < to; i++) {
                DynamicMessage msg = DynamicMessage.newBuilder(envelope)
                        .setField(envelope.findFieldByName("doc_id"), "doc-" + i)
                        .setField(envelope.findFieldByName("seq"), i)
                        .build();
                publisher.publish("partition-key", msg);
            }
        }
    }

    private static int seqOf(Message message, Descriptor envelope) {
        return (Integer) message.getField(envelope.findFieldByName("seq"));
    }

    private static Descriptor compileEnvelope() {
        try {
            CompiledProtos compiled = new ProtoSourceCompiler().compile(ProtoSourceSet.builder()
                    .add("connector/iggy/envelope.proto", """
                            syntax = "proto3";
                            package connector.iggy;
                            message Envelope {
                              string doc_id = 1;
                              int32 seq = 2;
                            }
                            """, "test")
                    .build());
            return compiled.descriptorFor("connector/iggy/envelope.proto")
                    .orElseThrow()
                    .findMessageTypeByName("Envelope");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static CompiledProtos compileMultiTypes() {
        try {
            return new ProtoSourceCompiler().compile(ProtoSourceSet.builder()
                    .add("connector/iggy/multi.proto", """
                            syntax = "proto3";
                            package connector.iggy;
                            message Alpha { string name = 1; }
                            message Beta { int32 count = 1; }
                            """, "test")
                    .build());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
