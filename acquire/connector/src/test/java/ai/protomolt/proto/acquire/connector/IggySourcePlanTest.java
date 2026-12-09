package ai.protomolt.proto.acquire.connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.iggy.IggyEndpointConfig;
import ai.protomolt.proto.iggy.IggySchemaHeaders;
import ai.protomolt.proto.iggy.IggyTransportException;
import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link IggySource}, {@link IggySourcePlan}, and {@link IggyRecordDecoder}.
 */
class IggySourcePlanTest {

    @Test
    void sourceNameAndPlanValidationEnforceNonNullContracts() {
        assertThat(new IggySource().name()).isEqualTo("iggy");

        IggyEndpointConfig endpoint = IggyEndpointConfig.plaintext(
                "127.0.0.1", 8090, "iggy", "secret", "protomolt");
        Descriptor ping = compilePing();
        IggySourcePlan plan = new IggySourcePlan(endpoint, "events", "group-1", ping);
        assertThat(plan.endpoint()).isEqualTo(endpoint);
        assertThat(plan.subscription().topicSpec().topic()).isEqualTo("events");
        assertThat(plan.subscription().consumerGroup()).isEqualTo("group-1");

        assertThatThrownBy(() -> new IggySourcePlan(null, "events", "group-1", ping))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new IggySourcePlan(endpoint, " ", "group-1", ping))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IggySourcePlan(endpoint, "events", "", ping))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void recordDecodersVerifyHeadersPayloadsAndRegistryResolution() throws Exception {
        Descriptor ping = compilePing();
        IggySchemaHeader validHeader = IggySchemaHeaders.headerFor(ping);
        DynamicMessage validPayload = DynamicMessage.newBuilder(ping)
                .setField(ping.findFieldByName("seq"), 19)
                .build();

        IggyRecordDecoder pinned = IggyRecordDecoder.forDescriptor(ping);
        assertThat(pinned.decode(fakeRecord(validPayload.toByteArray(), validHeader)))
                .isEqualTo(validPayload);

        // Corrupt protobuf payload
        assertThatThrownBy(() -> pinned.decode(
                        fakeRecord(new byte[] {(byte) 0xFF, (byte) 0xFF}, validHeader)))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("not a valid connector.unit.Ping");

        // Missing schema header
        assertThatThrownBy(() -> pinned.decode(fakeFailingHeaderRecord(validPayload.toByteArray())))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining(IggySchemaHeaders.SCHEMA_HEADER_KEY);

        // Registry decoder refuses unregistered types and decodes registered types
        DescriptorRegistry registry = new DescriptorRegistry(false);
        IggyRecordDecoder registryDecoder = IggyRecordDecoder.forRegistry(registry, true);
        assertThatThrownBy(() -> registryDecoder.decode(
                        fakeRecord(validPayload.toByteArray(), validHeader)))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("Unknown protobuf message type");

        registry.registerFile(ping.getFile());
        assertThat(registryDecoder.decode(fakeRecord(validPayload.toByteArray(), validHeader)))
                .isEqualTo(validPayload);
    }

    private static ai.protomolt.proto.iggy.IggyReceivedRecord fakeRecord(
            byte[] payload, IggySchemaHeader header) throws Exception {
        var ctor = ai.protomolt.proto.iggy.IggyReceivedRecord.class.getDeclaredConstructor(
                long.class,
                java.math.BigInteger.class,
                byte[].class,
                String.class,
                java.util.function.Supplier.class,
                Runnable.class);
        ctor.setAccessible(true);
        return ctor.newInstance(
                0L,
                java.math.BigInteger.ZERO,
                payload,
                "k1",
                (java.util.function.Supplier<IggySchemaHeader>) () -> header,
                (Runnable) () -> {});
    }

    private static ai.protomolt.proto.iggy.IggyReceivedRecord fakeFailingHeaderRecord(
            byte[] payload) throws Exception {
        var ctor = ai.protomolt.proto.iggy.IggyReceivedRecord.class.getDeclaredConstructor(
                long.class,
                java.math.BigInteger.class,
                byte[].class,
                String.class,
                java.util.function.Supplier.class,
                Runnable.class);
        ctor.setAccessible(true);
        return ctor.newInstance(
                0L,
                java.math.BigInteger.ZERO,
                payload,
                "k1",
                (java.util.function.Supplier<IggySchemaHeader>) () -> {
                    throw new IggyTransportException(
                            "Missing " + IggySchemaHeaders.SCHEMA_HEADER_KEY + " user header");
                },
                (Runnable) () -> {});
    }

    private static Descriptor compilePing() {
        try {
            CompiledProtos compiled = new ProtoSourceCompiler().compile(ProtoSourceSet.builder()
                    .add("connector/unit/ping.proto", """
                            syntax = "proto3";
                            package connector.unit;
                            message Ping { int32 seq = 1; }
                            """, "test")
                    .build());
            return compiled.descriptorFor("connector/unit/ping.proto")
                    .orElseThrow()
                    .findMessageTypeByName("Ping");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
