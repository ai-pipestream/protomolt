package ai.protomolt.proto.schema.confluent;

import ai.protomolt.proto.descriptors.DescriptorLoader.DescriptorLoadException;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.sources.ProtoSourceSet;
import ai.protomolt.proto.sources.publish.PublishOptions;
import ai.protomolt.proto.sources.publish.SchemaPublishException;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that {@link ConfluentSchemaPublisher}, {@link ConfluentSchemaRegistryLoader}, and
 * {@link ConfluentDescriptorSource} enforce {@link OutboundChannelPolicy} across target rules,
 * resolved-address filtering, redirects, payload size caps, deadlines, concurrency leases, and
 * credential redaction.
 */
class ConfluentOutboundPolicyTest {

    private static final String SAMPLE_PROTO = """
            syntax = "proto3";
            package policy.v1;
            message Sample {
              string id = 1;
            }
            """;

    private HttpServer server;
    private final AtomicInteger hitCount = new AtomicInteger();

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void defaultsRefuseLoopbackPrivateAndImdsTargetsWithoutTouchingSocket() {
        server.createContext("/", exchange -> {
            hitCount.incrementAndGet();
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        URI loopback = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add("policy/v1/sample.proto", SAMPLE_PROTO, "test")
                .build();

        try (ConfluentSchemaPublisher publisher = new ConfluentSchemaPublisher(loopback)) {
            assertThatThrownBy(() -> publisher.publish(sources, PublishOptions.defaults()))
                    .isInstanceOf(SchemaPublishException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
        try (ConfluentSchemaRegistryLoader loader = new ConfluentSchemaRegistryLoader(loopback)) {
            assertThat(loader.isAvailable()).isFalse();
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
            assertThatThrownBy(() -> loader.idForSubject("sample-value"))
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
            assertThatThrownBy(() -> loader.schemaById(1))
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
        try (ConfluentDescriptorSource source = new ConfluentDescriptorSource(loopback.resolve("/fds"))) {
            assertThatThrownBy(source::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
        try (ConfluentSchemaRegistryLoader imds = new ConfluentSchemaRegistryLoader(
                URI.create("http://169.254.169.254"))) {
            assertThatThrownBy(imds::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
        try (ConfluentSchemaRegistryLoader rfc1918 = new ConfluentSchemaRegistryLoader(
                URI.create("http://10.0.0.1:8081"))) {
            assertThatThrownBy(rfc1918::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
        assertThat(hitCount.get()).isZero();
    }

    @Test
    void enforcesPlaintextHostAndPortRestrictions() {
        server.createContext("/subjects", exchange -> {
            hitCount.incrementAndGet();
            byte[] body = "[]".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        int port = server.getAddress().getPort();
        URI target = URI.create("http://127.0.0.1:" + port);

        OutboundChannelPolicy tlsOnly = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.0/8")
                .allowPlaintext(false)
                .build();
        try (ConfluentSchemaRegistryLoader loader = new ConfluentSchemaRegistryLoader(target, tlsOnly)) {
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }

        OutboundChannelPolicy wrongHost = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.0/8")
                .allowedHosts(Set.of("registry.example.internal"))
                .build();
        try (ConfluentSchemaRegistryLoader loader = new ConfluentSchemaRegistryLoader(target, wrongHost)) {
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }

        OutboundChannelPolicy wrongPort = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.0/8")
                .allowedPorts(Set.of(port + 1))
                .build();
        try (ConfluentSchemaRegistryLoader loader = new ConfluentSchemaRegistryLoader(target, wrongPort)) {
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
        assertThat(hitCount.get()).isZero();
    }

    @Test
    void refusesDnsRebindingToUnadmittedPrivateAddress() throws Exception {
        byte[] emptyArray = "[]".getBytes(StandardCharsets.UTF_8);
        server.createContext("/subjects", exchange -> {
            hitCount.incrementAndGet();
            exchange.sendResponseHeaders(200, emptyArray.length);
            exchange.getResponseBody().write(emptyArray);
            exchange.close();
        });
        server.start();
        int port = server.getAddress().getPort();

        AtomicReference<InetAddress> resolved = new AtomicReference<>(
                InetAddress.getByAddress("registry.example.com", new byte[]{127, 0, 0, 1}));
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .allowedHosts(Set.of("registry.example.com"))
                .allowedPorts(Set.of(port))
                .build();
        OutboundHttpClient client = new OutboundHttpClient(policy, host -> new InetAddress[]{resolved.get()});
        URI uri = URI.create("http://registry.example.com:" + port);

        try (ConfluentSchemaRegistryLoader loader = new ConfluentSchemaRegistryLoader(uri, client)) {
            assertThat(loader.loadDescriptors()).isEmpty();
            assertThat(hitCount.get()).isEqualTo(1);

            resolved.set(InetAddress.getByAddress("registry.example.com", new byte[]{10, 0, 0, 42}));
            loader.clearCache();
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
            assertThat(hitCount.get()).isEqualTo(1);
        }
    }

    @Test
    void refusesRedirectToDisallowedHostOrPrivateAddressWithNoFallback() {
        server.createContext("/subjects", exchange -> {
            hitCount.incrementAndGet();
            exchange.getResponseHeaders().add("Location", "http://169.254.169.254/latest/meta-data/");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        server.start();
        URI target = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        OutboundChannelPolicy loopbackOnly = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();

        try (ConfluentSchemaRegistryLoader loader = new ConfluentSchemaRegistryLoader(target, loopbackOnly)) {
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
        assertThat(hitCount.get()).isEqualTo(1);
    }

    @Test
    void enforcesInboundAndOutboundPayloadCaps() {
        byte[] largeSubjects = ("[\"" + "s".repeat(2048) + "\"]").getBytes(StandardCharsets.UTF_8);
        server.createContext("/subjects", exchange -> {
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, largeSubjects.length);
            exchange.getResponseBody().write(largeSubjects);
            exchange.close();
        });
        server.start();
        URI target = URI.create("http://127.0.0.1:" + server.getAddress().getPort());

        OutboundChannelPolicy smallInbound = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxInboundMessageBytes(256)
                .build();
        try (ConfluentSchemaRegistryLoader loader = new ConfluentSchemaRegistryLoader(target, smallInbound)) {
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }

        OutboundChannelPolicy smallOutbound = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxOutboundMessageBytes(32)
                .build();
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add("policy/v1/sample.proto", SAMPLE_PROTO, "test")
                .build();
        try (ConfluentSchemaPublisher publisher = new ConfluentSchemaPublisher(target, smallOutbound)) {
            assertThatThrownBy(() -> publisher.publish(sources, PublishOptions.defaults()))
                    .isInstanceOf(SchemaPublishException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
    }

    @Test
    void enforcesDeadlineCeilingAndConcurrencyLease() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        server.createContext("/subjects", exchange -> {
            entered.countDown();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            byte[] body = "[]".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        URI target = URI.create("http://127.0.0.1:" + server.getAddress().getPort());

        OutboundChannelPolicy singleSlot = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxActiveChannels(1)
                .build();
        OutboundHttpClient sharedClient = new OutboundHttpClient(singleSlot);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        try (ConfluentSchemaRegistryLoader first = new ConfluentSchemaRegistryLoader(target, sharedClient);
             ConfluentSchemaRegistryLoader second = new ConfluentSchemaRegistryLoader(target, sharedClient)) {
            Future<?> inFlight = pool.submit(() -> first.loadDescriptors());
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(second::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
            release.countDown();
            inFlight.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }

        OutboundChannelPolicy shortDeadline = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxDeadline(Duration.ofSeconds(1))
                .build();
        try (ConfluentSchemaRegistryLoader oversizedTimeout = new ConfluentSchemaRegistryLoader(
                target, Duration.ofSeconds(1), Duration.ofSeconds(5), shortDeadline)) {
            assertThatThrownBy(oversizedTimeout::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
    }

    @Test
    void redactsApiTokenAndEmbeddedUserinfoFromFailureMessages() {
        String secretToken = "confluent-super-secret-token-789";
        String userinfoSecret = "registry-user:top-secret-pass-456";
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add("policy/v1/sample.proto", SAMPLE_PROTO, "test")
                .build();

        URI credentialedUri = URI.create("http://" + userinfoSecret + "@127.0.0.1:8081");
        OutboundChannelPolicy allowLoopback = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();
        try (ConfluentSchemaPublisher publisher = new ConfluentSchemaPublisher(
                credentialedUri, secretToken, allowLoopback)) {
            assertThatThrownBy(() -> publisher.publish(sources, PublishOptions.defaults()))
                    .isInstanceOf(SchemaPublishException.class)
                    .satisfies(err -> {
                        assertThat(err.getMessage()).doesNotContain(secretToken, "top-secret-pass-456");
                        if (err.getCause() != null) {
                            assertThat(err.getCause().getMessage())
                                    .doesNotContain(secretToken, "top-secret-pass-456");
                        }
                    });
        }
    }
}
