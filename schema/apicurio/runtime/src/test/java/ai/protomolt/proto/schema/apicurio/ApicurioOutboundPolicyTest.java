package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.descriptors.DescriptorLoader;
import ai.protomolt.proto.descriptors.DescriptorLoader.DescriptorLoadException;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.schema.apicurio.ApicurioDescriptorLoaderProducer.ApicurioRegistryClientHolder;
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
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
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
 * Verifies that {@link ApicurioDescriptorLoader}, {@link ApicurioSchemaPublisher}, and
 * {@link ApicurioDescriptorLoaderProducer} enforce {@link OutboundChannelPolicy} across target
 * rules, resolved-address filtering, redirects, payload size caps, deadlines, concurrency leases,
 * and credential redaction.
 */
class ApicurioOutboundPolicyTest {

    private static final String SAMPLE_PROTO = """
            syntax = "proto3";
            package apicurio.policy.v1;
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
    void defaultsRefuseLoopbackPrivateImdsAndFileTargetsWithoutTouchingSocket() {
        server.createContext("/", exchange -> {
            hitCount.incrementAndGet();
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        String loopback = "http://127.0.0.1:" + server.getAddress().getPort();
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add("sample.proto", SAMPLE_PROTO, "test")
                .build();

        ApicurioDescriptorLoader loader = ApicurioDescriptorLoader.builder()
                .registryUrl(loopback)
                .groupId("default")
                .build();
        assertThatThrownBy(loader::loadDescriptors)
                .isInstanceOf(DescriptorLoadException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        assertThatThrownBy(() -> loader.loadDescriptor("sample.proto"))
                .isInstanceOf(DescriptorLoadException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        // Repeat lookup must still throw rather than returning a negatively cached null.
        assertThatThrownBy(() -> loader.loadDescriptor("sample.proto"))
                .isInstanceOf(DescriptorLoadException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);

        ApicurioSchemaPublisher publisher = ApicurioSchemaPublisher.builder()
                .registryUrl(loopback)
                .groupId("default")
                .build();
        assertThatThrownBy(() -> publisher.publish(sources, PublishOptions.defaults()))
                .isInstanceOf(SchemaPublishException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);

        for (String disallowed : new String[] {
                "http://169.254.169.254",
                "http://10.0.0.1:8080",
                "file:///etc/passwd"
        }) {
            ApicurioDescriptorLoader blocked = ApicurioDescriptorLoader.builder()
                    .registryUrl(disallowed)
                    .groupId("default")
                    .build();
            assertThatThrownBy(blocked::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
        assertThat(hitCount.get()).isZero();
    }

    @Test
    void enforcesPlaintextHostAndPortRestrictions() {
        server.createContext("/", exchange -> {
            hitCount.incrementAndGet();
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        int port = server.getAddress().getPort();
        String url = "http://127.0.0.1:" + port;

        OutboundChannelPolicy tlsOnly = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.0/8")
                .allowPlaintext(false)
                .build();
        assertThatThrownBy(() -> ApicurioDescriptorLoader.builder()
                .registryUrl(url).outboundPolicy(tlsOnly).build().loadDescriptors())
                .isInstanceOf(DescriptorLoadException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);

        OutboundChannelPolicy wrongHost = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.0/8")
                .allowedHosts(Set.of("apicurio.example.internal"))
                .build();
        assertThatThrownBy(() -> ApicurioDescriptorLoader.builder()
                .registryUrl(url).outboundPolicy(wrongHost).build().loadDescriptors())
                .isInstanceOf(DescriptorLoadException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);

        OutboundChannelPolicy wrongPort = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.0/8")
                .allowedPorts(Set.of(port + 1))
                .build();
        assertThatThrownBy(() -> ApicurioDescriptorLoader.builder()
                .registryUrl(url).outboundPolicy(wrongPort).build().loadDescriptors())
                .isInstanceOf(DescriptorLoadException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);

        assertThat(hitCount.get()).isZero();
    }

    @Test
    void refusesDnsRebindingAndRedirectsToPrivateAddresses() throws Exception {
        byte[] emptySearch = "{\"count\":0,\"artifacts\":[]}".getBytes(StandardCharsets.UTF_8);
        AtomicReference<String> redirectLocation = new AtomicReference<>();
        server.createContext("/apis/registry/v3/search/artifacts", exchange -> {
            hitCount.incrementAndGet();
            String redirect = redirectLocation.get();
            if (redirect != null) {
                exchange.getResponseHeaders().add("Location", redirect);
                exchange.sendResponseHeaders(302, -1);
                exchange.close();
                return;
            }
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, emptySearch.length);
            exchange.getResponseBody().write(emptySearch);
            exchange.close();
        });
        server.start();
        int port = server.getAddress().getPort();

        AtomicReference<InetAddress> resolved = new AtomicReference<>(
                InetAddress.getByAddress("apicurio.example.com", new byte[]{127, 0, 0, 1}));
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .allowedHosts(Set.of("apicurio.example.com"))
                .allowedPorts(Set.of(port))
                .build();
        OutboundHttpClient client = new OutboundHttpClient(policy, host -> new InetAddress[]{resolved.get()});
        ApicurioDescriptorLoader loader = ApicurioDescriptorLoader.builder()
                .registryUrl("http://apicurio.example.com:" + port)
                .outboundHttpClient(client)
                .build();

        assertThat(loader.loadDescriptors()).isEmpty();
        assertThat(hitCount.get()).isEqualTo(1);

        // DNS re-resolution flips to an unadmitted RFC 1918 address.
        resolved.set(InetAddress.getByAddress("apicurio.example.com", new byte[]{10, 0, 0, 77}));
        assertThatThrownBy(loader::loadDescriptors)
                .isInstanceOf(DescriptorLoadException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        assertThat(hitCount.get()).isEqualTo(1);

        // Restore admitted DNS, then redirect to IMDS link-local address.
        resolved.set(InetAddress.getByAddress("apicurio.example.com", new byte[]{127, 0, 0, 1}));
        redirectLocation.set("http://169.254.169.254/latest/meta-data/");
        assertThatThrownBy(loader::loadDescriptors)
                .isInstanceOf(DescriptorLoadException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        assertThat(hitCount.get()).isEqualTo(2);
    }

    @Test
    void enforcesPayloadCapsConcurrencyLeaseAndDeadlineCeiling() throws Exception {
        byte[] oversizedSearch = ("{\"count\":0,\"artifacts\":[],\"pad\":\""
                + "x".repeat(2048) + "\"}").getBytes(StandardCharsets.UTF_8);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Boolean> blockRequests = new AtomicReference<>(false);
        server.createContext("/apis/registry/v3/search/artifacts", exchange -> {
            if (blockRequests.get()) {
                entered.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, oversizedSearch.length);
            exchange.getResponseBody().write(oversizedSearch);
            exchange.close();
        });
        server.createContext("/apis/registry/v3/groups/default/artifacts/", exchange -> {
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        server.start();
        String url = "http://127.0.0.1:" + server.getAddress().getPort();

        OutboundChannelPolicy smallInbound = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxInboundMessageBytes(256)
                .build();
        assertThatThrownBy(() -> ApicurioDescriptorLoader.builder()
                .registryUrl(url).outboundPolicy(smallInbound).build().loadDescriptors())
                .isInstanceOf(DescriptorLoadException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);

        OutboundChannelPolicy smallOutbound = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxOutboundMessageBytes(32)
                .build();
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add("sample.proto", SAMPLE_PROTO, "test")
                .build();
        assertThatThrownBy(() -> ApicurioSchemaPublisher.builder()
                .registryUrl(url).outboundPolicy(smallOutbound).build()
                .publish(sources, PublishOptions.defaults()))
                .isInstanceOf(SchemaPublishException.class)
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);

        blockRequests.set(true);
        OutboundChannelPolicy singleSlot = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxActiveChannels(1)
                .build();
        OutboundHttpClient sharedClient = new OutboundHttpClient(singleSlot);
        ApicurioDescriptorLoader first = ApicurioDescriptorLoader.builder()
                .registryUrl(url).outboundHttpClient(sharedClient).build();
        ApicurioDescriptorLoader second = ApicurioDescriptorLoader.builder()
                .registryUrl(url).outboundHttpClient(sharedClient).build();
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        try {
            Future<?> inFlight = pool.submit(first::loadDescriptors);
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

        OutboundChannelPolicy tinyDeadline = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxDeadline(Duration.ofMillis(100))
                .build();
        blockRequests.set(true);
        CountDownLatch slowLatch = new CountDownLatch(1);
        server.removeContext("/apis/registry/v3/search/artifacts");
        server.createContext("/apis/registry/v3/search/artifacts", exchange -> {
            try {
                // Holds the reply until the test ends; the 30 s bound only stops a broken
                // deadline from hanging the build, and its empty 200 would fail differently.
                slowLatch.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        try {
            long started = System.nanoTime();
            assertThatThrownBy(() -> ApicurioDescriptorLoader.builder()
                    .registryUrl(url).outboundPolicy(tinyDeadline).build().loadDescriptors())
                    .isInstanceOf(DescriptorLoadException.class)
                    .satisfies(e -> assertThat(causeChain(e))
                            .as("the 100 ms policy deadline fired, not a parse of a late reply")
                            .anyMatch(java.net.SocketTimeoutException.class::isInstance));
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(10));
        } finally {
            slowLatch.countDown();
        }
    }

    @Test
    void producerEnforcesPolicyAndRedactsEmbeddedCredentials() throws Exception {
        byte[] emptySearch = "{\"count\":0,\"artifacts\":[]}".getBytes(StandardCharsets.UTF_8);
        server.createContext("/apis/registry/v3/search/artifacts", exchange -> {
            hitCount.incrementAndGet();
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, emptySearch.length);
            exchange.getResponseBody().write(emptySearch);
            exchange.close();
        });
        server.start();
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
        ApicurioDescriptorLoaderProducer producer = new ApicurioDescriptorLoaderProducer();

        ProtoToolsApicurioConfig defaultConfig = stubConfig(url, Optional.empty());
        try (ApicurioRegistryClientHolder holder = producer.registryClientHolder(defaultConfig)) {
            DescriptorLoader loader = producer.produceApicurioDescriptorLoader(holder.client(), defaultConfig);
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }
        assertThat(hitCount.get()).isZero();

        ProtoToolsApicurioConfig allowedConfig = stubConfig(url, Optional.of("127.0.0.1/32"));
        try (ApicurioRegistryClientHolder holder = producer.registryClientHolder(allowedConfig)) {
            DescriptorLoader loader = producer.produceApicurioDescriptorLoader(holder.client(), allowedConfig);
            assertThat(loader.loadDescriptors()).isEmpty();
        }
        assertThat(hitCount.get()).isEqualTo(1);

        ProtoToolsApicurioConfig malformedCidrs = stubConfig(url, Optional.of("invalid-cidr"));
        assertThatThrownBy(() -> producer.registryClientHolder(malformedCidrs))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("protomolt.apicurio.allowed-cidrs");

        String secret = "apicurio-secret-pass-321";
        ApicurioSchemaPublisher credentialed = ApicurioSchemaPublisher.builder()
                .registryUrl("http://admin:" + secret + "@127.0.0.1:8080")
                .outboundPolicy(OutboundChannelPolicy.builder()
                        .allowCidr("127.0.0.1/32")
                        .build())
                .build();
        assertThat(credentialed.target()).doesNotContain(secret);
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add("sample.proto", SAMPLE_PROTO, "test")
                .build();
        assertThatThrownBy(() -> credentialed.publish(sources, PublishOptions.defaults()))
                .isInstanceOf(SchemaPublishException.class)
                .satisfies(err -> {
                    assertThat(err.getMessage()).doesNotContain(secret);
                    if (err.getCause() != null) {
                        assertThat(err.getCause().getMessage()).doesNotContain(secret);
                    }
                });
    }

    private static ProtoToolsApicurioConfig stubConfig(String url, Optional<String> allowedCidrs) {
        return new ProtoToolsApicurioConfig() {
            @Override public boolean enabled() { return true; }
            @Override public Optional<String> registryUrl() { return Optional.of(url); }
            @Override public String groupId() { return "default"; }
            @Override public boolean autoLoadOnStartup() { return false; }
            @Override public Optional<String> allowedCidrs() { return allowedCidrs; }
        };
    }

    private static java.util.List<Throwable> causeChain(Throwable error) {
        java.util.List<Throwable> chain = new java.util.ArrayList<>();
        for (Throwable cur = error; cur != null && !chain.contains(cur); cur = cur.getCause()) {
            chain.add(cur);
        }
        return chain;
    }
}
