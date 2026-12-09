package ai.protomolt.proto.grpc.policy;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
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
 * Verifies {@link OutboundHttpClient} scheme/host/port/TLS allowlists, literal and resolved-IP
 * address-rule filtering, DNS-rebinding resistance, redirect re-validation and header stripping,
 * request/response payload limits, deadline ceilings, concurrency leases, and secret hygiene.
 */
class OutboundHttpClientTest {

    private HttpServer server;
    private int port;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        port = server.getAddress().getPort();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void aLostResponseDoesNotReplayAnAcceptedPostOnAnotherAddress() {
        AtomicInteger accepted = new AtomicInteger();
        server.createContext("/items", exchange -> {
            try (exchange) {
                if (new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8).equals("create")) {
                    accepted.incrementAndGet();
                }
            }
        });
        server.start();
        InetAddress loopback = InetAddress.ofLiteral("127.0.0.1");
        OutboundHttpClient client = new OutboundHttpClient(
                OutboundChannelPolicy.builder().allowCidr("127.0.0.1/32").build(),
                host -> new InetAddress[]{loopback, loopback}).withProxySelector(null);
        var request = OutboundHttpClient.Request.builder("POST", URI.create("http://api.example:" + port + "/items"))
                .body("create".getBytes(StandardCharsets.UTF_8)).build();

        assertThatThrownBy(() -> client.execute(request)).isInstanceOf(IOException.class);
        assertThat(accepted.get()).isOne();
    }

    @Test
    void fallsBackBeforeSendingAndPreservesUnicodeAndEscapesInTheRequestTarget() throws IOException {
        AtomicReference<String> received = new AtomicReference<>();
        server.createContext("/", exchange -> {
            try (exchange) {
                received.set(exchange.getRequestURI().toString());
                exchange.sendResponseHeaders(204, -1);
            }
        });
        server.start();
        OutboundHttpClient client = new OutboundHttpClient(
                OutboundChannelPolicy.builder().allowCidr("127.0.0.0/8").build(),
                host -> new InetAddress[]{InetAddress.ofLiteral("127.0.0.2"), InetAddress.ofLiteral("127.0.0.1")})
                .withProxySelector(null);
        var uri = URI.create("http://api.example:" + port + "/wiki/é?cursor=✓%2B#local");

        assertThat(client.execute(OutboundHttpClient.Request.builder("GET", uri).build()).statusCode())
                .isEqualTo(204);
        assertThat(received.get()).isEqualTo("/wiki/%C3%A9?cursor=%E2%9C%93%2B");
    }

    @Test
    void refusesLoopbackPrivateAndMetadataAddressesByDefault() {
        OutboundHttpClient client = new OutboundHttpClient(OutboundChannelPolicy.defaults());

        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("http://127.0.0.1:" + port + "/x")).build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("loopback");

        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("http://10.0.0.12:8080/x")).build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("private");

        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("http://169.254.169.254/latest/meta-data")).build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("link-local");
    }

    @Test
    void enforcesHostPortPlaintextAndSchemeRules() {
        OutboundChannelPolicy restricted = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.0/8")
                .allowedHosts(java.util.Set.of("*.trusted.example"))
                .allowedPorts(java.util.Set.of(8443))
                .allowPlaintext(false)
                .build();
        OutboundHttpClient client = new OutboundHttpClient(restricted);

        assertThatThrownBy(() -> client.validateHttpUri(URI.create("https://untrusted.example:8443/a")))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("host is not allowed");

        assertThatThrownBy(() -> client.validateHttpUri(URI.create("https://api.trusted.example:443/a")))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("port is not allowed");

        assertThatThrownBy(() -> client.validateHttpUri(URI.create("http://api.trusted.example:8443/a")))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("plaintext outbound channels are disabled");

        assertThatThrownBy(() -> client.validateHttpUri(URI.create("ftp://api.trusted.example:8443/a")))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("scheme is not allowed");
    }

    @Test
    void refusesRepositorySchemesAndRemoteFileAuthoritiesUnlessExplicitlyAllowed() {
        OutboundHttpClient strict = new OutboundHttpClient(OutboundChannelPolicy.defaults());

        assertThatThrownBy(() -> strict.validateRepositoryUri("file:///tmp/repo", false))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("scheme is not allowed: file");
        assertThatThrownBy(() -> strict.validateRepositoryUri("ssh://git@example.com/repo.git", true))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("scheme is not allowed: ssh");
        assertThatThrownBy(() -> strict.validateRepositoryUri("git://example.com/repo.git", true))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("scheme is not allowed: git");
        assertThatThrownBy(() -> strict.validateRepositoryUri("git@example.com:org/repo.git", true))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("scheme is not allowed");
        assertThatThrownBy(() -> strict.validateRepositoryUri("file://remote.example/share/repo", true))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("remote authority");

        assertThat(strict.validateRepositoryUri("file:///tmp/repo", true))
                .contains(Path.of("/tmp/repo"));

        OutboundHttpClient fileAllowed = new OutboundHttpClient(
                OutboundChannelPolicy.builder().allowScheme("file").build());
        assertThat(fileAllowed.validateRepositoryUri("file:///tmp/repo", false))
                .contains(Path.of("/tmp/repo"));
    }

    @Test
    void detectsDnsRebindingOnSubsequentRequestAndRefusesPrivateResolution() throws Exception {
        server.createContext("/ok", exchange -> {
            byte[] payload = "first-ok".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(payload);
            }
        });
        server.start();

        AtomicInteger lookups = new AtomicInteger();
        OutboundHttpClient.AddressResolver rebindingDns = host -> {
            if (lookups.incrementAndGet() == 1) {
                return new InetAddress[]{InetAddress.ofLiteral("127.0.0.1")};
            }
            return new InetAddress[]{InetAddress.ofLiteral("169.254.169.254")};
        };
        OutboundChannelPolicy allowLoopbackOnly = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();
        OutboundHttpClient client = new OutboundHttpClient(allowLoopbackOnly, rebindingDns);

        OutboundHttpClient.Response first = client.execute(OutboundHttpClient.Request
                .builder("GET", URI.create("http://schemas.example:" + port + "/ok"))
                .build());
        assertThat(first.statusCode()).isEqualTo(200);
        assertThat(first.bodyUtf8()).isEqualTo("first-ok");

        assertThatThrownBy(() -> client.execute(OutboundHttpClient.Request
                .builder("GET", URI.create("http://schemas.example:" + port + "/ok"))
                .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("link-local");
    }

    @Test
    void refusesRedirectToPrivateAddressOrDisallowedHostAndStripsAuthAcrossOrigins() throws Exception {
        AtomicInteger evilHits = new AtomicInteger();
        AtomicReference<String> redirectedAuth = new AtomicReference<>();
        AtomicReference<String> redirectedApiToken = new AtomicReference<>();

        HttpServer secondServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int secondPort = secondServer.getAddress().getPort();
        secondServer.createContext("/landed", exchange -> {
            redirectedAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            redirectedApiToken.set(exchange.getRequestHeaders().getFirst("api_token"));
            byte[] body = "landed".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        secondServer.start();
        try {
            server.createContext("/to-imds", exchange -> {
                exchange.getResponseHeaders().add("Location", "http://169.254.169.254/latest/meta-data");
                exchange.sendResponseHeaders(302, -1);
                exchange.close();
            });
            server.createContext("/to-disallowed-host", exchange -> {
                evilHits.incrementAndGet();
                exchange.getResponseHeaders().add("Location", "http://evil.example:" + secondPort + "/landed");
                exchange.sendResponseHeaders(302, -1);
                exchange.close();
            });
            server.createContext("/to-second-origin", exchange -> {
                exchange.getResponseHeaders().add("Location", "http://mirror.allowed.example:" + secondPort + "/landed");
                exchange.sendResponseHeaders(302, -1);
                exchange.close();
            });
            server.start();

            OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                    .allowCidr("127.0.0.1/32")
                    .allowedHosts(java.util.Set.of("*.allowed.example"))
                    .build();
            OutboundHttpClient client = new OutboundHttpClient(
                    policy, host -> new InetAddress[]{InetAddress.ofLiteral("127.0.0.1")});

            assertThatThrownBy(() -> client.execute(OutboundHttpClient.Request
                    .builder("GET", URI.create("http://primary.allowed.example:" + port + "/to-imds"))
                    .build()))
                    .isInstanceOf(OutboundChannelPolicyException.class);

            assertThatThrownBy(() -> client.execute(OutboundHttpClient.Request
                    .builder("GET", URI.create("http://primary.allowed.example:" + port + "/to-disallowed-host"))
                    .build()))
                    .isInstanceOf(OutboundChannelPolicyException.class)
                    .hasMessageContaining("host is not allowed");
            assertThat(evilHits.get()).isEqualTo(1);

            OutboundHttpClient.Response landed = client.execute(OutboundHttpClient.Request
                    .builder("GET", URI.create("http://primary.allowed.example:" + port + "/to-second-origin"))
                    .header("Authorization", "Bearer top-secret-token")
                    .header("api_token", "registry-secret")
                    .build());
            assertThat(landed.statusCode()).isEqualTo(200);
            assertThat(landed.bodyUtf8()).isEqualTo("landed");
            assertThat(redirectedAuth.get()).isNull();
            assertThat(redirectedApiToken.get()).isNull();
        } finally {
            secondServer.stop(0);
        }
    }

    @Test
    void enforcesInboundAndOutboundPayloadCapsForFixedAndChunkedBodies() throws Exception {
        server.createContext("/fixed-large", exchange -> {
            byte[] big = new byte[256];
            exchange.sendResponseHeaders(200, big.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(big);
            }
        });
        server.createContext("/chunked-large", exchange -> {
            exchange.sendResponseHeaders(200, 0);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(new byte[200]);
            }
        });
        server.start();

        OutboundChannelPolicy capped = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxInboundMessageBytes(128)
                .maxOutboundMessageBytes(64)
                .build();
        OutboundHttpClient client = new OutboundHttpClient(capped);

        assertThatThrownBy(() -> client.execute(OutboundHttpClient.Request
                .builder("POST", URI.create("http://127.0.0.1:" + port + "/fixed-large"))
                .body(new byte[65])
                .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("outbound HTTP payload of 65 bytes");

        assertThatThrownBy(() -> client.execute(OutboundHttpClient.Request
                .builder("GET", URI.create("http://127.0.0.1:" + port + "/fixed-large"))
                .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("inbound HTTP payload");

        assertThatThrownBy(() -> client.execute(OutboundHttpClient.Request
                .builder("GET", URI.create("http://127.0.0.1:" + port + "/chunked-large"))
                .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("inbound HTTP payload");
    }

    @Test
    void enforcesConcurrencyLeaseAndDeadlineCeiling() throws Exception {
        CountDownLatch inHandler = new CountDownLatch(1);
        CountDownLatch releaseHandler = new CountDownLatch(1);
        server.createContext("/block", exchange -> {
            inHandler.countDown();
            try {
                releaseHandler.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            byte[] ok = "done".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, ok.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(ok);
            }
        });
        server.createContext("/slow", exchange -> {
            try {
                Thread.sleep(400);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();

        OutboundChannelPolicy oneSlot = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxActiveChannels(1)
                .maxDeadline(Duration.ofSeconds(5))
                .build();
        OutboundHttpClient client = new OutboundHttpClient(oneSlot);

        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<OutboundHttpClient.Response> inFlight = pool.submit(() -> client.execute(
                    OutboundHttpClient.Request.builder("GET", URI.create("http://127.0.0.1:" + port + "/block"))
                            .build()));
            assertThat(inHandler.await(3, TimeUnit.SECONDS)).isTrue();

            assertThatThrownBy(() -> client.execute(
                    OutboundHttpClient.Request.builder("GET", URI.create("http://127.0.0.1:" + port + "/block"))
                            .build()))
                    .isInstanceOf(OutboundChannelPolicyException.class)
                    .satisfies(e -> assertThat(((OutboundChannelPolicyException) e).channelLimitExhausted()).isTrue());

            releaseHandler.countDown();
            assertThat(inFlight.get(3, TimeUnit.SECONDS).bodyUtf8()).isEqualTo("done");
        }

        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("http://127.0.0.1:" + port + "/block"))
                        .timeout(Duration.ofSeconds(10))
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("deadline exceeds policy maximum");

        OutboundChannelPolicy tightDeadline = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxDeadline(Duration.ofMillis(120))
                .build();
        OutboundHttpClient tightClient = new OutboundHttpClient(tightDeadline);
        assertThatThrownBy(() -> tightClient.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("http://127.0.0.1:" + port + "/slow"))
                        .build()))
                .isInstanceOf(SocketTimeoutException.class);
    }

    @Test
    void refusesEmbeddedUserinfoWithoutLeakingSecretText() {
        OutboundHttpClient client = new OutboundHttpClient(
                OutboundChannelPolicy.builder().allowCidr("127.0.0.1/32").build());
        String secret = "ghp_super_secret_credential_999";

        assertThatThrownBy(() -> client.validateHttpUri(
                URI.create("http://user:" + secret + "@127.0.0.1:" + port + "/repo.git")))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain(secret));

        assertThat(OutboundHttpClient.sanitizeUriText(
                "https://token:" + secret + "@git.example.com/repo.git?access_token=" + secret))
                .isEqualTo("https://git.example.com/repo.git")
                .doesNotContain(secret);
    }
}
