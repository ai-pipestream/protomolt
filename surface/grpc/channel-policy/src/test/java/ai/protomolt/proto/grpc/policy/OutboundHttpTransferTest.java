package ai.protomolt.proto.grpc.policy;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link OutboundHttpClient#executeTransfer}: bodies larger than the policy's message cap stream
 * under the transfer budget (fixed-length, chunked and close-delimited), the ceiling refuses a
 * declared or streamed overrun, the idle timeout and the overall deadline each fire and name
 * themselves, a non-2xx response stays a capped message, redirects are re-validated, and the
 * channel slot comes back on end of body, failure and close.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class OutboundHttpTransferTest {

    private static final int BIG = 6 * 1024 * 1024 + 17;

    private HttpServer server;
    private ExecutorService handlers;
    private int port;
    private byte[] big;
    private final CountDownLatch release = new CountDownLatch(1);

    @BeforeEach
    void setUp() throws IOException {
        big = new byte[BIG];
        new Random(5).nextBytes(big);
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        handlers = Executors.newCachedThreadPool();
        server.setExecutor(handlers);
        port = server.getAddress().getPort();
        server.createContext("/fixed", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, big.length);
                exchange.getResponseBody().write(big);
            } catch (IOException clientClosed) {
                // a refusing client closes mid-stream
            }
        });
        server.createContext("/chunked", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, 0);
                OutputStream out = exchange.getResponseBody();
                for (int off = 0; off < big.length; off += 8191) {
                    out.write(big, off, Math.min(8191, big.length - off));
                }
            } catch (IOException clientClosed) {
                // a refusing client closes mid-stream
            }
        });
        server.createContext("/stall", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, big.length);
                OutputStream out = exchange.getResponseBody();
                out.write(big, 0, 1024);
                out.flush();
                release.await(30, TimeUnit.SECONDS);
            } catch (IOException | InterruptedException clientClosed) {
                // the client gave up
            }
        });
        server.createContext("/missing", exchange -> {
            try (exchange) {
                byte[] page = "no such artifact".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(404, page.length);
                exchange.getResponseBody().write(page);
            }
        });
        server.createContext("/broken", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(500, 4096);
                exchange.getResponseBody().write(new byte[4096]);
            } catch (IOException clientClosed) {
                // the client refused the page
            }
        });
        server.createContext("/moved", exchange -> {
            try (exchange) {
                exchange.getResponseHeaders().add("Location", "/fixed");
                exchange.sendResponseHeaders(302, -1);
            }
        });
        server.createContext("/to-imds", exchange -> {
            try (exchange) {
                exchange.getResponseHeaders().add("Location", "http://169.254.169.254/latest");
                exchange.sendResponseHeaders(302, -1);
            }
        });
        server.start();
    }

    @AfterEach
    void tearDown() {
        release.countDown();
        server.stop(0);
        handlers.shutdownNow();
    }

    private static OutboundChannelPolicy loopback(int slots) {
        return OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxActiveChannels(slots)
                .build();
    }

    private OutboundHttpClient.Request get(String path) {
        return OutboundHttpClient.Request.builder("GET", URI.create("http://127.0.0.1:" + port + path))
                .build();
    }

    @Test
    void streamsFixedChunkedAndCloseDelimitedBodiesLargerThanTheMessageCap() throws Exception {
        OutboundChannelPolicy policy = loopback(2);
        assertThat(policy.maxInboundMessageBytes()).isLessThan(BIG);
        OutboundHttpClient client = new OutboundHttpClient(policy).withProxySelector(null);

        // The buffered call still refuses the same body under the message cap.
        assertThatThrownBy(() -> client.execute(get("/fixed")))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("inbound HTTP payload");

        try (OutboundHttpTransfer fixed = client.executeTransfer(get("/fixed"), OutboundTransferLimits.defaults())) {
            assertThat(fixed.statusCode()).isEqualTo(200);
            assertThat(fixed.contentLength()).isEqualTo(BIG);
            assertThat(sha256(fixed.body())).isEqualTo(sha256(big));
        }
        try (OutboundHttpTransfer chunked = client.executeTransfer(get("/chunked"), OutboundTransferLimits.defaults())) {
            assertThat(chunked.contentLength()).isEqualTo(-1);
            assertThat(sha256(chunked.body())).isEqualTo(sha256(big));
        }
        try (ServerSocket raw = new ServerSocket(0, 1, InetAddress.ofLiteral("127.0.0.1"))) {
            Thread writer = Thread.ofVirtual().start(() -> {
                try (Socket peer = raw.accept()) {
                    drainRequestHead(peer.getInputStream());
                    OutputStream out = peer.getOutputStream();
                    out.write("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    out.write(big);
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            });
            URI uri = URI.create("http://127.0.0.1:" + raw.getLocalPort() + "/until-close");
            try (OutboundHttpTransfer untilClose = client.executeTransfer(
                    OutboundHttpClient.Request.builder("GET", uri).build(), OutboundTransferLimits.defaults())) {
                assertThat(sha256(untilClose.body())).isEqualTo(sha256(big));
            }
            writer.join(10_000);
        }
        assertThat(policy.channelSlots().availablePermits()).isEqualTo(2);
    }

    @Test
    void theCeilingRefusesADeclaredOverrunAtOnceAndAChunkedOneWhileStreaming() throws Exception {
        OutboundChannelPolicy policy = loopback(1);
        OutboundHttpClient client = new OutboundHttpClient(policy).withProxySelector(null);
        OutboundTransferLimits oneMiB = OutboundTransferLimits.defaults().withMaxBytes(1024 * 1024);

        assertThatThrownBy(() -> client.executeTransfer(get("/fixed"), oneMiB))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("outbound transfer of " + BIG + " bytes exceeds the transfer maximum of 1048576 bytes")
                .hasMessageContaining(OutboundTransferLimits.MAX_BYTES_VARIABLE);
        assertThat(policy.channelSlots().availablePermits()).isOne();

        OutboundHttpTransfer chunked = client.executeTransfer(get("/chunked"), oneMiB);
        assertThatThrownBy(() -> chunked.body().readAllBytes())
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("exceeds the transfer maximum of 1048576 bytes");
        assertThat(policy.channelSlots().availablePermits()).isOne();
        assertThatThrownBy(() -> chunked.body().read())
                .isInstanceOf(IOException.class)
                .hasMessageContaining("closed");
    }

    @Test
    void aStalledBodyFailsOnTheIdleTimeoutAndASlowOneOnTheOverallDeadline() throws Exception {
        OutboundChannelPolicy policy = loopback(2);
        OutboundHttpClient client = new OutboundHttpClient(policy).withProxySelector(null);

        OutboundHttpTransfer idle = client.executeTransfer(get("/stall"),
                OutboundTransferLimits.defaults().withIdleTimeout(Duration.ofMillis(200)));
        assertThatThrownBy(() -> idle.body().readAllBytes())
                .isInstanceOf(SocketTimeoutException.class)
                .hasMessageContaining("received nothing for 200 ms")
                .hasMessageContaining(OutboundTransferLimits.IDLE_TIMEOUT_VARIABLE);

        OutboundHttpTransfer slow = client.executeTransfer(get("/stall"),
                OutboundTransferLimits.defaults()
                        .withIdleTimeout(Duration.ofSeconds(20))
                        .withDeadline(Duration.ofMillis(400)));
        long started = System.nanoTime();
        assertThatThrownBy(() -> slow.body().readAllBytes())
                .isInstanceOf(SocketTimeoutException.class)
                .hasMessageContaining("deadline of 400 ms exceeded")
                .hasMessageContaining(OutboundTransferLimits.DEADLINE_VARIABLE);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(10));
        assertThat(policy.channelSlots().availablePermits()).isEqualTo(2);
    }

    @Test
    void aNonSuccessResponseIsAMessageReadWholeUnderTheMessageCap() throws Exception {
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxActiveChannels(1)
                .maxInboundMessageBytes(1024)
                .build();
        OutboundHttpClient client = new OutboundHttpClient(policy).withProxySelector(null);

        try (OutboundHttpTransfer missing = client.executeTransfer(get("/missing"), OutboundTransferLimits.defaults())) {
            assertThat(missing.statusCode()).isEqualTo(404);
            assertThat(missing.streamed()).isFalse();
            assertThat(new String(missing.body().readAllBytes(), StandardCharsets.UTF_8))
                    .isEqualTo("no such artifact");
            assertThat(policy.channelSlots().availablePermits())
                    .as("a buffered response gives its slot back before it is returned")
                    .isOne();
        }
        assertThatThrownBy(() -> client.executeTransfer(get("/broken"), OutboundTransferLimits.defaults()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("inbound HTTP payload of 4096 bytes exceeds outbound policy maximum of 1024 bytes");
        assertThat(policy.channelSlots().availablePermits()).isOne();
    }

    @Test
    void aTransferHoldsItsSlotUntilClosedAndRedirectsAreRevalidated() throws Exception {
        OutboundChannelPolicy policy = loopback(1);
        OutboundHttpClient client = new OutboundHttpClient(policy).withProxySelector(null);

        OutboundHttpTransfer open = client.executeTransfer(get("/fixed"), OutboundTransferLimits.defaults());
        assertThat(open.body().readNBytes(1000)).isEqualTo(java.util.Arrays.copyOf(big, 1000));
        assertThatThrownBy(() -> client.executeTransfer(get("/fixed"), OutboundTransferLimits.defaults()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .satisfies(e -> assertThat(((OutboundChannelPolicyException) e).channelLimitExhausted()).isTrue());
        open.close();
        assertThat(policy.channelSlots().availablePermits()).isOne();

        try (OutboundHttpTransfer moved = client.executeTransfer(get("/moved"), OutboundTransferLimits.defaults())) {
            assertThat(moved.uri().getPath()).isEqualTo("/fixed");
            assertThat(sha256(moved.body())).isEqualTo(sha256(big));
        }
        assertThatThrownBy(() -> client.executeTransfer(get("/to-imds"), OutboundTransferLimits.defaults()))
                .isInstanceOf(OutboundChannelPolicyException.class);
        assertThat(policy.channelSlots().availablePermits()).isOne();
    }

    @Test
    void transferLimitsReadTheirVariablesAndRefuseAnythingButAPositiveInteger() {
        OutboundTransferLimits fromEnv = OutboundTransferLimits.fromEnvironment(Map.of(
                OutboundTransferLimits.MAX_BYTES_VARIABLE, "8388608",
                OutboundTransferLimits.IDLE_TIMEOUT_VARIABLE, " 1500 ",
                OutboundTransferLimits.DEADLINE_VARIABLE, "90000")::get);
        assertThat(fromEnv).isEqualTo(new OutboundTransferLimits(
                8_388_608L, Duration.ofMillis(1500), Duration.ofSeconds(90)));
        assertThat(OutboundTransferLimits.fromEnvironment(Map.<String, String>of()::get))
                .isEqualTo(OutboundTransferLimits.defaults());
        assertThat(OutboundTransferLimits.fromEnvironment(
                Map.of(OutboundTransferLimits.DEADLINE_VARIABLE, " ")::get))
                .isEqualTo(OutboundTransferLimits.defaults());

        for (String bad : new String[]{"0", "-5", "12MB", "1.5"}) {
            assertThatThrownBy(() -> OutboundTransferLimits.fromEnvironment(
                    Map.of(OutboundTransferLimits.MAX_BYTES_VARIABLE, bad)::get))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(OutboundTransferLimits.MAX_BYTES_VARIABLE);
        }
        assertThatThrownBy(() -> OutboundTransferLimits.fromEnvironment(
                Map.of(OutboundTransferLimits.IDLE_TIMEOUT_VARIABLE, "99999999999")::get))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(OutboundTransferLimits.IDLE_TIMEOUT_VARIABLE);
    }

    private static void drainRequestHead(InputStream in) throws IOException {
        int matched = 0;
        byte[] end = "\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
        while (matched < end.length) {
            int b = in.read();
            if (b < 0) {
                throw new IOException("request ended before its head");
            }
            matched = b == end[matched] ? matched + 1 : (b == end[0] ? 1 : 0);
        }
    }

    private static String sha256(InputStream in) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] buffer = new byte[16 * 1024];
        for (int n; (n = in.read(buffer)) >= 0; ) {
            digest.update(buffer, 0, n);
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static String sha256(byte[] bytes) throws Exception {
        return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
}
