package ai.protomolt.proto.http.connect.conformance;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(20)
class ConnectConformanceRunnerIT {

    private static final byte[] RUNNER = "#!/bin/sh\nexit 0\n".getBytes(StandardCharsets.US_ASCII);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration BACKOFF = Duration.ofMillis(10);

    @TempDir
    Path directory;
    private final AtomicInteger requests = new AtomicInteger();
    private HttpServer server;
    private ExecutorService executor;
    private URI source;

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
            executor.shutdownNow();
        }
    }

    @Test
    void retriesBothGatewayErrorsThenInstallsVerifiedArchive() throws Exception {
        byte[] archive = archive();
        serve(exchange -> {
            switch (requests.get()) {
                case 1 -> respond(exchange, 503, new byte[0]);
                case 2 -> respond(exchange, 504, new byte[0]);
                default -> respond(exchange, 200, archive);
            }
        });

        Path binary = install(digest(archive), REQUEST_TIMEOUT);

        assertThat(requests.get()).isEqualTo(3);
        assertThat(binary).isEqualTo(directory.resolve("connectconformance"));
        assertThat(Files.readAllBytes(binary)).isEqualTo(RUNNER);
        assertThat(Files.isExecutable(binary)).isTrue();
        try (var entries = Files.list(directory)) {
            assertThat(entries.toList()).containsExactly(binary);
        }
    }

    @Test
    void failsWhenTransientResponsesExhaustTheBudget() throws Exception {
        serve(exchange -> respond(exchange, 504, new byte[0]));

        assertThatThrownBy(() -> install(digest(archive()), REQUEST_TIMEOUT))
                .isInstanceOf(IOException.class).hasMessageContaining("HTTP 504 on attempt 4");
        assertThat(requests.get()).isEqualTo(4);
        assertEmptyDirectory();
    }

    @ParameterizedTest
    @ValueSource(ints = {400, 401, 403, 404})
    void refusesPermanentClientErrorsWithoutRetry(int status) throws Exception {
        serve(exchange -> respond(exchange, status, new byte[0]));

        assertThatThrownBy(() -> install(digest(archive()), REQUEST_TIMEOUT))
                .isInstanceOf(IOException.class).hasMessageContaining("HTTP " + status + " on attempt 1");
        assertThat(requests.get()).isOne();
        assertEmptyDirectory();
    }

    @Test
    void refusesInvalidDigestBeforeExtractionEvenAfterTransientError() throws Exception {
        byte[] invalidArchive = "not a gzip archive".getBytes(StandardCharsets.US_ASCII);
        serve(exchange -> {
            if (requests.get() == 1) {
                respond(exchange, 503, new byte[0]);
            } else {
                respond(exchange, 200, invalidArchive);
            }
        });

        assertThatThrownBy(() -> install(digest(archive()), REQUEST_TIMEOUT))
                .isInstanceOf(IOException.class).hasMessageContaining("SHA-256 mismatch");
        assertThat(requests.get()).isEqualTo(2);
        assertEmptyDirectory();
    }

    @Test
    void timesOutAndRetriesWhenResponseBodyStalls() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        serve(exchange -> stallBody(exchange, release));
        try {
            assertThatThrownBy(() -> install(digest(archive()), Duration.ofSeconds(1)))
                    .isInstanceOf(IOException.class).hasMessageContaining("attempt 4")
                    .hasCauseInstanceOf(HttpTimeoutException.class);
            assertThat(requests.get()).isEqualTo(4);
            assertEmptyDirectory();
        } finally {
            release.countDown();
        }
    }

    @Test
    void interruptionCancelsDownloadWithoutRetryingOrInstalling() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        serve(exchange -> {
            started.countDown();
            stallBody(exchange, release);
        });
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<Boolean> interrupted = new AtomicReference<>();
        String expectedDigest = digest(archive());
        Thread worker = Thread.ofVirtual().start(() -> {
            try {
                install(expectedDigest, Duration.ofMinutes(1));
            } catch (Exception exception) {
                failure.set(exception);
                interrupted.set(Thread.currentThread().isInterrupted());
            }
        });
        try {
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            worker.interrupt();
            worker.join(Duration.ofSeconds(5));
            assertThat(worker.isAlive()).isFalse();
            assertThat(failure.get()).isInstanceOf(InterruptedException.class);
            assertThat(interrupted.get()).isTrue();
            assertThat(requests.get()).isOne();
            assertEmptyDirectory();
        } finally {
            worker.interrupt();
            release.countDown();
        }
    }

    @Test
    void executableCacheEntryAvoidsNetwork() throws Exception {
        serve(exchange -> respond(exchange, 503, new byte[0]));
        Path binary = Files.write(directory.resolve("connectconformance"), RUNNER);
        assertThat(binary.toFile().setExecutable(true)).isTrue();

        assertThat(install(digest(archive()), REQUEST_TIMEOUT)).isEqualTo(binary);
        assertThat(requests.get()).isZero();
        assertThat(Files.readAllBytes(binary)).isEqualTo(RUNNER);
    }

    private Path install(String expectedDigest, Duration timeout) throws Exception {
        return ConnectConformanceRunner.install(directory, source, expectedDigest, timeout, BACKOFF);
    }

    private void serve(HttpHandler handler) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        executor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(executor);
        server.createContext("/runner.tar.gz", exchange -> {
            requests.incrementAndGet();
            try (exchange) {
                handler.handle(exchange);
            }
        });
        server.start();
        source = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/runner.tar.gz");
    }

    private static void respond(HttpExchange exchange, int status, byte[] body) throws IOException {
        exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        exchange.getResponseBody().write(body);
    }

    private static void stallBody(HttpExchange exchange, CountDownLatch release) throws IOException {
        exchange.sendResponseHeaders(200, 2);
        exchange.getResponseBody().write(1);
        exchange.getResponseBody().flush();
        try {
            release.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void assertEmptyDirectory() throws IOException {
        try (var entries = Files.list(directory)) {
            assertThat(entries.toList()).isEmpty();
        }
    }

    private static String digest(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    /** Builds the small gzipped tar entry consumed by the install path. */
    private static byte[] archive() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (var gzip = new GZIPOutputStream(bytes)) {
            byte[] header = new byte[512];
            byte[] name = "connectconformance".getBytes(StandardCharsets.US_ASCII);
            byte[] size = Integer.toOctalString(RUNNER.length).getBytes(StandardCharsets.US_ASCII);
            System.arraycopy(name, 0, header, 0, name.length);
            System.arraycopy(size, 0, header, 124, size.length);
            gzip.write(header);
            gzip.write(RUNNER);
            gzip.write(new byte[512 - RUNNER.length]);
            gzip.write(new byte[1024]);
        }
        return bytes.toByteArray();
    }
}
