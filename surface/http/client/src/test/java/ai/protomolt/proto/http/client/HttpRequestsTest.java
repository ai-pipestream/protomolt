package ai.protomolt.proto.http.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(20)
class HttpRequestsTest {

    private static final String ANSWER = "{\"fields\":[]}";

    private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_2).build();

    /** Not close(), which waits for answers that a broken limit has left open. */
    @AfterEach
    void stopClient() {
        client.shutdownNow();
    }

    @Test
    void aClientThatPrefersHttp2StillReceivesTheWholeAnswer() throws Exception {
        try (var engine = new UpgradeThenCloseServer(ANSWER)) {
            URI fields = URI.create(engine.baseUrl() + "/schema/fields");

            // The same request without the builder fails, so this server does close upgraded connections.
            assertThatThrownBy(() -> client.send(
                    HttpRequest.newBuilder(fields).build(), HttpResponse.BodyHandlers.ofString()))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("EOF reached while reading");

            HttpResponse<String> response = client.send(
                    HttpRequests.newBuilder(fields).build(), HttpResponse.BodyHandlers.ofString());
            assertThat(response.body()).isEqualTo(ANSWER);
            assertThat(response.version()).isEqualTo(HttpClient.Version.HTTP_1_1);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://localhost:8983/solr", "HTTP://localhost:9200"})
    void cleartextRequestsAreHttp11(String uri) {
        assertThat(HttpRequests.newBuilder(URI.create(uri)).build().version())
                .contains(HttpClient.Version.HTTP_1_1);
    }

    @Test
    void tlsRequestsKeepTheVersionOfTheClient() {
        assertThat(HttpRequests.newBuilder(URI.create("https://localhost:9200")).build().version())
                .isEmpty();
    }

    @Test
    void anAnswerThatStopsInTheMiddleEndsWithTheTimeoutOfItsRequest() throws Exception {
        try (var engine = new StallingServer(ANSWER)) {
            HttpRequest request = HttpRequests.newBuilder(URI.create(engine.baseUrl()))
                    .timeout(Duration.ofMillis(500)).build();

            // The client alone is satisfied with the headers. It waits for the rest of the body forever.
            var withoutLimit = client.sendAsync(request, HttpResponse.BodyHandlers.ofString());
            assertThatThrownBy(() -> withoutLimit.get(2, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);
            withoutLimit.cancel(true);
            assertThat(engine.isGivenUpWithin(Duration.ofSeconds(5))).isTrue();

            for (WholeAnswer read : WholeAnswer.BOTH) {
                assertThatThrownBy(() -> read.of(client, request))
                        .isInstanceOf(HttpTimeoutException.class)
                        .hasMessage("the answer stopped in the middle: nothing more of it arrived for 500 milliseconds");
                assertThat(engine.isGivenUpWithin(Duration.ofSeconds(5))).as("closes the connection").isTrue();
            }
        }
    }

    @Test
    void anAnswerThatKeepsArrivingMayTakeLongerThanTheTimeout() throws Exception {
        HttpServer slow = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        slow.createContext("/", exchange -> {
            exchange.sendResponseHeaders(200, 0);
            try (OutputStream body = exchange.getResponseBody()) {
                for (int part = 0; part < 6; part++) {
                    body.write('a' + part);
                    body.flush();
                    Thread.sleep(400);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        slow.start();
        try {
            HttpRequest request = HttpRequests.newBuilder(
                    URI.create("http://127.0.0.1:" + slow.getAddress().getPort()))
                    .timeout(Duration.ofMillis(1500)).build();
            for (WholeAnswer read : WholeAnswer.BOTH) {
                long start = System.nanoTime();
                assertThat(read.of(client, request)).isEqualTo("abcdef");
                assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThan(Duration.ofMillis(1500));
            }
        } finally {
            slow.stop(0);
        }
    }

    @Test
    void anAnswerArrivesAsTheServerSentIt() throws Exception {
        byte[] latin1 = "Zurück in fünf Minuten".getBytes(StandardCharsets.ISO_8859_1);
        HttpServer busy = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        busy.createContext("/", exchange -> {
            exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=ISO-8859-1");
            exchange.sendResponseHeaders(503, latin1.length);
            try (OutputStream body = exchange.getResponseBody()) {
                body.write(latin1);
            }
        });
        busy.start();
        try {
            // Longer than fits into a number of nanoseconds, for a caller that wants no limit.
            HttpRequest request = HttpRequests.newBuilder(
                    URI.create("http://127.0.0.1:" + busy.getAddress().getPort()))
                    .timeout(Duration.ofDays(365 * 300)).build();
            HttpResponse<String> text = HttpRequests.sendForString(client, request);
            assertThat(text.statusCode()).isEqualTo(503);
            assertThat(text.body()).as("in the character set that it names").isEqualTo("Zurück in fünf Minuten");
            assertThat(HttpRequests.sendForBytes(client, request).body()).isEqualTo(latin1);
        } finally {
            busy.stop(0);
        }
    }

    @Test
    void headersThatDoNotComeAreStillATimeout() throws Exception {
        try (var silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            HttpRequest request = HttpRequests.newBuilder(URI.create("http://127.0.0.1:" + silent.getLocalPort()))
                    .timeout(Duration.ofMillis(300)).build();
            assertThatThrownBy(() -> HttpRequests.sendForString(client, request))
                    .isInstanceOf(HttpTimeoutException.class).hasMessage("request timed out");
        }
    }

    @Test
    void aRequestForAWholeAnswerNeedsATimeout() {
        HttpRequest request = HttpRequests.newBuilder(URI.create("http://localhost:1")).build();
        for (WholeAnswer read : WholeAnswer.BOTH) {
            assertThatThrownBy(() -> read.of(client, request))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("needs a timeout");
        }
    }

    /** The two ways to read a whole answer. */
    private interface WholeAnswer {
        List<WholeAnswer> BOTH = List.of(
                (client, request) -> HttpRequests.sendForString(client, request).body(),
                (client, request) -> new String(HttpRequests.sendForBytes(client, request).body(),
                        StandardCharsets.UTF_8));

        String of(HttpClient client, HttpRequest request) throws IOException, InterruptedException;
    }
}
