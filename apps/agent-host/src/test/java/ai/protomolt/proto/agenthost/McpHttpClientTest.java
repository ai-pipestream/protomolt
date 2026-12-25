package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.http.client.StallingServer;
import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class McpHttpClientTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void bearerAuthenticationWorksAndFailuresNeverEchoTokenMaterial() {
        String token = "secret-that-must-not-appear";
        try (ProtoMoltServe serve = ProtoMoltServe.start(
                new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0, token))) {
            URI endpoint = URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp");
            try (McpHttpClient accepted = new McpHttpClient(endpoint, () -> token)) {
                assertThat(accepted.callTool("delegation-worker-list",
                        MAPPER.createObjectNode()).path("ok").asBoolean()).isTrue();
            }
            try (McpHttpClient refused = new McpHttpClient(endpoint, () -> token + "-wrong")) {
                assertThatThrownBy(() -> refused.callTool("delegation-worker-list",
                        MAPPER.createObjectNode()))
                        .isInstanceOf(AgentHostException.class)
                        .hasMessageContaining("HTTP 401")
                        .hasMessageNotContaining(token);
            }
        }
    }

    /** A used-up limit has a type of its own, because calls sent before its renewal only add load. */
    @ParameterizedTest
    @CsvSource(quoteCharacter = '`', value = {
            "429, ``",
            "200, `{\"result\":{\"isError\":true,\"structuredContent\":{\"error\":\"resource-exhausted\"}}}`"})
    void aUsedUpLimitIsNotARefusal(int status, String body) throws Exception {
        try (CannedServer server = new CannedServer(status, body);
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                    .isExactlyInstanceOf(ThrottledException.class);
        }
    }

    /** The requests that open a session can meet the limit as well. */
    @ParameterizedTest
    @ValueSource(strings = {"initialize", "notifications/initialized"})
    void aLimitThatIsUsedUpWhileASessionIsOpenedIsNoOtherFailure(String method) throws Exception {
        try (CannedServer server = new CannedServer(method, 429, "");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            // The second call opens a session of its own, because the first one was not finished.
            for (int call = 0; call < 2; call++) {
                assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                        .isExactlyInstanceOf(ThrottledException.class).hasMessageContaining("HTTP 429");
            }
        }
    }

    /** What is wrong with these requests is not about the call that was waiting for them. */
    @ParameterizedTest
    @CsvSource({"initialize, 400", "initialize, 413", "notifications/initialized, 400", "initialize, 503"})
    void aSessionThatIsNotOpenedDoesNotRefuseTheCall(String method, int status) throws Exception {
        try (CannedServer server = new CannedServer(method, status, "");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                    .isExactlyInstanceOf(AgentHostException.class).hasMessageContaining("HTTP " + status);
        }
    }

    /** Only the tool itself, or the status for a body that is too large, refuses a call. */
    @ParameterizedTest
    @CsvSource(quoteCharacter = '`', value = {
            "413, ``, http-413",
            "400, ``,",
            "401, ``,",
            "403, ``,",
            "404, ``,",
            "405, ``,",
            "406, ``,",
            "407, ``,",
            "408, ``,",
            "409, ``,",
            "410, ``,",
            "411, ``,",
            "414, ``,",
            "415, ``,",
            "421, ``,",
            "422, ``,",
            "423, ``,",
            "425, ``,",
            "431, ``,",
            "302, ``,",
            "500, ``,",
            "502, ``,",
            "503, ``,",
            "504, ``,",
            "200, `not json`,",
            "200, `{\"result\":{}}`,",
            "200, `{\"error\":{\"code\":-32700,\"message\":\"m\"}}`,",
            "200, `{\"error\":{\"code\":-32600,\"message\":\"m\"}}`,",
            "200, `{\"error\":{\"code\":-32601,\"message\":\"m\"}}`,",
            "200, `{\"error\":{\"code\":-32602,\"message\":\"m\"}}`,",
            "200, `{\"error\":{\"code\":-32603,\"message\":\"m\"}}`,",
            "200, `{\"error\":{\"code\":-32000,\"message\":\"m\"}}`,",
            "200, `{\"result\":{\"isError\":true,\"structuredContent\":{\"error\":\"some-code\"}}}`, some-code",
            "200, `{\"result\":{\"isError\":true,\"structuredContent\":{\"error\":\"request-too-large\"}}}`,"
                    + " request-too-large",
            "200, `{\"result\":{\"isError\":true}}`, ``"})
    void aRefusalIsToldApartFromAFailure(int status, String body, String refusal) throws Exception {
        try (CannedServer server = new CannedServer(status, body);
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                    .satisfies(failure -> {
                        if (refusal == null) {
                            assertThat(failure).isExactlyInstanceOf(AgentHostException.class);
                        } else {
                            assertThat(failure).isInstanceOfSatisfying(ToolRefusedException.class,
                                    refused -> assertThat(refused.code()).isEqualTo(refusal));
                        }
                    });
        }
    }

    @Test
    @Timeout(20)
    void anAnswerThatStopsInTheMiddleEndsTheCall() throws Exception {
        try (var coordinator = new StallingServer("{\"result\":{\"protocolVersion\":\"2025-06-18\"}}");
                McpHttpClient client = new McpHttpClient(URI.create(coordinator.baseUrl()), () -> null,
                        Duration.ofMinutes(5), Duration.ofMillis(300))) {
            for (McpHttpClient each : List.of(client, client.fork())) {
                assertThatThrownBy(() -> each.callTool("some-tool", MAPPER.createObjectNode()))
                        .isInstanceOf(AgentHostException.class).hasMessageContaining("nothing more of it arrived for 300 milliseconds");
            }
        }
    }

    /** Java's client can lose a part of an answer that comes while it upgrades the connection. */
    @Test
    void noRequestAsksForAnUpgradeOfTheConnection() throws Exception {
        try (CannedServer server = new CannedServer("no-such-tool", 200, "");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            client.callTool("some-tool", MAPPER.createObjectNode());
            assertThat(server.requests).hasValue(3);
            assertThat(server.upgrades).hasValue(0);
        }
    }

    @Test
    void anEndpointThatIsAwayHasNotRefusedAnything() throws Exception {
        URI endpoint;
        try (CannedServer server = new CannedServer(200, "")) {
            endpoint = server.endpoint();
        }
        try (McpHttpClient client = new McpHttpClient(endpoint, () -> null)) {
            assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                    .isExactlyInstanceOf(AgentHostException.class).hasCauseInstanceOf(IOException.class);
        }
    }

    @ParameterizedTest
    @CsvSource({"400, 2", "403, 2", "404, 2", "410, 2", "401, 1", "413, 1", "422, 1", "503, 1"})
    void aCallOpensANewSessionOnlyWhenTheOldOneIsGone(int status, int sessions) throws Exception {
        try (CannedServer server = new CannedServer(status, "");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            for (int call = 0; call < 2; call++) {
                assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                        .hasMessageContaining("HTTP " + status);
            }
            assertThat(server.sessions).hasValue(sessions);
        }
    }

    /**
     * The server still has the old session after these answers, and no new one helps when the cause
     * is another one. Calls that go through in between say nothing about that.
     */
    @ParameterizedTest
    @ValueSource(ints = {400, 403})
    void anAnswerThatLastsOpensOneNewSession(int status) throws Exception {
        try (CannedServer server = new CannedServer("refused-tool", status, "");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            client.callTool("some-tool", MAPPER.createObjectNode());
            for (int call = 0; call < 5; call++) {
                assertThatThrownBy(() -> client.callTool("refused-tool", MAPPER.createObjectNode()))
                        .hasMessageContaining("HTTP " + status);
                client.callTool("some-tool", MAPPER.createObjectNode());
            }
            assertThat(server.sessions).hasValue(2);
        }
    }

    /** The session belongs to an earlier credential then, whatever another tool has met before. */
    @Test
    void anAnswerThatLastsForOneToolDoesNotKeepAnotherOnADeadSession() throws Exception {
        try (CannedServer server = new CannedServer("refused-tool", 403, "");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            assertThatThrownBy(() -> client.callTool("refused-tool", MAPPER.createObjectNode()))
                    .hasMessageContaining("HTTP 403");
            client.callTool("some-tool", MAPPER.createObjectNode());
            server.foreign = 2;
            assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                    .hasMessageContaining("HTTP 403");
            client.callTool("some-tool", MAPPER.createObjectNode());
            assertThat(server.sessions).hasValue(3);
        }
    }

    /** Only an answer of the tool shows that it works on the new session. */
    @ParameterizedTest
    @ValueSource(strings = {"{\"error\":{\"code\":-32603,\"message\":\"m\"}}", "no JSON", "{\"result\":{}}"})
    void anAnswerThatIsNotTheToolsDoesNotAllowAnotherSession(String body) throws Exception {
        try (CannedServer server = new CannedServer(200, body);
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            client.reconnect();
            for (int call = 0; call < 3; call++) {
                server.foreign = server.sessions.get();
                assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                        .hasMessageContaining("HTTP 403");
                server.foreign = 0;
                assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                        .isExactlyInstanceOf(AgentHostException.class);
            }
            assertThat(server.sessions).hasValue(2);
        }
    }

    /** It can still be about the session the next time. */
    @Test
    void afterAWhileSuchAnAnswerOpensANewSessionAgain() throws Exception {
        try (CannedServer server = new CannedServer(400, "");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null, Duration.ofNanos(1))) {
            for (int call = 0; call < 3; call++) {
                assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                        .hasMessageContaining("HTTP 400");
            }
            assertThat(server.sessions).hasValue(3);
        }
    }

    /** The server no longer has the session, so keeping it would never help, however soon that comes. */
    @ParameterizedTest
    @ValueSource(ints = {404, 410})
    void everySessionThatIsGoneIsReplacedAtOnce(int status) throws Exception {
        try (CannedServer server = new CannedServer(status, "");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            for (int session = 1; session <= 3; session++) {
                assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                        .hasMessageContaining("HTTP " + status);
                assertThat(server.sessions).hasValue(session);
            }
        }
    }

    /** So it was about the session, and it can be about the next one again. */
    @Test
    void aNewSessionThatHasWorkedCanBeReplacedAgain() throws Exception {
        try (CannedServer server = new CannedServer("no-such-tool", 200, "");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            for (int session = 1; session <= 3; session++) {
                client.callTool("some-tool", MAPPER.createObjectNode());
                assertThat(server.sessions).hasValue(session);
                server.foreign = session;
                assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                        .hasMessageContaining("HTTP 403");
            }
        }
    }

    /** A tool that refuses the call has answered as well. */
    @ParameterizedTest
    @ValueSource(strings = {"permission-denied", "resource-exhausted"})
    void aNewSessionOnWhichTheToolHasFailedCanBeReplacedAgain(String code) throws Exception {
        try (CannedServer server = new CannedServer(200,
                "{\"result\":{\"isError\":true,\"structuredContent\":{\"error\":\"" + code + "\"}}}");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            for (int session = 1; session <= 3; session++) {
                assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                        .hasMessageContaining("MCP tool 'some-tool' failed");
                assertThat(server.sessions).hasValue(session);
                server.foreign = session;
                assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                        .hasMessageContaining("HTTP 403");
            }
        }
    }

    /** The server can also close a session that was opened for this very call. */
    @ParameterizedTest
    @CsvSource({"-32600, 3", "-32602, 3", "-32603, 1", "-32000, 1"})
    void anAnswerOfAClosedSessionIsNeverARefusal(int code, int sessions) throws Exception {
        try (CannedServer server = new CannedServer(200, "{\"error\":{\"code\":" + code + ",\"message\":\"m\"}}");
             McpHttpClient client = new McpHttpClient(server.endpoint(), () -> null)) {
            for (int call = 0; call < 3; call++) {
                assertThatThrownBy(() -> client.callTool("some-tool", MAPPER.createObjectNode()))
                        .isExactlyInstanceOf(AgentHostException.class);
            }
            assertThat(server.sessions).hasValue(sessions);
        }
    }

    /** Answers every request of one method, or call of one tool, the same way, and grants the others. */
    private static final class CannedServer implements AutoCloseable {
        final AtomicInteger sessions = new AtomicInteger();
        final AtomicInteger requests = new AtomicInteger();
        final AtomicInteger upgrades = new AtomicInteger();
        /** The number of a session that belongs to another credential. */
        volatile int foreign;
        private final HttpServer server;

        /** Answers the tool calls. */
        CannedServer(int status, String body) throws IOException {
            this("tools/call", status, body);
        }

        CannedServer(String canned, int status, String body) throws IOException {
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.createContext("/mcp", exchange -> {
                try (exchange) {
                    requests.incrementAndGet();
                    if (exchange.getRequestHeaders().containsKey("Upgrade")) {
                        upgrades.incrementAndGet();
                    }
                    JsonNode request = MAPPER.readTree(exchange.getRequestBody());
                    String method = request.path("method").asText();
                    if ("tools/call".equals(method) && ("session-" + foreign).equals(
                            exchange.getRequestHeaders().getFirst("Mcp-Session-Id"))) {
                        answer(exchange, 403, "");
                        return;
                    }
                    if (canned.equals(method) || canned.equals(request.at("/params/name").asText())) {
                        exchange.getResponseHeaders().set("Mcp-Session-Id", "canned");
                        answer(exchange, status, body);
                        return;
                    }
                    switch (method) {
                        case "initialize" -> {
                            exchange.getResponseHeaders().set("Mcp-Session-Id",
                                    "session-" + sessions.incrementAndGet());
                            answer(exchange, 200, "{\"result\":{\"protocolVersion\":\"2025-06-18\"}}");
                        }
                        case "notifications/initialized" -> answer(exchange, 202, "");
                        case "tools/call" -> answer(exchange, 200, "{\"result\":{\"structuredContent\":{}}}");
                        default -> throw new IOException("no answer for " + method);
                    }
                }
            });
            server.start();
        }

        private static void answer(HttpExchange exchange, int status, String body) throws IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            exchange.getResponseBody().write(bytes);
        }

        URI endpoint() {
            return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/mcp");
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    @Test
    void endpointMustBeHttpWithoutAFragment() {
        assertThatThrownBy(() -> new McpHttpClient(
                URI.create("file:///tmp/socket"), () -> null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new McpHttpClient(
                URI.create("https://example.test/mcp#fragment"), () -> null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
