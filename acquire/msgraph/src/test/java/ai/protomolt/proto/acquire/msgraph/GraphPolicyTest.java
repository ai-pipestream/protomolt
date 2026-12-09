package ai.protomolt.proto.acquire.msgraph;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.protomolt.proto.acquire.msgraph.FakeGraphSupport.respond;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GraphPolicyTest {
    private HttpServer api;
    private HttpServer other;
    private String base;
    private String otherUrl;
    private final List<String> received = new CopyOnWriteArrayList<>();
    private final AtomicInteger tokens = new AtomicInteger();

    @BeforeEach
    void start() throws IOException {
        api = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        other = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        base = "http://127.0.0.1:" + api.getAddress().getPort();
        otherUrl = "http://127.0.0.1:" + other.getAddress().getPort() + "/monitor";
        other.createContext("/", exchange -> {
            received.add(exchange.getRequestMethod() + " " + exchange.getRequestURI()
                    + " " + exchange.getRequestHeaders().getFirst("Authorization"));
            respond(exchange, 200, "{\"status\":\"completed\"}");
        });
        api.start();
        other.start();
    }

    @AfterEach
    void stop() {
        api.stop(0);
        other.stop(0);
    }

    private GraphClient graph(OutboundHttpClient http) {
        return new GraphClient(base + "/v1.0", () -> "token-" + tokens.incrementAndGet(), http);
    }

    private GraphAuth auth(String authority, OutboundHttpClient http) {
        return new GraphAuth(new GraphAuth.Config(authority, "tenant", "app", "secret"), http);
    }

    @Test
    void deniesLoopbackAndPrivateDnsForGraphMonitorsAndEntra() {
        var http = new OutboundHttpClient(OutboundChannelPolicy.defaults(),
                host -> new InetAddress[]{InetAddress.ofLiteral("192.168.1.2")}).withProxySelector(null);
        assertThatThrownBy(() -> graph(http).get("/me"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("loopback");
        assertThatThrownBy(() -> auth(base, http).clientCredentials())
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("loopback");
        String dns = "https://private.example";
        assertThatThrownBy(() -> new GraphClient(dns, () -> "token", http).get("/me"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("private");
        assertThatThrownBy(() -> graph(http).awaitOperation(dns, Duration.ZERO))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("private");
        assertThatThrownBy(() -> auth(dns, http).refresh("refresh", "Files.Read"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("private");
    }

    @Test
    void equivalentDefaultPortAndHostCaseReachTheDnsGate() {
        var http = new OutboundHttpClient(OutboundChannelPolicy.defaults(),
                host -> new InetAddress[]{InetAddress.ofLiteral("10.1.2.3")}).withProxySelector(null);
        var graph = new GraphClient("https://graph.example/v1.0", () -> "token", http);
        assertThatThrownBy(() -> graph.get("https://GRAPH.example:443/v1.0/pages"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("private");
        assertThatThrownBy(() -> graph.get("http://graph.example:443/v1.0/pages"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("cross-origin");
    }

    @Test
    void followsOnlySameOriginNextLinksAndPreservesTheEncodedCursor() throws Exception {
        var graph = graph(FakeGraphSupport.loopbackHttp());
        api.createContext("/v1.0/pages", exchange -> {
            String cursor = exchange.getRequestURI().getRawQuery();
            received.add(cursor + " " + exchange.getRequestHeaders().getFirst("Authorization"));
            String next = cursor == null ? base + "/v1.0/pages?$skiptoken=a%2Bb" : otherUrl;
            respond(exchange, 200, "{\"@odata.nextLink\":\"" + next + "\"}");
        });
        String next = graph.get("/pages").path("@odata.nextLink").asText();
        String foreign = graph.get(next).path("@odata.nextLink").asText();
        for (String url : List.of(foreign, base.replace("http:", "https:"),
                base.replace("http://127.0.0.1", "//localhost"))) {
            assertThatThrownBy(() -> graph.get(url))
                    .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("cross-origin");
        }
        assertThat(received).containsExactly("null Bearer token-1", "$skiptoken=a%2Bb Bearer token-2");
        assertThat(tokens.get()).isEqualTo(2);
    }

    @Test
    void schemaRegistrationPollsAnotherOriginWithoutAcquiringAnotherBearer() throws Exception {
        api.createContext("/v1.0/external/connections/conn/schema", exchange -> {
            received.add(exchange.getRequestHeaders().getFirst("Authorization"));
            exchange.getResponseHeaders().set("Location", otherUrl);
            exchange.sendResponseHeaders(202, -1);
            exchange.close();
        });
        new GraphConnections(graph(FakeGraphSupport.loopbackHttp()))
                .registerSchema("conn", GraphClient.object(), Duration.ofSeconds(2));
        assertThat(received).containsExactly("Bearer token-1", "GET /monitor null");
        assertThat(tokens.get()).isOne();
    }

    @Test
    void tokenRedirectCannotReplayCredentials() {
        api.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().set("Location", otherUrl);
            respond(exchange, 307, "{}");
        });
        assertThatThrownBy(() -> auth(base, FakeGraphSupport.loopbackHttp()).clientCredentials())
                .isInstanceOf(IOException.class).hasMessageContaining("HTTP 307");
        assertThat(received).isEmpty();
    }

    @Test
    void responseBudgetAppliesToApiFilesTokensAndMonitors() {
        api.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            respond(exchange, 200, "{\"access_token\":\"oversized\"}");
        });
        var http = new OutboundHttpClient(OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32").maxInboundMessageBytes(8).build());
        var graph = graph(http);
        assertThatThrownBy(() -> graph.get("/me"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("8 bytes");
        assertThatThrownBy(() -> graph.getBytes("/content"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("8 bytes");
        assertThatThrownBy(() -> auth(base, http).clientCredentials())
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("8 bytes");
        assertThatThrownBy(() -> graph.awaitOperation(otherUrl, Duration.ZERO))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("8 bytes");
        assertThat(received).containsExactly("GET /monitor null");
    }
}
