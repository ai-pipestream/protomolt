package ai.protomolt.proto.config.registry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.config.ConfigSource;
import ai.protomolt.proto.config.DistributedConfig;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.registry.ConfigSupport;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.service.SchemaRegistryServer;
import ai.protomolt.proto.registry.service.SchemaRegistryServerConfig;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The registry plug end to end: a schema with declared rules registers,
 * the registry's config gate refuses a document violating those rules
 * and versions a valid one by commit, the source reads the typed bytes
 * back, and the consumer applies them with the commit as evidence. The
 * whole lane is the house stack — git store, native HTTP surface,
 * runtime-compiled schema, validate.v1 rules — eating our own lunch.
 */
class RegistryConfigSourceTest {

    private static final String THROTTLE_SUBJECT = "configit/v1/throttle.proto";
    private static final String THROTTLE = """
            syntax = "proto3";
            package configit.v1;
            import "ai/protomolt/proto/validate/v1/validate.proto";
            message Throttle {
              int32 limit = 1 [
                (ai.protomolt.proto.validate.v1.field) = {
                  required: true
                  int32: {gt: 0, lte: 1000}
                }
              ];
              string label = 2;
            }
            """;

    @TempDir
    static Path work;

    static GitSchemaRegistryStore store;
    static SchemaRegistryServer server;
    private static final OutboundChannelPolicy LOCAL = OutboundChannelPolicy.builder()
            .allowCidr("127.0.0.1/32").build();
    static String base;
    static HttpClient http;

    @BeforeAll
    static void boot() throws Exception {
        store = GitSchemaRegistryStore.builder()
                .repositoryDir(work.resolve("registry"))
                .build();
        String validateSubject = "ai/protomolt/proto/validate/v1/validate.proto";
        String validateSource;
        try (var in = RegistryConfigSourceTest.class.getClassLoader()
                .getResourceAsStream(validateSubject)) {
            validateSource = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        store.register(validateSubject, validateSource, List.of());
        store.register(THROTTLE_SUBJECT, THROTTLE, List.of(
                new SchemaReference(validateSubject, validateSubject, 1)));

        server = new SchemaRegistryServer(
                SchemaRegistryServerConfig.defaults().withPort(0), store);
        int port = server.start();
        base = "http://127.0.0.1:" + port + "/protomolt";
        http = HttpClient.newHttpClient();
    }

    @Test
    void defaultPolicyRefusesLoopbackBeforeSendingTheToken() {
        try (var source = new RegistryConfigSource(base, "test-secret")) {
            assertThatThrownBy(() -> source.fetch("missing"))
                    .isInstanceOf(OutboundChannelPolicyException.class)
                    .hasMessageContaining("PROTOMOLT_GRPC_ALLOWED_CIDRS")
                    .hasMessageNotContaining("test-secret");
        }
    }

    @Test
    void policyChecksPrecedeDispatchAndRedirectsCannotSupplyConfig() throws Exception {
        var origin = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var other = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var requests = new AtomicInteger();
        var redirected = new AtomicInteger();
        var token = new AtomicReference<String>();
        var path = new AtomicReference<String>();
        String url = "http://127.0.0.1:" + origin.getAddress().getPort();
        other.createContext("/", exchange -> {
            redirected.incrementAndGet();
            try (exchange) {
                exchange.sendResponseHeaders(404, -1);
            }
        });
        origin.createContext("/", exchange -> {
            requests.incrementAndGet();
            token.set(exchange.getRequestHeaders().getFirst("api_token"));
            path.set(exchange.getRequestURI().getRawPath());
            try (exchange) {
                exchange.getResponseHeaders().set("Location",
                        "http://127.0.0.1:" + other.getAddress().getPort() + "/replacement");
                exchange.sendResponseHeaders(302, -1);
            }
        });
        origin.start();
        other.start();
        var tlsOnly = OutboundChannelPolicy.builder().allowCidr("127.0.0.1/32").allowPlaintext(false).build();
        try (var denied = new RegistryConfigSource(url, "test-secret");
             var secure = new RegistryConfigSource(url, "test-secret", tlsOnly);
             var allowed = new RegistryConfigSource(url + "/protomolt/", "test-secret", LOCAL)) {
            assertThatThrownBy(() -> denied.fetch("x")).isInstanceOf(OutboundChannelPolicyException.class);
            assertThatThrownBy(() -> secure.fetch("x")).isInstanceOf(OutboundChannelPolicyException.class);
            assertThat(requests.get()).isZero();

            assertThatThrownBy(() -> allowed.fetch("a/b")).hasMessageContaining("302")
                    .hasMessageNotContaining("test-secret");
            assertThat(requests.get()).isOne();
            assertThat(token.get()).isEqualTo("test-secret");
            assertThat(path.get()).isEqualTo("/protomolt/configs/a%2Fb");
            assertThat(redirected.get()).isZero();
        } finally {
            origin.stop(0);
            other.stop(0);
        }
    }

    @Test
    void closingPreventsFurtherPulls() {
        var source = new RegistryConfigSource(base, null, LOCAL);
        source.close();
        assertThatThrownBy(() -> source.fetch("missing")).isInstanceOf(IllegalStateException.class);
    }

    @AfterAll
    static void shutdown() throws Exception {
        if (http != null) {
            http.close();
        }
        if (server != null) {
            server.close();
        }
        if (store != null) {
            store.close();
        }
    }

    static HttpResponse<String> put(String name, String envelope) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(base + "/configs/" + name))
                        .header("Content-Type", "application/json")
                        .PUT(HttpRequest.BodyPublishers.ofString(envelope))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void theGateChecksTheSourceReadsAndTheConsumerAppliesWithTheCommitAsEvidence()
            throws Exception {
        // A document violating the type's own declared rules never
        // reaches Git.
        HttpResponse<String> refused = put("parse-throttle", """
                {"messageType": "configit.v1.Throttle", "config": {"limit": 0}}""");
        assertThat(refused.statusCode()).isEqualTo(422);
        assertThat(refused.body()).contains("limit");
        // The refusal happened at the service: nothing reached Git.
        assertThat(store.config("parse-throttle")).isEmpty();

        // An unregistered type refuses naming it.
        HttpResponse<String> unknown = put("parse-throttle", """
                {"messageType": "configit.v1.Nope", "config": {"limit": 5}}""");
        assertThat(unknown.statusCode()).isEqualTo(422);
        assertThat(unknown.body()).contains("configit.v1.Nope");

        HttpResponse<String> accepted = put("parse-throttle", """
                {"messageType": "configit.v1.Throttle",
                 "config": {"limit": 25, "label": "steady"}}""");
        assertThat(accepted.statusCode()).isEqualTo(200);
        assertThat(accepted.body()).contains("version");

        RegistryConfigSource source = new RegistryConfigSource(base, null, LOCAL);
        Optional<ConfigSource.Fetched> fetched = source.fetch("parse-throttle");
        assertThat(fetched).isPresent();
        assertThat(fetched.orElseThrow().version()).isNotBlank();

        Descriptor throttle = ConfigSupport
                .resolveType(store, "configit.v1.Throttle").orElseThrow();
        try (DistributedConfig config = DistributedConfig.over(source)) {
            DistributedConfig.Subscription<DynamicMessage> subscription =
                    config.subscribe("parse-throttle",
                            DynamicMessage.getDefaultInstance(throttle));
            DistributedConfig.RefreshOutcome outcome = config.refresh();
            assertThat(outcome.applied()).containsExactly("parse-throttle");
            DynamicMessage applied = subscription.current().orElseThrow().config();
            assertThat(applied.getField(throttle.findFieldByName("limit"))).isEqualTo(25);
            assertThat(applied.getField(throttle.findFieldByName("label")))
                    .isEqualTo("steady");
            assertThat(subscription.current().orElseThrow().version())
                    .isEqualTo(fetched.orElseThrow().version());

            // A second put is a new commit: the consumer follows.
            put("parse-throttle", """
                    {"messageType": "configit.v1.Throttle",
                     "config": {"limit": 50, "label": "faster"}}""");
            DistributedConfig.RefreshOutcome followed = config.refresh();
            assertThat(followed.applied()).containsExactly("parse-throttle");
            assertThat(subscription.current().orElseThrow().version())
                    .isNotEqualTo(fetched.orElseThrow().version());
            assertThat(subscription.current().orElseThrow().config()
                    .getField(throttle.findFieldByName("limit"))).isEqualTo(50);
        }
    }

    @Test
    void aMissingDocumentIsEmptinessNeverAnError() throws Exception {
        try (RegistryConfigSource source = new RegistryConfigSource(base, null, LOCAL)) {
            assertThat(source.fetch("no-such-config")).isEmpty();
        }
    }

    @Test
    void aHandEditedRepositoryServesARefusalNeverAnInvalidDocument() throws Exception {
        // Straight into the store, past the service: the way a hand edit or a
        // bad federation merge would land. The read gate still refuses.
        store.putConfig("hand-edited",
                "{\"messageType\": \"configit.v1.Throttle\", \"config\": {\"limit\": 0}}");
        HttpResponse<String> served = http.send(
                HttpRequest.newBuilder(URI.create(base + "/configs/hand-edited")).GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(served.statusCode()).isEqualTo(422);
        assertThat(served.body()).contains("no longer gates");
        try (RegistryConfigSource source = new RegistryConfigSource(base, null, LOCAL)) {
            org.assertj.core.api.Assertions
                    .assertThatThrownBy(() -> source.fetch("hand-edited"))
                    .hasMessageContaining("422");
        }
    }

    @Test
    void versionsAreVersionsOfTheDocumentNotOfTheRepository() throws Exception {
        String versionA = store.putConfig("doc-a",
                "{\"messageType\": \"configit.v1.Throttle\", \"config\": {\"limit\": 1}}");
        store.putConfig("doc-b",
                "{\"messageType\": \"configit.v1.Throttle\", \"config\": {\"limit\": 2}}");
        assertThat(store.configVersion("doc-a")).contains(versionA);
        assertThat(store.configVersion("doc-b")).isPresent();
        assertThat(store.configVersion("doc-b").orElseThrow()).isNotEqualTo(versionA);
        assertThat(store.configs()).contains("doc-a", "doc-b");
    }
}
