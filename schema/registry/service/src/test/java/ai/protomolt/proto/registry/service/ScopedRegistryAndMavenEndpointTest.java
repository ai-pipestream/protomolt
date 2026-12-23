package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.authz.CallerResolver;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies HTTP branch-per-scope endpoints, per-principal {@link RegistryScopeAuthorizer} gating,
 * atomic scope promotion, and reproducible Maven descriptor publication on
 * {@link SchemaRegistryServer}.
 */
class ScopedRegistryAndMavenEndpointTest {

    private static final String OPERATOR_TOKEN = "op-secret-token";
    private static final String TEAM_A_TOKEN = "team-a-secret-token";
    private static final String TEAM_B_TOKEN = "team-b-secret-token";
    private static final String RELEASE_TOKEN = "release-bot-token";

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    private static final String COMMON_PROTO = """
            syntax = "proto3";
            package http.scoped.v1;
            message AccountRef {
              string account_id = 1;
            }
            """;

    private static final String INVOICE_V1_PROTO = """
            syntax = "proto3";
            package http.scoped.v1;
            import "http/scoped/v1/account.proto";
            message Invoice {
              string invoice_id = 1;
              AccountRef account = 2;
            }
            """;

    private static final String INVOICE_V2_PROTO = """
            syntax = "proto3";
            package http.scoped.v1;
            import "http/scoped/v1/account.proto";
            message Invoice {
              string invoice_id = 1;
              AccountRef account = 2;
              int64 total_cents = 3;
            }
            """;

    @TempDir
    Path tempDir;

    private GitSchemaRegistryStore store;
    private SchemaRegistryServer server;
    private HttpServer mavenRepoServer;
    private final Map<String, byte[]> mavenObjects = new ConcurrentHashMap<>();
    private HttpClient client;
    private String baseUrl;
    private String mavenRepoUrl;

    @BeforeEach
    void setUp() throws IOException {
        mavenObjects.clear();
        mavenRepoServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mavenRepoServer.createContext("/releases/", this::handleMavenRepo);
        mavenRepoServer.start();
        mavenRepoUrl = "http://127.0.0.1:" + mavenRepoServer.getAddress().getPort() + "/releases/";

        CallerResolver resolver = credential -> switch (credential) {
            case TEAM_A_TOKEN -> Optional.of(Caller.scoped(
                    "alice-team-a", Set.of(Scopes.SCHEMA_READ, Scopes.SCHEMA_WRITE)));
            case TEAM_B_TOKEN -> Optional.of(Caller.scoped(
                    "bob-team-b", Set.of(Scopes.SCHEMA_READ, Scopes.SCHEMA_WRITE)));
            case RELEASE_TOKEN -> Optional.of(Caller.scoped(
                    "release-bot", Set.of(Scopes.SCHEMA_READ, Scopes.SCHEMA_WRITE)));
            default -> Optional.empty();
        };

        RegistryScopeAuthorizer scopeAuthorizer = RegistryScopeAuthorizer.builder()
                .grantScopeWrite("alice-team-a", "team-a")
                .grantScopeWrite("bob-team-b", "team-b")
                .grantPromotion("release-bot", "team-a")
                .grantMavenPublish("release-bot")
                .build();

        OutboundChannelPolicy allowLoopbackMaven = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();

        store = GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("git-registry"))
                .bareInit(true)
                .writeGate(new CompatibilityWriteGate())
                .build();

        server = SchemaRegistryServer.builder(
                        SchemaRegistryServerConfig.defaults()
                                .withHost("127.0.0.1")
                                .withPort(0)
                                .withApiToken(OPERATOR_TOKEN),
                        store)
                .callerResolver(resolver)
                .scopeAuthorizer(scopeAuthorizer)
                .outboundPolicy(allowLoopbackMaven)
                .build();

        baseUrl = "http://127.0.0.1:" + server.start();
        client = HttpClient.newHttpClient();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.close();
        }
        if (store != null) {
            store.close();
        }
        if (mavenRepoServer != null) {
            mavenRepoServer.stop(0);
        }
    }

    private void handleMavenRepo(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getRawPath();
        String method = exchange.getRequestMethod();
        if ("GET".equalsIgnoreCase(method) || "HEAD".equalsIgnoreCase(method)) {
            byte[] found = mavenObjects.get(path);
            if (found == null) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            if ("HEAD".equalsIgnoreCase(method)) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(200, found.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(found);
            }
            return;
        }
        if ("PUT".equalsIgnoreCase(method)) {
            try (InputStream in = exchange.getRequestBody()) {
                mavenObjects.put(path, in.readAllBytes());
            }
            exchange.sendResponseHeaders(201, -1);
            exchange.close();
            return;
        }
        exchange.sendResponseHeaders(405, -1);
        exchange.close();
    }

    private HttpResponse<String> sendJson(
            String method,
            String path,
            String jsonBody,
            String token) throws Exception {
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .method(
                        method,
                        jsonBody == null
                                ? HttpRequest.BodyPublishers.noBody()
                                : HttpRequest.BodyPublishers.ofString(jsonBody))
                .header("Content-Type", "application/json")
                .header("api_token", token);
        return client.send(req.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void enforcesBranchScopeAuthorizationPromotesSelectedSubjectsAndPublishesReproducibleMavenArtifact()
            throws Exception {
        String accountSub = "http/scoped/v1/account.proto";
        String invoiceSub = "http/scoped/v1/invoice.proto";
        String draftSub = "http/scoped/v1/draft-only.proto";
        String encAccount = URLEncoder.encode(accountSub, StandardCharsets.UTF_8);
        String encInvoice = URLEncoder.encode(invoiceSub, StandardCharsets.UTF_8);

        // 1. Operator seeds main with AccountRef v1
        String regAccountBody = JSON.createObjectNode().put("schema", COMMON_PROTO).toString();
        assertThat(sendJson("POST", "/subjects/" + encAccount + "/versions", regAccountBody, OPERATOR_TOKEN)
                .statusCode()).isEqualTo(200);

        // 2. alice-team-a cannot write directly to main or touch team-b, and token never leaks
        HttpResponse<String> deniedMainWrite =
                sendJson("POST", "/subjects/" + encInvoice + "/versions", regAccountBody, TEAM_A_TOKEN);
        assertThat(deniedMainWrite.statusCode()).isEqualTo(403);
        assertThat(deniedMainWrite.body())
                .contains("alice-team-a")
                .contains("WRITE_MAIN")
                .doesNotContain(TEAM_A_TOKEN);

        HttpResponse<String> deniedTeamB =
                sendJson("POST", "/protomolt/scopes/team-b", null, TEAM_A_TOKEN);
        assertThat(deniedTeamB.statusCode()).isEqualTo(403);
        assertThat(deniedTeamB.body())
                .contains("alice-team-a")
                .contains("team-b")
                .doesNotContain(TEAM_A_TOKEN);

        // Reading an uncreated scope returns 404 rather than silently serving main subjects
        HttpResponse<String> missingScopeSubjects =
                sendJson("GET", "/protomolt/scopes/team-a/subjects", null, TEAM_A_TOKEN);
        assertThat(missingScopeSubjects.statusCode()).isEqualTo(404);
        assertThat(missingScopeSubjects.body()).contains("team-a");

        // 3. alice-team-a forks team-a, registers binary FileDescriptorSet for invoice.proto + text draft
        assertThat(sendJson("POST", "/protomolt/scopes/team-a", null, TEAM_A_TOKEN).statusCode())
                .isEqualTo(200);
        assertThat(sendJson("POST", "/protomolt/scopes/team-b", null, TEAM_B_TOKEN).statusCode())
                .isEqualTo(200);

        // Scoped listing filters visible scopes per caller
        HttpResponse<String> visibleToAlice = sendJson("GET", "/protomolt/scopes", null, TEAM_A_TOKEN);
        assertThat(JSON.readTree(visibleToAlice.body()))
                .isEqualTo(JSON.readTree("[\"team-a\"]"));

        byte[] compiledInvoiceV1 = COMPILER.compile(ProtoSourceSet.builder()
                        .add(accountSub, COMMON_PROTO, "test")
                        .add(invoiceSub, INVOICE_V1_PROTO, "test")
                        .build())
                .descriptorSet()
                .toByteArray();

        HttpResponse<String> binRegResp = client.send(
                HttpRequest.newBuilder(URI.create(baseUrl
                                + "/protomolt/scopes/team-a/subjects/" + encInvoice
                                + "/versions/descriptor-set?file=" + encInvoice
                                + "&operation_id=op-http-scope-1"))
                        .POST(HttpRequest.BodyPublishers.ofByteArray(compiledInvoiceV1))
                        .header("Content-Type", "application/x-protobuf")
                        .header("api_token", TEAM_A_TOKEN)
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(binRegResp.statusCode()).isEqualTo(200);

        String draftEncoded = URLEncoder.encode(draftSub, StandardCharsets.UTF_8);
        assertThat(sendJson(
                "POST",
                "/protomolt/scopes/team-a/subjects/" + draftEncoded + "/versions",
                regAccountBody,
                TEAM_A_TOKEN).statusCode()).isEqualTo(200);

        // Main still has only account.proto!
        assertThat(JSON.readTree(sendJson("GET", "/subjects", null, TEAM_A_TOKEN).body()))
                .isEqualTo(JSON.readTree("[\"" + accountSub + "\"]"));

        // 4. alice-team-a cannot promote to main or publish Maven artifacts
        assertThat(sendJson("POST", "/protomolt/scopes/team-a/promote", "{}", TEAM_A_TOKEN)
                .statusCode()).isEqualTo(403);
        assertThat(sendJson("POST", "/protomolt/maven/publish", "{}", TEAM_A_TOKEN)
                .statusCode()).isEqualTo(403);

        var scopeBefore = store.scopeInfo("team-a").orElseThrow();
        var subjectsBefore = store.subjects();
        for (String invalid : Set.of(
                "{\"expectedScopeCommit\":{}}", "{\"expectedTargetCommit\":[]}",
                "{\"expectedScopeCommit\":null}", "{\"subjects\":null}", "{\"subjects\":[7]}")) {
            assertThat(sendJson("POST", "/protomolt/scopes/team-a/promote", invalid, RELEASE_TOKEN)
                    .statusCode()).as(invalid).isEqualTo(400);
            assertThat(store.scopeInfo("team-a").orElseThrow()).isEqualTo(scopeBefore);
            assertThat(store.subjects()).isEqualTo(subjectsBefore);
        }

        // 5. release-bot promotes ONLY invoiceSub from team-a to main
        String promoteReq = JSON.createObjectNode()
                .set("subjects", JSON.createArrayNode().add(invoiceSub))
                .toString();
        HttpResponse<String> promoteResp =
                sendJson("POST", "/protomolt/scopes/team-a/promote", promoteReq, RELEASE_TOKEN);
        assertThat(promoteResp.statusCode()).isEqualTo(200);
        JsonNode promotedJson = JSON.readTree(promoteResp.body());
        assertThat(promotedJson.path("noop").asBoolean()).isFalse();
        assertThat(promotedJson.path("promoted")).hasSize(1);
        assertThat(promotedJson.path("promoted").get(0).path("binaryDescriptor").asBoolean())
                .isTrue();

        // Main now serves exact binary descriptor set for invoice.proto, while draft-only.proto stays isolated
        assertThat(JSON.readTree(sendJson("GET", "/subjects", null, RELEASE_TOKEN).body()))
                .isEqualTo(JSON.readTree("[\"" + accountSub + "\",\"" + invoiceSub + "\"]"));
        HttpResponse<byte[]> mainDescriptor = client.send(
                HttpRequest.newBuilder(URI.create(baseUrl
                                + "/protomolt/subjects/" + encInvoice + "/descriptor-set"))
                        .GET()
                        .header("api_token", RELEASE_TOKEN)
                        .build(),
                HttpResponse.BodyHandlers.ofByteArray());
        assertThat(mainDescriptor.statusCode()).isEqualTo(200);
        assertThat(mainDescriptor.body()).isEqualTo(compiledInvoiceV1);

        // 6. release-bot publishes reproducible Maven coordinate 1.0.0 over HTTP
        String publishV1Req = JSON.createObjectNode()
                .put("groupId", "ai.protomolt.contracts")
                .put("artifactId", "scoped-invoices")
                .put("version", "1.0.0")
                .put("subject", invoiceSub)
                .put("repositoryUrl", mavenRepoUrl)
                .toString();
        HttpResponse<String> pub1 =
                sendJson("POST", "/protomolt/maven/publish", publishV1Req, RELEASE_TOKEN);
        assertThat(pub1.statusCode()).isEqualTo(200);
        JsonNode pub1Json = JSON.readTree(pub1.body());
        assertThat(pub1Json.path("published").asBoolean()).isTrue();
        assertThat(pub1Json.path("replayed").asBoolean()).isFalse();
        String v1JarSha = pub1Json.path("jarSha256").asText();

        // Re-publishing identical coordinate & schema content is idempotent and bit-for-bit identical
        HttpResponse<String> pubReplay =
                sendJson("POST", "/protomolt/maven/publish", publishV1Req, RELEASE_TOKEN);
        assertThat(pubReplay.statusCode()).isEqualTo(200);
        JsonNode replayJson = JSON.readTree(pubReplay.body());
        assertThat(replayJson.path("replayed").asBoolean()).isTrue();
        assertThat(replayJson.path("jarSha256").asText()).isEqualTo(v1JarSha);

        // Evolve invoice v2 on main and verify attempting to overwrite immutable 1.0.0 fails with 409!
        String regInvoiceV2 = JSON.createObjectNode()
                .put("schema", INVOICE_V2_PROTO)
                .set("references", JSON.createArrayNode().add(
                        JSON.createObjectNode()
                                .put("name", accountSub)
                                .put("subject", accountSub)
                                .put("version", 1)))
                .toString();
        assertThat(sendJson("POST", "/subjects/" + encInvoice + "/versions", regInvoiceV2, OPERATOR_TOKEN)
                .statusCode()).isEqualTo(200);

        HttpResponse<String> overwriteConflict =
                sendJson("POST", "/protomolt/maven/publish", publishV1Req, RELEASE_TOKEN);
        assertThat(overwriteConflict.statusCode()).isEqualTo(409);
        assertThat(overwriteConflict.body()).contains("Immutable Maven coordinate");
    }

    @Test
    void aMavenRequestNamesNoOtherVersionWhenTheNumberDoesNotFitAnInt() throws Exception {
        store.register("http/scoped/v1/account.proto", COMMON_PROTO, List.of());
        for (String version : List.of(
                "\"subject\":\"http/scoped/v1/account.proto\",\"subjectVersion\":4294967297",
                "\"subjectVersions\":{\"http/scoped/v1/account.proto\":4294967297}")) {
            HttpResponse<String> answer = sendJson("POST", "/protomolt/maven/publish",
                    "{\"groupId\":\"ai.protomolt.contracts\",\"artifactId\":\"account\","
                            + "\"version\":\"1.0.0\"," + version + "}",
                    OPERATOR_TOKEN);

            assertThat(answer.statusCode()).as(version).isEqualTo(400);
            assertThat(answer.body()).contains("positive integer");
        }
    }

    @Test
    void anAuthorizerThatRefusesEveryoneDoesNotStopTheOperator() throws Exception {
        store.createScope("team-a");
        store.forScope("team-a").register("http/scoped/v1/account.proto", COMMON_PROTO, List.of());
        String request = "{\"groupId\":\"ai.protomolt.contracts\",\"artifactId\":\"account\","
                + "\"version\":\"1.0.0\",\"scope\":\"team-a\","
                + "\"subject\":\"http/scoped/v1/account.proto\"}";
        try (SchemaRegistryServer closed = SchemaRegistryServer.builder(
                        SchemaRegistryServerConfig.defaults()
                                .withHost("127.0.0.1").withPort(0).withApiToken(OPERATOR_TOKEN),
                        store)
                .callerResolver(credential -> TEAM_A_TOKEN.equals(credential)
                        ? Optional.of(Caller.scoped("alice-team-a",
                                Set.of(Scopes.SCHEMA_READ, Scopes.SCHEMA_WRITE)))
                        : Optional.empty())
                .scopeAuthorizer((caller, kind, scope) -> Optional.of("nobody may " + kind))
                .build()) {
            baseUrl = "http://127.0.0.1:" + closed.start();

            assertThat(sendJson("POST", "/protomolt/maven/publish", request, OPERATOR_TOKEN)
                    .statusCode()).isEqualTo(200);
            HttpResponse<String> refused =
                    sendJson("POST", "/protomolt/maven/publish", request, TEAM_A_TOKEN);
            assertThat(refused.statusCode()).isEqualTo(403);
            assertThat(refused.body()).contains("nobody may PUBLISH_MAVEN");
        }
    }
}
