package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A principal the {@link RegistryScopeAuthorizer} binds to its own branch cannot write main by
 * naming an action instead of a schema route, on this server or on any other surface that serves
 * the same catalog.
 */
class BranchBoundActionTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> READ_WRITE = Set.of(Scopes.SCHEMA_READ, Scopes.SCHEMA_WRITE);
    private static final String DOCUMENT = "\"messageType\":\"cfg.v1.Limits\",\"config\":{\"max\":5}";
    private static final String PUBLISH = "{\"name\":\"limits\"," + DOCUMENT + "}";

    @TempDir
    Path tempDir;

    private GitSchemaRegistryStore store;
    private ActionCatalog catalog;
    private SchemaRegistryServer server;
    private String base;

    @BeforeEach
    void setUp() throws Exception {
        store = GitSchemaRegistryStore.builder().repositoryDir(tempDir).build();
        store.register("cfg/v1/limits.proto", """
                syntax = "proto3";
                package cfg.v1;
                message Limits {
                  int32 max = 1;
                }
                """, List.of());
        catalog = ActionCatalog.defaults(ActionContext.create())
                .register(new DocumentationScoreAction(store))
                .register(new PublishConfigAction(store));
        server = SchemaRegistryServer.builder(SchemaRegistryServerConfig.defaults()
                        .withHost("127.0.0.1").withPort(0).withApiToken("operator"), store)
                .actions(catalog)
                .callerResolver(credential -> Set.of("alice", "bob").contains(credential)
                        ? Optional.of(Caller.scoped(credential, READ_WRITE))
                        : Optional.empty())
                .scopeAuthorizer(RegistryScopeAuthorizer.builder()
                        .grantScopeWrite("alice", "team-a")
                        .grantMainWrite("bob")
                        .build())
                .build();
        base = "http://127.0.0.1:" + server.start();
    }

    @AfterEach
    void tearDown() {
        server.close();
        store.close();
    }

    @Test
    void theActionRouteRefusesTheWriteTheSchemaRouteRefuses() throws Exception {
        HttpResponse<String> direct =
                send("PUT", "/protomolt/configs/limits", "{" + DOCUMENT + "}", "alice");
        assertThat(direct.statusCode()).as(direct.body()).isEqualTo(403);

        HttpResponse<String> action =
                send("POST", "/protomolt/actions/publish-config", PUBLISH, "alice");

        assertThat(action.statusCode()).as(action.body()).isEqualTo(403);
        assertThat(action.body()).contains("alice").contains("WRITE_MAIN");
        assertThat(store.config("limits")).isEmpty();
    }

    @Test
    void aCallOnTheSharedCatalogIsRefusedToo() {
        // What the gRPC, REST gateway and MCP adapters call.
        assertThatThrownBy(() -> catalog.execute("publish-config",
                (ObjectNode) JSON.readTree(PUBLISH), Caller.scoped("alice", READ_WRITE)))
                .isInstanceOf(ActionException.class)
                .hasMessageContaining("WRITE_MAIN")
                .satisfies(refused -> assertThat(((ActionException) refused).code())
                        .isEqualTo("permission-denied"));
        assertThat(store.config("limits")).isEmpty();
    }

    @Test
    void anActionThatOnlyReadsStaysOpenToTheBranchBoundCaller() throws Exception {
        HttpResponse<String> read =
                send("POST", "/protomolt/actions/list-types", "{}", "alice");

        assertThat(read.statusCode()).as(read.body()).isEqualTo(200);
    }

    @Test
    void branchBoundReadersCanReadScoresButCannotInferMissingVersionsAsZero() throws Exception {
        String path = "/protomolt/actions/documentation-score";
        String input = """
                {"subject":"cfg/v1/limits.proto","version":1}""";
        var result = send("POST", path, input, "alice");
        assertThat(result.statusCode()).as(result.body()).isEqualTo(200);
        var score = JSON.readTree(result.body()).path("score");
        assertThat(score.path("eligible").asInt()).isEqualTo(2);
        assertThat(score.path("total").asInt()).isZero();
        var missing = send("POST", path, """
                {"subject":"cfg/v1/limits.proto","version":2}""", "alice");
        assertThat(missing.statusCode()).isEqualTo(404);
        assertThat(JSON.readTree(missing.body()).path("error").asText()).isEqualTo("version-not-found");
    }

    @Test
    void aMainWriterAndTheOperatorPublishThroughTheAction() throws Exception {
        for (String token : List.of("bob", "operator")) {
            HttpResponse<String> published =
                    send("POST", "/protomolt/actions/publish-config", PUBLISH, token);
            assertThat(published.statusCode()).as(published.body()).isEqualTo(200);
        }
        assertThat(store.config("limits")).isPresent();
    }

    private HttpResponse<String> send(String method, String path, String body, String token)
            throws Exception {
        return HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create(base + path))
                        .method(method, HttpRequest.BodyPublishers.ofString(body))
                        .header("Content-Type", "application/json")
                        .header("api_token", token)
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
