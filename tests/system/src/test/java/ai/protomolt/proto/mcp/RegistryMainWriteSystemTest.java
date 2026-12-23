package ai.protomolt.proto.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.service.ProtoMoltCatalog;
import ai.protomolt.proto.registry.service.PublishConfigAction;
import ai.protomolt.proto.registry.service.RegistryScopeAuthorizer;
import ai.protomolt.proto.registry.service.SchemaRegistryServer;
import ai.protomolt.proto.registry.service.SchemaRegistryServerConfig;
import ai.protomolt.proto.samples.starter.v1.WorkflowAcceptedCandidate;
import ai.protomolt.proto.samples.starter.v1.WorkflowAuthoringLaunchRequest;
import ai.protomolt.proto.samples.starter.v1.WorkflowAuthoringLaunchResult;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.schema.registry.git.RegistryFederation;
import ai.protomolt.proto.schema.registry.git.RegistryWorkflowVersionRepository;
import ai.protomolt.proto.schema.registry.git.service.RegistryRemotesAction;
import ai.protomolt.proto.schema.registry.git.service.RegistrySyncAction;
import ai.protomolt.proto.workflow.authoring.WorkflowAuthoringActions;
import ai.protomolt.proto.workflow.authoring.WorkflowAuthoringOperations;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The actions of record that commit to the registry's main branch, over the complete catalog: a
 * registry that binds a principal to its own branch refuses that principal each of them, whatever
 * scope the action asks for and whichever surface carries the call. A new action that writes the
 * registry is a deliberate edit here.
 */
class RegistryMainWriteSystemTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final Set<String> WRITES_MAIN = Set.of(
            "launch-accepted-workflow", "promote-workflow", "publish-config",
            "registry-remotes", "registry-sync", "service-refresh", "service-register");

    @TempDir
    Path tempDir;

    private GitSchemaRegistryStore store;
    private SchemaRegistryServer server;
    private ActionCatalog catalog;

    @BeforeEach
    void setUp() {
        store = GitSchemaRegistryStore.builder().repositoryDir(tempDir.resolve("registry")).build();
        RegistryFederation federation = RegistryFederation.over(
                store, OutboundChannelPolicy.builder().allowScheme("file").build());
        catalog = ProtoMoltCatalog.full(ActionContext.create(), tempDir.resolve("gather"),
                        null, null, 0, null, null, null, null, null,
                        new RegistryWorkflowVersionRepository(store), store)
                .register(new PublishConfigAction(store))
                .register(new RegistryRemotesAction(federation))
                .register(new RegistrySyncAction(federation));
        WorkflowAuthoringActions.register(catalog, new NoOperations());
        server = SchemaRegistryServer.builder(
                        SchemaRegistryServerConfig.defaults().withHost("127.0.0.1").withPort(0),
                        store)
                .actions(catalog)
                .scopeAuthorizer(RegistryScopeAuthorizer.builder()
                        .grantScopeWrite("alice", "team-a")
                        .grantMainWrite("bob")
                        .build())
                .build();
    }

    @AfterEach
    void tearDown() {
        server.close();
        store.close();
    }

    @Test
    void aBranchBoundCallerIsRefusedExactlyTheActionsThatWriteMain() {
        assertThat(refusedTo("alice")).isEqualTo(new TreeSet<>(WRITES_MAIN));
        assertThat(refusedTo("bob")).isEmpty();
    }

    @Test
    void anMcpSessionNeitherListsNorRunsThem() {
        McpServer.Session session = new McpServer(catalog, null, "test", "0")
                .openSession(Caller.scoped("alice", Scopes.VOCABULARY));
        ObjectNode initialize = MAPPER.createObjectNode().put("protocolVersion", "2025-06-18");
        session.handle(request(1, "initialize", initialize)).orElseThrow();
        session.handle(MAPPER.createObjectNode()
                .put("jsonrpc", "2.0").put("method", "notifications/initialized"));

        ObjectNode listed = session.handle(request(2, "tools/list", null)).orElseThrow();
        assertThat(listed.path("result").path("tools").findValuesAsText("name"))
                .contains("list-types")
                .doesNotContainAnyElementsOf(WRITES_MAIN);

        ObjectNode call = MAPPER.createObjectNode().put("name", "registry-sync");
        call.putObject("arguments").put("remote", "upstream");
        ObjectNode result = session.handle(request(3, "tools/call", call)).orElseThrow();
        assertThat(result.path("result").path("isError").asBoolean()).isTrue();
        assertThat(result.path("result").path("content").toString())
                .contains("permission-denied").contains("alice");
    }

    /** Every action, called with an empty envelope, that answers permission-denied. */
    private Set<String> refusedTo(String principal) {
        Caller caller = Caller.scoped(principal, Scopes.VOCABULARY);
        Set<String> refused = new TreeSet<>();
        for (String name : catalog.names()) {
            try {
                catalog.execute(name, JsonNodeFactory.instance.objectNode(), caller);
            } catch (ActionException answered) {
                if (answered.code().equals("permission-denied")) {
                    refused.add(name);
                }
            }
        }
        return refused;
    }

    private static ObjectNode request(int id, String method, ObjectNode params) {
        ObjectNode message = MAPPER.createObjectNode()
                .put("jsonrpc", "2.0").put("id", id).put("method", method);
        if (params != null) {
            message.set("params", params);
        }
        return message;
    }

    private static final class NoOperations implements WorkflowAuthoringOperations {
        @Override
        public WorkflowAcceptedCandidate acceptedCandidate(String taskId) {
            throw new IllegalArgumentException("no accepted candidate " + taskId);
        }

        @Override
        public WorkflowAuthoringLaunchResult launch(WorkflowAuthoringLaunchRequest request) {
            throw new IllegalArgumentException("nothing to launch");
        }
    }
}
