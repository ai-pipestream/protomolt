package ai.protomolt.proto.mcp;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.delegation.AdmissionPolicy;
import ai.protomolt.proto.delegation.CandidateReviewer;
import ai.protomolt.proto.delegation.DelegationActions;
import ai.protomolt.proto.delegation.DelegationBridge;
import ai.protomolt.proto.delegation.DelegationIdempotencyStore;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.OfferTaskRequest;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskResult;
import ai.protomolt.proto.validate.ProtoValidator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end MCP tool idempotency replay, conflict denial, and restart verification. */
class DelegationMcpIdempotencyTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String WORKER = "mcp-idem-worker";

    @Test
    void mcpToolCallReplaysIdempotentlyRejectsConflictsAndSurvivesRestart(@TempDir Path dir)
            throws Exception {
        Path ledger = dir.resolve("mcp-idempotency.ledger");
        InMemoryTranscriptRepository transcripts = new InMemoryTranscriptRepository();

        ObjectNode offerArgs = offerArgs("build mcp feature", "mcp-offer-key-1");
        String taskId;
        int transcriptEntriesAfterOffer;

        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge bridge = new DelegationBridge(
                     coordinator, DelegationIdempotencyStore.fileBacked(ledger))) {
            McpServer server = newServer(bridge);
            McpServer.Session session = initialize(server);

            ObjectNode regArgs = MAPPER.createObjectNode();
            regArgs.put("workerId", WORKER);
            regArgs.put("idempotencyKey", "mcp-reg-1");
            ObjectNode reg1 = callTool(session, 2, "delegation-worker-register", regArgs);
            assertThat(reg1.path("result").path("isError").asBoolean()).isFalse();

            ObjectNode offer1 = callTool(session, 3, "delegation-offer", offerArgs);
            assertThat(offer1.path("result").path("isError").asBoolean()).isFalse();
            taskId = offer1.path("result").path("structuredContent").path("taskId").asText();
            assertThat(taskId).isNotBlank();

            JsonNode transcript1 = readResource(session, 4,
                    DelegationResources.TASKS_URI + "/" + taskId + "/transcript");
            transcriptEntriesAfterOffer = transcript1.path("entries").size();

            // Exact replay over MCP returns identical taskId and does not duplicate transcript.
            ObjectNode offer2 = callTool(session, 5, "delegation-offer", offerArgs);
            assertThat(offer2.path("result").path("isError").asBoolean()).isFalse();
            assertThat(offer2.path("result").path("structuredContent").path("taskId").asText())
                    .isEqualTo(taskId);
            JsonNode transcript2 = readResource(session, 6,
                    DelegationResources.TASKS_URI + "/" + taskId + "/transcript");
            assertThat(transcript2.path("entries").size()).isEqualTo(transcriptEntriesAfterOffer);

            // Conflicting payload with the same idempotencyKey fails closed.
            ObjectNode conflictArgs = offerArgs("tampered objective", "mcp-offer-key-1");
            ObjectNode conflict = callTool(session, 7, "delegation-offer", conflictArgs);
            assertThat(conflict.path("result").path("isError").asBoolean()).isTrue();
            assertThat(conflict.path("result").path("structuredContent").path("error").asText())
                    .isEqualTo("idempotency-conflict");
        }

        // Restart MCP server + coordinator + bridge over the same durable ledger.
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), transcripts);
             DelegationBridge restartedBridge = new DelegationBridge(
                     restarted, DelegationIdempotencyStore.fileBacked(ledger))) {
            McpServer server = newServer(restartedBridge);
            McpServer.Session session = initialize(server);

            ObjectNode replayed = callTool(session, 2, "delegation-offer", offerArgs);
            assertThat(replayed.path("result").path("isError").asBoolean()).isFalse();
            assertThat(replayed.path("result").path("structuredContent").path("taskId").asText())
                    .isEqualTo(taskId);

            JsonNode transcriptAfterRestart = readResource(session, 3,
                    DelegationResources.TASKS_URI + "/" + taskId + "/transcript");
            assertThat(transcriptAfterRestart.path("entries").size())
                    .isEqualTo(transcriptEntriesAfterOffer);
        }
    }

    @Test
    void scopedTokenValidationEnforcesCharsetInitialCharSpacesAndLengthBoundsInProtoAndMcp() {
        ProtoValidator offerValidator = ProtoValidator.forMessageType(
                OfferTaskRequest.getDescriptor());
        ProtoValidator resultValidator = ProtoValidator.forMessageType(
                WorkspaceTaskResult.getDescriptor());
        TaskSpec baseSpec = TaskSpec.newBuilder()
                .setObjective("validate scoped token")
                .addRequiredChecks(AcceptanceCheck.newBuilder()
                        .setName("check").setDescription("passes"))
                .build();

        // Generated protobuf validation on OfferTaskRequest.idempotency_key (max 128, optional).
        assertThat(offerValidator.validate(OfferTaskRequest.newBuilder()
                .setWorkerId(WORKER).setSpec(baseSpec).build()).valid()).isTrue();
        for (String accepted : java.util.List.of(
                "Offer-Key-1", "offer-req:1", "ns/team:offer_1.2", "A".repeat(128))) {
            assertThat(offerValidator.validate(OfferTaskRequest.newBuilder()
                    .setWorkerId(WORKER).setSpec(baseSpec)
                    .setIdempotencyKey(accepted).build()).valid())
                    .as("expected valid idempotency_key: %s", accepted).isTrue();
        }
        for (String rejected : java.util.List.of(
                ":leading-colon", "/leading-slash", "-leading-dash", ".leading-dot",
                "has space", "trailing ", "A".repeat(129))) {
            assertThat(offerValidator.validate(OfferTaskRequest.newBuilder()
                    .setWorkerId(WORKER).setSpec(baseSpec)
                    .setIdempotencyKey(rejected).build()).valid())
                    .as("expected invalid idempotency_key: %s", rejected).isFalse();
        }

        // Generated protobuf validation on WorkspaceTaskResult.model_used (max 256, optional).
        assertThat(resultValidator.validate(WorkspaceTaskResult.newBuilder()
                .setResponseText("ok").build()).valid()).isTrue();
        for (String accepted : java.util.List.of(
                "GPT-5.2/codex:latest", "anthropic/claude-4.5_sonnet", "M".repeat(256))) {
            assertThat(resultValidator.validate(WorkspaceTaskResult.newBuilder()
                    .setResponseText("ok").setModelUsed(accepted).build()).valid())
                    .as("expected valid model_used: %s", accepted).isTrue();
        }
        for (String rejected : java.util.List.of(
                "/leading-slash", ":leading-colon", "gpt 5", "M".repeat(257))) {
            assertThat(resultValidator.validate(WorkspaceTaskResult.newBuilder()
                    .setResponseText("ok").setModelUsed(rejected).build()).valid())
                    .as("expected invalid model_used: %s", rejected).isFalse();
        }

        // End-to-end MCP boundary enforcement on delegation-offer.
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.systemUTC(), new InMemoryTranscriptRepository());
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            McpServer.Session session = initialize(newServer(bridge));
            ObjectNode regArgs = MAPPER.createObjectNode().put("workerId", WORKER);
            assertThat(callTool(session, 2, "delegation-worker-register", regArgs)
                    .path("result").path("isError").asBoolean()).isFalse();

            int id = 3;
            for (String accepted : java.util.List.of(
                    "Offer-Req:1/v2", "A".repeat(128))) {
                ObjectNode resp = callTool(session, id++, "delegation-offer",
                        offerArgs("valid key " + id, accepted));
                assertThat(resp.path("result").path("isError").asBoolean())
                        .as("MCP should accept key %s: %s", accepted, resp).isFalse();
            }
            for (String rejected : java.util.List.of(
                    ":bad-start", "/bad-start", "bad space", "A".repeat(129))) {
                ObjectNode resp = callTool(session, id++, "delegation-offer",
                        offerArgs("invalid key " + id, rejected));
                assertThat(resp.path("result").path("isError").asBoolean())
                        .as("MCP should reject key %s: %s", rejected, resp).isTrue();
            }
        }
    }

    private static McpServer newServer(DelegationBridge bridge) {
        ActionCatalog catalog = DelegationActions.register(
                ActionCatalog.defaults(ActionContext.create()), bridge);
        return new McpServer(catalog, CompositeResources.of(new DelegationResources(bridge)),
                "protomolt-test", "0.0-test");
    }

    private static McpServer.Session initialize(McpServer server) {
        McpServer.Session session = server.openSession();
        ObjectNode init = MAPPER.createObjectNode();
        init.put("jsonrpc", "2.0");
        init.put("id", 1);
        init.put("method", "initialize");
        init.putObject("params").put("protocolVersion", McpServer.PROTOCOL_VERSION);
        session.handle(init);
        ObjectNode initialized = MAPPER.createObjectNode();
        initialized.put("jsonrpc", "2.0");
        initialized.put("method", "notifications/initialized");
        session.handle(initialized);
        return session;
    }

    private static ObjectNode callTool(McpServer.Session session, int id,
                                       String toolName, ObjectNode arguments) {
        ObjectNode req = MAPPER.createObjectNode();
        req.put("jsonrpc", "2.0");
        req.put("id", id);
        req.put("method", "tools/call");
        ObjectNode params = req.putObject("params");
        params.put("name", toolName);
        params.set("arguments", arguments);
        return session.handle(req).orElseThrow();
    }

    private static JsonNode readResource(McpServer.Session session, int id, String uri)
            throws Exception {
        ObjectNode req = MAPPER.createObjectNode();
        req.put("jsonrpc", "2.0");
        req.put("id", id);
        req.put("method", "resources/read");
        req.putObject("params").put("uri", uri);
        ObjectNode resp = session.handle(req).orElseThrow();
        String text = resp.path("result").path("contents").get(0).path("text").asText();
        return MAPPER.readTree(text);
    }

    private static ObjectNode offerArgs(String objective, String idempotencyKey) {
        ObjectNode args = MAPPER.createObjectNode();
        args.put("workerId", WORKER);
        args.put("leaseSeconds", 60);
        args.put("idempotencyKey", idempotencyKey);
        ObjectNode spec = args.putObject("spec");
        spec.put("objective", objective);
        spec.putArray("allowedScope").add("surface/mcp/**");
        ObjectNode check = spec.putArray("requiredChecks").addObject();
        check.put("name", "unit-tests");
        check.put("description", "MCP tests pass");
        return args;
    }
}
