package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.acp.AcpClient;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.RoutingRule;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.util.JsonFormat;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end multi-provider qualification test across a live {@link ProtoMoltServe} coordinator
 * and two real worker provider harnesses:
 * <ol>
 *   <li>An authenticated local HTTP OpenAI-compatible server ({@code --provider openai} with
 *       {@code --provider-token-env}) serving both a low-cost {@code PROMPTED} profile and an
 *       {@code ENFORCED} structured-output profile.</li>
 *   <li>A real child-process Cursor ACP worker ({@code --provider cursor}) serving Cursor's
 *       provider-selected {@code auto} profile and reporting concrete {@code model_used}
 *       settlement evidence.</li>
 * </ol>
 */
class ProviderRoutingQualificationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String OPENAI_SECRET = "sk-qual-openai-token-7711";
    private static final String TASK_CONTRACT = "11111111-1111-4111-8111-111111111111";
    private static final String TASK_AUTO = "22222222-2222-4222-8222-222222222222";
    private static final String TASK_SHIFTED = "33333333-3333-4333-8333-333333333333";
    private static final String TASK_REFUSED = "44444444-4444-4444-8444-444444444444";

    @TempDir
    Path temporary;

    private HttpServer openAiServer;
    private final List<String> openAiRequestedModels = new CopyOnWriteArrayList<>();
    private final AtomicInteger openAiHttpStatus = new AtomicInteger(200);

    @AfterEach
    void stopOpenAiServer() {
        if (openAiServer != null) {
            openAiServer.stop(0);
        }
    }

    @Test
    void qualifiesPosterAndHostPoliciesCursorAutoSettlementEmpiricalRoutingFailureAndRestart()
            throws Exception {
        startOpenAiHarness();
        URI openAiEndpoint = URI.create(
                "http://127.0.0.1:" + openAiServer.getAddress().getPort() + "/v1");

        Path openAiWorkspace = Files.createDirectory(temporary.resolve("openai-ws"));
        Path openAiState = temporary.resolve("state/openai-host.json");
        Path sidecar = openAiState.resolveSibling("openai-host.json.routing.json");
        Path cursorWorkspace = Files.createDirectory(temporary.resolve("cursor-ws"));
        Path cursorState = temporary.resolve("state/cursor-host.json");

        ModelProfile openAiCheapPrompted = profile("openai-cheap-prompted", "openai",
                "glimmer-fast-7b", StructuredOutput.STRUCTURED_OUTPUT_PROMPTED,
                0.4, 1.2, false);
        ModelProfile openAiStrictEnforced = profile("openai-strict-enforced", "openai",
                "gpt-5-strict", StructuredOutput.STRUCTURED_OUTPUT_ENFORCED,
                3.0, 9.0, false);
        ModelProfile cursorAuto = profile("cursor-auto", "cursor",
                "auto", StructuredOutput.STRUCTURED_OUTPUT_PROMPTED,
                1.0, 3.0, true);

        RoutingPolicy openAiHostBidPolicy = RoutingPolicy.newBuilder()
                .setPolicyId("openai-host-bid")
                .addRules(RoutingRule.newBuilder()
                        .setId("host-contract-needs-enforced")
                        .setWhen("!has(offer.spec.contract) || profile.structured_output == ENFORCED")
                        .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                        .setMessage("host requires ENFORCED profile for deliverable contracts")
                        .build())
                .addRules(RoutingRule.newBuilder()
                        .setId("host-no-tier-3")
                        .setWhen("offer.tier == 'tier-3'")
                        .setAction(RoutingAction.ROUTING_ACTION_EXCLUDE)
                        .setMessage("openai host refuses tier-3 production tasks")
                        .build())
                .build();

        RoutingPolicy cursorHostBidPolicy = RoutingPolicy.newBuilder()
                .setPolicyId("cursor-host-bid")
                .addRules(RoutingRule.newBuilder()
                        .setId("cursor-prefers-auto")
                        .setWhen("profile.provider_selected")
                        .setAction(RoutingAction.ROUTING_ACTION_PREFER)
                        .setWeight(5.0)
                        .build())
                .build();

        HostRoutingConfig openAiHostRouting = new HostRoutingConfig(
                List.of(openAiCheapPrompted, openAiStrictEnforced), openAiHostBidPolicy);
        HostRoutingConfig cursorHostRouting = new HostRoutingConfig(
                List.of(cursorAuto), cursorHostBidPolicy);

        RoutingPolicy posterPolicy = RoutingPolicy.newBuilder()
                .setPolicyId("poster-qualification")
                .addRules(RoutingRule.newBuilder()
                        .setId("poster-contract-enforced")
                        .setWhen("!has(offer.spec.contract) || profile.structured_output == ENFORCED")
                        .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                        .setMessage("deliverable contract requires structured_output == ENFORCED")
                        .build())
                .addRules(RoutingRule.newBuilder()
                        .setId("exclude-revised-java-profile")
                        .setWhen("('java-gradle' in profile.score) "
                                + "&& profile.score['java-gradle'].revised >= 1")
                        .setAction(RoutingAction.ROUTING_ACTION_EXCLUDE)
                        .setMessage("profile already required revision on java-gradle")
                        .build())
                .addRules(RoutingRule.newBuilder()
                        .setId("prefer-cursor-for-plain-work")
                        .setWhen("!has(offer.spec.contract) && profile.provider == 'cursor'")
                        .setAction(RoutingAction.ROUTING_ACTION_PREFER)
                        .setWeight(4.0)
                        .build())
                .build();
        ObjectNode posterPolicyJson = (ObjectNode) MAPPER.readTree(
                JsonFormat.printer().print(posterPolicy));

        Map<String, String> openAiEnv = new HashMap<>();
        openAiEnv.put("QUAL_OPENAI_TOKEN", OPENAI_SECRET);

        try (ProtoMoltServe serve = ProtoMoltServe.start(
                new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             McpHttpClient coordinator = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"),
                     () -> null)) {
            URI mcpEndpoint = URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp");

            try (AgentHost openAiWorker = openOpenAiHost(
                    mcpEndpoint, openAiWorkspace, openAiState, openAiEndpoint,
                    openAiEnv, openAiHostRouting);
                 AgentHost cursorWorker = openCursorHost(
                         mcpEndpoint, cursorWorkspace, cursorState, cursorHostRouting)) {
                openAiWorker.connect();
                cursorWorker.connect();

                // 1. Deliverable contract task: poster policy REQUIREs structured_output == ENFORCED,
                // filtering out cursor-auto and openai-cheap-prompted and routing to openai-host
                // with selectedProfileId = openai-strict-enforced.
                ObjectNode routedContract = coordinator.callTool("delegation-route",
                        routeRequest(TASK_CONTRACT, "tier: tier-1; tags: java-gradle",
                                true, posterPolicyJson));
                assertThat(routedContract.path("workerId").asText()).isEqualTo("openai-worker");
                assertThat(routedContract.path("profileId").asText())
                        .isEqualTo("openai-strict-enforced");

                // Simulate unavailable provider token first: fails fast with zero secret leakage
                // and leaves saved cursor at 0 so recovery processes the same offer cleanly!
                openAiEnv.remove("QUAL_OPENAI_TOKEN");
                assertThatThrownBy(openAiWorker::pollOnce)
                        .isInstanceOf(AgentHostException.class)
                        .hasMessageContaining("QUAL_OPENAI_TOKEN")
                        .hasMessageNotContaining(OPENAI_SECRET);
                assertThat(openAiWorker.state().cursor()).isZero();
                assertThat(routingState(sidecar).taskTokens()).isEmpty();

                // Simulate transient HTTP 503 failure: cursor remains 0.
                openAiEnv.put("QUAL_OPENAI_TOKEN", OPENAI_SECRET);
                openAiHttpStatus.set(503);
                assertThatThrownBy(openAiWorker::pollOnce)
                        .isInstanceOf(AgentHostException.class)
                        .hasMessageContaining("503")
                        .hasMessageNotContaining(OPENAI_SECRET);
                assertThat(openAiWorker.state().cursor()).isZero();
                assertThat(routingState(sidecar).taskTokens()).isEmpty();

                // Restore 200 OK: OpenAI host switches to gpt-5-strict, accepts with
                // profileId=openai-strict-enforced, and submits a valid typed deliverable!
                openAiHttpStatus.set(200);
                assertThat(openAiWorker.pollOnce()).isTrue();
                assertThat(openAiRequestedModels).contains("gpt-5-strict");
                var live = routingState(sidecar);
                assertThat(live.selectedProfiles())
                        .containsOnlyKeys(TASK_CONTRACT)
                        .containsEntry(TASK_CONTRACT, "openai-strict-enforced");
                assertThat(live.taskTokens()).containsOnlyKeys(TASK_CONTRACT);
                assertThat(live.taskTokens().get(TASK_CONTRACT)).containsExactly(280L, 110L);
                reviewAccept(coordinator, TASK_CONTRACT, 1, 1);

                // 2. Non-contract task: Cursor 'auto' wins via PREFER weight (4.0), executes on
                // the real child-process ACP harness, and records concrete model_used =
                // 'claude-4-sonnet' plus token usage into settlement evidence!
                ObjectNode routedAuto = coordinator.callTool("delegation-route",
                        routeRequest(TASK_AUTO, "tier: tier-1; tags: java-gradle",
                                false, posterPolicyJson));
                assertThat(routedAuto.path("workerId").asText()).isEqualTo("cursor-worker");
                assertThat(routedAuto.path("profileId").asText()).isEqualTo("cursor-auto");
                assertThat(cursorWorker.pollOnce()).isTrue();

                // Request a revision, restart the Cursor worker host from disk state, and verify
                // it reloads its selected profile sidecar and submits revision 2 with concrete
                // model_used = claude-4-sonnet!
                reviewRevise(coordinator, TASK_AUTO, 1, 1);
            }

            // Host restart verification: reopen both worker hosts from their persisted state files!
            try (AgentHost openAiWorkerRestarted = openOpenAiHost(
                    mcpEndpoint, openAiWorkspace, openAiState, openAiEndpoint,
                    openAiEnv, openAiHostRouting);
                 AgentHost cursorWorkerRestarted = openCursorHost(
                         mcpEndpoint, cursorWorkspace, cursorState, cursorHostRouting)) {
                assertThat(cursorWorkerRestarted.pollOnce()).isTrue();
                reviewAccept(coordinator, TASK_AUTO, 1, 2);

                ObjectNode autoTranscript = coordinator.callTool("delegation-transcript",
                        MAPPER.createObjectNode()
                                .put("taskId", TASK_AUTO)
                                .put("maxEntries", 100));
                String transcriptJson = autoTranscript.toString();
                assertThat(transcriptJson)
                        .contains("\"profileId\":\"cursor-auto\"")
                        .contains("\"modelUsed\":\"claude-4-sonnet\"");

                // 3. Empirical scorecard shift: cursor-auto now has revised == 1 on java-gradle
                // in the authoritative transcript, so exclude-revised-java-profile filters out
                // cursor-auto and routes the next plain task to openai-worker's cheaper profile
                // (openai-cheap-prompted, cost 1.6 < 12.0)!
                ObjectNode routedShifted = coordinator.callTool("delegation-route",
                        routeRequest(TASK_SHIFTED, "tier: tier-1; tags: java-gradle",
                                false, posterPolicyJson));
                assertThat(routedShifted.path("workerId").asText()).isEqualTo("openai-worker");
                assertThat(routedShifted.path("profileId").asText())
                        .isEqualTo("openai-cheap-prompted");
                assertThat(openAiWorkerRestarted.pollOnce()).isTrue();
                assertThat(openAiRequestedModels).contains("glimmer-fast-7b");
                // The acceptance and next offer share a turn. Its usage cannot be split.
                var mixed = routingState(sidecar);
                assertThat(mixed.selectedProfiles())
                        .containsOnlyKeys(TASK_SHIFTED)
                        .containsEntry(TASK_SHIFTED, "openai-cheap-prompted");
                assertThat(mixed.taskTokens()).isEmpty();
                reviewAccept(coordinator, TASK_SHIFTED, 1, 1);
                // Drain the terminal acceptance event for TASK_SHIFTED before testing a
                // standalone host-refused batch.
                assertThat(openAiWorkerRestarted.pollOnce()).isTrue();
                var closed = routingState(sidecar);
                assertThat(closed.selectedProfiles()).isEmpty();
                assertThat(closed.taskTokens()).isEmpty();

                // 4. Host bid policy refusal: explicitly offering a tier-3 task to openai-worker
                // triggers the host's EXCLUDE rule ("openai host refuses tier-3 production tasks")
                // and emits delegation-reject automatically without invoking the LLM!
                int modelCallsBefore = openAiRequestedModels.size();
                ObjectNode directOffer = MAPPER.createObjectNode();
                directOffer.put("workerId", "openai-worker");
                directOffer.put("taskId", TASK_REFUSED);
                directOffer.put("leaseSeconds", 600);
                directOffer.set("spec", taskSpec("tier: tier-3; tags: java-gradle", false));
                assertThat(coordinator.callTool("delegation-offer", directOffer)
                        .path("ok").asBoolean()).isTrue();

                assertThat(openAiWorkerRestarted.pollOnce()).isTrue();
                assertThat(openAiRequestedModels).hasSize(modelCallsBefore);

                ObjectNode refusedTranscript = coordinator.callTool("delegation-transcript",
                        MAPPER.createObjectNode()
                                .put("taskId", TASK_REFUSED)
                                .put("maxEntries", 50));
                assertThat(refusedTranscript.toString())
                        .contains("reject")
                        .contains("openai host refuses tier-3 production tasks");
            }
        }
    }

    private static HostBidRouter.PersistedRouting routingState(Path sidecar) throws IOException {
        return MAPPER.readValue(sidecar.toFile(), HostBidRouter.PersistedRouting.class);
    }

    private AgentHost openOpenAiHost(URI mcpEndpoint, Path workspace, Path statePath,
                                     URI openAiEndpoint, Map<String, String> env,
                                     HostRoutingConfig routing) {
        AgentHostStateStore store = new AgentHostStateStore(statePath);
        AgentHostState state = store.loadOrCreate(
                "openai-worker", AgentRole.WORKER, "openai", workspace);
        OpenAiAgentProvider provider = new OpenAiAgentProvider(
                new OpenAiAgentProvider.EndpointAuth(openAiEndpoint, "QUAL_OPENAI_TOKEN"),
                new OpenAiAgentProvider.ModelSession(
                        "glimmer-fast-7b", AgentRole.WORKER, state.providerSessionId(),
                        Duration.ofMinutes(2)),
                env::get);
        return new AgentHost(
                new AgentHost.Config(AgentRole.WORKER, "openai-worker", "glimmer-fast-7b",
                        workspace.toAbsolutePath(), Duration.ofMillis(100), 64, false),
                new McpHttpClient(mcpEndpoint, () -> null),
                provider, store, state)
                .withRouting(routing);
    }

    private AgentHost openCursorHost(URI mcpEndpoint, Path workspace, Path statePath,
                                     HostRoutingConfig routing) {
        AgentHostStateStore store = new AgentHostStateStore(statePath);
        AgentHostState state = store.loadOrCreate(
                "cursor-worker", AgentRole.WORKER, "cursor", workspace);
        List<String> cursorCmd = WorkerProviderRegistryAndCursorTest.fakeJavaCommand(
                WorkerProviderRegistryAndCursorTest.FakeCursorRoutingAcpMain.class);
        CursorAgentProvider provider = new CursorAgentProvider(
                new CursorAgentProvider.LaunchSpec(
                        workspace, state.providerSessionId(), cursorCmd,
                        Duration.ofSeconds(30), AcpClient.PermissionPolicy.ALLOW_SINGLE),
                "auto");
        return new AgentHost(
                new AgentHost.Config(AgentRole.WORKER, "cursor-worker", "auto",
                        workspace.toAbsolutePath(), Duration.ofMillis(100), 64, false),
                new McpHttpClient(mcpEndpoint, () -> null),
                provider, store, state)
                .withRouting(routing);
    }

    private void startOpenAiHarness() throws IOException {
        openAiServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        openAiServer.createContext("/v1/chat/completions", exchange -> {
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            int overrideStatus = openAiHttpStatus.get();
            if (overrideStatus != 200) {
                byte[] err = "temporary outage".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(overrideStatus, err.length);
                exchange.getResponseBody().write(err);
                exchange.close();
                return;
            }
            if (!("Bearer " + OPENAI_SECRET).equals(auth)) {
                byte[] unauthorized = "unauthorized".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(401, unauthorized.length);
                exchange.getResponseBody().write(unauthorized);
                exchange.close();
                return;
            }
            JsonNode req = MAPPER.readTree(exchange.getRequestBody());
            String model = req.path("model").asText();
            openAiRequestedModels.add(model);
            String prompt = req.path("messages")
                    .get(req.path("messages").size() - 1)
                    .path("content").asText();
            String turnContent = buildOpenAiTurnReply(prompt);
            ObjectNode completion = MAPPER.createObjectNode();
            completion.put("model", model);
            completion.putObject("usage")
                    .put("prompt_tokens", 280)
                    .put("completion_tokens", 110);
            completion.putArray("choices").addObject()
                    .putObject("message")
                    .put("role", "assistant")
                    .put("content", turnContent);
            byte[] bytes = MAPPER.writeValueAsBytes(completion);
            exchange.getResponseHeaders().set("content-type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        openAiServer.start();
    }

    private static String buildOpenAiTurnReply(String promptText) throws IOException {
        ObjectNode packet = (ObjectNode) MAPPER.readTree(
                promptText.substring(promptText.lastIndexOf("Packet:\n") + 8));
        ObjectNode turn = MAPPER.createObjectNode();
        ArrayNode handled = turn.putArray("handledEventCursors");
        ArrayNode commands = turn.putArray("commands");
        for (JsonNode event : packet.path("events")) {
            handled.add(event.path("cursor").asLong());
            String taskId = event.path("taskId").asText("");
            JsonNode frame = event.path("entry").path("coordinatorFrame");
            if (frame.has("offer")) {
                int attempt = frame.path("offer").path("attempt").asInt(1);
                commands.addObject()
                        .put("tool", "delegation-accept")
                        .set("arguments", MAPPER.createObjectNode()
                                .put("taskId", taskId)
                                .put("attempt", attempt));
                ObjectNode cand = MAPPER.createObjectNode();
                cand.put("attempt", attempt)
                        .put("revision", 1)
                        .put("summary", "completed by openai harness");
                cand.putArray("evidence").addObject()
                        .put("checkName", "gradle-test")
                        .put("verdict", "CHECK_VERDICT_PASSED")
                        .put("ranAt", "2026-12-08T12:00:00Z");
                cand.putArray("commits").addObject()
                        .put("repository", "git.example.test/ai-pipestream/protomolt")
                        .put("commit", "b185c5996b3868377b92682a65661e3f66769316");
                if (frame.path("offer").path("spec").has("contract")) {
                    cand.putObject("result")
                            .put("@type", DeliverableFixture.TYPE_URL)
                            .put("headline", "enforced schema deliverable")
                            .put("findings", 3);
                }
                ObjectNode subArgs = MAPPER.createObjectNode();
                subArgs.put("taskId", taskId);
                subArgs.set("candidate", cand);
                commands.addObject()
                        .put("tool", "delegation-candidate")
                        .set("arguments", subArgs);
            }
        }
        if (commands.isEmpty()) {
            commands.addObject()
                    .put("tool", "host-ack")
                    .set("arguments", MAPPER.createObjectNode().put("reason", "ack"));
        }
        return turn.toString();
    }

    private static ObjectNode routeRequest(String taskId, String constraintLine,
                                           boolean withContract, ObjectNode policy) {
        ObjectNode req = MAPPER.createObjectNode();
        req.put("taskId", taskId);
        req.put("leaseSeconds", 600);
        req.set("spec", taskSpec(constraintLine, withContract));
        req.set("policy", policy);
        return req;
    }

    private static ObjectNode taskSpec(String constraintLine, boolean withContract) {
        ObjectNode spec = MAPPER.createObjectNode();
        spec.put("objective", "Implement and verify module task");
        spec.putArray("constraints").add(constraintLine);
        spec.putArray("requiredChecks").addObject().put("name", "gradle-test");
        if (withContract) {
            spec.putObject("contract")
                    .put("descriptorSet", DeliverableFixture.descriptorSetBase64())
                    .put("typeName", DeliverableFixture.TYPE_NAME);
        }
        return spec;
    }

    private static void reviewAccept(McpHttpClient coordinator, String taskId,
                                     int attempt, int revision) {
        ObjectNode req = MAPPER.createObjectNode();
        req.put("taskId", taskId)
                .put("attempt", attempt)
                .put("revision", revision)
                .put("decision", "REVIEW_DECISION_ACCEPT")
                .put("verdict", "verified");
        assertThat(coordinator.callTool("delegation-review", req)
                .path("ok").asBoolean()).isTrue();
    }

    private static void reviewRevise(McpHttpClient coordinator, String taskId,
                                     int attempt, int revision) {
        ObjectNode req = MAPPER.createObjectNode();
        req.put("taskId", taskId)
                .put("attempt", attempt)
                .put("revision", revision)
                .put("decision", "REVIEW_DECISION_REVISE")
                .put("feedback", "add edge-case assertion");
        assertThat(coordinator.callTool("delegation-review", req)
                .path("ok").asBoolean()).isTrue();
    }

    private static ModelProfile profile(String id, String provider, String modelId,
                                        StructuredOutput structuredOutput,
                                        double costInput, double costOutput,
                                        boolean providerSelected) {
        return ModelProfile.newBuilder()
                .setProfileId(id)
                .setProvider(provider)
                .setModelId(modelId)
                .addAllTierTags(List.of("tier-0", "tier-1", "tier-2", "tier-3"))
                .addAllSkillTags(List.of("java-gradle", "proto-buf"))
                .setStructuredOutput(structuredOutput)
                .setToolUse(true)
                .setContextWindow(128000)
                .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD)
                .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(1800).build())
                .setCostInput(costInput)
                .setCostOutput(costOutput)
                .setCurrency("USD")
                .setProviderSelected(providerSelected)
                .build();
    }
}
