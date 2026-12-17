package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.acp.AcpClient;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit and child-process harness tests for {@link WorkerProviderRegistry},
 * {@link OpenAiAgentProvider} {@code --provider-token-env} bearer resolution and secret
 * redaction, and {@link CursorAgentProvider} explicit vs {@code auto} profile selection with
 * concrete {@code model_used} telemetry.
 */
class WorkerProviderRegistryAndCursorTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String TEST_SECRET = "sk-super-secret-provider-credential-9988";

    @TempDir
    Path temporary;

    private HttpServer server;

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void providerRegistryDiscoversBuiltInsViaServiceLoaderAndAcceptsCustomRegistrations()
            throws Exception {
        WorkerProviderRegistry defaults = WorkerProviderRegistry.defaults();
        assertThat(defaults.names()).contains(
                "codex", "kimi", "openai", "cursor", "antigravity", "muse", "fixture");

        WorkerProviderFactory customFactory = new WorkerProviderFactory() {
            @Override
            public String name() {
                return "custom-sidecar";
            }

            @Override
            public AgentProvider open(ProviderLaunchConfig config) {
                return new AgentProvider() {
                    @Override
                    public String name() {
                        return "custom-sidecar";
                    }

                    @Override
                    public String sessionId() {
                        return "custom-1";
                    }

                    @Override
                    public String prompt(String prompt) {
                        return "{\"handledEventCursors\":[],\"commands\":[]}";
                    }

                    @Override
                    public void close() {
                    }
                };
            }
        };

        WorkerProviderRegistry extended = defaults.register(customFactory);
        Path workspace = Files.createDirectory(temporary.resolve("custom-ws"));
        AgentHostMain.Options parsed = AgentHostMain.Options.parse(new String[]{
                "--endpoint", "https://protomolt.rokkon.com/mcp",
                "--role", "worker",
                "--identity", "custom-worker",
                "--provider", "custom-sidecar",
                "--workspace", workspace.toString(),
                "--state", temporary.resolve("custom.json").toString()
        }, extended);
        assertThat(parsed.provider()).isEqualTo("custom-sidecar");
        try (AgentProvider opened = extended.require("custom-sidecar")
                .open(parsed.toLaunchConfig(""))) {
            assertThat(opened.name()).isEqualTo("custom-sidecar");
            assertThat(opened.sessionId()).isEqualTo("custom-1");
        }
    }

    @Test
    void openAiProviderResolvesTokenFromNamedEnvAtCallTimeWithoutLeakingSecret()
            throws Exception {
        AtomicReference<String> observedAuth = new AtomicReference<>();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/chat/completions", exchange -> {
            observedAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            String auth = observedAuth.get();
            int code = ("Bearer " + TEST_SECRET).equals(auth) ? 200 : 401;
            String body = code == 200
                    ? "{\"model\":\"gpt-5-mini-2026-11\","
                      + "\"usage\":{\"prompt_tokens\":310,\"completion_tokens\":95},"
                      + "\"choices\":[{\"message\":{\"role\":\"assistant\","
                      + "\"content\":\"{\\\"handledEventCursors\\\":[],\\\"commands\\\":[]}\"}}]}"
                    : "{\"error\":\"unauthorized " + TEST_SECRET + "\"}";
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("content-type", "application/json");
            exchange.sendResponseHeaders(code, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();

        URI endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1");
        Map<String, String> env = new java.util.HashMap<>();
        env.put("OPENAI_GATEWAY_TOKEN", TEST_SECRET);

        try (OpenAiAgentProvider provider = new OpenAiAgentProvider(
                new OpenAiAgentProvider.EndpointAuth(endpoint, "OPENAI_GATEWAY_TOKEN"),
                new OpenAiAgentProvider.ModelSession(
                        "gpt-5-mini", AgentRole.WORKER, "", Duration.ofMinutes(2)),
                env::get)) {
            assertThat(provider.toString())
                    .contains("OPENAI_GATEWAY_TOKEN")
                    .doesNotContain(TEST_SECRET);

            String reply = provider.prompt("first packet");
            assertThat(reply).contains("handledEventCursors");
            assertThat(observedAuth.get()).isEqualTo("Bearer " + TEST_SECRET);
            assertThat(provider.modelUsed()).contains("gpt-5-mini-2026-11");
            assertThat(provider.usage()).contains(new AgentProvider.Usage(310, 95));

            // Unset / blank credential at call time refuses fast without leaking prior secret.
            env.put("OPENAI_GATEWAY_TOKEN", "   ");
            assertThatThrownBy(() -> provider.prompt("second packet"))
                    .isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("OPENAI_GATEWAY_TOKEN")
                    .hasMessageContaining("unset")
                    .hasMessageNotContaining(TEST_SECRET);

            // Control characters in token are refused without echoing the token value.
            env.put("OPENAI_GATEWAY_TOKEN", TEST_SECRET + "\nmalicious-header");
            assertThatThrownBy(() -> provider.prompt("third packet"))
                    .isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("control characters")
                    .hasMessageNotContaining(TEST_SECRET);

            // Wrong token yielding HTTP 401 never echoes response body or token.
            env.put("OPENAI_GATEWAY_TOKEN", "wrong-token");
            assertThatThrownBy(() -> provider.prompt("fourth packet"))
                    .isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("401")
                    .hasMessageNotContaining(TEST_SECRET)
                    .hasMessageNotContaining("wrong-token");
        }

        // CLI rejects --provider-token-env on non-openai providers and invalid env var names.
        Path ws = Files.createDirectory(temporary.resolve("cli-ws"));
        assertThatThrownBy(() -> AgentHostMain.Options.parse(new String[]{
                "--endpoint", "https://protomolt.rokkon.com/mcp",
                "--role", "worker",
                "--identity", "cursor-w",
                "--provider", "cursor",
                "--provider-token-env", "OPENAI_GATEWAY_TOKEN",
                "--workspace", ws.toString(),
                "--state", temporary.resolve("cursor.json").toString()
        }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("valid only with --provider openai");

        assertThatThrownBy(() -> AgentHostMain.Options.parse(new String[]{
                "--endpoint", "https://protomolt.rokkon.com/mcp",
                "--role", "worker",
                "--identity", "openai-w",
                "--provider", "openai",
                "--provider-endpoint", "http://127.0.0.1:8011/v1",
                "--provider-token-env", "bad-hyphen-name",
                "--model", "gpt-5-mini",
                "--workspace", ws.toString(),
                "--state", temporary.resolve("openai.json").toString()
        }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--provider-token-env");
    }

    @Test
    void cursorProviderSupportsAutoAndExplicitModelProfilesAndCapturesConcreteModelUsed()
            throws Exception {
        Path workspace = Files.createDirectory(temporary.resolve("cursor-ws"));
        List<String> baseCmd = fakeJavaCommand(FakeCursorRoutingAcpMain.class);

        try (CursorAgentProvider provider = new CursorAgentProvider(
                new CursorAgentProvider.LaunchSpec(
                        workspace, "", baseCmd, Duration.ofSeconds(30),
                        AcpClient.PermissionPolicy.ALLOW_SINGLE),
                "auto")) {
            assertThat(provider.name()).isEqualTo("cursor");
            assertThat(provider.modelUsed()).isEmpty();

            // Under Cursor's provider-selected 'auto' profile, no --model CLI flag is passed
            // and the concrete model chosen by Cursor ('claude-4-sonnet') is captured from ACP!
            String autoReply = provider.prompt("auto turn");
            assertThat(autoReply).contains("cli-model:auto-default");
            assertThat(provider.modelUsed()).contains("claude-4-sonnet");
            assertThat(provider.usage()).contains(new AgentProvider.Usage(420, 160));

            // Switching to an explicit ModelProfile relaunches with --model gpt-5-cursor
            // and reports that concrete model and accumulated usage.
            ModelProfile explicitProfile = ModelProfile.newBuilder()
                    .setProfileId("cursor-gpt5")
                    .setProvider("cursor")
                    .setModelId("gpt-5-cursor")
                    .addTierTags("tier-1")
                    .addSkillTags("java-gradle")
                    .setStructuredOutput(StructuredOutput.STRUCTURED_OUTPUT_PROMPTED)
                    .build();
            provider.selectProfile(explicitProfile);

            String explicitReply = provider.prompt("explicit turn");
            assertThat(explicitReply).contains("cli-model:gpt-5-cursor");
            assertThat(provider.modelUsed()).contains("gpt-5-cursor");
            assertThat(provider.usage()).contains(new AgentProvider.Usage(920, 340));
        }
    }

    static List<String> fakeJavaCommand(Class<?> mainClass, String... extraArgs) {
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        List<String> cmd = new ArrayList<>(List.of(
                javaBin, "-cp", System.getProperty("java.class.path"), mainClass.getName()));
        cmd.addAll(List.of(extraArgs));
        return List.copyOf(cmd);
    }

    /**
     * Child-process Cursor ACP stand-in verifying {@code cursor_login}, inspecting optional
     * {@code --model <id>} CLI flags, emitting concrete {@code modelUsed} and {@code usage}
     * telemetry, and answering worker delegation turns when run inside {@link AgentHost}.
     */
    public static final class FakeCursorRoutingAcpMain {

        private static final ObjectMapper JSON = new ObjectMapper();

        public static void main(String[] args) throws Exception {
            String cliModel = null;
            String autoResolvedModel = "claude-4-sonnet";
            for (int i = 0; i < args.length; i++) {
                if ("--model".equals(args[i]) && i + 1 < args.length) {
                    cliModel = args[++i];
                } else if ("--auto-resolved".equals(args[i]) && i + 1 < args.length) {
                    autoResolvedModel = args[++i];
                }
            }
            boolean authenticated = false;
            BufferedReader in = new BufferedReader(
                    new InputStreamReader(System.in, StandardCharsets.UTF_8));
            String line;
            while ((line = in.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                ObjectNode msg = (ObjectNode) JSON.readTree(line);
                String method = msg.path("method").asText();
                JsonNode id = msg.get("id");
                JsonNode params = msg.get("params");
                switch (method) {
                    case "initialize" -> {
                        ObjectNode res = JSON.createObjectNode();
                        res.put("protocolVersion", 1);
                        res.putObject("agentCapabilities").put("loadSession", true);
                        res.putArray("authMethods").addObject()
                                .put("id", "cursor_login").put("name", "Cursor Login");
                        write(reply(id, res));
                    }
                    case "authenticate" -> {
                        if ("cursor_login".equals(params.path("methodId").asText())) {
                            authenticated = true;
                            write(reply(id, JSON.createObjectNode()));
                        } else {
                            write(error(id, -32602, "unsupported auth method"));
                        }
                    }
                    case "session/new", "session/load" -> {
                        if (!authenticated) {
                            write(error(id, -32000, "authentication required"));
                        } else {
                            String sid = params.has("sessionId")
                                    ? params.path("sessionId").asText()
                                    : "cursor-sess-1";
                            write(reply(id, JSON.createObjectNode().put("sessionId", sid)));
                        }
                    }
                    case "session/prompt" -> {
                        String sid = params.path("sessionId").asText();
                        String promptText = extractPromptText(params);
                        String concreteModel = cliModel != null ? cliModel : autoResolvedModel;
                        long inTok = cliModel != null ? 500L : 420L;
                        long outTok = cliModel != null ? 180L : 160L;

                        String turnPayload = promptText.contains("Packet:\n")
                                ? buildAgentHostTurnReply(promptText)
                                : "{\"handledEventCursors\":[],\"commands\":[{\"tool\":"
                                  + "\"host-ack\",\"arguments\":{\"reason\":\"cli-model:"
                                  + (cliModel == null ? "auto-default" : cliModel) + "\"}}]}";

                        write(chunk(sid, turnPayload, concreteModel));
                        ObjectNode stop = JSON.createObjectNode();
                        stop.put("stopReason", "end_turn");
                        stop.put("modelUsed", concreteModel);
                        stop.putObject("usage")
                                .put("inputTokens", inTok)
                                .put("outputTokens", outTok);
                        write(reply(id, stop));
                    }
                    default -> write(error(id, -32601, "unknown method " + method));
                }
            }
        }

        private static String extractPromptText(JsonNode params) {
            JsonNode prompt = params.path("prompt");
            if (prompt.isTextual()) {
                return prompt.asText();
            }
            if (prompt.isArray() && !prompt.isEmpty()) {
                return prompt.get(0).path("text").asText("");
            }
            return "";
        }

        private static String buildAgentHostTurnReply(String promptText) throws Exception {
            ObjectNode packet = (ObjectNode) JSON.readTree(
                    promptText.substring(promptText.lastIndexOf("Packet:\n") + 8));
            ObjectNode turn = JSON.createObjectNode();
            var handled = turn.putArray("handledEventCursors");
            var commands = turn.putArray("commands");
            for (JsonNode event : packet.path("events")) {
                handled.add(event.path("cursor").asLong());
                String taskId = event.path("taskId").asText("");
                JsonNode frame = event.path("entry").path("coordinatorFrame");
                if (frame.has("offer")) {
                    int attempt = frame.path("offer").path("attempt").asInt(1);
                    commands.addObject()
                            .put("tool", "delegation-accept")
                            .set("arguments", JSON.createObjectNode()
                                    .put("taskId", taskId)
                                    .put("attempt", attempt));
                    ObjectNode cand = buildCandidate(frame.path("offer"), attempt, 1);
                    ObjectNode subArgs = JSON.createObjectNode();
                    subArgs.put("taskId", taskId);
                    subArgs.set("candidate", cand);
                    commands.addObject().put("tool", "delegation-candidate")
                            .set("arguments", subArgs);
                } else if (frame.has("revisionRequested")) {
                    int attempt = frame.path("revisionRequested").path("attempt").asInt(1);
                    int rev = frame.path("revisionRequested").path("revision").asInt(1) + 1;
                    ObjectNode cand = buildSimpleCandidate(attempt, rev, "gradle-test");
                    ObjectNode subArgs = JSON.createObjectNode();
                    subArgs.put("taskId", taskId);
                    subArgs.set("candidate", cand);
                    commands.addObject().put("tool", "delegation-candidate")
                            .set("arguments", subArgs);
                }
            }
            if (commands.isEmpty()) {
                commands.addObject()
                        .put("tool", "host-ack")
                        .set("arguments", JSON.createObjectNode().put("reason", "observed"));
            }
            return turn.toString();
        }

        private static ObjectNode buildCandidate(JsonNode offer, int attempt, int revision) {
            String checkName = "gradle-test";
            JsonNode checks = offer.path("spec").path("requiredChecks");
            if (checks.isArray() && !checks.isEmpty()) {
                checkName = checks.get(0).path("name").asText("gradle-test");
            }
            ObjectNode cand = buildSimpleCandidate(attempt, revision, checkName);
            if (offer.path("spec").has("contract")) {
                cand.putObject("result")
                        .put("@type", DeliverableFixture.TYPE_URL)
                        .put("headline", "cursor verified deliverable")
                        .put("findings", 1);
            }
            return cand;
        }

        private static ObjectNode buildSimpleCandidate(int attempt, int revision,
                                                       String checkName) {
            ObjectNode cand = JSON.createObjectNode();
            cand.put("attempt", attempt)
                    .put("revision", revision)
                    .put("summary", "completed by cursor harness");
            cand.putArray("evidence").addObject()
                    .put("checkName", checkName)
                    .put("verdict", "CHECK_VERDICT_PASSED")
                    .put("ranAt", "2026-12-08T12:00:00Z");
            cand.putArray("commits").addObject()
                    .put("repository", "git.example.test/ai-pipestream/protomolt")
                    .put("commit", "b185c5996b3868377b92682a65661e3f66769316");
            return cand;
        }

        private static ObjectNode chunk(String sessionId, String text, String modelUsed) {
            ObjectNode n = JSON.createObjectNode();
            n.put("jsonrpc", "2.0").put("method", "session/update");
            ObjectNode p = n.putObject("params");
            p.put("sessionId", sessionId);
            ObjectNode u = p.putObject("update");
            u.put("sessionUpdate", "agent_message_chunk");
            u.put("modelUsed", modelUsed);
            u.putObject("content").put("type", "text").put("text", text);
            return n;
        }

        private static ObjectNode reply(JsonNode id, JsonNode result) {
            ObjectNode r = JSON.createObjectNode();
            r.put("jsonrpc", "2.0");
            r.set("id", id);
            r.set("result", result);
            return r;
        }

        private static ObjectNode error(JsonNode id, int code, String message) {
            ObjectNode r = JSON.createObjectNode();
            r.put("jsonrpc", "2.0");
            r.set("id", id);
            r.putObject("error").put("code", code).put("message", message);
            return r;
        }

        private static void write(ObjectNode node) throws Exception {
            System.out.write(JSON.writeValueAsBytes(node));
            System.out.write('\n');
            System.out.flush();
        }
    }
}
