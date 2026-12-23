package ai.protomolt.proto.agenthost;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Refusals, replays and retries of a leased turn's frames, driven through the host's poll. */
class AgentHostTurnRetryIT {

    private static final String WORKER = "retry-worker";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Long enough for two polls on a slow machine; the re-offer test waits until it has run out. */
    private static final int REOFFER_LEASE_SECONDS = 20;

    @TempDir
    Path dir;

    /** Between the host and the coordinator, while a scenario runs. */
    private LossyLink link;

    @Test
    void aRefusedCheckpointFailsThePollAndOnlyCommittedEvidenceIsLeft() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            long before = host.state().cursor();
            provider.turn = context -> {
                checkpoint(context, 1, "committed");
                checkpoint(context, 2, "");
            };
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("was not recorded");
            assertThat(host.state().cursor()).isEqualTo(before);
            assertThat(host.state().pending()).isNull();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:committed");
        });
    }

    @Test
    void replayingAFailedTurnWithTheSameFramesRecordsThemOnce() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            Consumer<AgentProvider.TurnContext> frames = context -> {
                progress(context, 1, "working");
                checkpoint(context, 1, "same");
            };
            provider.turn = failingAfter(frames);
            assertThatThrownBy(host::pollOnce).hasMessageContaining("provider went away");
            provider.turn = frames;
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("progress:working", "checkpoint:same");
        });
    }

    @Test
    void aRetriedTurnIsANewExecutionWhoseFirstCheckpointMayDiffer() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = failingAfter(context -> checkpoint(context, 1, "first-call"));
            assertThatThrownBy(host::pollOnce).hasMessageContaining("provider went away");
            provider.turn = context -> checkpoint(context, 1, "second-call");
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first-call", "checkpoint:second-call");
        });
    }

    @Test
    void aRetryThatRepeatsALaterCheckpointAfterADifferentFirstOneStillRecordsIt() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = failingAfter(context -> {
                checkpoint(context, 1, "first-call");
                checkpoint(context, 2, "shared");
            });
            assertThatThrownBy(host::pollOnce).hasMessageContaining("provider went away");
            provider.turn = context -> {
                checkpoint(context, 1, "second-call");
                checkpoint(context, 2, "shared");
            };
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first-call", "checkpoint:shared",
                    "checkpoint:second-call", "checkpoint:shared");
        });
    }

    @Test
    void theInitialAndTheRepairCallOfOneTurnEachRecordTheSameCheckpoint() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            boolean[] called = {false};
            provider.turn = context -> {
                checkpoint(context, 1, "same");
                if (!called[0]) {
                    called[0] = true;
                    throw new AgentHostException("provider went away");
                }
            };
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:same", "checkpoint:same");
        });
    }

    @Test
    void twoTurnsOnOneLeaseEachRecordTheSameCheckpoint() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> checkpoint(context, 1, "same");
            assertThat(host.pollOnce()).isTrue();
            note(coord, taskId, "and again");
            provider.cursor = end(coord);
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:same", "checkpoint:same");
        });
    }

    @Test
    void theRetryAfterALostCheckpointRecordsBothInOrderAndAReofferResumesFromTheSecond() throws Exception {
        withLeasedTurn(REOFFER_LEASE_SECONDS, (host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "second");
            };
            link.loseOnce("\"resumeToken\":\"first\"");
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("was not recorded")
                    .hasMessageContaining("HTTP 503");
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
            assertThat(resumeTokenOfTheReoffer(coord, taskId)).isEqualTo("second");
        });
    }

    @Test
    void nothingATurnStreamsAfterALostFrameIsRecordedBeforeItsRetry() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            int[] prompts = {0};
            provider.turn = context -> {
                progress(context, 1, "working");
                checkpoint(context, 1, "later");
                if (prompts[0]++ % 2 == 0) {
                    throw new AgentHostException("provider went away");
                }
            };
            link.loseOnce("\"message\":\"working\"");
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-progress").hasMessageContaining("was not recorded");
            assertThat(frames(coord, taskId)).isEmpty();
            // The initial call and the repair call of the retry each stream both frames.
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly(
                    "progress:working", "checkpoint:later", "progress:working", "checkpoint:later");
        });
    }

    /** The provider streams on the first prompt, then fails it and the repair. */
    private static Consumer<AgentProvider.TurnContext> failingAfter(Consumer<AgentProvider.TurnContext> frames) {
        boolean[] streamed = {false};
        return context -> {
            if (!streamed[0]) {
                streamed[0] = true;
                frames.accept(context);
            }
            throw new AgentHostException("provider went away");
        };
    }

    private static void progress(AgentProvider.TurnContext context, int seq, String message) {
        context.progressListener().accept(WorkspaceTaskProgress.newBuilder()
                .setProgressSeq(seq).setMessage(message).build());
    }

    private static void checkpoint(AgentProvider.TurnContext context, int seq, String token) {
        context.checkpointListener().accept(WorkspaceTaskCheckpoint.newBuilder()
                .setCheckpointSeq(seq).setResumeToken(token).build());
    }

    private interface Scenario {
        void run(AgentHost host, ScriptedProvider provider, McpHttpClient coord, String taskId) throws Exception;
    }

    private void withLeasedTurn(Scenario scenario) throws Exception {
        withLeasedTurn(60, scenario);
    }

    private void withLeasedTurn(int leaseSeconds, Scenario scenario) throws Exception {
        Path workspace = Files.createDirectories(dir.resolve("workspace"));
        String taskId = UUID.randomUUID().toString();
        var config = new AgentHost.Config(AgentRole.WORKER, WORKER, "gpt-5.2-codex", workspace,
                Duration.ofMillis(200), 16);
        try (ProtoMoltServe serve = ProtoMoltServe.start(new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             LossyLink lossy = new LossyLink(endpoint(serve));
             McpHttpClient mcp = new McpHttpClient(lossy.endpoint(), () -> null);
             McpHttpClient coord = new McpHttpClient(endpoint(serve), () -> null)) {
            link = lossy;
            var provider = new ScriptedProvider();
            var states = new AgentHostStateStore(dir.resolve("state.json"));
            var initial = states.loadOrCreate(WORKER, AgentRole.WORKER, provider.name(), workspace);
            new AgentHost(config, mcp, provider, states, initial).connect();
            ObjectNode spec = MAPPER.createObjectNode().put("objective", "bounded work");
            spec.putArray("allowedScope").add("src/main");
            spec.putArray("requiredChecks").addObject().put("name", "tests").put("description", "pass");
            spec.putObject("autoReoffer").put("maxAttempt", 2).put("resumeWindow", "60s");
            coord.callTool("delegation-offer", MAPPER.createObjectNode().put("workerId", WORKER)
                    .put("taskId", taskId).put("leaseSeconds", leaseSeconds).set("spec", spec));
            coord.callTool("delegation-accept", MAPPER.createObjectNode().put("workerId", WORKER)
                    .put("taskId", taskId).put("attempt", 1));
            long accepted = end(coord);
            states.save(initial.withCursor(accepted));
            note(coord, taskId, "keep going");
            provider.cursor = accepted + 1;
            try (var host = new AgentHost(config, mcp, provider, states,
                    states.loadOrCreate(WORKER, AgentRole.WORKER, provider.name(), workspace))) {
                scenario.run(host, provider, coord, taskId);
            }
        }
    }

    private static void note(McpHttpClient coord, String taskId, String text) {
        coord.callTool("delegation-message", MAPPER.createObjectNode().put("taskId", taskId)
                .put("sender", "coordinator").put("recipient", WORKER)
                .put("kind", "TASK_MESSAGE_KIND_NOTE").put("text", text));
    }

    private static URI endpoint(ProtoMoltServe serve) {
        return URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp");
    }

    private static long end(McpHttpClient coord) {
        return coord.callTool("delegation-watch", MAPPER.createObjectNode()
                .put("afterCursor", 0).put("timeoutMs", 0).put("maxEvents", 256)).path("cursor").asLong();
    }

    private static JsonNode transcript(McpHttpClient coord, String taskId) {
        return coord.callTool("delegation-transcript", MAPPER.createObjectNode()
                .put("taskId", taskId).put("maxEntries", 500)).path("events");
    }

    /** Waits until the lease has run out and the coordinator offers the task again. */
    private static String resumeTokenOfTheReoffer(McpHttpClient coord, String taskId) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(REOFFER_LEASE_SECONDS + 60).toNanos();
        while (System.nanoTime() < deadline) {
            for (JsonNode event : transcript(coord, taskId)) {
                JsonNode offer = event.path("entry").path("coordinatorFrame").path("offer");
                if (offer.path("attempt").asInt() == 2) {
                    return offer.path("resumeFrom").path("resumeToken").asText();
                }
            }
            Thread.sleep(200);
        }
        throw new AssertionError("task " + taskId + " was not offered again: " + transcript(coord, taskId));
    }

    private static List<String> frames(McpHttpClient coord, String taskId) {
        List<String> frames = new ArrayList<>();
        for (JsonNode event : transcript(coord, taskId)) {
            JsonNode frame = event.path("entry").path("workerFrame");
            if (frame.has("progress")) {
                frames.add("progress:" + frame.path("progress").path("message").asText());
            } else if (frame.has("checkpoint")) {
                frames.add("checkpoint:" + frame.path("checkpoint").path("resumeToken").asText());
            }
        }
        return frames;
    }

    /** Passes the host's MCP requests on to the coordinator, and answers a chosen one with 503 instead. */
    private static final class LossyLink implements AutoCloseable {
        private static final List<String> PASSED_ON =
                List.of("Content-Type", "Accept", "Mcp-Session-Id", "MCP-Protocol-Version");

        private final URI coordinator;
        private final HttpClient client = HttpClient.newHttpClient();
        private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        private final AtomicReference<String> lost = new AtomicReference<>();
        private final HttpServer server;

        LossyLink(URI coordinator) throws IOException {
            this.coordinator = coordinator;
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            server.setExecutor(workers);
            server.createContext("/", this::pass);
            server.start();
        }

        URI endpoint() {
            return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + coordinator.getPath());
        }

        /** Loses the next request whose body holds {@code text}. */
        void loseOnce(String text) {
            lost.set(text);
        }

        private void pass(HttpExchange exchange) throws IOException {
            try (exchange) {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String losing = lost.get();
                if (losing != null && body.contains(losing) && lost.compareAndSet(losing, null)) {
                    exchange.sendResponseHeaders(503, -1);
                    return;
                }
                var request = HttpRequest.newBuilder(coordinator)
                        .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofString(body));
                for (String name : PASSED_ON) {
                    String value = exchange.getRequestHeaders().getFirst(name);
                    if (value != null) {
                        request.header(name, value);
                    }
                }
                HttpResponse<byte[]> response =
                        client.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
                for (String name : PASSED_ON) {
                    response.headers().firstValue(name)
                            .ifPresent(value -> exchange.getResponseHeaders().set(name, value));
                }
                byte[] answer = response.body();
                exchange.sendResponseHeaders(response.statusCode(), answer.length == 0 ? -1 : answer.length);
                if (answer.length > 0) {
                    exchange.getResponseBody().write(answer);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while passing a request on", e);
            }
        }

        @Override
        public void close() {
            server.stop(0);
            workers.shutdownNow();
            client.shutdownNow();
        }
    }

    private static final class ScriptedProvider implements AgentProvider {
        Consumer<TurnContext> turn;
        long cursor;
        private TurnContext context;

        @Override
        public String name() {
            return "scripted";
        }

        @Override
        public String sessionId() {
            return "scripted-session";
        }

        @Override
        public boolean taskScopedTurns() {
            return true;
        }

        @Override
        public void prepareTurn(TurnContext context) {
            this.context = context;
        }

        @Override
        public String prompt(String prompt) {
            turn.accept(context);
            return "{\"handledEventCursors\":[" + cursor + "],\"commands\":[{\"tool\":\"host-ack\","
                    + "\"arguments\":{\"reason\":\"noted\"}}]}";
        }

        @Override
        public void close() {
        }
    }
}
