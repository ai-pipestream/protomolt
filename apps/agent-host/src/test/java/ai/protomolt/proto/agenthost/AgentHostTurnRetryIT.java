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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Refusals, replays and retries of a leased turn's frames, driven through the host's poll. */
class AgentHostTurnRetryIT {

    private static final String WORKER = "retry-worker";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Long enough for two polls on a slow machine; the re-offer test waits until it has run out. */
    private static final int REOFFER_LEASE_SECONDS = 20;

    private static final String CHECKPOINT_FIRST = "\"resumeToken\":\"first\"";
    private static final String NOTE_WORKING = "\"message\":\"working\"";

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
            link.lose(CHECKPOINT_FIRST);
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("was not recorded")
                    .hasMessageContaining("HTTP 503");
            assertThat(frames(coord, taskId)).isEmpty();
            link.restore();
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
            assertThat(resumeTokenOfTheReoffer(coord, taskId)).isEqualTo("second");
        });
    }

    @Test
    void nothingATurnStreamsAfterALostCheckpointIsRecordedBeforeItsRetry() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            int[] prompts = {0};
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                progress(context, 1, "working");
                checkpoint(context, 2, "later");
                if (prompts[0]++ % 2 == 0) {
                    throw new AgentHostException("provider went away");
                }
            };
            link.lose(CHECKPOINT_FIRST);
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("was not recorded");
            assertThat(frames(coord, taskId)).doesNotContain("checkpoint:first", "checkpoint:later");
            link.restore();
            // The initial call and the repair call of the retry each stream every frame.
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).filteredOn(frame -> frame.startsWith("checkpoint:"))
                    .containsExactly("checkpoint:first", "checkpoint:later", "checkpoint:first", "checkpoint:later");
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"checkpoint:first", "progress:working"})
    void aTurnThatLosesOneRequestAndOutlivesItsLeaseIsOfferedAgainFromItsLastCheckpoint(String first)
            throws Exception {
        withLeasedTurn(REOFFER_LEASE_SECONDS, (host, provider, coord, taskId) -> {
            boolean note = first.startsWith("progress:");
            provider.turn = context -> {
                if (note) {
                    progress(context, 1, "working");
                } else {
                    checkpoint(context, 1, "first");
                }
                checkpoint(context, 2, "half-done");
                checkpoint(context, 3, "almost-done");
                await("the lease has run out", REOFFER_LEASE_SECONDS + 60,
                        () -> expired(coord, taskId));
            };
            link.lose(note ? NOTE_WORKING : CHECKPOINT_FIRST, 503, 1);
            assertThat(host.pollOnce()).isTrue();
            // A lost note does not hold the checkpoints back, so its place among them is open.
            assertThat(frames(coord, taskId))
                    .containsExactlyInAnyOrder(first, "checkpoint:half-done", "checkpoint:almost-done")
                    .containsSubsequence("checkpoint:half-done", "checkpoint:almost-done");
            if (!note) {
                assertThat(frames(coord, taskId)).startsWith(first);
            }
            assertThat(resumeTokenOfTheReoffer(coord, taskId)).isEqualTo("almost-done");
        });
    }

    @ParameterizedTest
    @CsvSource({"503,4", "404,1", "403,1", "401,3", "500,2", "429,2"})
    void aCheckpointIsSentAgainInItsPlaceUntilTheOutageIsOver(int status, int times) throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            List<String> expected = List.of("checkpoint:first", "progress:working", "checkpoint:second");
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                progress(context, 1, "working");
                checkpoint(context, 2, "second");
                await("every frame is recorded", 30, () -> frames(coord, taskId).size() == expected.size());
            };
            link.lose(CHECKPOINT_FIRST, status, times);
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).isEqualTo(expected);
            assertThat(link.lost()).isEqualTo(times);
        });
    }

    @Test
    void aCheckpointIsSentAgainWhileTheCoordinatorCannotReachItsTranscript() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "second");
                await("both checkpoints are recorded", 30, () -> frames(coord, taskId).size() == 2);
            };
            link.failTool(CHECKPOINT_FIRST, "delegation-unavailable", 3);
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
            assertThat(link.lost()).isEqualTo(3);
        });
    }

    @Test
    void aNoteThatNeverGetsThroughHoldsBackNoCheckpointAndIsReported() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                progress(context, 1, "working");
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "second");
                await("both checkpoints are recorded", 30, () -> frames(coord, taskId).size() == 2);
            };
            link.lose(NOTE_WORKING);
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-progress").hasMessageContaining("was not recorded")
                    .hasMessageContaining("HTTP 503");
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
            link.restore();
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId))
                    .containsExactly("checkpoint:first", "checkpoint:second", "progress:working");
        });
    }

    @Test
    void aRefusedNoteHoldsBackNothingAndIsReported() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                progress(context, 1, "x".repeat(5000));
                progress(context, 2, "short");
                checkpoint(context, 1, "first");
                await("the later frames are recorded", 30, () -> frames(coord, taskId).size() == 2);
            };
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-progress").hasMessageContaining("was not recorded");
            assertThat(frames(coord, taskId)).containsExactly("progress:short", "checkpoint:first");
        });
    }

    @Test
    void aRefusedCheckpointStopsLaterCheckpointsButNotNotes() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "");
                checkpoint(context, 3, "third");
                progress(context, 1, "still working");
                await("the note is recorded", 30, () -> frames(coord, taskId).size() == 2);
            };
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("was not recorded");
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "progress:still working");
        });
    }

    @Test
    void aWorkerStreamThatClosesDuringTheTurnIsOpenedAgain() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                await("the first checkpoint is recorded", 30, () -> frames(coord, taskId).size() == 1);
                // The coordinator closes a worker's stream when it refuses one of its frames.
                assertThatThrownBy(() -> coord.callTool("delegation-checkpoint", MAPPER.createObjectNode()
                        .put("workerId", WORKER).put("taskId", taskId).put("attempt", 7)
                        .put("resumeToken", "stray"))).isInstanceOf(AgentHostException.class);
                assertThat(connected(coord)).isFalse();
                checkpoint(context, 2, "second");
                checkpoint(context, 3, "third");
                await("the later checkpoints are recorded", 30, () -> frames(coord, taskId).size() == 3);
            };
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId))
                    .containsExactly("checkpoint:first", "checkpoint:second", "checkpoint:third");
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
    private static String resumeTokenOfTheReoffer(McpHttpClient coord, String taskId) {
        String[] token = {null};
        await("the task is offered again", REOFFER_LEASE_SECONDS + 60, () -> {
            for (JsonNode event : transcript(coord, taskId)) {
                JsonNode offer = event.path("entry").path("coordinatorFrame").path("offer");
                if (offer.path("attempt").asInt() == 2) {
                    token[0] = offer.path("resumeFrom").path("resumeToken").asText();
                }
            }
            return token[0] != null;
        });
        return token[0];
    }

    private static boolean expired(McpHttpClient coord, String taskId) {
        for (JsonNode event : transcript(coord, taskId)) {
            if (event.path("entry").path("coordinatorFrame").has("expired")) {
                return true;
            }
        }
        return false;
    }

    private static boolean connected(McpHttpClient coord) {
        for (JsonNode worker : coord.callTool("delegation-worker-list", MAPPER.createObjectNode()).path("workers")) {
            if (WORKER.equals(worker.path("workerId").asText())) {
                return worker.path("connected").asBoolean();
            }
        }
        return false;
    }

    private static void await(String what, int seconds, BooleanSupplier reached) {
        long deadline = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
        while (!reached.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("waited " + seconds + " s in vain until " + what);
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while waiting until " + what, e);
            }
        }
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

    /** Passes the host's MCP requests on to the coordinator, and answers chosen ones with a failure instead. */
    private static final class LossyLink implements AutoCloseable {
        private static final List<String> PASSED_ON =
                List.of("Content-Type", "Accept", "Mcp-Session-Id", "MCP-Protocol-Version");

        private final URI coordinator;
        private final HttpClient client = HttpClient.newHttpClient();
        private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
        private final AtomicReference<Loss> losing = new AtomicReference<>(Loss.NONE);
        private final AtomicInteger lost = new AtomicInteger();
        private final HttpServer server;

        /** The requests to lose: those whose body holds {@code text}, up to {@code times} of them. */
        private record Loss(String text, int status, String answer, int times) {
            static final Loss NONE = new Loss("", 0, "", 0);
        }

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

        /** Answers 503 to every request whose body holds {@code text}, until {@link #restore()}. */
        void lose(String text) {
            lose(text, 503, Integer.MAX_VALUE);
        }

        /** Answers {@code status} to the next {@code times} requests whose body holds {@code text}. */
        void lose(String text, int status, int times) {
            losing.set(new Loss(text, status, "", times));
        }

        /** Answers the next {@code times} tool calls whose body holds {@code text} with this tool failure. */
        void failTool(String text, String code, int times) {
            losing.set(new Loss(text, 200, "{\"result\":{\"isError\":true,\"structuredContent\":"
                    + "{\"error\":\"" + code + "\",\"message\":\"not now\"}}}", times));
        }

        void restore() {
            losing.set(Loss.NONE);
        }

        /** How many requests were lost so far. */
        int lost() {
            return lost.get();
        }

        private void pass(HttpExchange exchange) throws IOException {
            try (exchange) {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                Loss loss = losing.getAndUpdate(now -> now.times() > 0 && body.contains(now.text())
                        ? new Loss(now.text(), now.status(), now.answer(), now.times() - 1) : now);
                if (loss.times() > 0 && body.contains(loss.text())) {
                    lost.incrementAndGet();
                    byte[] answer = loss.answer().getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(loss.status(), answer.length == 0 ? -1 : answer.length);
                    exchange.getResponseBody().write(answer);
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
