package ai.protomolt.proto.agenthost;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Refusals, replays and retries of a leased turn's frames, driven through the host's poll. */
class AgentHostTurnRetryIT {

    private static final String WORKER = "retry-worker";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @TempDir
    Path dir;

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
                context.progressListener().accept(WorkspaceTaskProgress.newBuilder()
                        .setProgressSeq(1).setMessage("working").build());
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

    private static void checkpoint(AgentProvider.TurnContext context, int seq, String token) {
        context.checkpointListener().accept(WorkspaceTaskCheckpoint.newBuilder()
                .setCheckpointSeq(seq).setResumeToken(token).build());
    }

    private interface Scenario {
        void run(AgentHost host, ScriptedProvider provider, McpHttpClient coord, String taskId) throws Exception;
    }

    private void withLeasedTurn(Scenario scenario) throws Exception {
        Path workspace = Files.createDirectories(dir.resolve("workspace"));
        String taskId = UUID.randomUUID().toString();
        var config = new AgentHost.Config(AgentRole.WORKER, WORKER, "gpt-5.2-codex", workspace,
                Duration.ofMillis(200), 16);
        try (ProtoMoltServe serve = ProtoMoltServe.start(new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             McpHttpClient mcp = client(serve);
             McpHttpClient coord = client(serve)) {
            var provider = new ScriptedProvider();
            var states = new AgentHostStateStore(dir.resolve("state.json"));
            var initial = states.loadOrCreate(WORKER, AgentRole.WORKER, provider.name(), workspace);
            new AgentHost(config, mcp, provider, states, initial).connect();
            ObjectNode spec = MAPPER.createObjectNode().put("objective", "bounded work");
            spec.putArray("allowedScope").add("src/main");
            spec.putArray("requiredChecks").addObject().put("name", "tests").put("description", "pass");
            coord.callTool("delegation-offer", MAPPER.createObjectNode().put("workerId", WORKER)
                    .put("taskId", taskId).put("leaseSeconds", 60).set("spec", spec));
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

    private static McpHttpClient client(ProtoMoltServe serve) {
        return new McpHttpClient(URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null);
    }

    private static long end(McpHttpClient coord) {
        return coord.callTool("delegation-watch", MAPPER.createObjectNode()
                .put("afterCursor", 0).put("timeoutMs", 0).put("maxEvents", 256)).path("cursor").asLong();
    }

    private static List<String> frames(McpHttpClient coord, String taskId) {
        List<String> frames = new ArrayList<>();
        for (JsonNode event : coord.callTool("delegation-transcript", MAPPER.createObjectNode()
                .put("taskId", taskId).put("maxEntries", 500)).path("events")) {
            JsonNode frame = event.path("entry").path("workerFrame");
            if (frame.has("progress")) {
                frames.add("progress:" + frame.path("progress").path("message").asText());
            } else if (frame.has("checkpoint")) {
                frames.add("checkpoint:" + frame.path("checkpoint").path("resumeToken").asText());
            }
        }
        return frames;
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
