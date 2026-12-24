package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AgentHostStateStoreTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @TempDir
    Path temporary;

    @Test
    void roundTripsProviderSessionCursorAndPendingCommand() throws Exception {
        Path workspace = Files.createDirectory(temporary.resolve("workspace"));
        AgentHostStateStore store = new AgentHostStateStore(temporary.resolve("host/state.json"));
        AgentHostState initial = store.loadOrCreate("kimi", AgentRole.WORKER,
                "kimi", workspace);
        AgentTurn.Command command = new AgentTurn.Command("host-ack",
                MAPPER.createObjectNode().put("reason", "observed"));
        AgentHostState changed = initial.withProviderSession("session-7")
                .withCursor(12, "frame-12")
                .withPending(new AgentHostState.PendingTurn(
                        14, List.of(14L), List.of(command), 0, false));
        store.save(changed);

        AgentHostState restored = store.loadOrCreate("kimi", AgentRole.WORKER,
                "kimi", workspace);
        assertThat(restored.providerSessionId()).isEqualTo("session-7");
        assertThat(restored.cursor()).isEqualTo(12);
        assertThat(restored.cursorFrameId()).isEqualTo("frame-12");
        assertThat(restored.pending().commands().get(0).arguments().path("reason").asText())
                .isEqualTo("observed");
        assertThat(Files.exists(temporary.resolve("host/state.json.tmp"))).isFalse();
    }

    @Test
    void refusesToReuseStateForAnotherIdentity() throws Exception {
        Path workspace = Files.createDirectory(temporary.resolve("workspace"));
        AgentHostStateStore store = new AgentHostStateStore(temporary.resolve("state.json"));
        store.loadOrCreate("kimi", AgentRole.WORKER, "kimi", workspace);
        assertThatThrownBy(() -> store.loadOrCreate(
                "codex", AgentRole.WORKER, "kimi", workspace))
                .isInstanceOf(AgentHostException.class)
                .hasMessageContaining("different host identity");
    }

    /** A file of a host that knew neither undelivered commands nor the ids of frames. */
    @Test
    void readsAFileOfAnOlderHostAndKeepsItsFormWhileNothingIsUndelivered() throws Exception {
        Path workspace = Files.createDirectory(temporary.resolve("workspace"));
        Path file = temporary.resolve("state.json");
        Files.writeString(file, """
                {"identity": "kimi", "role": "WORKER", "provider": "kimi", "workspace": "%s", "cursor": 12,
                 "providerSessionId": "session-7", "bootstrapped": false, "contracts": {},
                 "pending": {"targetCursor": 14, "eventCursors": [14], "nextCommand": 0, "bootstrap": false,
                             "commands": [{"tool": "host-ack", "arguments": {"reason": "observed"}}]}}
                """.formatted(workspace.toRealPath()));
        AgentHostStateStore store = new AgentHostStateStore(file);

        AgentHostState state = store.loadOrCreate("kimi", AgentRole.WORKER, "kimi", workspace);
        assertThat(state.undelivered()).isEmpty();
        assertThat(state.cursorFrameId()).isEmpty();
        assertThat(state.pending().targetFrameId()).isEmpty();
        store.save(state);
        assertThat(MAPPER.readTree(file.toFile()).has("undelivered")).isFalse();
        assertThat(MAPPER.readTree(file.toFile()).has("cursorFrameId")).isFalse();
        assertThat(MAPPER.readTree(file.toFile()).path("pending").has("targetFrameId")).isFalse();

        store.save(state.commandGivenUp(undelivered(0)));
        assertThat(store.loadOrCreate("kimi", AgentRole.WORKER, "kimi", workspace).undelivered())
                .containsExactly(undelivered(0));
    }

    @Test
    void keepsTheLatestUndeliveredCommands() {
        int all = AgentHostState.MAX_UNDELIVERED + 3;
        AgentTurn.Command command = new AgentTurn.Command("delegation-cancel", MAPPER.createObjectNode());
        AgentHostState state = AgentHostState.initial("lead", AgentRole.COORDINATOR, "kimi", "/")
                .withPending(new AgentHostState.PendingTurn(
                        14, List.of(14L), java.util.Collections.nCopies(all, command), 0, false));
        for (int number = 0; number < all; number++) {
            state = state.commandGivenUp(undelivered(number));
        }
        assertThat(state.undelivered()).hasSize(AgentHostState.MAX_UNDELIVERED)
                .startsWith(undelivered(3)).endsWith(undelivered(all - 1));
        assertThat(state.withoutUndelivered(List.of(undelivered(3))).undelivered())
                .hasSize(AgentHostState.MAX_UNDELIVERED - 1).startsWith(undelivered(4));
    }

    private static UndeliveredCommand undelivered(int number) {
        return new UndeliveredCommand("delegation-cancel",
                MAPPER.createObjectNode().put("taskId", "task " + number), "task-moved-on", "over", "/kept");
    }
}
