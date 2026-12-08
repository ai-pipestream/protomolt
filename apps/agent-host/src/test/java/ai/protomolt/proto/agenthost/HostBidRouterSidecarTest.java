package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HostBidRouterSidecarTest {

    @TempDir
    Path temporary;

    @Test
    void unreadableRoutingSidecarFailsClosed() throws Exception {
        Path state = temporary.resolve("host-state.json");
        Files.writeString(temporary.resolve("host-state.json.routing.json"), "{not-json");

        assertThatThrownBy(() -> new HostBidRouter(HostRoutingConfig.none(), state))
                .isInstanceOf(AgentHostException.class)
                .hasMessageContaining("routing state");
    }

    @Test
    void turnTokensAttachOnlyWhenTheTurnNamesOneTask() {
        Path state = temporary.resolve("host-state.json");
        HostBidRouter router = new HostBidRouter(HostRoutingConfig.none(), state);
        AgentProvider provider = new SilentProvider();
        ArrayNode one = events("task-a");
        router.recordTurnUsage(one,
                new AgentProvider.Usage(0, 0), new AgentProvider.Usage(10, 4));
        assertThat(tokens(router, one, provider, "task-a"))
                .containsEntry("inputTokens", 10L)
                .containsEntry("outputTokens", 4L);

        ArrayNode two = events("task-a", "task-b");
        router.recordTurnUsage(two,
                new AgentProvider.Usage(10, 4), new AgentProvider.Usage(30, 9));
        assertThat(tokens(router, two, provider, "task-b")).doesNotContainKey("inputTokens");
        assertThat(tokens(router, one, provider, "task-a"))
                .containsEntry("inputTokens", 10L)
                .containsEntry("outputTokens", 4L);
    }

    private static ArrayNode events(String... taskIds) {
        ObjectMapper mapper = new ObjectMapper();
        ArrayNode events = mapper.createArrayNode();
        for (String taskId : taskIds) {
            events.add(mapper.createObjectNode().put("taskId", taskId).put("cursor", 1));
        }
        return events;
    }

    private static Map<String, Long> tokens(HostBidRouter router, ArrayNode events,
                                            AgentProvider provider, String taskId) {
        ObjectNode arguments = new ObjectMapper().createObjectNode().put("taskId", taskId);
        HostBidRouter.BatchRoutingPlan plan = new HostBidRouter.BatchRoutingPlan(
                events, List.of(1L), Map.of(), null);
        List<AgentTurn.Command> enriched = router.assembleAndEnrich(
                AgentRole.WORKER,
                events,
                plan,
                List.of(new AgentTurn.Command("delegation-candidate", arguments)),
                provider);
        ObjectNode out = enriched.getFirst().arguments();
        if (!out.has("inputTokens")) {
            return Map.of();
        }
        return Map.of(
                "inputTokens", out.get("inputTokens").asLong(),
                "outputTokens", out.get("outputTokens").asLong());
    }

    private static final class SilentProvider implements AgentProvider {
        @Override
        public String name() {
            return "fixture";
        }

        @Override
        public String sessionId() {
            return "silent";
        }

        @Override
        public String prompt(String prompt) {
            return "";
        }

        @Override
        public void close() {
        }
    }
}
