package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A watch batch can carry offers for several tasks with different winning profiles, or an
 * offer plus traffic for a task already running on another profile. The host must run one
 * provider turn per executing profile so the model that does a task's work is the profile
 * recorded for that task — a single {@code selectProfile} per batch executes some tasks
 * on another profile's model while stamping their own {@code profileId} on the accept.
 */
class HostBidRouterProfileTurnsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String TASK_0 = "00000000-0000-4000-8000-000000000000";
    private static final String TASK_1 = "11111111-1111-4111-8111-111111111111";
    private static final String TASK_2 = "22222222-2222-4222-8222-222222222222";

    @TempDir
    Path temporary;

    @Test
    void heterogeneousWinnersPlanOneTurnPerProfile() throws Exception {
        Path state = temporary.resolve("plan-state.json");
        HostRoutingConfig routing = routing();
        HostBidRouter router = new HostBidRouter(routing, state);
        RecordingProvider provider = new RecordingProvider();

        List<HostBidRouter.BatchRoutingPlan> turns = router.planBatch(AgentRole.WORKER,
                events(offer(1, TASK_1, "p-a"), offer(2, TASK_2, "p-b")), provider);

        assertThat(turns).hasSize(2);
        assertThat(turns.get(0).activeProfile().getProfileId()).isEqualTo("p-a");
        assertThat(cursors(turns.get(0))).containsExactly(1L);
        assertThat(turns.get(1).activeProfile().getProfileId()).isEqualTo("p-b");
        assertThat(cursors(turns.get(1))).containsExactly(2L);
        assertThat(turns.get(0).autoRejectedByCursor()).isEmpty();
        assertThat(turns.get(1).autoRejectedByCursor()).isEmpty();
        // Profile selection happens per turn in AgentHost, not while planning.
        assertThat(provider.selected).isEmpty();
    }

    @Test
    void homogeneousBatchStaysASingleTurn() throws Exception {
        Path state = temporary.resolve("single-state.json");
        HostBidRouter router = new HostBidRouter(routing(), state);

        List<HostBidRouter.BatchRoutingPlan> turns = router.planBatch(AgentRole.WORKER,
                events(offer(1, TASK_1, "p-a"), offer(2, TASK_2, "p-a")),
                new RecordingProvider());

        assertThat(turns).hasSize(1);
        assertThat(turns.getFirst().activeProfile().getProfileId()).isEqualTo("p-a");
        assertThat(cursors(turns.getFirst())).containsExactly(1L, 2L);
    }

    @Test
    void offerBesideContinuingTaskOnAnotherProfilePlansTwoTurns() throws Exception {
        Path state = temporary.resolve("mixed-state.json");
        HostBidRouter router = new HostBidRouter(routing(), state);
        RecordingProvider provider = new RecordingProvider();

        // task-0 is already running on p-b; the batch also carries an offer for task-1
        // that only p-a may take.
        ArrayNode seed = events(offer(1, TASK_0, "p-b"));
        assertThat(router.planBatch(AgentRole.WORKER, seed, provider)).hasSize(1);
        ArrayNode batch = events(revision(2, TASK_0), offer(3, TASK_1, "p-a"));

        List<HostBidRouter.BatchRoutingPlan> turns =
                router.planBatch(AgentRole.WORKER, batch, provider);

        assertThat(turns).hasSize(2);
        assertThat(turns.get(0).activeProfile().getProfileId()).isEqualTo("p-b");
        assertThat(cursors(turns.get(0))).containsExactly(2L);
        assertThat(turns.get(1).activeProfile().getProfileId()).isEqualTo("p-a");
        assertThat(cursors(turns.get(1))).containsExactly(3L);
    }

    @Test
    void terminalFrameBeforeAnOfferKeepsCursorsIncreasing() throws Exception {
        Path state = temporary.resolve("order-state.json");
        HostBidRouter router = new HostBidRouter(routing(), state);
        RecordingProvider provider = new RecordingProvider();

        ArrayNode seed = events(offer(1, TASK_0, "p-b"));
        assertThat(router.planBatch(AgentRole.WORKER, seed, provider)).hasSize(1);
        // The close-out frame for the finished task names no executing profile; it must
        // ride the offer's turn in batch order, not appended after it.
        ArrayNode batch = events(closed(2, TASK_0), offer(3, TASK_1, "p-a"));

        List<HostBidRouter.BatchRoutingPlan> turns =
                router.planBatch(AgentRole.WORKER, batch, provider);

        assertThat(turns).hasSize(1);
        assertThat(cursors(turns.getFirst())).containsExactly(2L, 3L);
    }

    @Test
    void terminalFrameJoinsItsTasksProfileTurnInCursorOrder() throws Exception {
        Path state = temporary.resolve("terminal-state.json");
        HostBidRouter router = new HostBidRouter(routing(), state);
        RecordingProvider provider = new RecordingProvider();

        // Task-0 already runs on p-b; the batch offers task-1 to p-a, advances
        // task-0, then closes it. The close-out must follow task-0's own events
        // in p-b's turn, not leak into p-a's turn ahead of them.
        ArrayNode seed = events(offer(1, TASK_0, "p-b"));
        assertThat(router.planBatch(AgentRole.WORKER, seed, provider)).hasSize(1);
        ArrayNode batch = events(offer(2, TASK_1, "p-a"), revision(3, TASK_0),
                cancellation(4, TASK_0));

        List<HostBidRouter.BatchRoutingPlan> turns =
                router.planBatch(AgentRole.WORKER, batch, provider);

        assertThat(turns).hasSize(2);
        assertThat(turns.get(0).activeProfile().getProfileId()).isEqualTo("p-a");
        assertThat(cursors(turns.get(0))).containsExactly(2L);
        assertThat(turns.get(1).activeProfile().getProfileId()).isEqualTo("p-b");
        assertThat(cursors(turns.get(1))).containsExactly(3L, 4L);

        router.recordTurnUsage(turns.getFirst().promptEvents(),
                new AgentProvider.Usage(0, 0), new AgentProvider.Usage(17, 6));
        router.recordTurnUsage(turns.getLast().promptEvents(),
                new AgentProvider.Usage(17, 6), new AgentProvider.Usage(37, 11));

        HostBidRouter restarted = new HostBidRouter(routing(), state);
        ObjectNode live = enrichedCandidate(restarted, turns.getFirst(), provider, TASK_1);
        assertThat(live.path("inputTokens").asLong()).isEqualTo(17L);
        assertThat(live.path("outputTokens").asLong()).isEqualTo(6L);
        ObjectNode closed = enrichedCandidate(restarted, turns.getLast(), provider, TASK_0);
        assertThat(closed.has("inputTokens")).isFalse();
        assertThat(closed.has("outputTokens")).isFalse();
    }

    @Test
    void closingTurnDoesNotRebankUsageForTheClosedTask() throws Exception {
        Path state = temporary.resolve("usage-state.json");
        HostBidRouter router = new HostBidRouter(routing(), state);
        RecordingProvider provider = new RecordingProvider();

        List<HostBidRouter.BatchRoutingPlan> seedTurns = router.planBatch(AgentRole.WORKER,
                events(offer(1, TASK_0, "p-b")), provider);
        assertThat(seedTurns).hasSize(1);
        // Banking still works for the live task: the seed turn names only task-0.
        router.recordTurnUsage(seedTurns.getFirst().promptEvents(),
                new AgentProvider.Usage(0, 0), new AgentProvider.Usage(10, 4));
        ObjectNode live = enrichedCandidate(router, seedTurns.getFirst(), provider, TASK_0);
        assertThat(live.path("inputTokens").asLong()).isEqualTo(10L);
        assertThat(live.path("outputTokens").asLong()).isEqualTo(4L);

        ArrayNode batch = events(revision(2, TASK_0), cancellation(3, TASK_0));
        List<HostBidRouter.BatchRoutingPlan> turns =
                router.planBatch(AgentRole.WORKER, batch, provider);
        assertThat(turns).hasSize(1);
        assertThat(cursors(turns.getFirst())).containsExactly(2L, 3L);
        // Planning closed the task and dropped its counters; the closing turn
        // must not bank new ones for it.
        router.recordTurnUsage(turns.getFirst().promptEvents(),
                new AgentProvider.Usage(10, 4), new AgentProvider.Usage(30, 9));
        ObjectNode closed = enrichedCandidate(router, turns.getFirst(), provider, TASK_0);
        assertThat(closed.has("inputTokens")).isFalse();
        assertThat(closed.has("outputTokens")).isFalse();
        // A restart loads the persisted sidecar: it must not resurrect the
        // closed task's counters either.
        HostBidRouter restarted = new HostBidRouter(routing(), state);
        ObjectNode reloaded = enrichedCandidate(restarted, turns.getFirst(), provider, TASK_0);
        assertThat(reloaded.has("inputTokens")).isFalse();
        assertThat(reloaded.has("outputTokens")).isFalse();
    }

    @Test
    void settlementMessageAfterAcceptanceDoesNotRestoreUsage() {
        Path state = temporary.resolve("settlement-state.json");
        HostBidRouter router = new HostBidRouter(routing(), state);
        RecordingProvider provider = new RecordingProvider();
        router.planBatch(AgentRole.WORKER, events(offer(1, TASK_0, "p-b")), provider);
        router.planBatch(AgentRole.WORKER, events(closed(2, TASK_0)), provider);

        // The coordinator can reply to the worker's settlement note after acceptance.
        HostBidRouter restarted = new HostBidRouter(routing(), state);
        ObjectNode reply = MAPPER.createObjectNode().put("cursor", 3)
                .put("workerId", "w").put("taskId", TASK_0);
        reply.putObject("entry").putObject("coordinatorFrame")
                .putObject("taskMessage").put("sender", "coordinator").put("recipient", "w");
        var plan = restarted.planBatch(AgentRole.WORKER, events(reply), provider).getFirst();
        assertThat(plan.promptCursors()).containsExactly(3L);
        restarted.recordTurnUsage(plan.promptEvents(),
                new AgentProvider.Usage(0, 0), new AgentProvider.Usage(12, 5));
        ObjectNode candidate = enrichedCandidate(new HostBidRouter(routing(), state),
                plan, provider, TASK_0);
        assertThat(candidate.has("inputTokens")).isFalse();
        assertThat(candidate.has("outputTokens")).isFalse();
    }

    @Test
    void eachTurnSelectsItsProfileAndStampsItsOwnTasks() throws Exception {
        Path workspace = Files.createDirectory(temporary.resolve("turns-workspace"));
        Path statePath = temporary.resolve("turns-state.json");
        RecordingProvider provider = new RecordingProvider();
        AgentHost host = host(workspace, statePath, provider);

        List<AgentTurn> reported = new ArrayList<>();
        List<AgentTurn.Command> commands = host.runRoutedTurns(
                events(offer(1, TASK_1, "p-a"), offer(2, TASK_2, "p-b")), reported);

        assertThat(provider.selected).containsExactly("p-a", "p-b");
        assertThat(reported).hasSize(2);
        assertThat(accept(commands, TASK_1).arguments().get("profileId").asText())
                .isEqualTo("p-a");
        assertThat(accept(commands, TASK_2).arguments().get("profileId").asText())
                .isEqualTo("p-b");
        assertThat(candidate(commands, TASK_1).arguments().get("modelUsed").asText())
                .isEqualTo("model-a");
        assertThat(candidate(commands, TASK_2).arguments().get("modelUsed").asText())
                .isEqualTo("model-b");
    }

    @Test
    void mixedRejectAndAcceptEmitsTheRejectOnce() throws Exception {
        Path workspace = Files.createDirectory(temporary.resolve("reject-workspace"));
        Path statePath = temporary.resolve("reject-state.json");
        RecordingProvider provider = new RecordingProvider();
        AgentHost host = host(workspace, statePath, provider);

        List<AgentTurn> reported = new ArrayList<>();
        List<AgentTurn.Command> commands = host.runRoutedTurns(
                events(offer(1, TASK_1, "missing-profile"), offer(2, TASK_2, "p-a")),
                reported);

        assertThat(commands.stream()
                .filter(command -> "delegation-reject".equals(command.tool()))
                .toList()).singleElement().satisfies(reject -> {
                    assertThat(reject.arguments().path("taskId").asText()).isEqualTo(TASK_1);
                    assertThat(reject.arguments().path("reason").asText())
                            .contains("host routing policy rejected offer");
                });
        assertThat(provider.selected).containsExactly("p-a");
        assertThat(reported).hasSize(1);
        assertThat(accept(commands, TASK_2).arguments().get("profileId").asText())
                .isEqualTo("p-a");
        assertThat(candidate(commands, TASK_2).arguments().get("modelUsed").asText())
                .isEqualTo("model-a");
    }

    private AgentHost host(Path workspace, Path statePath, RecordingProvider provider)
            throws Exception {
        AgentHostStateStore store = new AgentHostStateStore(statePath);
        AgentHostState state =
                store.loadOrCreate("w", AgentRole.WORKER, "fixture", workspace);
        AgentHost host = new AgentHost(
                new AgentHost.Config(AgentRole.WORKER, "w", null,
                        workspace.toAbsolutePath(), Duration.ofMillis(100), 64, false),
                new McpHttpClient(URI.create("http://127.0.0.1:1/mcp"), () -> null),
                provider, store, state);
        return host.withRouting(routing());
    }

    private static HostRoutingConfig routing() {
        return new HostRoutingConfig(
                List.of(profile("p-a", "model-a"), profile("p-b", "model-b")),
                RoutingPolicy.getDefaultInstance());
    }

    private static ModelProfile profile(String id, String modelId) {
        return ModelProfile.newBuilder()
                .setProfileId(id)
                .setProvider("fixture")
                .setModelId(modelId)
                .addAllTierTags(List.of("tier-0", "tier-1", "tier-2", "tier-3"))
                .addAllSkillTags(List.of("java-gradle", "proto-buf"))
                .setStructuredOutput(StructuredOutput.STRUCTURED_OUTPUT_PROMPTED)
                .setToolUse(true)
                .setContextWindow(128000)
                .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD)
                .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(1800).build())
                .setCostInput(1.0)
                .setCostOutput(1.0)
                .setCurrency("USD")
                .setProviderSelected(false)
                .build();
    }

    private static ArrayNode events(ObjectNode... events) {
        ArrayNode array = MAPPER.createArrayNode();
        for (ObjectNode event : events) {
            array.add(event);
        }
        return array;
    }

    private static ObjectNode offer(long cursor, String taskId, String... allowedProfiles) {
        ObjectNode event = MAPPER.createObjectNode();
        event.put("cursor", cursor);
        event.put("taskId", taskId);
        event.put("workerId", "w");
        ObjectNode offer = MAPPER.createObjectNode();
        offer.put("attempt", 1);
        for (String allowed : allowedProfiles) {
            offer.withArray("allowedProfileIds").add(allowed);
        }
        event.withObject("entry").withObject("coordinatorFrame").set("offer", offer);
        return event;
    }

    private static ObjectNode closed(long cursor, String taskId) {
        ObjectNode event = MAPPER.createObjectNode();
        event.put("cursor", cursor);
        event.put("taskId", taskId);
        event.put("workerId", "w");
        event.withObject("entry").withObject("coordinatorFrame")
                .putObject("accepted").put("attempt", 1);
        return event;
    }

    private static ObjectNode cancellation(long cursor, String taskId) {
        ObjectNode event = MAPPER.createObjectNode();
        event.put("cursor", cursor);
        event.put("taskId", taskId);
        event.put("workerId", "w");
        event.withObject("entry").withObject("coordinatorFrame")
                .putObject("cancellation").put("attempt", 1);
        return event;
    }

    private static ObjectNode enrichedCandidate(HostBidRouter router,
                                                HostBidRouter.BatchRoutingPlan plan,
                                                AgentProvider provider, String taskId) {
        ObjectNode arguments = MAPPER.createObjectNode().put("taskId", taskId);
        List<AgentTurn.Command> enriched = router.assembleAndEnrich(AgentRole.WORKER,
                plan.promptEvents(), plan,
                List.of(new AgentTurn.Command("delegation-candidate", arguments)),
                provider);
        return enriched.getFirst().arguments();
    }

    private static ObjectNode revision(long cursor, String taskId) {
        ObjectNode event = MAPPER.createObjectNode();
        event.put("cursor", cursor);
        event.put("taskId", taskId);
        event.put("workerId", "w");
        event.withObject("entry").withObject("coordinatorFrame")
                .putObject("revisionRequested").put("attempt", 1);
        return event;
    }

    private static List<Long> cursors(HostBidRouter.BatchRoutingPlan plan) {
        return List.copyOf(plan.promptCursors());
    }

    private static AgentTurn.Command accept(List<AgentTurn.Command> commands, String taskId) {
        return commands.stream()
                .filter(command -> "delegation-accept".equals(command.tool())
                        && taskId.equals(command.arguments().path("taskId").asText()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no accept for " + taskId));
    }

    private static AgentTurn.Command candidate(List<AgentTurn.Command> commands,
                                              String taskId) {
        return commands.stream()
                .filter(command -> "delegation-candidate".equals(command.tool())
                        && taskId.equals(command.arguments().path("taskId").asText()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no candidate for " + taskId));
    }

    /** Answers every offered task with an accept plus a valid candidate, on the selected model. */
    private static final class RecordingProvider implements AgentProvider {
        final List<String> selected = new ArrayList<>();
        String currentModel;

        @Override
        public String name() {
            return "fixture";
        }

        @Override
        public String sessionId() {
            return "fixture-session";
        }

        @Override
        public void selectProfile(ModelProfile profile) {
            selected.add(profile.getProfileId());
            currentModel = profile.getModelId();
        }

        @Override
        public Optional<String> modelUsed() {
            return Optional.ofNullable(currentModel);
        }

        @Override
        public String prompt(String value) {
            try {
                ObjectNode packet = (ObjectNode) MAPPER.readTree(
                        value.substring(value.lastIndexOf("Packet:\n") + 8));
                ArrayNode commands = MAPPER.createArrayNode();
                List<Long> cursors = new ArrayList<>();
                for (JsonNode event : packet.path("events")) {
                    cursors.add(event.path("cursor").asLong());
                    JsonNode offer = event.path("entry").path("coordinatorFrame")
                            .path("offer");
                    if (offer.isObject()) {
                        String taskId = event.path("taskId").asText();
                        int attempt = offer.path("attempt").asInt();
                        commands.add(command("delegation-accept", MAPPER.createObjectNode()
                                .put("taskId", taskId).put("attempt", attempt)));
                        ObjectNode candidate = MAPPER.createObjectNode()
                                .put("attempt", attempt).put("revision", 1)
                                .put("summary", "profile turn fixture");
                        candidate.putArray("evidence").addObject()
                                .put("checkName", "unit-tests")
                                .put("verdict", "CHECK_VERDICT_PASSED")
                                .put("ranAt", "2026-08-12T00:00:00Z")
                                .put("detail", "focused tests pass");
                        candidate.putArray("commits").addObject()
                                .put("repository", "git.rokkon.com/ai-pipestream/protomolt")
                                .put("commit", "a".repeat(40))
                                .put("subject", "agent host profile turn fixture");
                        commands.add(command("delegation-candidate", MAPPER.createObjectNode()
                                .put("taskId", taskId).set("candidate", candidate)));
                    }
                }
                ObjectNode reply = MAPPER.createObjectNode();
                ArrayNode handled = reply.putArray("handledEventCursors");
                cursors.forEach(handled::add);
                reply.set("commands", commands);
                return reply.toString();
            } catch (Exception e) {
                throw new AgentHostException("recording provider could not read packet", e);
            }
        }

        @Override
        public void close() {
        }

        private static ObjectNode command(String tool, ObjectNode arguments) {
            ObjectNode command = MAPPER.createObjectNode();
            command.put("tool", tool);
            command.set("arguments", arguments);
            return command;
        }
    }
}
