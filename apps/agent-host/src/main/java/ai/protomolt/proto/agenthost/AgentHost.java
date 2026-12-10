package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.DeliverableContract;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Long-polls one delegation feed and drives one model session. The cursor advances only after
 * the model acknowledges every relevant event and all validated commands are accepted by MCP.
 */
final class AgentHost implements AutoCloseable {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Set<String> WORKER_PAYLOADS = Set.of(
            "offer", "expired", "cancellation", "revisionRequested", "accepted",
            "taskMessage");
    private static final Set<String> COORDINATOR_PAYLOADS = Set.of(
            "accept", "reject", "progress", "checkpoint", "blocked", "failed",
            "cancelled", "completion", "taskMessage");

    /**
     * @param resetOnTranscriptLoss whether a coordinator that no longer knows this worker
     *     may be rejoined by discarding the local transcript position. Off by default:
     *     resuming against a transcript that is gone would invent continuity. On, it is the
     *     operator stating that the loss is real, which is what a rebuilt coordinator means.
     * @param maxBatchFailures how many consecutive rejected model replies on the same batch
     *     (same saved cursor) {@link #run()} tolerates before it gives up on that batch and
     *     stops the host. Only {@link ModelReplyException} counts toward this limit.
     */
    record Config(AgentRole role, String identity, String model, Path workspace,
                  Duration pollTimeout, int maxEvents, boolean resetOnTranscriptLoss,
                  int maxBatchFailures) {

        /** The default {@code --max-batch-failures}, matching AgentHostMain's own default. */
        private static final int DEFAULT_MAX_BATCH_FAILURES = 6;

        Config {
            if (role == null || identity == null
                    || !isIdentity(identity)
                    || workspace == null || !workspace.isAbsolute()
                    || pollTimeout == null || pollTimeout.isNegative()
                    || pollTimeout.compareTo(Duration.ofSeconds(30)) > 0
                    || maxEvents < 1 || maxEvents > 256
                    || maxBatchFailures < 1) {
                throw new IllegalArgumentException("invalid agent host configuration");
            }
        }

        /**
         * The host identity grammar: 1 to 128 ASCII characters, a letter or digit first,
         * then letters, digits, {@code '.'}, {@code '_'} or {@code '-'}.
         */
        static boolean isIdentity(String identity) {
            int length = identity.length();
            if (length < 1 || length > 128
                    || !HostText.isAsciiLetterOrDigit(identity.charAt(0))) {
                return false;
            }
            for (int i = 1; i < length; i++) {
                char c = identity.charAt(i);
                if (!HostText.isAsciiLetterOrDigit(c) && c != '.' && c != '_' && c != '-') {
                    return false;
                }
            }
            return true;
        }

        /** A configuration that refuses to rejoin across transcript loss. */
        Config(AgentRole role, String identity, String model, Path workspace,
               Duration pollTimeout, int maxEvents) {
            this(role, identity, model, workspace, pollTimeout, maxEvents, false,
                    DEFAULT_MAX_BATCH_FAILURES);
        }

        /** The default {@code maxBatchFailures}. */
        Config(AgentRole role, String identity, String model, Path workspace,
               Duration pollTimeout, int maxEvents, boolean resetOnTranscriptLoss) {
            this(role, identity, model, workspace, pollTimeout, maxEvents,
                    resetOnTranscriptLoss, DEFAULT_MAX_BATCH_FAILURES);
        }
    }

    /** A sleep seam so tests can drive minutes-scale backoff without a real wait. */
    @FunctionalInterface
    interface Sleeper {
        void sleep(Duration duration) throws InterruptedException;
    }

    private static final Sleeper REAL_SLEEPER = Thread::sleep;

    private final Config config;
    private final McpHttpClient mcp;
    private final AgentProvider provider;
    private final AgentHostStateStore states;
    /** The deliverable contracts of the tasks this host was offered, by task id. */
    private final Map<String, DeliverableContract> contracts = new LinkedHashMap<>();
    private final Sleeper sleeper;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean gaveUp = new AtomicBoolean();

    private HostBidRouter bidRouter;
    private AgentHostState state;
    private Consumer<WorkspaceTaskProgress> progressListener = ignored -> { };
    private Consumer<WorkspaceTaskCheckpoint> checkpointListener = ignored -> { };

    AgentHost(Config config, McpHttpClient mcp, AgentProvider provider,
              AgentHostStateStore states, AgentHostState state) {
        this(config, mcp, provider, states, state, REAL_SLEEPER);
    }

    /** Test seam: a caller-supplied {@link Sleeper} replaces the real minutes/seconds wait. */
    AgentHost(Config config, McpHttpClient mcp, AgentProvider provider,
              AgentHostStateStore states, AgentHostState state, Sleeper sleeper) {
        this.config = config;
        this.mcp = mcp;
        this.provider = provider;
        this.states = states;
        this.state = state;
        this.sleeper = sleeper;
        this.bidRouter = new HostBidRouter(HostRoutingConfig.none(), states.path());
        state.contracts().forEach((taskId, json) -> {
            DeliverableContract.Builder contract = DeliverableContract.newBuilder();
            try {
                JsonFormat.parser().merge(json, contract);
                contracts.put(taskId, contract.build());
            } catch (InvalidProtocolBufferException unreadable) {
                // a contract the state file cannot describe is not one this host can use
            }
        });
        provider.deliverableContracts(Map.copyOf(contracts));
        provider.outputSchema(AgentTurn.outputSchema(config.role(), contracts));
        syncProviderSession();
    }

    /** Installs multi-profile registration and host bid routing policy on this worker host. */
    AgentHost withRouting(HostRoutingConfig routingConfig) {
        this.bidRouter = new HostBidRouter(
                java.util.Objects.requireNonNull(routingConfig, "routingConfig"),
                states.path());
        return this;
    }

    /** Registers live progress and checkpoint observers forwarded to sidecar providers. */
    AgentHost withTurnListeners(Consumer<WorkspaceTaskProgress> onProgress,
                                Consumer<WorkspaceTaskCheckpoint> onCheckpoint) {
        this.progressListener = java.util.Objects.requireNonNull(onProgress, "onProgress");
        this.checkpointListener = java.util.Objects.requireNonNull(onCheckpoint, "onCheckpoint");
        return this;
    }

    /** Cancels an active delegated task attempt on the underlying provider by real task identity. */
    boolean cancelActiveTurn(String taskId, int attempt, String reason) {
        return provider.cancelTurn(taskId, attempt, reason);
    }

    /** Registers a worker when necessary, or verifies that its durable stream is still live. */
    void connect() {
        if (config.role() != AgentRole.WORKER) {
            return;
        }
        ObjectNode listed = readTool("delegation-worker-list", MAPPER.createObjectNode());
        JsonNode existing = null;
        for (JsonNode worker : listed.path("workers")) {
            if (config.identity().equals(worker.path("workerId").asText())) {
                existing = worker;
                break;
            }
        }
        if (existing != null && existing.path("admitted").asBoolean()
                && existing.path("connected").asBoolean()) {
            return;
        }
        if (existing == null && state.cursor() > 0) {
            if (!config.resetOnTranscriptLoss()) {
                throw new AgentHostException("coordinator no longer knows worker '"
                        + config.identity() + "'; refusing to guess across transcript loss."
                        + " Rerun with --reset-on-transcript-loss to rejoin from the start,"
                        + " which discards this worker's recorded position");
            }
            // Say exactly what is being dropped. A rejoin that reports nothing looks the
            // same as one that never lost anything, and the difference is a whole
            // transcript.
            System.err.println("agent-host: coordinator no longer knows worker '"
                    + config.identity() + "'; rejoining from the start and discarding the"
                    + " recorded position at cursor " + state.cursor()
                    + (state.pending() == null ? "" : " and one partly executed batch"));
            state = state.withoutTranscriptPosition();
            states.save(state);
        }
        ObjectNode arguments = MAPPER.createObjectNode();
        arguments.put("workerId", config.identity());
        arguments.put("provider", provider.name());
        if (config.model() != null) {
            arguments.put("model", config.model());
        }
        ArrayNode capabilities = arguments.putArray("capabilities");
        capabilities.addObject().put("name", "structured-delegation")
                .put("description", "Consumes event batches and emits validated MCP commands");
        bidRouter.populateRegistration(arguments, provider.name());
        ObjectNode registered = mcp.callTool("delegation-worker-register", arguments);
        if (!registered.path("admitted").asBoolean()) {
            throw new AgentHostException("worker admission was rejected: "
                    + registered.path("reason").asText("no reason supplied"));
        }
    }

    /**
     * Gives the coordinator agent one durable startup turn. The bootstrap is executed once even
     * after a process restart and must produce at least one task offer.
     */
    void bootstrap(String objective) {
        if (config.role() != AgentRole.COORDINATOR) {
            throw new AgentHostException("only a coordinator host accepts a bootstrap objective");
        }
        if (state.pending() != null) {
            executePending();
        }
        if (state.bootstrapped()) {
            return;
        }
        if (objective == null || objective.isBlank()) {
            throw new AgentHostException("bootstrap objective is empty");
        }
        ObjectNode workers = readTool("delegation-worker-list", MAPPER.createObjectNode());
        ObjectNode packet = MAPPER.createObjectNode();
        packet.put("kind", "bootstrap");
        packet.put("objective", objective);
        packet.set("workers", workers.path("workers"));
        AgentTurn turn = prompt(packet, List.of(), null);
        if (turn.commands().stream().noneMatch(
                command -> "delegation-offer".equals(command.tool()))) {
            throw new AgentHostException("coordinator bootstrap must offer at least one task");
        }
        state = state.withPending(new AgentHostState.PendingTurn(
                state.cursor(), List.of(), turn.commands(), 0, true));
        states.save(state);
        executePending();
    }

    /** Polls once and runs the provider turns needed for the relevant events. */
    boolean pollOnce() {
        if (state.pending() != null) {
            // A command remains pending across process and coordinator restarts. Re-establish
            // the worker stream before retrying it so durable-before-visible execution does
            // not depend on the stream that existed when the command was produced.
            connect();
            executePending();
            return true;
        }
        connect();
        ObjectNode arguments = MAPPER.createObjectNode();
        arguments.put("afterCursor", state.cursor());
        arguments.put("timeoutMs", config.pollTimeout().toMillis());
        arguments.put("maxEvents", config.maxEvents());
        ObjectNode watched = readTool("delegation-watch", arguments);
        ArrayNode events = watched.withArray("events");
        if (events.isEmpty()) {
            return false;
        }
        long targetCursor = watched.path("cursor").asLong(state.cursor());
        if (targetCursor <= state.cursor()) {
            throw new AgentHostException("delegation watch cursor did not advance");
        }
        ArrayNode relevant = MAPPER.createArrayNode();
        List<Long> relevantCursors = new ArrayList<>();
        for (JsonNode event : events) {
            if (isRelevant(event)) {
                relevant.add(event);
                relevantCursors.add(event.path("cursor").asLong());
            }
        }
        if (relevant.isEmpty()) {
            state = state.withCursor(targetCursor);
            states.save(state);
            return true;
        }
        noteContracts(relevant);
        List<AgentTurn> turnsForReporting = new ArrayList<>();
        List<AgentTurn.Command> finalCommands = runRoutedTurns(relevant, turnsForReporting);
        state = state.withPending(new AgentHostState.PendingTurn(
                targetCursor, relevantCursors, finalCommands, 0, false));
        states.save(state);
        executePending();
        for (AgentTurn turn : turnsForReporting) {
            reportUnfinishedWork(turn);
        }
        return true;
    }

    /**
     * Runs one provider turn per routing-group plan, selecting each group's profile
     * immediately before its own turn so the model that does a task's work is the
     * profile recorded for that task. Enrichment runs group by group for the same
     * reason: the reported model is captured before the next group switches profile.
     */
    List<AgentTurn.Command> runRoutedTurns(ArrayNode relevantEvents,
                                           List<AgentTurn> turnsForReporting) {
        List<HostBidRouter.BatchRoutingPlan> turns = bidRouter.planBatch(
                config.role(), relevantEvents, provider);
        List<AgentTurn.Command> finalCommands = new ArrayList<>();
        for (HostBidRouter.BatchRoutingPlan turnPlan : turns) {
            if (turnPlan.promptEvents().isEmpty()) {
                finalCommands.addAll(bidRouter.assembleAndEnrich(
                        config.role(), turnPlan.promptEvents(), turnPlan, List.of(), provider));
                continue;
            }
            if (turnPlan.activeProfile() != null) {
                provider.selectProfile(turnPlan.activeProfile());
            }
            propagateCancellations(turnPlan.promptEvents());
            AgentProvider.TurnContext turnContext = extractTurnContext(turnPlan.promptEvents());
            ObjectNode packet = MAPPER.createObjectNode();
            packet.put("kind", "delegation-events");
            packet.put("role", config.role().name().toLowerCase(java.util.Locale.ROOT));
            packet.put("identity", config.identity());
            packet.set("events", HostPromptFormatter.presented(turnPlan.promptEvents()));
            AgentProvider.Usage usageBefore = provider.usage().orElse(null);
            AgentTurn turn = prompt(packet, turnPlan.promptCursors(), turnContext);
            AgentProvider.Usage usageAfter = provider.usage().orElse(null);
            bidRouter.recordTurnUsage(turnPlan.promptEvents(), usageBefore, usageAfter);
            finalCommands.addAll(bidRouter.assembleAndEnrich(
                    config.role(), turnPlan.promptEvents(), turnPlan, turn.commands(),
                    provider));
            turnsForReporting.add(turn);
        }
        return finalCommands;
    }

    private void propagateCancellations(ArrayNode promptEvents) {
        for (JsonNode event : promptEvents) {
            JsonNode cancellation = event.path("entry").path("coordinatorFrame")
                    .path("cancellation");
            if (!cancellation.isObject()) {
                continue;
            }
            String taskId = event.path("taskId").asText("");
            int attempt = cancellation.path("attempt").asInt(0);
            String reason = cancellation.path("reason").asText("cancelled by coordinator");
            if (!taskId.isEmpty() && attempt >= 1) {
                provider.cancelTurn(taskId, attempt, reason);
            }
        }
    }

    private AgentProvider.TurnContext extractTurnContext(ArrayNode promptEvents) {
        String taskId = "";
        int attempt = 1;
        List<String> allowedPaths = List.of();
        CheckpointReference resumeFrom = null;
        for (JsonNode event : promptEvents) {
            String candidateTaskId = event.path("taskId").asText("");
            if (!candidateTaskId.isEmpty()) {
                taskId = candidateTaskId;
            }
            JsonNode coord = event.path("entry").path("coordinatorFrame");
            if (coord.has("offer")) {
                JsonNode offer = coord.path("offer");
                attempt = Math.max(1, offer.path("attempt").asInt(1));
                allowedPaths = readStringArray(offer.path("spec").path("allowedScope"));
                resumeFrom = parseResumeFrom(offer.path("resumeFrom"));
            } else if (coord.has("revisionRequested")) {
                attempt = Math.max(1, coord.path("revisionRequested").path("attempt").asInt(attempt));
            }
        }
        if (taskId.isEmpty()) {
            return null;
        }
        return new AgentProvider.TurnContext(
                taskId, attempt, allowedPaths, List.of(), false, resumeFrom,
                progressListener, checkpointListener);
    }

    private static List<String> readStringArray(JsonNode node) {
        if (!node.isArray() || node.isEmpty()) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        for (JsonNode item : node) {
            out.add(item.asText(""));
        }
        return List.copyOf(out);
    }

    private static CheckpointReference parseResumeFrom(JsonNode node) {
        if (!node.isObject() || node.path("resumeToken").asText("").isEmpty()) {
            return null;
        }
        return CheckpointReference.newBuilder()
                .setAttempt(Math.max(1, node.path("attempt").asInt(1)))
                .setCheckpointSeq(Math.max(1, node.path("checkpointSeq").asInt(1)))
                .setResumeToken(node.path("resumeToken").asText())
                .build();
    }

    /**
     * Reports work this turn took on without finishing. A worker turn runs only when the
     * coordinator sends a frame, and its own frames are filtered out, so a turn that accepts
     * a task and submits no candidate for it leaves the task where nothing can move it: the
     * coordinator waits for the worker and the worker waits for an event that will not
     * arrive unless the coordinator sends one for another reason. Left unreported that is a
     * task which simply stops, indistinguishable from one still being worked on, until the
     * lease expires minutes later with no explanation.
     *
     * <p>This is a report, not a refusal. Accepting now and finishing on a later frame is
     * legitimate when the coordinator has more to say, so the host cannot know the task is
     * doomed and does not pretend to. It states what the model returned and what follows
     * from it, which is the part nobody could see before.
     */
    private void reportUnfinishedWork(AgentTurn turn) {
        if (config.role() != AgentRole.WORKER) {
            return;
        }
        Set<String> accepted = new LinkedHashSet<>();
        Set<String> submitted = new HashSet<>();
        List<String> tools = new ArrayList<>();
        for (AgentTurn.Command command : turn.commands()) {
            tools.add(command.tool());
            String taskId = command.arguments().path("taskId").asText("");
            if (taskId.isEmpty()) {
                continue;
            }
            if (ACCEPT_TOOL.equals(command.tool())) {
                accepted.add(taskId);
            } else if (CANDIDATE_TOOL.equals(command.tool())) {
                submitted.add(taskId);
            }
        }
        accepted.removeAll(submitted);
        for (String taskId : accepted) {
            System.err.println("agent-host: accepted task " + taskId
                    + " and submitted no candidate for it. This turn returned ["
                    + String.join(", ", tools) + "]. A worker turn runs only on a"
                    + " coordinator frame, so unless the coordinator sends another one this"
                    + " task will not progress and its lease will expire unworked.");
        }
    }

    /**
     * Runs until closed, keeping long waits and model turns on one virtual thread.
     *
     * <p>A {@link ModelReplyException} is a rejected model reply, not a transport or MCP
     * failure: retrying the identical batch on a seconds-scale backoff just burns model
     * context on the same bad answer, so consecutive rejections on the same saved cursor
     * back off in minutes instead (1, 2, 4, 8, capped at 15), and after
     * {@code config.maxBatchFailures()} of them the host gives up on that batch entirely,
     * leaving the cursor untouched so a restart re-presents it to an operator or a fixed
     * model. A batch is identified by the cursor the failure left {@link #state} at: a
     * success resets the count, and a failure on a different (advanced) cursor starts a new
     * one. Every other {@link AgentHostException} keeps the original uncapped seconds-scale
     * backoff.
     */
    void run() {
        int failures = 0;
        int batchFailures = 0;
        long batchCursor = -1;
        while (!closed.get()) {
            try {
                pollOnce();
                failures = 0;
                batchFailures = 0;
                batchCursor = -1;
            } catch (ModelReplyException e) {
                if (closed.get()) {
                    return;
                }
                long cursor = state.cursor();
                batchFailures = cursor == batchCursor ? batchFailures + 1 : 1;
                batchCursor = cursor;
                if (batchFailures >= config.maxBatchFailures()) {
                    System.err.println("agent-host: giving up on the batch after cursor "
                            + cursor + " after " + batchFailures
                            + " rejected replies; operator action needed");
                    close();
                    gaveUp.set(true);
                    return;
                }
                long minutes = batchFailures <= 4 ? (1L << (batchFailures - 1)) : 15;
                System.err.println("agent-host: batch after cursor " + cursor + " rejected "
                        + batchFailures + " time(s): " + e.getMessage()
                        + "; next attempt in " + minutes + " minutes");
                try {
                    sleeper.sleep(Duration.ofMinutes(minutes));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            } catch (AgentHostException e) {
                if (closed.get()) {
                    return;
                }
                failures = Math.min(failures + 1, 5);
                System.err.println("agent-host: " + e.getMessage());
                try {
                    sleeper.sleep(Duration.ofSeconds(1L << (failures - 1)));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /** Whether {@link #run()} stopped because a batch exhausted its rejected-reply limit. */
    boolean gaveUp() {
        return gaveUp.get();
    }

    AgentHostState state() {
        return state;
    }

    /** The deliverable contracts this host knows, by task id. */
    Map<String, DeliverableContract> contracts() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(contracts));
    }

    private String promptProvider(String prompt, AgentProvider.TurnContext context) {
        if (context != null) {
            provider.prepareTurn(context);
        }
        return provider.prompt(prompt);
    }

    private AgentTurn prompt(ObjectNode packet, List<Long> expectedCursors,
                             AgentProvider.TurnContext context) {
        String prompt = HostPromptFormatter.promptText(
                config, contracts, packet, expectedCursors, null);
        AgentHostException firstFailure;
        try {
            String response = promptProvider(prompt, context);
            syncProviderSession();
            return parseTurn(response, packet, expectedCursors);
        } catch (AgentHostException e) {
            if (e.getMessage() != null && e.getMessage().contains("(cancelled)")) {
                throw e;
            }
            firstFailure = e;
            syncProviderSession();
        }
        String repair = HostPromptFormatter.promptText(
                config, contracts, packet, expectedCursors, firstFailure.getMessage());
        String response = promptProvider(repair, context);
        syncProviderSession();
        return parseTurn(response, packet, expectedCursors);
    }

    private AgentTurn parseTurn(String response, ObjectNode packet,
                                List<Long> expectedCursors) {
        AgentTurn turn = AgentTurn.parse(response, config.role(), expectedCursors,
                config.identity(), contracts);
        AgentTurnRequirements.validateRequiredActions(config.role(), packet, turn);
        return turn;
    }

    /**
     * Records the deliverable contract of each offer in the batch and forgets the contract
     * of each task the batch closes, persisting the change and handing providers with
     * enforced structured output the schema that now applies.
     */
    private void noteContracts(ArrayNode events) {
        if (config.role() != AgentRole.WORKER) {
            return;
        }
        boolean changed = false;
        for (JsonNode event : events) {
            JsonNode frame = event.path("entry").path("coordinatorFrame");
            String taskId = event.path("taskId").asText();
            JsonNode contract = frame.path("offer").path("spec").path("contract");
            if (contract.isObject()) {
                DeliverableContract.Builder builder = DeliverableContract.newBuilder();
                try {
                    JsonFormat.parser().merge(contract.toString(), builder);
                    contracts.put(taskId, builder.build());
                    changed = true;
                } catch (InvalidProtocolBufferException unreadable) {
                    System.err.println("agent-host: the offer for task " + taskId
                            + " names a deliverable contract this host cannot read: "
                            + unreadable.getMessage());
                }
            } else if (frame.has("offer") && contracts.remove(taskId) != null) {
                changed = true;
            }
            if ((frame.has("accepted") || frame.has("cancellation") || frame.has("expired"))
                    && contracts.remove(taskId) != null) {
                changed = true;
            }
        }
        if (!changed) {
            return;
        }
        Map<String, String> serialized = new LinkedHashMap<>();
        contracts.forEach((taskId, contract) -> {
            try {
                serialized.put(taskId, JsonFormat.printer().omittingInsignificantWhitespace()
                        .print(contract));
            } catch (InvalidProtocolBufferException e) {
                throw new AgentHostException("could not record the contract of task "
                        + taskId, e);
            }
        });
        state = state.withContracts(serialized);
        states.save(state);
        provider.deliverableContracts(Map.copyOf(contracts));
        provider.outputSchema(AgentTurn.outputSchema(config.role(), contracts));
    }

    /** The worker command that takes on a task. */
    private static final String ACCEPT_TOOL = "delegation-accept";
    /** The worker command that submits finished work for review. */
    private static final String CANDIDATE_TOOL = "delegation-candidate";

    private boolean isRelevant(JsonNode event) {
        if (config.role() == AgentRole.WORKER
                && !config.identity().equals(event.path("workerId").asText())) {
            return false;
        }
        JsonNode entry = event.path("entry");
        JsonNode frame = config.role() == AgentRole.WORKER
                ? entry.path("coordinatorFrame") : entry.path("workerFrame");
        if (!frame.isObject()) {
            return false;
        }
        Set<String> payloads = config.role() == AgentRole.WORKER
                ? WORKER_PAYLOADS : COORDINATOR_PAYLOADS;
        for (String payload : payloads) {
            if (frame.has(payload)) {
                return true;
            }
        }
        return false;
    }

    private ObjectNode readTool(String tool, ObjectNode arguments) {
        try {
            return mcp.callTool(tool, arguments);
        } catch (AgentHostException first) {
            mcp.reconnect();
            return mcp.callTool(tool, arguments);
        }
    }

    private void executePending() {
        AgentHostState.PendingTurn pending = state.pending();
        while (pending != null && pending.nextCommand() < pending.commands().size()) {
            AgentTurn.Command command = pending.commands().get(pending.nextCommand());
            if (!"host-ack".equals(command.tool())) {
                mcp.callTool(command.tool(), command.arguments());
            }
            state = state.commandAdvanced();
            states.save(state);
            pending = state.pending();
        }
        if (state.pending() != null) {
            state = state.completePending();
            states.save(state);
        }
    }

    private void syncProviderSession() {
        String sessionId = provider.sessionId();
        if (sessionId != null && !sessionId.isBlank()
                && !sessionId.equals(state.providerSessionId())) {
            state = state.withProviderSession(sessionId);
            states.save(state);
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            provider.close();
            mcp.close();
        }
    }
}
