package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.DeliverableContract;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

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
     *     stops the host. Only {@link ModelReplyException} counts toward this limit. The turns that the
     *     model gets for the objective or for undelivered commands alone have a count of their own with
     *     the same limit.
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

        /** The time by which the host measures a pause that it does not sleep through. */
        default long nanoTime() {
            return System.nanoTime();
        }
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
    /** The feed cursor the batch being worked ends at; task turns watch the feed past it. */
    private long batchCursor;
    /** The undelivered commands that the packets of the current batch hold. */
    private final Set<UndeliveredCommand> told = new HashSet<>();
    /** The turns that the model got for the objective or for undelivered commands, without an event. */
    private final FailedTurns failedTurns;
    private final FeedFrames frames = new FeedFrames(arguments -> readTool("delegation-watch", arguments));
    /** Whether the caller wants one attempt and its result, see {@link #runOnce}. */
    private boolean once;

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
        this.failedTurns = new FailedTurns(sleeper, config.maxBatchFailures());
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

    /** Registers a worker when necessary, or verifies that its durable stream is still live. */
    void connect() {
        if (config.role() != AgentRole.WORKER) {
            return;
        }
        JsonNode existing = listedWorker(readTool("delegation-worker-list", MAPPER.createObjectNode()));
        if (existing.isMissingNode() && state.cursor() > 0 && !frames.idAt(state.cursor()).isEmpty()) {
            // It has the event, so perhaps it was only behind another one and has caught up now.
            existing = listedWorker(readTool("delegation-worker-list", MAPPER.createObjectNode()));
        }
        if (isConnected(existing)) {
            return;
        }
        if (existing.isMissingNode() && state.cursor() > 0) {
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
        register(registration());
    }

    /**
     * Opens this worker's stream again while a turn runs. The arguments are built here, on the
     * host's own thread, because the turn's publisher runs the result. A coordinator that no
     * longer knows the worker has lost the task as well, so there is nothing to rejoin.
     */
    private ActiveTaskTurn.Rejoin rejoinDuringTurn() {
        ObjectNode registration = registration();
        return () -> {
            // Not readTool: a turn tries this again and again, and would open a session each time.
            JsonNode existing = listedWorker(
                    mcp.callTool("delegation-worker-list", MAPPER.createObjectNode()));
            if (existing.isMissingNode()) {
                throw new AgentHostException("coordinator no longer knows worker '"
                        + config.identity() + "'");
            }
            if (isConnected(existing)) {
                return false;
            }
            register(registration);
            return true;
        };
    }

    /** This worker in the coordinator's list of workers, or a missing node. */
    private JsonNode listedWorker(ObjectNode listed) {
        for (JsonNode worker : listed.path("workers")) {
            if (config.identity().equals(worker.path("workerId").asText())) {
                return worker;
            }
        }
        return MissingNode.getInstance();
    }

    private static boolean isConnected(JsonNode worker) {
        return worker.path("admitted").asBoolean() && worker.path("connected").asBoolean();
    }

    private ObjectNode registration() {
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
        return arguments;
    }

    private void register(ObjectNode registration) {
        ObjectNode registered = mcp.callTool("delegation-worker-register", registration);
        if (!registered.path("admitted").asBoolean()) {
            throw new AgentHostException("worker admission was rejected: "
                    + registered.path("reason").asText("no reason supplied"));
        }
    }

    /**
     * Gives the coordinator agent a durable startup turn, which must produce at least one task offer.
     * The bootstrap is done, also after a process restart, once the coordinator has one of the offers.
     * When it refuses all of them, the model gets the objective again together with the refusals, at
     * once after the first time. The next turns, and every turn after an answer without an offer or
     * one that cannot be read, wait and count as {@link #turnFailed} says.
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
        while (!state.bootstrapped() && !closed.get()) {
            awaitNextTurn();
            runBootstrapTurn(objective);
            if (once && !state.bootstrapped()) {
                throw new AgentHostException("the coordinator has no offer for the objective" + waiting());
            }
        }
    }

    /**
     * Makes one attempt at the objective, if there is one, and one poll, for a caller that waits for
     * the result. Nothing is tried again and no turn is counted, because the next start does both.
     *
     * @throws AgentHostException when the objective or a command of a coordinator did not go through.
     *     A worker's model is told of its command with an event, so there that is no failure
     */
    void runOnce(String objective) {
        once = true;
        if (objective != null) {
            bootstrap(objective);
        }
        pollOnce();
        if (config.role() == AgentRole.COORDINATOR && !state.undelivered().isEmpty()) {
            throw new AgentHostException("not everything went through" + waiting());
        }
    }

    private void runBootstrapTurn(String objective) {
        requireTranscript();
        ObjectNode workers = readTool("delegation-worker-list", MAPPER.createObjectNode());
        ObjectNode packet = MAPPER.createObjectNode();
        packet.put("kind", HostPromptFormatter.BOOTSTRAP);
        packet.put("objective", objective);
        packet.set("workers", workers.path("workers"));
        told.clear();
        tellUndelivered(packet, command -> true);
        runTurnWithoutEvents(packet, true);
    }

    /**
     * Tells a coordinator's model of its undelivered commands when no event brings a turn that could.
     * The command may be the very one that would have given the workers something to answer. A worker's
     * model is told with an event: the next one, or with one turn per task the next one of that task.
     */
    private boolean runNoticeTurn() {
        if (config.role() != AgentRole.COORDINATOR || state.undelivered().isEmpty()
                || failedTurns.untilNext().isPositive()) {
            return false;
        }
        told.clear();
        runTurnWithoutEvents(eventsPacket(MAPPER.createArrayNode(), command -> true), false);
        return true;
    }

    private void runTurnWithoutEvents(ObjectNode packet, boolean bootstrap) {
        AgentTurn turn;
        try {
            turn = prompt(packet, List.of(), null);
        } catch (ModelReplyException rejected) {
            if (once) {
                throw new AgentHostException(rejected.getMessage() + waiting(), rejected);
            }
            // Not left to run(): events for others come in between, and there each starts a new count.
            turnFailed(bootstrap, rejected.getMessage() + waiting());
            return;
        }
        state = state.withoutUndelivered(told).withPending(new AgentHostState.PendingTurn(
                state.cursor(), List.of(), turn.commands(), 0, bootstrap, state.cursorFrameId()));
        states.save(state);
        executePending();
    }

    /** Which commands were given up and wait for the model, for a report, or an empty text. */
    private String waiting() {
        List<UndeliveredCommand> commands = state.undelivered();
        return commands.isEmpty() ? "" : "; " + commands.size() + " command(s) were given up, and the model is"
                + " told of them in its next turn, the last one is " + commands.getLast().report();
    }

    /**
     * Counts a turn without events that led to nothing. The next one waits, and after
     * {@code config.maxBatchFailures()} of them the host stops.
     */
    private void turnFailed(boolean bootstrap, String reason) {
        String what = bootstrap ? "the bootstrap objective" : "the commands that were given up";
        Duration pause = failedTurns.add();
        if (failedTurns.areTooMany()) {
            giveUp(what + " after " + failedTurns.count() + " failed turns", reason);
            return;
        }
        System.err.println("agent-host: turn " + failedTurns.count() + " for " + what + " has failed: "
                + reason + "; next one in " + pause.toMinutes() + " minutes");
    }

    private void awaitNextTurn() {
        Duration wait = failedTurns.untilNext();
        if (wait.isZero()) {
            return;
        }
        try {
            sleeper.sleep(wait);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AgentHostException("the bootstrap was interrupted", e);
        }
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
        // Also without events: a feed that starts again brings none until it has passed this cursor.
        requireTranscript();
        ArrayNode events = watched.withArray("events");
        if (events.isEmpty()) {
            return runNoticeTurn();
        }
        long targetCursor = watched.path("cursor").asLong(state.cursor());
        if (targetCursor <= state.cursor()) {
            throw new AgentHostException("delegation watch cursor did not advance");
        }
        ArrayNode relevant = MAPPER.createArrayNode();
        List<Long> relevantCursors = new ArrayList<>();
        String targetFrame = FeedFrames.idOf(events.get(events.size() - 1));
        for (JsonNode event : events) {
            if (isRelevant(event)) {
                relevant.add(event);
                relevantCursors.add(event.path("cursor").asLong());
            }
        }
        if (relevant.isEmpty()) {
            state = state.withCursor(targetCursor, targetFrame);
            states.save(state);
            runNoticeTurn();
            return true;
        }
        noteContracts(relevant);
        batchCursor = targetCursor;
        told.clear();
        List<AgentTurn> turnsForReporting = new ArrayList<>();
        List<AgentTurn.Command> finalCommands = runRoutedTurns(relevant, turnsForReporting);
        state = state.withoutUndelivered(told).withPending(new AgentHostState.PendingTurn(
                targetCursor, relevantCursors, finalCommands, 0, false, targetFrame));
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
        if (provider.taskScopedTurns() && config.role() == AgentRole.WORKER) {
            for (HostBidRouter.BatchRoutingPlan turnPlan : turns) {
                for (HostBidRouter.BatchRoutingPlan taskPlan : TaskTurns.splitByTask(turnPlan)) {
                    runTaskTurn(taskPlan, finalCommands, turnsForReporting);
                }
            }
            return finalCommands;
        }
        for (HostBidRouter.BatchRoutingPlan turnPlan : turns) {
            if (turnPlan.promptEvents().isEmpty()) {
                finalCommands.addAll(bidRouter.assembleAndEnrich(
                        config.role(), turnPlan.promptEvents(), turnPlan, List.of(), provider));
                continue;
            }
            if (turnPlan.activeProfile() != null) {
                provider.selectProfile(turnPlan.activeProfile());
            }
            ObjectNode packet = eventsPacket(turnPlan.promptEvents(), command -> true);
            AgentProvider.Usage usageBefore = provider.usage().orElse(null);
            AgentTurn turn = prompt(packet, turnPlan.promptCursors(), null);
            AgentProvider.Usage usageAfter = provider.usage().orElse(null);
            bidRouter.recordTurnUsage(turnPlan.promptEvents(), usageBefore, usageAfter);
            finalCommands.addAll(bidRouter.assembleAndEnrich(
                    config.role(), turnPlan.promptEvents(), turnPlan, turn.commands(),
                    provider));
            turnsForReporting.add(turn);
        }
        return finalCommands;
    }

    /**
     * Runs one turn for one task attempt on a task-scoped provider (see {@link TaskTurns} and
     * {@link ActiveTaskTurn}). A turn for an attempt the coordinator already closed does not
     * run, and one the coordinator closes while it runs is cancelled; either way the task's
     * events count as handled with no commands, and the closing frame reaches the model on
     * the next batch.
     */
    private void runTaskTurn(HostBidRouter.BatchRoutingPlan taskPlan,
                             List<AgentTurn.Command> finalCommands,
                             List<AgentTurn> turnsForReporting) {
        if (taskPlan.promptEvents().isEmpty()) {
            finalCommands.addAll(bidRouter.assembleAndEnrich(
                    config.role(), taskPlan.promptEvents(), taskPlan, List.of(), provider));
            return;
        }
        TaskTurns.TaskAttempt attempt = TaskTurns.resolve(
                config.identity(), taskPlan.promptEvents(), mcp);
        String closedInBatch = TaskTurns.closingFrame(taskPlan.promptEvents(), attempt);
        if (closedInBatch != null) {
            reportSkipped(attempt, closedInBatch);
            return;
        }
        if (taskPlan.activeProfile() != null) {
            provider.selectProfile(taskPlan.activeProfile());
        }
        try (ActiveTaskTurn active = ActiveTaskTurn.start(config.identity(), attempt, mcp,
                provider, batchCursor, config.pollTimeout(), rejoinDuringTurn())) {
            if (active.closedByCoordinator()) {
                reportSkipped(attempt, active.closingReason());
                return;
            }
            AgentProvider.Usage usageBefore = provider.usage().orElse(null);
            AgentTurn turn;
            try {
                turn = prompt(eventsPacket(taskPlan.promptEvents(),
                        command -> command.concerns(attempt.taskId())), taskPlan.promptCursors(), active);
            } catch (TurnCancelledException cancelled) {
                if (!active.closedByCoordinator()) {
                    throw cancelled;
                }
                told.removeIf(command -> command.concerns(attempt.taskId()));
                reportSkipped(attempt, active.closingReason());
                return;
            }
            AgentProvider.Usage usageAfter = provider.usage().orElse(null);
            bidRouter.recordTurnUsage(taskPlan.promptEvents(), usageBefore, usageAfter);
            finalCommands.addAll(active.withHeldFrames(bidRouter.assembleAndEnrich(
                    config.role(), taskPlan.promptEvents(), taskPlan, turn.commands(), provider)));
            turnsForReporting.add(turn);
        }
    }

    private static void reportSkipped(TaskTurns.TaskAttempt attempt, String closing) {
        System.err.println("agent-host: task " + attempt.taskId() + " attempt "
                + attempt.attempt() + " was closed by the coordinator (" + closing
                + "); its turn does not run and its events are handled without commands");
    }

    private ObjectNode eventsPacket(ArrayNode promptEvents, Predicate<UndeliveredCommand> relevant) {
        ObjectNode packet = MAPPER.createObjectNode();
        packet.put("kind", "delegation-events");
        packet.put("role", config.role().name().toLowerCase(java.util.Locale.ROOT));
        packet.put("identity", config.identity());
        packet.set("events", HostPromptFormatter.presented(promptEvents));
        tellUndelivered(packet, relevant);
        return packet;
    }

    /** Tells the model which of its commands were given up, until it has answered such a packet. */
    private void tellUndelivered(ObjectNode packet, Predicate<UndeliveredCommand> relevant) {
        List<UndeliveredCommand> commands = state.undelivered().stream()
                .filter(relevant).filter(command -> !told.contains(command)).toList();
        if (!commands.isEmpty()) {
            packet.set(HostPromptFormatter.UNDELIVERED, MAPPER.valueToTree(commands));
            told.addAll(commands);
        }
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
     *
     * <p>A turn for undelivered commands alone has the same pauses and limit, but its pauses do not
     * hold up the events, see {@link #turnFailed}.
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
                    giveUp("the batch after cursor " + cursor + " after " + batchFailures
                            + " rejected replies", e.getMessage());
                    return;
                }
                Duration pause = FailedTurns.pauseAfter(batchFailures);
                System.err.println("agent-host: batch after cursor " + cursor + " rejected "
                        + batchFailures + " time(s): " + e.getMessage()
                        + "; next attempt in " + pause.toMinutes() + " minutes");
                try {
                    sleeper.sleep(pause);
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

    /** Stops the host for an operator. A restart begins again with what is in the state file. */
    private void giveUp(String what, String reason) {
        System.err.println("agent-host: giving up on " + what + ": " + reason + "; operator action needed");
        gaveUp.set(true);
        close();
    }

    /** Whether the host stopped because its model exhausted the limit of failed turns. */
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

    private String promptProvider(String prompt, ActiveTaskTurn active, List<Long> cursors, boolean repair) {
        if (active != null) {
            provider.prepareTurn(active.context(cursors.getFirst(), repair));
        }
        return provider.prompt(prompt);
    }

    private AgentTurn prompt(ObjectNode packet, List<Long> expectedCursors,
                             ActiveTaskTurn active) {
        String prompt = HostPromptFormatter.promptText(
                config, contracts, packet, expectedCursors, null);
        AgentHostException firstFailure;
        try {
            String response = promptProvider(prompt, active, expectedCursors, false);
            syncProviderSession();
            return parseTurn(response, packet, expectedCursors);
        } catch (TurnCancelledException cancelled) {
            // A cancelled attempt is not repaired with a second prompt.
            throw cancelled;
        } catch (AgentHostException e) {
            firstFailure = e;
            syncProviderSession();
        }
        String repair = HostPromptFormatter.promptText(
                config, contracts, packet, expectedCursors, firstFailure.getMessage());
        String response = promptProvider(repair, active, expectedCursors, true);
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
        } catch (ThrottledException usedUp) {
            throw usedUp;
        } catch (AgentHostException first) {
            mcp.reconnect();
            return mcp.callTool(tool, arguments);
        }
    }

    private void executePending() {
        AgentHostState.PendingTurn pending = state.pending();
        while (pending != null && pending.nextCommand() < pending.commands().size()) {
            AgentTurn.Command command = pending.commands().get(pending.nextCommand());
            UndeliveredCommand givenUp = "host-ack".equals(command.tool())
                    ? null : execute(command, pending);
            // One write for both, so a restart neither forgets the command nor reports it twice.
            state = givenUp == null ? state.commandAdvanced() : state.commandGivenUp(givenUp);
            states.save(state);
            pending = state.pending();
        }
        AgentHostState.PendingTurn done = state.pending();
        if (done == null) {
            return;
        }
        boolean bootstrapped = state.bootstrapped();
        state = state.completePending();
        states.save(state);
        if (state.undelivered().isEmpty() || state.bootstrapped() && !bootstrapped) {
            failedTurns.reset();
        } else if (!done.eventCursors().isEmpty()) {
            // The model corrected what it was told of, and something else was refused.
            if (state.undelivered().stream().noneMatch(now -> told.stream().anyMatch(now::repeats))) {
                failedTurns.reset();
            }
        } else if (!told.isEmpty() && !once) {
            turnFailed(done.bootstrap(), "refused again: " + state.undelivered().getLast().report());
        }
    }

    /**
     * Runs one command of the saved batch, and returns it when it was given up. That happens only
     * when a coordinator that still holds the events it answers says that it can never take it
     * ({@link ToolRefusedException#refusesForGood()}). Every other command that fails stays in the
     * batch and is tried again, and later commands and events wait for it.
     *
     * <p>A command that was given up is reported and kept in a file, and the model is told with its
     * next batch.
     */
    private UndeliveredCommand execute(AgentTurn.Command command, AgentHostState.PendingTurn batch) {
        try {
            mcp.callTool(command.tool(), command.arguments());
            return null;
        } catch (ToolRefusedException refused) {
            if (!refused.refusesForGood()) {
                throw refused;
            }
            requireSameTranscript(batch, refused);
            Path file = states.keep(batch, refused);
            System.err.println("agent-host: " + UndeliveredCommand.name(command)
                    + " was given up and is not tried again ("
                    + refused.code() + "): " + refused.getMessage() + ". An earlier try may have gone"
                    + " through. The command is kept in " + file);
            return UndeliveredCommand.of(command, refused, file);
        }
    }

    /**
     * Refuses to give a command up on the word of a coordinator that lost the transcript the
     * command answers, or its end: it knows less about the task than the model did, and it can take
     * the command once the transcript is back. An operator who says that the loss is real ends the
     * wait.
     */
    private void requireSameTranscript(AgentHostState.PendingTurn batch, ToolRefusedException refused) {
        if (batch.targetCursor() == 0 || config.resetOnTranscriptLoss()) {
            return;
        }
        if (!FeedFrames.isSame(batch.targetFrameId(), frames.idAt(batch.targetCursor()))) {
            throw new AgentHostException(refused.getMessage() + "; the coordinator does not have event "
                    + batch.targetCursor() + ", which this command answers, so the command waits for"
                    + " the transcript. Rerun with --reset-on-transcript-loss if the transcript is lost",
                    refused);
        }
    }

    /**
     * Refuses to go on with a coordinator that does not have the event up to which this host has read
     * the feed. It has lost the transcript or its end, or it has not seen yet what another
     * coordinator stored. What the model would answer now rests on the old transcript, and the later
     * check of its commands would find the events of the new one. An operator who says that the loss
     * is real ends the wait.
     */
    private void requireTranscript() {
        if (state.cursor() == 0) {
            return;
        }
        String there = frames.idAt(state.cursor());
        if (!config.resetOnTranscriptLoss() && !FeedFrames.isSame(state.cursorFrameId(), there)) {
            throw new AgentHostException("the coordinator does not have event " + state.cursor()
                    + ", up to which this host has read the feed, so the host waits for the transcript."
                    + " Rerun with --reset-on-transcript-loss if the transcript is lost" + waiting());
        }
        // An older host kept no id, or the loss is real and the host goes on without the old frame. A
        // feed that is still shorter has none in its place, and the next start must not ask again.
        String known = there.isEmpty() ? FeedFrames.LOST : there;
        if (!known.equals(state.cursorFrameId())) {
            state = state.withCursor(state.cursor(), known);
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
