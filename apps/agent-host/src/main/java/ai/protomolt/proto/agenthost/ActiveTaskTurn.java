package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Supervises one running task-scoped turn on the worker's coordinator session.
 *
 * <p>Progress and checkpoints the provider streams while the turn runs are published as
 * {@code delegation-progress} and {@code delegation-checkpoint} calls, in order, each with a
 * deterministic idempotency key, so a retried publication cannot record a frame twice. Once one
 * of them is not recorded, the turn publishes no further frame and fails, so that its retry
 * records the missing frame and the later ones in order. Only a leased attempt (this worker's
 * accept already recorded) can take them; for an attempt this turn is still deciding to accept,
 * they are held and returned as commands placed right after the turn's own accept, so the
 * pending-command log publishes them durably and in order.
 *
 * <p>A watcher long-polls the coordinator's feed past the batch for a cancellation or expiry
 * of this attempt and delivers it to the provider while the turn runs, retrying until the
 * provider confirms or the turn ends, because the turn's thread is blocked inside the
 * provider and the main loop only sees the frame after the turn. The watcher has its own MCP
 * session so its long poll never holds up a publication.
 */
final class ActiveTaskTurn implements AutoCloseable {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Duration CANCEL_RETRY = Duration.ofMillis(200);
    private static final Duration WATCH_RETRY = Duration.ofSeconds(1);
    private static final int WATCH_MAX_EVENTS = 64;

    private final String workerId;
    private final TaskTurns.TaskAttempt attempt;
    private final McpHttpClient mcp;
    private final AgentProvider provider;
    private final Duration pollTimeout;
    private final ExecutorService publisher = Executors.newSingleThreadExecutor(
            Thread.ofVirtual().name("agent-host-turn-publisher").factory());
    private final List<AgentTurn.Command> held = new ArrayList<>();
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final AtomicBoolean closedByCoordinator = new AtomicBoolean();
    /** Why a frame of this turn was not recorded; no later frame is published once it is set. */
    private final AtomicReference<AgentHostException> publicationFailure = new AtomicReference<>();
    private volatile String closingReason = "";

    private ActiveTaskTurn(String workerId, TaskTurns.TaskAttempt attempt, McpHttpClient mcp,
                           AgentProvider provider, Duration pollTimeout) {
        this.workerId = workerId;
        this.attempt = attempt;
        this.mcp = mcp;
        this.provider = provider;
        this.pollTimeout = pollTimeout;
    }

    /**
     * Starts supervising {@code attempt}. Reads the feed after {@code afterCursor} once without
     * waiting; when the attempt is already cancelled or expired there the turn should not run
     * ({@link #closedByCoordinator()}), otherwise a watcher keeps polling while it does.
     */
    static ActiveTaskTurn start(String workerId, TaskTurns.TaskAttempt attempt, McpHttpClient mcp,
                                AgentProvider provider, long afterCursor, Duration pollTimeout) {
        ActiveTaskTurn turn = new ActiveTaskTurn(workerId, attempt, mcp, provider, pollTimeout);
        McpHttpClient watcher = mcp.fork();
        long next;
        try {
            next = turn.scan(watcher, afterCursor, Duration.ZERO);
        } catch (RuntimeException e) {
            watcher.close();
            turn.publisher.close();
            throw e;
        }
        if (turn.closedByCoordinator.get()) {
            watcher.close();
            return turn;
        }
        long from = next;
        Thread.ofVirtual().name("agent-host-cancellation-watch").start(() -> turn.watch(watcher, from));
        return turn;
    }

    /** Whether the coordinator cancelled or expired this attempt before or during the turn. */
    boolean closedByCoordinator() {
        return closedByCoordinator.get();
    }

    /** Why the coordinator closed the attempt, once {@link #closedByCoordinator()} is true. */
    String closingReason() {
        return closingReason;
    }

    /**
     * The context of one execution call. Its frames are identified by the first event, which
     * stays fixed when the host replays a turn with a longer feed batch, by the prompt phase,
     * and by what the call has streamed so far. A replay that streams the same frames is
     * therefore recorded once, and a retry that streams others records its own.
     */
    AgentProvider.TurnContext context(long firstCursor, boolean repair) {
        Execution execution = new Execution(firstCursor + (repair ? ":repair" : ":initial"));
        return new AgentProvider.TurnContext(
                attempt.taskId(), attempt.attempt(), attempt.allowedPaths(), List.of(), false,
                attempt.resumeFrom(), frame -> progress(execution, frame), frame -> checkpoint(execution, frame));
    }

    /** Publishes, or holds, one progress frame the provider streamed. */
    private void progress(Execution execution, WorkspaceTaskProgress progress) {
        ObjectNode arguments = base().put("message", progress.getMessage());
        execution.identify(arguments, "progress", progress.getProgressSeq());
        submit(new AgentTurn.Command("delegation-progress", arguments));
    }

    /** Publishes, or holds, one checkpoint the provider streamed. */
    private void checkpoint(Execution execution, WorkspaceTaskCheckpoint checkpoint) {
        ObjectNode arguments = base().put("resumeToken", checkpoint.getResumeToken());
        if (!checkpoint.getNote().isEmpty()) {
            arguments.put("note", checkpoint.getNote());
        }
        if (checkpoint.hasState()) {
            try {
                arguments.set("state", MAPPER.readTree(JsonFormat.printer().print(checkpoint.getState())));
            } catch (InvalidProtocolBufferException | JsonProcessingException e) {
                throw new AgentHostException("could not encode the state artifact of checkpoint "
                        + checkpoint.getCheckpointSeq() + " for task " + attempt.taskId(), e);
            }
        }
        execution.identify(arguments, "checkpoint", checkpoint.getCheckpointSeq());
        submit(new AgentTurn.Command("delegation-checkpoint", arguments));
    }

    /**
     * The turn's commands with the held progress and checkpoints placed right after its accept
     * of this attempt. Held frames of an attempt the turn did not accept have no lease to
     * belong to, so this method refuses rather than dropping them.
     */
    List<AgentTurn.Command> withHeldFrames(List<AgentTurn.Command> commands) {
        List<AgentTurn.Command> frames;
        synchronized (held) {
            frames = List.copyOf(held);
        }
        if (frames.isEmpty()) {
            return commands;
        }
        List<AgentTurn.Command> out = new ArrayList<>(commands.size() + frames.size());
        boolean placed = false;
        for (AgentTurn.Command command : commands) {
            out.add(command);
            if (!placed && "delegation-accept".equals(command.tool())
                    && attempt.taskId().equals(command.arguments().path("taskId").asText())
                    && command.arguments().path("attempt").asInt() == attempt.attempt()) {
                out.addAll(frames);
                placed = true;
            }
        }
        if (!placed) {
            throw new AgentHostException("task " + attempt.taskId() + " attempt "
                    + attempt.attempt() + " streamed " + frames.size() + " progress or checkpoint"
                    + " frame(s), but the turn did not accept the attempt, so there is no lease to"
                    + " record them on");
        }
        return List.copyOf(out);
    }

    /** Stops the watcher, waits until every live publication has finished, and surfaces a refusal. */
    @Override
    public void close() {
        stopped.countDown();
        publisher.close();
        AgentHostException failure = publicationFailure.get();
        if (failure != null) {
            throw failure;
        }
    }

    private ObjectNode base() {
        return MAPPER.createObjectNode()
                .put("workerId", workerId)
                .put("taskId", attempt.taskId())
                .put("attempt", attempt.attempt());
    }

    /**
     * Names the frames of one execution call. Each name digests the request and every earlier
     * frame of its kind in the call, so a call that repeats a later checkpoint after a
     * different earlier one still records it. A call whose frames open exactly as an earlier
     * call's did is answered from the records of that call, for as long as they stay the same.
     */
    private final class Execution {
        private final Map<String, String> digests = new HashMap<>();
        private final String seed;

        Execution(String seed) {
            this.seed = seed;
        }

        synchronized void identify(ObjectNode arguments, String kind, int seq) {
            String digest = sha256(digests.getOrDefault(kind, seed) + "\n" + arguments);
            digests.put(kind, digest);
            // Half the digest keeps the key inside the coordinator's 128 characters.
            arguments.put("idempotencyKey", "sidecar:" + attempt.taskId() + ":" + attempt.attempt()
                    + ":" + kind + ":" + seq + ":" + digest.substring(0, 32));
        }
    }

    private static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    private void submit(AgentTurn.Command command) {
        if (!attempt.leased()) {
            synchronized (held) {
                held.add(command);
            }
            return;
        }
        publisher.execute(() -> {
            if (publicationFailure.get() != null) {
                // Recorded now, this frame would come before the lost one that the retry records,
                // and a re-offer would resume from the older checkpoint.
                return;
            }
            try {
                mcp.callTool(command.tool(), command.arguments());
            } catch (AgentHostException refused) {
                publicationFailure.set(new AgentHostException(
                        command.tool() + " for task " + attempt.taskId() + " attempt "
                                + attempt.attempt() + " was not recorded, and no later frame of"
                                + " the turn was sent: " + refused.getMessage(),
                        refused));
            }
        });
    }

    private void watch(McpHttpClient watcher, long afterCursor) {
        long after = afterCursor;
        try {
            while (stopped.getCount() != 0 && !closedByCoordinator.get()) {
                try {
                    after = scan(watcher, after, pollTimeout);
                } catch (AgentHostException e) {
                    if (stopped.getCount() == 0) {
                        return;
                    }
                    System.err.println("agent-host: the cancellation watch for task "
                            + attempt.taskId() + " failed: " + e.getMessage() + "; retrying");
                    if (stopped.await(WATCH_RETRY.toMillis(), TimeUnit.MILLISECONDS)) {
                        return;
                    }
                    watcher.reconnect();
                }
            }
            if (closedByCoordinator.get()) {
                deliverCancellation();
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            watcher.close();
        }
    }

    /** Reads one feed slice after {@code after}; returns the cursor to continue from. */
    private long scan(McpHttpClient watcher, long after, Duration timeout) {
        ObjectNode watched = watcher.callTool("delegation-watch", MAPPER.createObjectNode()
                .put("afterCursor", after)
                .put("timeoutMs", timeout.toMillis())
                .put("maxEvents", WATCH_MAX_EVENTS));
        for (JsonNode event : watched.path("events")) {
            if (!attempt.taskId().equals(event.path("taskId").asText())
                    || !workerId.equals(event.path("workerId").asText())) {
                continue;
            }
            JsonNode frame = event.path("entry").path("coordinatorFrame");
            for (String payload : List.of("cancellation", "expired")) {
                JsonNode closing = frame.path(payload);
                if (closing.isObject() && closing.path("attempt").asInt() == attempt.attempt()) {
                    closingReason = payload + ": " + closing.path("reason").asText("");
                    closedByCoordinator.set(true);
                    return after;
                }
            }
        }
        long next = watched.path("cursor").asLong(after);
        return Math.max(next, after);
    }

    private void deliverCancellation() throws InterruptedException {
        String reason = "coordinator " + closingReason;
        while (stopped.getCount() != 0) {
            try {
                if (provider.cancelTurn(attempt.taskId(), attempt.attempt(), reason)) {
                    return;
                }
            } catch (AgentHostException e) {
                System.err.println("agent-host: could not deliver the cancellation of task "
                        + attempt.taskId() + " attempt " + attempt.attempt() + ": "
                        + e.getMessage() + "; retrying");
            }
            // The provider may not have started the attempt yet; it is cancelled as soon as
            // it has, or the turn ends first.
            if (stopped.await(CANCEL_RETRY.toMillis(), TimeUnit.MILLISECONDS)) {
                return;
            }
        }
    }
}
