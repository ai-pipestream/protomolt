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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Supervises one running task-scoped turn on the worker's coordinator session.
 *
 * <p>Progress and checkpoints the provider streams while the turn runs are published as
 * {@code delegation-progress} and {@code delegation-checkpoint} calls, in order, each with a
 * deterministic idempotency key, so a retried publication cannot record a frame twice. A
 * {@link FramePublisher} sends them and keeps trying while the turn runs, because the lease can
 * end before the turn does, and an attempt without a checkpoint is not offered again. A frame
 * that is not recorded in the end fails the turn. Only a leased attempt (this worker's accept
 * already recorded) can take them; for an attempt this turn is still deciding to accept, they
 * are held and returned as commands placed right after the turn's own accept, so the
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

    /** How many new streams in a row may be closed before the attempt counts as closed. */
    private static final int MAX_LOST_STREAMS = 5;

    /** The coordinator's error codes for a stream that it has closed, and for one it has forgotten. */
    private static final String WORKER_STREAM_FAILED = "worker-stream-failed";
    private static final String UNKNOWN_WORKER = "unknown-worker";

    private final String workerId;
    private final TaskTurns.TaskAttempt attempt;
    private final McpHttpClient mcp;
    private final AgentProvider provider;
    private final Duration pollTimeout;
    private final Rejoin rejoin;
    private final Duration betweenStreams;
    private final FramePublisher publisher;
    private final List<AgentTurn.Command> held = new ArrayList<>();
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final AtomicBoolean closedByCoordinator = new AtomicBoolean();
    private volatile String closingReason = "";
    /** How many streams were opened for a frame and closed by it since the last recorded frame. */
    private int lostStreams;
    /** When a frame last closed the stream that was opened for it, by its tool. */
    private final Map<String, Long> streamLostAt = new HashMap<>();

    /** Opens the worker's coordinator stream again after it was closed or forgotten. */
    @FunctionalInterface
    interface Rejoin {

        /** Returns whether it opened a stream; false when the worker is connected already. */
        boolean open();
    }

    private ActiveTaskTurn(String workerId, TaskTurns.TaskAttempt attempt, McpHttpClient mcp,
                           AgentProvider provider, Duration pollTimeout, Rejoin rejoin,
                           Duration betweenStreams) {
        this.workerId = workerId;
        this.attempt = attempt;
        this.mcp = mcp;
        this.provider = provider;
        this.pollTimeout = pollTimeout;
        this.rejoin = rejoin;
        this.betweenStreams = betweenStreams;
        this.publisher = new FramePublisher(
                "task " + attempt.taskId() + " attempt " + attempt.attempt(), this::record);
    }

    /**
     * Starts supervising {@code attempt}. Reads the feed after {@code afterCursor} once without
     * waiting; when the attempt is already cancelled or expired there the turn should not run
     * ({@link #closedByCoordinator()}), otherwise a watcher keeps polling while it does.
     */
    static ActiveTaskTurn start(String workerId, TaskTurns.TaskAttempt attempt, McpHttpClient mcp,
                                AgentProvider provider, long afterCursor, Duration pollTimeout,
                                Rejoin rejoin) {
        return start(workerId, attempt, mcp, provider, afterCursor, pollTimeout, rejoin,
                FramePublisher.Pauses.DEFAULT.longest());
    }

    /** Starts supervising with another pause between new streams, see {@link #record}. */
    static ActiveTaskTurn start(String workerId, TaskTurns.TaskAttempt attempt, McpHttpClient mcp,
                                AgentProvider provider, long afterCursor, Duration pollTimeout,
                                Rejoin rejoin, Duration betweenStreams) {
        ActiveTaskTurn turn = new ActiveTaskTurn(
                workerId, attempt, mcp, provider, pollTimeout, rejoin, betweenStreams);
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
        AgentTurn.Command command = new AgentTurn.Command("delegation-progress", arguments);
        if (!hold(command)) {
            publisher.offerNote(command);
        }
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
        AgentTurn.Command command = new AgentTurn.Command("delegation-checkpoint", arguments);
        if (!hold(command)) {
            publisher.offerCheckpoint(command);
        }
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

    /** Stops the watcher, sends the frames that still wait, and fails if one was not recorded. */
    @Override
    public void close() {
        stopped.countDown();
        publisher.close();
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

    /** Holds a frame of an attempt that is not leased yet; false when it can be published now. */
    private boolean hold(AgentTurn.Command command) {
        if (attempt.leased()) {
            return false;
        }
        synchronized (held) {
            held.add(command);
        }
        return true;
    }

    /**
     * Records one frame, as {@link FramePublisher.Sender} asks for it, on a new stream when the
     * worker's stream is gone. The coordinator closes the stream when it takes no frame of the
     * attempt any more, while it judges the worker's candidate, and also when it cannot save a
     * frame, and its answer is the same each time. So the frame waits like any other, but once
     * {@link #MAX_LOST_STREAMS} new streams in a row were closed by the frame they were opened for,
     * the attempt counts as closed. The coordinator writes every stream into its transcript, which
     * has a limited number of entries, so the turn must not go on opening them.
     *
     * <p>A coordinator that cannot save may need some seconds, and frames that come quickly would
     * use up all new streams before that. So after a stream that was closed this way, a frame of the
     * same kind opens the next one only {@link #betweenStreams} later. A note must not keep a
     * checkpoint waiting, so each kind has a pause of its own, and at the end of the turn there is
     * none.
     */
    private void record(AgentTurn.Command command) {
        try {
            mcp.callTool(command.tool(), command.arguments());
        } catch (ToolRefusedException refused) {
            boolean streamGone = WORKER_STREAM_FAILED.equals(refused.code())
                    || UNKNOWN_WORKER.equals(refused.code());
            if (!streamGone || !reopened(command, refused)) {
                throw refused;
            }
            recordOnNewStream(command);
        }
        lostStreams = 0;
    }

    private void recordOnNewStream(AgentTurn.Command command) {
        try {
            mcp.callTool(command.tool(), command.arguments());
        } catch (ToolRefusedException refused) {
            if (WORKER_STREAM_FAILED.equals(refused.code())) {
                streamLostAt.put(command.tool(), System.nanoTime());
                if (++lostStreams == MAX_LOST_STREAMS) {
                    publisher.attemptClosed();
                }
            }
            throw refused;
        }
    }

    /** Opens a new stream, unless there is one already, it is too soon, or the attempt is over. */
    private boolean reopened(AgentTurn.Command command, ToolRefusedException refused) {
        Long lostAt = streamLostAt.get(command.tool());
        boolean tooSoon = lostAt != null && stopped.getCount() != 0
                && System.nanoTime() - lostAt < betweenStreams.toNanos();
        if (tooSoon || closedByCoordinator.get() || lostStreams == MAX_LOST_STREAMS) {
            return false;
        }
        try {
            return rejoin.open();
        } catch (ThrottledException throttled) {
            throw throttled;
        } catch (AgentHostException failed) {
            // A refused registration is not a refusal of the frame.
            AgentHostException lost = new AgentHostException(refused.getMessage()
                    + "; the worker could not register again: " + failed.getMessage(), failed);
            lost.addSuppressed(refused);
            throw lost;
        }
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
                    Duration pause = e instanceof ThrottledException
                            ? FramePublisher.Pauses.DEFAULT.longest() : WATCH_RETRY;
                    if (stopped.await(pause.toMillis(), TimeUnit.MILLISECONDS)) {
                        return;
                    }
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
                    publisher.attemptClosed();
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
