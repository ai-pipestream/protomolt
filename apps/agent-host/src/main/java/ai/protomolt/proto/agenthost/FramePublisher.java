package ai.protomolt.proto.agenthost;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Sends the progress notes and checkpoints of one turn to the coordinator, in order, on a thread
 * of its own. {@link #offer} never waits for the coordinator.
 *
 * <p>A frame that does not get through is sent again, with pauses that grow up to a limit, until it
 * is recorded, the coordinator refuses it ({@link ToolRefusedException}), or the turn is over.
 * Once the turn has ended there are no more pauses, and a frame that fails for the second time is
 * given up. Once the coordinator has closed the attempt, the first failure is enough.
 *
 * <p>A task that is offered again resumes from the checkpoint recorded last. So no checkpoint may
 * be recorded while an earlier one is missing, because a retry of the turn would then record the
 * earlier one last:
 * <ul>
 *   <li>every later frame waits behind a checkpoint that did not get through;</li>
 *   <li>after a checkpoint that was refused or given up, no later checkpoint is sent.</li>
 * </ul>
 * A progress note does not decide where a task resumes. One that did not get through holds back
 * later notes only, and one that was refused holds back nothing.
 *
 * <p>Any frame that was not recorded fails the turn on {@link #close()}.
 */
final class FramePublisher implements AutoCloseable {

    static final Duration FIRST_PAUSE = Duration.ofMillis(200);
    static final Duration LONGEST_PAUSE = Duration.ofSeconds(5);
    /**
     * How much of one kind of frame may wait, in characters of its arguments: about 2,000 notes of
     * the longest kind, or 20,000 short ones. Notes and checkpoints do not share it, so notes
     * cannot crowd out a checkpoint.
     */
    static final long MAX_WAITING_CHARS = 8L << 20;

    /** Sends one frame and returns once it is recorded. */
    @FunctionalInterface
    interface Sender {

        /**
         * Sends {@code frame}. The same frame can come again, with the same idempotency key.
         *
         * @throws ToolRefusedException when the coordinator refuses the frame for good; any other
         *     exception means that it did not get through
         */
        void send(AgentTurn.Command frame);
    }

    private record Frame(long order, AgentTurn.Command command, int chars) {
    }

    /** The frames of one kind that wait to be sent. Guarded by {@link #lock}. */
    private static final class Lane {
        private final String kind;
        private final Deque<Frame> waiting = new ArrayDeque<>();
        private long waitingChars;
        /** How often the first waiting frame did not get through, and when it is due again. */
        private int losses;
        private long dueAt;
        /** Whether frames offered from now on are dropped. */
        private boolean closed;
        private int unrecorded;
        private AgentHostException failure;

        Lane(String kind) {
            this.kind = kind;
        }

        void removeFirst() {
            waitingChars -= waiting.removeFirst().chars();
            losses = 0;
        }

        void dropWaiting() {
            unrecorded += waiting.size();
            waiting.clear();
            waitingChars = 0;
            losses = 0;
            closed = true;
        }
    }

    private final String attempt;
    private final Sender sender;
    private final Duration firstPause;
    private final Duration longestPause;
    private final long maxWaitingChars;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private final Lane notes = new Lane("progress note");
    private final Lane checkpoints = new Lane("checkpoint");
    private final ExecutorService thread = Executors.newSingleThreadExecutor(
            Thread.ofVirtual().name("agent-host-turn-publisher").factory());
    private long offered;
    private boolean turnEnded;
    private boolean attemptClosed;

    /** @param attempt names the task attempt in messages, such as {@code task 7 attempt 1} */
    FramePublisher(String attempt, Sender sender) {
        this(attempt, sender, FIRST_PAUSE, LONGEST_PAUSE, MAX_WAITING_CHARS);
    }

    FramePublisher(String attempt, Sender sender, Duration firstPause, Duration longestPause,
                   long maxWaitingChars) {
        this.attempt = attempt;
        this.sender = sender;
        this.firstPause = firstPause;
        this.longestPause = longestPause;
        this.maxWaitingChars = maxWaitingChars;
        thread.execute(this::publish);
    }

    void offerNote(AgentTurn.Command note) {
        offer(notes, note);
    }

    void offerCheckpoint(AgentTurn.Command checkpoint) {
        offer(checkpoints, checkpoint);
    }

    private void offer(Lane lane, AgentTurn.Command command) {
        int chars = command.arguments().toString().length();
        lock.lock();
        try {
            if (turnEnded) {
                throw new AgentHostException(command.tool() + " for " + attempt
                        + " came after its turn had ended");
            }
            if (lane.closed) {
                lane.unrecorded++;
                return;
            }
            if (!lane.waiting.isEmpty() && lane.waitingChars + chars > maxWaitingChars) {
                lane.unrecorded++;
                // A later checkpoint must not be recorded without this one.
                lane.closed = lane == checkpoints;
                fail(lane, command, new AgentHostException(lane.waiting.size() + " " + lane.kind
                        + "(s) already wait to be sent, and there is no room for more"));
                return;
            }
            lane.waiting.addLast(new Frame(offered++, command, chars));
            lane.waitingChars += chars;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** The coordinator closed the attempt, so waiting for a better moment is over. */
    void attemptClosed() {
        lock.lock();
        try {
            attemptClosed = true;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Ends the turn: sends what still waits, without pauses, and fails when any frame of the turn
     * was not recorded.
     */
    @Override
    public void close() {
        lock.lock();
        try {
            turnEnded = true;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        thread.close();
        AgentHostException failure = failure();
        if (failure != null) {
            throw failure;
        }
    }

    private void publish() {
        try {
            Lane lane;
            while ((lane = awaitDueLane()) != null) {
                Frame frame = first(lane);
                try {
                    sender.send(frame.command());
                    recorded(lane);
                } catch (ToolRefusedException refused) {
                    refused(lane, frame.command(), refused);
                } catch (RuntimeException lost) {
                    lost(lane, frame.command(), lost);
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            abandon(interrupted);
        } catch (Error broken) {
            abandon(broken);
            throw broken;
        }
    }

    /** Waits for a frame to be due; null when the turn has ended and nothing waits any more. */
    private Lane awaitDueLane() throws InterruptedException {
        lock.lock();
        try {
            while (true) {
                Lane next = nextLane();
                if (next == null) {
                    if (turnEnded) {
                        return null;
                    }
                    changed.await();
                    continue;
                }
                long wait = next.losses == 0 || turnEnded || attemptClosed
                        ? 0 : next.dueAt - System.nanoTime();
                if (wait <= 0) {
                    return next;
                }
                changed.awaitNanos(wait);
            }
        } finally {
            lock.unlock();
        }
    }

    /** The kind whose first frame goes next, now or when it is due again. */
    private Lane nextLane() {
        if (notes.waiting.isEmpty() || checkpoints.waiting.isEmpty()) {
            return !notes.waiting.isEmpty() ? notes : !checkpoints.waiting.isEmpty() ? checkpoints : null;
        }
        if (notes.losses == 0) {
            return notes.waiting.getFirst().order() < checkpoints.waiting.getFirst().order()
                    ? notes : checkpoints;
        }
        return checkpoints.losses == 0 || checkpoints.dueAt - notes.dueAt < 0 ? checkpoints : notes;
    }

    private Frame first(Lane lane) {
        lock.lock();
        try {
            return lane.waiting.getFirst();
        } finally {
            lock.unlock();
        }
    }

    private void recorded(Lane lane) {
        lock.lock();
        try {
            lane.removeFirst();
        } finally {
            lock.unlock();
        }
    }

    private void refused(Lane lane, AgentTurn.Command command, ToolRefusedException refused) {
        lock.lock();
        try {
            lane.removeFirst();
            lane.unrecorded++;
            if (lane == checkpoints || attemptClosed) {
                lane.dropWaiting();
            }
            fail(lane, command, refused);
        } finally {
            lock.unlock();
        }
    }

    private void lost(Lane lane, AgentTurn.Command command, RuntimeException lost) {
        lock.lock();
        try {
            lane.losses++;
            if (attemptClosed || (turnEnded && lane.losses > 1)) {
                lane.dropWaiting();
                fail(lane, command, lost);
                return;
            }
            Duration pause = pauseAfter(lane.losses);
            lane.dueAt = System.nanoTime() + pause.toNanos();
            System.err.println("agent-host: " + command.tool() + " for " + attempt
                    + " did not get through: " + lost.getMessage() + "; trying again"
                    + (turnEnded ? "" : " in " + pause.toMillis() + " ms"));
        } finally {
            lock.unlock();
        }
    }

    private Duration pauseAfter(int losses) {
        Duration pause = firstPause;
        for (int i = 1; i < losses && pause.compareTo(longestPause) < 0; i++) {
            pause = pause.multipliedBy(2);
        }
        return pause.compareTo(longestPause) < 0 ? pause : longestPause;
    }

    /** Keeps the first failure of a kind, and reports it now, because the turn may run for long. */
    private void fail(Lane lane, AgentTurn.Command command, RuntimeException cause) {
        if (lane.failure != null) {
            return;
        }
        lane.failure = new AgentHostException(command.tool() + " for " + attempt
                + " was not recorded: " + cause.getMessage(), cause);
        System.err.println("agent-host: " + lane.failure.getMessage()
                + (lane == checkpoints ? "; no later checkpoint of the turn is sent" : ""));
    }

    /** The publishing thread stops, so nothing that waits or comes later is sent. */
    private void abandon(Throwable cause) {
        lock.lock();
        try {
            for (Lane lane : new Lane[] {checkpoints, notes}) {
                lane.dropWaiting();
                if (lane.failure == null) {
                    lane.failure = new AgentHostException("the " + lane.kind + "s of " + attempt
                            + " could not be sent: " + cause, cause);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private AgentHostException failure() {
        lock.lock();
        try {
            AgentHostException first = checkpoints.failure != null ? checkpoints.failure : notes.failure;
            if (first == null) {
                return null;
            }
            AgentHostException failure = new AgentHostException(first.getMessage()
                    + " (not recorded in this turn: " + checkpoints.unrecorded + " checkpoint(s) and "
                    + notes.unrecorded + " progress note(s))", first.getCause());
            if (first == checkpoints.failure && notes.failure != null) {
                failure.addSuppressed(notes.failure);
            }
            return failure;
        } finally {
            lock.unlock();
        }
    }
}
