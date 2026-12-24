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
 * <p>A frame is given up at once only when it was refused for its own contents
 * ({@link ToolRefusedException#refusesContents()}); every other frame that was not recorded waits
 * and is sent again, with pauses that grow up to a limit, until the turn ends. After the turn there
 * are no more pauses, and a frame is given up when two tries fail that began after the end. The first
 * of them may only find out that the session is gone. Once the attempt is closed, the first failure is
 * enough, also when that one says so itself ({@link ToolRefusedException#comesTooLate()}).
 *
 * <p>A task that is offered again resumes from the checkpoint recorded last. So no checkpoint may
 * be recorded while an earlier one is missing that a retry of the turn can still record, because
 * the retry would then record the earlier one last. Every later frame therefore waits behind a
 * checkpoint, and after one that was given up no later checkpoint is sent. One that was refused for
 * its contents holds back nothing, because a retry gets the same answer, unless an operator raises
 * a size limit in between.
 *
 * <p>A progress note does not decide where a task resumes, so one that waits holds back later notes
 * only.
 *
 * <p>A request budget that is used up ({@link ThrottledException}) is renewed within a minute, and
 * every request until then is one too many. So the pause is the longest at once, and checkpoints go
 * ahead of all notes until nothing waits any more. The notes that wait are sent one by one with a
 * pause in between, so that they leave some of the new budget to the checkpoints to come.
 *
 * <p>The coordinator closes the worker's stream while it judges the worker's candidate, and also when
 * it cannot save a frame. One of an earlier version does so as well when the attempt is over. The
 * answer is the same each time. The coordinator writes every stream into its transcript, which has a
 * limited number of entries. So a frame that has closed {@link #MAX_CLOSED_STREAMS} streams opened for
 * it is given up with all later ones of its kind. The other kind goes on, because it may still get
 * through.
 *
 * <p>The lease can end during a pause. A new checkpoint therefore cuts the pause of the checkpoint
 * it waits for down to the first pause. Only the pauses after closed streams keep growing. So the five
 * streams last for about three seconds, which a coordinator that cannot save may need.
 *
 * <p>Any frame that was not recorded fails the turn on {@link #close()}.
 */
final class FramePublisher implements AutoCloseable {

    /**
     * @param first the pause after the first time a frame did not get through; it doubles from there
     * @param longest the longest pause, and the one after a used-up budget
     * @param betweenNotes the pause between the notes that waited for a used-up budget
     */
    record Pauses(Duration first, Duration longest, Duration betweenNotes) {
        static final Pauses DEFAULT =
                new Pauses(Duration.ofMillis(200), Duration.ofSeconds(5), Duration.ofSeconds(5));

        private Duration after(int losses) {
            Duration pause = first;
            for (int i = 1; i < losses && pause.compareTo(longest) < 0; i++) {
                pause = pause.multipliedBy(2);
            }
            return pause.compareTo(longest) < 0 ? pause : longest;
        }
    }

    /**
     * How much of one kind of frame may wait, in characters of its arguments: about 2,000 notes of
     * the longest kind, or 20,000 short ones. Notes and checkpoints do not share it, so notes
     * cannot crowd out a checkpoint.
     */
    static final long MAX_WAITING_CHARS = 8L << 20;

    /** How many streams that were opened for it a frame may close. */
    private static final int MAX_CLOSED_STREAMS = 5;

    /** Sends one frame and returns once it is recorded. */
    @FunctionalInterface
    interface Sender {

        /**
         * Sends {@code frame}, or throws when it was not recorded, with the code
         * {@link ToolRefusedException#WORKER_STREAM_FAILED} only when it has closed a stream that was
         * opened for it. The same frame can come again, with the same idempotency key.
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
        /** How often the first waiting frame did not get through, and how many streams it closed. */
        private int losses;
        private int closedStreams;
        /** Whether its last try began after the turn had ended, and how many of those failed. */
        private boolean triedAfterTurn;
        private int lossesAfterTurn;
        /** Whether the first waiting frame is held until {@link #dueAt}. */
        private boolean paused;
        private long dueAt;
        /** Whether a checkpoint joined after the first one was sent last, and when that one is due then. */
        private boolean joined;
        private long dueWhenJoined;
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
            closedStreams = 0;
            lossesAfterTurn = 0;
            paused = false;
        }

        void pause(Duration pause, Duration whenJoined) {
            long now = System.nanoTime();
            paused = true;
            dueAt = now + pause.toNanos();
            dueWhenJoined = now + whenJoined.toNanos();
        }

        /** How long the first waiting frame is still held. */
        long nanosUntilDue() {
            return paused ? (joined ? dueWhenJoined : dueAt) - System.nanoTime() : 0;
        }

        void dropWaiting() {
            unrecorded += waiting.size();
            waiting.clear();
            waitingChars = 0;
            losses = 0;
            lossesAfterTurn = 0;
            paused = false;
            closed = true;
        }
    }

    private final String attempt;
    private final Sender sender;
    private final Pauses pauses;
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
    /** Whether frames wait because of a used-up budget. */
    private boolean throttled;

    /** @param attempt names the task attempt in messages, such as {@code task 7 attempt 1} */
    FramePublisher(String attempt, Sender sender) {
        this(attempt, sender, Pauses.DEFAULT, MAX_WAITING_CHARS);
    }

    FramePublisher(String attempt, Sender sender, Pauses pauses, long maxWaitingChars) {
        this.attempt = attempt;
        this.sender = sender;
        this.pauses = pauses;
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
            if (lane.waitingChars + chars > maxWaitingChars) {
                boolean fitsAlone = chars <= maxWaitingChars;
                lane.unrecorded++;
                // A retry can have room for this one, so no later checkpoint may be recorded without it.
                lane.closed = lane == checkpoints && fitsAlone;
                fail(lane, command, new AgentHostException(fitsAlone
                        ? lane.waiting.size() + " " + lane.kind
                                + "(s) already wait to be sent, and there is no room for more"
                        : "it is longer than the " + maxWaitingChars + " characters that can wait"));
                return;
            }
            lane.waiting.addLast(new Frame(offered++, command, chars));
            lane.waitingChars += chars;
            lane.joined = lane == checkpoints;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** The coordinator takes no frame of the attempt any more, so waiting is over. */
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
                } catch (RuntimeException failure) {
                    if (failure instanceof ToolRefusedException refused && refused.refusesContents()) {
                        refused(lane, frame.command(), refused);
                    } else {
                        lost(lane, frame.command(), failure);
                    }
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
                long wait = turnEnded || attemptClosed ? 0 : next.nanosUntilDue();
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
        // After the turn a note that has failed must not take the time that is left of the lease.
        if (throttled || turnEnded && notes.losses > 0) {
            return checkpoints;
        }
        if (notes.losses == 0) {
            return notes.waiting.getFirst().order() < checkpoints.waiting.getFirst().order()
                    ? notes : checkpoints;
        }
        return checkpoints.losses == 0
                || checkpoints.nanosUntilDue() < notes.nanosUntilDue()
                ? checkpoints : notes;
    }

    private Frame first(Lane lane) {
        lock.lock();
        try {
            lane.joined = false;
            lane.triedAfterTurn = turnEnded;
            return lane.waiting.getFirst();
        } finally {
            lock.unlock();
        }
    }

    private void recorded(Lane lane) {
        lock.lock();
        try {
            removeFirst(lane);
        } finally {
            lock.unlock();
        }
    }

    private void removeFirst(Lane lane) {
        lane.removeFirst();
        endShortageWhenNothingWaits();
        if (throttled && lane == notes && !notes.waiting.isEmpty()) {
            lane.pause(pauses.betweenNotes(), pauses.betweenNotes());
        }
    }

    /** Gives up what waits in the lane and everything that comes later. */
    private void end(Lane lane) {
        lane.dropWaiting();
        endShortageWhenNothingWaits();
    }

    private void endShortageWhenNothingWaits() {
        throttled &= !notes.waiting.isEmpty() || !checkpoints.waiting.isEmpty();
    }

    private void refused(Lane lane, AgentTurn.Command command, ToolRefusedException refused) {
        lock.lock();
        try {
            removeFirst(lane);
            lane.unrecorded++;
            if (attemptClosed) {
                end(lane);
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
            Duration whenJoined = pauses.after(1);
            if (lost instanceof ToolRefusedException refused) {
                attemptClosed |= refused.comesTooLate();
                if (ToolRefusedException.WORKER_STREAM_FAILED.equals(refused.code())) {
                    lane.closedStreams++;
                    whenJoined = pauses.after(lane.closedStreams);
                }
            }
            if (lane.triedAfterTurn) {
                lane.lossesAfterTurn++;
            }
            if (attemptClosed || lane.closedStreams == MAX_CLOSED_STREAMS || lane.lossesAfterTurn > 1) {
                end(lane);
                fail(lane, command, lost);
                return;
            }
            Duration pause = pauses.after(lane.losses);
            if (lost instanceof ThrottledException) {
                throttled = true;
                pause = pauses.longest();
            }
            lane.pause(pause, whenJoined);
            System.err.println("agent-host: " + command.tool() + " for " + attempt
                    + " did not get through: " + lost.getMessage() + "; trying again"
                    + (turnEnded ? "" : " in " + (lane.joined ? whenJoined : pause).toMillis() + " ms"));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Keeps the first failure of a kind. Reports it now, because the turn may run for long, and
     * also every later checkpoint that is not recorded, and the note after which no later one is sent.
     */
    private void fail(Lane lane, AgentTurn.Command command, RuntimeException cause) {
        if (lane.failure != null && lane != checkpoints && !lane.closed) {
            return;
        }
        AgentHostException failure = new AgentHostException(command.tool() + " for " + attempt
                + " was not recorded: " + cause.getMessage(), cause);
        if (lane.failure == null) {
            lane.failure = failure;
        }
        System.err.println("agent-host: " + failure.getMessage()
                + (lane.closed ? "; no later " + lane.kind + " of the turn is sent" : ""));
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
