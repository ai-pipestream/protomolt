package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.LeaseExpired;
import ai.protomolt.proto.delegation.v1.LeaseRenewal;
import ai.protomolt.proto.delegation.v1.ReviewStarted;
import com.google.protobuf.util.Durations;

import java.time.Clock;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * The coordinator's clock: renewals, re-arming after a revision request, expiry and review
 * timers, and deadline sweeps. The lease covers the worker's obligation only, so a task in the
 * candidate phase never expires here, and a revision request re-arms the lease when it hands
 * the task back. The deadline of a running review ends the review and not the candidate.
 *
 * <p>The single lock is preserved: the mutating methods are called with the
 * coordinator's {@code lock} (passed to the constructor) already held, and the expiry
 * timer task acquires that same lock. Frame emission stays with the coordinator
 * behind {@link CoordinatorFrames}; this schedule decides <em>when</em> a lease frame is
 * due, never how a frame becomes durable.
 */
final class CoordinatorLeaseSchedule {

    private static final System.Logger LOG =
            System.getLogger(InProcessDelegationCoordinator.class.getName());

    private static final long FIRST_CONFLICT_PAUSE_MILLIS = 100;
    private static final long MAX_CONFLICT_PAUSE_MILLIS = 10_000;
    private static final int MAX_FAILED_LOOKS = 8;
    private static final java.time.Duration MAX_SAVE_TIMEOUT = java.time.Duration.ofDays(1);

    private final ReentrantLock lock;
    private final DelegationCoordinatorState state;
    private final Clock clock;
    /** How long a save of another coordinator can be under way. */
    private final java.time.Duration saveTimeout;
    private final boolean scheduleLeaseExpiries;
    private final boolean scheduleReviewDeadlines;
    private final ExecutorService runtimeTasks;
    private final CoordinatorFrames frames;
    private final CoordinatorReviewRuntime reviews;
    private BiConsumer<TaskRuntime, Instant> onLeaseExpired = (task, now) -> { };
    private Consumer<TranscriptConflictException> onConflict = conflict -> { };
    private Runnable onLook = () -> { };
    /** The timers that are not done yet, each with the condition that wakes it. */
    private final Map<DeadlineTimer, Condition> armed = new HashMap<>();
    /**
     * The times at which to look at the stored transcript, the next one first. A look is done once
     * this coordinator has saved or loaded the transcript at that time or later. One task does
     * them all.
     */
    private final NavigableSet<Instant> looks = new TreeSet<>();
    private final Condition looksChanged;
    private boolean looking;
    /** Whether a timer is at work, which can lift the fence that its own save has caused. */
    private boolean acting;

    CoordinatorLeaseSchedule(ReentrantLock lock, DelegationCoordinatorState state, Clock clock,
            java.time.Duration saveTimeout, boolean scheduleLeaseExpiries,
            boolean scheduleReviewDeadlines, ExecutorService runtimeTasks, CoordinatorFrames frames,
            CoordinatorReviewRuntime reviews) {
        this.lock = Objects.requireNonNull(lock, "lock");
        this.looksChanged = lock.newCondition();
        this.state = Objects.requireNonNull(state, "state");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.saveTimeout = Objects.requireNonNull(saveTimeout, "saveTimeout");
        if (saveTimeout.isNegative() || saveTimeout.compareTo(MAX_SAVE_TIMEOUT) > 0) {
            throw new IllegalArgumentException(
                    "the save timeout of the transcript repository must be 0 to 24 hours: " + saveTimeout);
        }
        this.scheduleLeaseExpiries = scheduleLeaseExpiries;
        this.scheduleReviewDeadlines = scheduleReviewDeadlines;
        this.runtimeTasks = Objects.requireNonNull(runtimeTasks, "runtimeTasks");
        this.frames = Objects.requireNonNull(frames, "frames");
        this.reviews = Objects.requireNonNull(reviews, "reviews");
    }

    /**
     * Registers a callback run under the coordinator lock immediately after a lease expires. It gets
     * the task and the time of that decision.
     */
    void onLeaseExpired(BiConsumer<TaskRuntime, Instant> listener) {
        this.onLeaseExpired = Objects.requireNonNull(listener, "listener");
    }

    /**
     * Registers a callback run under the coordinator lock when the save of a timer is refused
     * because another coordinator wrote to the transcript. It must bring the projection up to
     * date, lift the fence and arm the leases again, or throw the conflict and leave publication
     * fenced when taking over the stored transcript cannot help.
     */
    void onConflict(Consumer<TranscriptConflictException> catchUp) {
        this.onConflict = Objects.requireNonNull(catchUp, "catchUp");
    }

    /**
     * Registers a callback that finds out whether another coordinator wrote to the transcript. It
     * must take over what is new and arm the leases again. It is run without the coordinator lock,
     * so that a slow storage blocks nobody, and it throws without a fence when the transcript
     * cannot be loaded.
     */
    void onLook(Runnable look) {
        this.onLook = Objects.requireNonNull(look, "look");
    }

    /**
     * Renews a leased task for one full offered lease duration past its recorded expiry.
     * Callers hold the coordinator monitor.
     */
    void renew(TaskRuntime task) {
        java.time.Duration lease = java.time.Duration.ofMillis(
                Durations.toMillis(task.offer.getLeaseDuration()));
        Instant next = task.expiry.plus(lease);
        LeaseRenewal renewal = LeaseRenewal.newBuilder()
                .setAttempt(task.attempt)
                .setExpiresAt(DelegationTimes.toTimestamp(next))
                .build();
        frames.emit(state.requireAdmittedWorker(task.workerId), task.taskId, task.attempt,
                DelegateResponse.newBuilder().setRenewal(renewal), () -> {
                    task.expiry = next;
                    task.leaseGeneration++;
                });
        scheduleExpiry(task);
    }

    /**
     * Re-arms the lease when a revision request hands the task back to the worker:
     * the worker gets a full lease duration from now unless the recorded expiry is
     * already later, and the expiry timer is scheduled either way (a task restored
     * in the candidate phase has none). Callers hold the coordinator monitor.
     */
    void rearmLease(TaskRuntime task, Session session) {
        java.time.Duration lease = java.time.Duration.ofMillis(
                Durations.toMillis(task.offer.getLeaseDuration()));
        Instant next = DelegationTimes.recordable(clock.instant().plus(lease));
        if (next.isAfter(task.expiry)) {
            LeaseRenewal renewal = LeaseRenewal.newBuilder()
                    .setAttempt(task.attempt)
                    .setExpiresAt(DelegationTimes.toTimestamp(next))
                    .build();
            frames.emit(session, task.taskId, task.attempt,
                    DelegateResponse.newBuilder().setRenewal(renewal), () -> {
                        task.expiry = next;
                        task.leaseGeneration++;
                    });
        }
        scheduleExpiry(task);
    }

    /**
     * Expires every live lease whose declared expiry is at or before {@code now}, and
     * returns how many leases expired. Callers hold the coordinator monitor.
     */
    int expireLeases(Instant now) {
        int expired = 0;
        for (TaskRuntime task : state.tasks.values()) {
            if (task.phase == DelegationReducer.Phase.LEASED
                    && !task.expiry.isAfter(now)) {
                expire(task, "lease deadline elapsed", clock.instant());
                expired++;
            }
        }
        wakeTimers();
        return expired;
    }

    /**
     * Emits the lease-expired frame for one task, with the time {@code now}, and settles its
     * attempt. Callers hold the coordinator monitor.
     */
    private void expire(TaskRuntime task, String reason, Instant now) {
        LeaseExpired expired = LeaseExpired.newBuilder()
                .setAttempt(task.attempt)
                .setReason(reason)
                .build();
        frames.emit(state.workerOf(task), task.taskId, task.attempt,
                DelegateResponse.newBuilder().setSentAt(DelegationTimes.toTimestamp(now))
                        .setExpired(expired), () -> {
                    task.phase = DelegationReducer.Phase.EXPIRED;
                    task.leaseGeneration++;
                });
        offerAgain(task, now);
    }

    /**
     * Offers an expired task again if that is possible here. If not, another coordinator can still
     * do it until the resume window ends, so this one looks then.
     */
    private void offerAgain(TaskRuntime task, Instant now) {
        onLeaseExpired.accept(task, now);
        lookAfterResumeWindow(task);
    }

    private void lookAfterResumeWindow(TaskRuntime task) {
        CoordinatorCheckpointReoffer.lastAutoReoffer(task).ifPresent(this::lookAfter);
    }

    /**
     * Re-arms expiry timers for one session's restored leases: a lease that elapsed while
     * the coordinator was offline expires immediately; a live one gets its timer back. An open
     * offer gets its timer back too, because another coordinator can have a worker that accepts
     * it. Callers hold the coordinator monitor.
     */
    void resumeRestoredLeases(Session session) {
        for (TaskRuntime task : state.tasks.values()) {
            if (!task.workerId.equals(session.workerId) || !isLeasedOrOffered(task)) {
                continue;
            }
            Instant now = clock.instant();
            if (task.phase == DelegationReducer.Phase.LEASED && !task.expiry.isAfter(now)) {
                expire(task, "lease deadline elapsed while the coordinator was offline", now);
            } else {
                scheduleExpiry(task);
            }
        }
    }

    /**
     * Gives the leases and open offers of one worker their timers back. A lease that has elapsed is
     * left to its timer, which fires at once: a save by the caller would fence publication when
     * another coordinator has written, and the timer can take that. Callers hold the coordinator
     * monitor.
     */
    void armRestoredLeases(String workerId) {
        for (TaskRuntime task : state.tasks.values()) {
            if (task.workerId.equals(workerId) && isLeasedOrOffered(task)) {
                scheduleExpiry(task);
            }
        }
    }

    /**
     * Arms every task that waits for a timer after a transcript reload. The workers whose streams
     * were {@code carried} across resume as after a hello. A lease of any other worker only gets
     * its timer back, which fires at once when the lease has elapsed: that worker may never
     * return, and a failure to expire its lease must not fail the reload. An expired task gets a
     * timer too, for its automatic re-offer: the timer that would have offered it may have fired
     * while publication was fenced, or in another coordinator that has no worker for it. Callers
     * hold the coordinator monitor.
     */
    void resumeReloadedTasks(List<Session> carried) {
        carried.forEach(this::resumeRestoredLeases);
        for (TaskRuntime task : state.tasks.values()) {
            if (isLeasedOrOffered(task) || task.phase == DelegationReducer.Phase.EXPIRED
                    && task.offer.getSpec().hasAutoReoffer()) {
                scheduleExpiry(task);
            }
        }
        wakeTimers();
    }

    private static boolean isLeasedOrOffered(TaskRuntime task) {
        return task.phase == DelegationReducer.Phase.LEASED
                || task.phase == DelegationReducer.Phase.OFFERED;
    }

    /** What a timer was armed for, as the projection held it then. */
    private sealed interface DeadlineTimer {
        String taskId();

        /** When it acts, if nothing changes before. */
        Instant due();
    }

    private record LeaseTimer(String taskId, int attempt, Instant due) implements DeadlineTimer {
    }

    private record ReviewTimer(String taskId, String invocationId, Instant due) implements DeadlineTimer {
    }

    /**
     * Arms the timer of a task, unless it already has one for this lease. A runtime task waits
     * until the expiry, expires the lease when the task still has it, and offers an expired task
     * again. A renewal changes the expiry and a new offer changes the attempt, so the timer of an
     * earlier lease ends without doing anything. The timer has no caller to throw to, so a failed
     * expiry or re-offer is logged with its cause. A timer that finds publication fenced ends
     * too: the reload that lifts the fence arms the task again. A task that this coordinator
     * can do nothing for any more gets no timer, only the looks that are not done yet. Callers
     * hold the coordinator monitor.
     */
    void scheduleExpiry(TaskRuntime task) {
        if (!scheduleLeaseExpiries) return;
        Instant now = clock.instant();
        if (task.phase == DelegationReducer.Phase.OFFERED && !task.expiry.isAfter(now)) {
            lookAt(task.expiry);
            return;
        }
        if (task.phase == DelegationReducer.Phase.EXPIRED
                && !CoordinatorCheckpointReoffer.canAutoReoffer(task, now)) {
            lookAfterResumeWindow(task);
            return;
        }
        arm(new LeaseTimer(task.taskId, task.attempt, task.expiry), "lease expiry timer failed for task "
                + task.taskId + " attempt " + task.attempt);
    }

    /**
     * Arms the timer of a review that this coordinator has just started. It fails the review at its
     * deadline. Call it in the same hold of the lock that saved the start, so that no takeover can
     * come first and take the review for one of another coordinator. Callers hold the coordinator
     * monitor.
     */
    void scheduleReviewDeadline(String taskId, ReviewStarted started) {
        armReview(taskId, started, deadline(started));
    }

    /**
     * Arms the timers of the running reviews that another coordinator started, because that one may
     * be gone. They leave it the time that a save can take after the deadline: a verdict that it
     * reached in time can still be under way. After that it has ended the review itself, unless it
     * is gone or its clock is far behind. Callers hold the coordinator monitor.
     */
    void scheduleAdoptedReviews() {
        reviews.runningReviews().forEach((taskId, started) -> {
            lookAt(deadline(started));
            if (!armed.containsKey(new ReviewTimer(taskId, invocation(started), deadline(started)))) {
                armReview(taskId, started, deadline(started).plus(saveTimeout));
            }
        });
    }

    private void armReview(String taskId, ReviewStarted started, Instant due) {
        if (scheduleReviewDeadlines) {
            arm(new ReviewTimer(taskId, invocation(started), due),
                    "review deadline timer failed for task " + taskId);
        }
    }

    private static Instant deadline(ReviewStarted started) {
        return DelegationTimes.toInstant(started.getDeadline());
    }

    private static String invocation(ReviewStarted started) {
        return started.getIdentity().getInvocationId();
    }

    private void arm(DeadlineTimer timer, String whenItFails) {
        if (armed.putIfAbsent(timer, lock.newCondition()) == null) {
            submit(() -> run(timer), whenItFails);
        }
    }

    /**
     * Wakes the timers that no longer have a time to wait for: the task or its review has moved
     * on, its expiry is stored, or the time has passed on a clock that was set forward. Whatever
     * ends or changes a lease, an open offer or a running review calls this afterwards, so that its
     * timer does not stay until a time that no longer counts. Callers hold the coordinator monitor.
     */
    void wakeTimers() {
        Instant now = clock.instant();
        armed.forEach((timer, wake) -> {
            if (nanosToDue(timer, now) == 0) {
                wake.signal();
            }
        });
    }

    /**
     * Ends all timers and the looking when publication is fenced, because they can do nothing until
     * a reload, which arms the tasks again. After a refused save of a timer that happens only when
     * the timer has not lifted the fence, so that such a refusal does not wake all the others.
     * Callers hold the coordinator monitor.
     */
    void endWaiting() {
        if (acting) return;
        wakeTimers();
        looksChanged.signal();
    }

    /**
     * Whether {@code task} is still in the lease of the timer, or expired with it, or in the review
     * of the timer.
     */
    private boolean isOfTimer(DeadlineTimer timer, TaskRuntime task) {
        return !state.closed && !state.publicationFenced() && task != null && switch (timer) {
            case LeaseTimer lease -> task.attempt == lease.attempt() && task.expiry.equals(lease.due());
            case ReviewTimer review -> reviews.isRunning(task, review.invocationId());
        };
    }

    /** Whether the timer still has something to do for {@code task} at {@code now} or later. */
    private boolean stillApplies(DeadlineTimer timer, TaskRuntime task, Instant now) {
        return isOfTimer(timer, task) && (timer instanceof ReviewTimer || isLeasedOrOffered(task)
                || CoordinatorCheckpointReoffer.canAutoReoffer(task, now));
    }

    /** How long the timer has to wait until it is due. An expired task does not wait for its expiry. */
    private long nanosToDue(DeadlineTimer timer, Instant now) {
        TaskRuntime task = state.tasks.get(timer.taskId());
        return stillApplies(timer, task, now) && task.phase != DelegationReducer.Phase.EXPIRED
                ? nanosUntil(timer.due(), now) : 0;
    }

    /**
     * Finds every lease that another coordinator starts before {@code end}. It looks at the stored
     * transcript at that time, and again when a save that was under way then must have ended.
     * Callers hold the coordinator monitor.
     */
    void lookAt(Instant end) {
        if (!scheduleLeaseExpiries) return;
        looks.add(end);
        looks.add(end.plus(saveTimeout));
        startLooking();
    }

    /** Like {@link #lookAt}, for a lease that can still start at {@code last} itself. */
    private void lookAfter(Instant last) {
        lookAt(last.plusNanos(1));
    }

    /** The next look that is not done, or {@code null}. */
    private Instant nextLook() {
        looks.headSet(state.currentAsOf, true).clear();
        return looks.isEmpty() ? null : looks.first();
    }

    /** A fence ends the looking. The reload that lifts it arms the tasks, and they start it again. */
    private void startLooking() {
        if (nextLook() == null || state.closed || state.publicationFenced()) return;
        if (looking) {
            looksChanged.signal();
            return;
        }
        looking = true;
        submit(this::lookUntilDone, "looking for the work of other coordinators failed");
    }

    /**
     * Does every look that is due with one load, until none is left. A load that fails does not
     * fence publication, because no save is in doubt. It is tried again after a pause, and also
     * serves the looks that have become due by then.
     */
    private void lookUntilDone() throws InterruptedException {
        Failures failures = null;
        Failures load;
        while ((load = awaitLook()) != null) {
            try {
                onLook.run();
                failures = null;
            } catch (RuntimeException | Error failure) {
                failures = lookFailed(failure, load, failures);
                Thread.sleep(conflictPause(failures == null ? 0 : failures.count()));
            }
        }
    }

    /**
     * Waits until a look is due. Returns the start of its load, which has not failed yet, or
     * {@code null} when no look is left or this coordinator cannot look.
     */
    private Failures awaitLook() throws InterruptedException {
        lock.lock();
        try {
            Instant next;
            while (!state.closed && !state.publicationFenced() && (next = nextLook()) != null) {
                Instant now = clock.instant();
                long wait = nanosUntil(next, now);
                if (wait == 0) {
                    return new Failures(now, state.transcriptVersion, 0);
                }
                looksChanged.await(wait, TimeUnit.NANOSECONDS);
            }
            looking = false;
            return null;
        } finally {
            lock.unlock();
        }
    }

    /** How long to wait at {@code now}: at least 1 ms, because a clock can tick coarsely. 0 when it is time. */
    private static long nanosUntil(Instant time, Instant now) {
        return time.isAfter(now) ? Math.max(TimeUnit.MILLISECONDS.toNanos(1),
                TimeUnit.NANOSECONDS.convert(java.time.Duration.between(now, time))) : 0;
    }

    /**
     * Loads that failed in a row since {@code begun}, while the transcript stayed at
     * {@code version}. A save or a reload in between has shown that the storage works again.
     */
    private record Failures(Instant begun, long version, int count) {
    }

    /**
     * Counts a failed {@code load}, unless a save or a reload has shown more since it began. The
     * last failure in a row gives up the looks that were due when the row began, so each look gets
     * all its tries. Returns {@code null} when no row goes on. Throws {@code failure} when this
     * coordinator cannot look any more.
     */
    private Failures lookFailed(Throwable failure, Failures load, Failures before) {
        lock.lock();
        try {
            if (failure instanceof Error error) {
                looking = false;
                throw error;
            }
            if (state.closed) {
                return null; // The close broke the load off.
            }
            if (state.publicationFenced()) {
                looking = false;
                throw (RuntimeException) failure;
            }
            if (load.version() != state.transcriptVersion) {
                return null;
            }
            Failures row = before != null && before.version() == load.version() ? before : load;
            row = new Failures(row.begun(), row.version(), row.count() + 1);
            if (row.count() == MAX_FAILED_LOOKS) {
                LOG.log(System.Logger.Level.ERROR, "could not look for the work of other coordinators"
                        + " in " + MAX_FAILED_LOOKS + " tries; a lease that one of them started may not"
                        + " expire until the next save or reload", failure);
                looks.headSet(row.begun(), true).clear();
                return null;
            }
            if (row.count() == 1) {
                LOG.log(System.Logger.Level.WARNING, "could not look for the work of other"
                        + " coordinators; trying again up to " + (MAX_FAILED_LOOKS - 1) + " times", failure);
            }
            return row;
        } finally {
            lock.unlock();
        }
    }

    /** A runtime task, which waits without the coordinator lock. */
    private interface Waiting {
        void run() throws InterruptedException;
    }

    /** Runs {@code work} on its own thread. It has no caller to throw to, so a failure is logged. */
    private void submit(Waiting work, String whenItFails) {
        runtimeTasks.submit(() -> {
            try {
                work.run();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException | Error failure) {
                LOG.log(System.Logger.Level.ERROR, whenItFails, failure);
                throw failure;
            }
        });
    }

    /** The saves of one timer that were refused because another coordinator had written. */
    private static final class Conflicts {
        private int count;
        private boolean onReoffer;
    }

    /** Tries until nothing is left to do. The lock is free while the timer waits. */
    private void run(DeadlineTimer timer) throws InterruptedException {
        lock.lock();
        try {
            Conflicts conflicts = new Conflicts();
            Instant now;
            do {
                now = awaitTurn(timer, conflicts);
            } while (act(timer, conflicts, now));
        } finally {
            armed.remove(timer);
            lock.unlock();
        }
    }

    /**
     * Makes one attempt, and ends the other timers when it has fenced publication. If publication
     * was fenced before, they have been woken already.
     */
    private boolean act(DeadlineTimer timer, Conflicts conflicts, Instant now) {
        boolean fencedBefore = state.publicationFenced();
        acting = true;
        try {
            return attempt(timer, conflicts, now);
        } finally {
            acting = false;
            if (!fencedBefore && state.publicationFenced()) {
                endWaiting();
            }
        }
    }

    /**
     * Waits for the pause after a refused save, and until the timer is due. An expired task waits
     * only for the pause, and a timer that no longer applies waits for nothing. The wait is worked
     * out again after every wake-up, so a wake-up does not shorten the pause, and a clock that was
     * set back counts. Returns the time at which the wait was over. Everything until the save is
     * decided at that time, so that a clock that is set back meanwhile changes nothing.
     */
    private Instant awaitTurn(DeadlineTimer timer, Conflicts conflicts) throws InterruptedException {
        long pauseEnd = System.nanoTime() + conflictPause(conflicts.count).toNanos();
        Instant now;
        while (stillApplies(timer, state.tasks.get(timer.taskId()), now = clock.instant())) {
            long wait = Math.max(pauseEnd - System.nanoTime(), nanosToDue(timer, now));
            if (wait <= 0) return now;
            armed.get(timer).await(wait, TimeUnit.NANOSECONDS);
        }
        return now;
    }

    /**
     * Fails the review, or expires the lease, or offers the expired task again when its expiry is
     * already stored: another coordinator may have saved it without a worker to offer the task
     * to, and no other timer is left for the task. Returns whether the timer has to try again.
     */
    private boolean attempt(DeadlineTimer timer, Conflicts conflicts, Instant now) {
        TaskRuntime task = state.tasks.get(timer.taskId());
        if (!stillApplies(timer, task, now)) {
            end(timer, conflicts, now);
            return false;
        }
        if (task.phase == DelegationReducer.Phase.OFFERED) {
            // Nobody accepted here, but another coordinator may have a worker that did.
            lookAt(timer.due());
            return false;
        }
        try {
            if (timer instanceof ReviewTimer) {
                reviews.settleExpiredReview(task, now);
            } else if (task.phase == DelegationReducer.Phase.EXPIRED) {
                offerAgain(task, now);
            } else {
                expire(task, "lease deadline elapsed", now);
            }
        } catch (TranscriptConflictException conflict) {
            conflicts.onReoffer = task.phase == DelegationReducer.Phase.EXPIRED;
            onConflict.accept(conflict);
            now = clock.instant(); // The load took time.
            if (stillApplies(timer, state.tasks.get(timer.taskId()), now)) {
                conflicts.count++;
                logConflict(timer, task.attempt, conflicts);
                return true;
            }
        }
        end(timer, conflicts, now);
        return false;
    }

    /**
     * Ends a timer that can do nothing more. If its task is still expired, another coordinator can
     * have offered it again, so this one looks after the resume window. Only a re-offer that was
     * tried and refused is worth a warning.
     */
    private void end(DeadlineTimer timer, Conflicts conflicts, Instant now) {
        TaskRuntime task = state.tasks.get(timer.taskId());
        if (!isOfTimer(timer, task) || task.phase != DelegationReducer.Phase.EXPIRED) return;
        lookAfterResumeWindow(task);
        if (conflicts.onReoffer) {
            LOG.log(System.Logger.Level.WARNING, "the re-offer of task " + timer.taskId()
                    + " attempt " + task.attempt + " was not saved, and it is not possible now;"
                    + " the task stays expired until "
                    + (CoordinatorCheckpointReoffer.canAutoReoffer(task, now)
                            ? "a worker registers or " : "") + "someone offers it");
        }
    }

    /**
     * Logs ever fewer of the refused saves of a timer that has to try again. The first is nothing
     * to warn about: any write of another coordinator since the last load makes this one fail.
     */
    private static void logConflict(DeadlineTimer timer, int attempt, Conflicts conflicts) {
        if (Integer.bitCount(conflicts.count) == 1) {
            LOG.log(conflicts.count == 1 ? System.Logger.Level.DEBUG : System.Logger.Level.WARNING,
                    "another coordinator wrote to the transcript"
                    + " before the " + (timer instanceof ReviewTimer ? "failed review"
                            : conflicts.onReoffer ? "re-offer" : "expiry") + " of task "
                    + timer.taskId() + " attempt " + attempt + " was saved; refused "
                    + conflicts.count + " time(s), looking at it again in "
                    + conflictPause(conflicts.count).toMillis() + " ms");
        }
    }

    /** The pause after a refused save, so that a busy coordinator does not keep this one busy. */
    static java.time.Duration conflictPause(int conflicts) {
        return conflicts == 0 ? java.time.Duration.ZERO : java.time.Duration.ofMillis(Math.min(
                MAX_CONFLICT_PAUSE_MILLIS, FIRST_CONFLICT_PAUSE_MILLIS << Math.min(conflicts - 1, 16)));
    }
}
