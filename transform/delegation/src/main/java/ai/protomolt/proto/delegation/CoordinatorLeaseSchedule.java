package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.LeaseExpired;
import ai.protomolt.proto.delegation.v1.LeaseRenewal;
import com.google.protobuf.util.Durations;

import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * The coordinator's lease clock: renewals, re-arming after a revision request, expiry
 * timers, and deadline sweeps. The lease clock covers the worker's obligation only: a
 * submitted candidate waits for its review without a deadline, so a task in the candidate
 * phase never expires here, and a revision request re-arms the lease when it hands the
 * task back.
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

    private final ReentrantLock lock;
    private final DelegationCoordinatorState state;
    private final Clock clock;
    /** How long a save of another coordinator can be under way. */
    private final java.time.Duration saveTimeout;
    private final boolean scheduleLeaseExpiries;
    private final ExecutorService runtimeTasks;
    private final CoordinatorFrames frames;
    private Consumer<TaskRuntime> onLeaseExpired = task -> { };
    private Consumer<TranscriptConflictException> onConflict = conflict -> { };
    private Runnable onLook = () -> { };
    /** The lease timers that are not done yet. */
    private final Set<LeaseTimer> armed = new HashSet<>();
    /** The looks that are still to be done, the next one first. One task does them all. */
    private final NavigableSet<Look> looks = new TreeSet<>();
    private final Condition looksChanged;
    private boolean looking;

    CoordinatorLeaseSchedule(ReentrantLock lock, DelegationCoordinatorState state, Clock clock,
            java.time.Duration saveTimeout, boolean scheduleLeaseExpiries,
            ExecutorService runtimeTasks, CoordinatorFrames frames) {
        this.lock = Objects.requireNonNull(lock, "lock");
        this.looksChanged = lock.newCondition();
        this.state = Objects.requireNonNull(state, "state");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.saveTimeout = Objects.requireNonNull(saveTimeout, "saveTimeout");
        this.scheduleLeaseExpiries = scheduleLeaseExpiries;
        this.runtimeTasks = Objects.requireNonNull(runtimeTasks, "runtimeTasks");
        this.frames = Objects.requireNonNull(frames, "frames");
    }

    /** Registers a callback run under the coordinator lock immediately after a lease expires. */
    void onLeaseExpired(Consumer<TaskRuntime> listener) {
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
                expire(task, "lease deadline elapsed");
                expired++;
            }
        }
        return expired;
    }

    /**
     * Emits the lease-expired frame for one task and settles its attempt. Callers hold
     * the coordinator monitor.
     */
    void expire(TaskRuntime task, String reason) {
        LeaseExpired expired = LeaseExpired.newBuilder()
                .setAttempt(task.attempt)
                .setReason(reason)
                .build();
        frames.emit(state.requireAdmittedWorker(task.workerId), task.taskId, task.attempt,
                DelegateResponse.newBuilder().setExpired(expired), () -> {
                    task.phase = DelegationReducer.Phase.EXPIRED;
                    task.leaseGeneration++;
                });
        offerAgain(task);
    }

    /**
     * Offers an expired task again if that is possible here. If not, another coordinator can still
     * do it until the resume window ends, so this one looks then.
     */
    private void offerAgain(TaskRuntime task) {
        onLeaseExpired.accept(task);
        CoordinatorCheckpointReoffer.lastAutoReoffer(task).ifPresent(this::lookAt);
    }

    /**
     * Re-arms expiry timers for one session's restored leases: a lease that elapsed while
     * the coordinator was offline expires immediately; a live one gets its timer back. An open
     * offer gets its timer back too, because accepting it arms none. Callers hold the
     * coordinator monitor.
     */
    void resumeRestoredLeases(Session session) {
        for (TaskRuntime task : state.tasks.values()) {
            if (!task.workerId.equals(session.workerId) || !isLeasedOrOffered(task)) {
                continue;
            }
            if (task.phase == DelegationReducer.Phase.LEASED
                    && !task.expiry.isAfter(clock.instant())) {
                expire(task, "lease deadline elapsed while the coordinator was offline");
            } else {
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
    }

    private static boolean isLeasedOrOffered(TaskRuntime task) {
        return task.phase == DelegationReducer.Phase.LEASED
                || task.phase == DelegationReducer.Phase.OFFERED;
    }

    /** The lease a timer was armed for, as the projection held it then. */
    private record LeaseTimer(String taskId, int attempt, Instant due) {
    }

    /**
     * One look at the stored transcript, {@code at} a time from {@code due} on. Until {@code due}
     * another coordinator can give a task a lease that this one cannot see.
     */
    private record Look(Instant at, Instant due) implements Comparable<Look> {
        private static final Comparator<Look> ORDER =
                Comparator.comparing(Look::at).thenComparing(Look::due);

        @Override
        public int compareTo(Look other) {
            return ORDER.compare(this, other);
        }
    }

    /**
     * Arms the timer of a task, unless it already has one for this lease: a runtime task sleeps
     * until the expiry, expires the lease when the task still has it, and offers an expired task
     * again. A renewal changes the expiry and a new offer changes the attempt, so a timer of an
     * earlier lease does nothing. The timer has no caller to throw to, so a failed expiry or
     * re-offer is logged with its cause. A timer that finds publication fenced does nothing
     * either: the reload that lifts the fence arms the task again. Callers hold the coordinator
     * monitor.
     */
    void scheduleExpiry(TaskRuntime task) {
        if (!scheduleLeaseExpiries) return;
        arm(new LeaseTimer(task.taskId, task.attempt, task.expiry));
    }

    /**
     * Looks at the stored transcript when {@code due} has passed, and once more when a save that
     * was under way then must have ended. A load shows only what is stored already, and it does
     * not stop a slower save as a save of this coordinator does. Every task whose lease another
     * coordinator can start until {@code due} is found that way. Callers hold the coordinator
     * monitor.
     */
    void lookAt(Instant due) {
        if (!scheduleLeaseExpiries) return;
        looks.add(new Look(due, due));
        looks.add(new Look(due.plus(saveTimeout), due));
        startLooking();
    }

    /**
     * Whether a look is not needed any more. A save of this coordinator since {@code due} is
     * enough, because it is refused when another one has written, and because it makes the storage
     * refuse whatever was still under way.
     */
    private boolean settled(Look look) {
        return !state.savedAsOf.isBefore(look.due()) || !state.loadedAsOf.isBefore(look.at());
    }

    /** A fence ends the looking. The reload that lifts it arms the tasks, and they start it again. */
    private void startLooking() {
        looks.removeIf(this::settled);
        if (looks.isEmpty() || state.closed || state.publicationFenced()) return;
        if (looking) {
            looksChanged.signal();
            return;
        }
        looking = true;
        submit(this::lookUntilSettled, "looking for the work of other coordinators failed");
    }

    /**
     * Does every look that is due with one load, until none is left. A load that fails does not
     * fence publication, because no save is in doubt. It is tried again after a pause, and also
     * serves the looks that have become due by then.
     */
    private void lookUntilSettled() throws InterruptedException {
        int failed = 0;
        while (awaitLook()) {
            try {
                onLook.run();
                failed = 0;
            } catch (RuntimeException | Error failure) {
                failed = lookFailed(failure, failed + 1);
                if (failed < 0) {
                    throw failure;
                }
                Thread.sleep(conflictPause(failed));
            }
        }
    }

    /** Waits until a look is due. Returns false when none is left or this one cannot look. */
    private boolean awaitLook() throws InterruptedException {
        lock.lock();
        try {
            while (!state.closed && !state.publicationFenced()) {
                looks.removeIf(this::settled);
                if (looks.isEmpty()) break;
                java.time.Duration wait = java.time.Duration.between(clock.instant(), looks.first().at());
                if (!wait.isPositive()) {
                    return true;
                }
                looksChanged.await(TimeUnit.NANOSECONDS.convert(wait), TimeUnit.NANOSECONDS);
            }
            looking = false;
            return false;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns how many loads in a row have failed, 0 after giving up the looks that are due, or a
     * negative number when this coordinator cannot look any more.
     */
    private int lookFailed(Throwable failure, int failed) {
        lock.lock();
        try {
            if (state.publicationFenced() || failure instanceof Error) {
                looking = false;
                return -1;
            }
            if (failed == MAX_FAILED_LOOKS) {
                LOG.log(System.Logger.Level.ERROR, "could not look for the work of other coordinators"
                        + " in " + failed + " tries; a lease that one of them started may not expire"
                        + " until the next save or reload", failure);
                Instant now = clock.instant();
                looks.removeIf(look -> !look.at().isAfter(now));
                return 0;
            }
            if (failed == 1) {
                LOG.log(System.Logger.Level.WARNING, "could not look for the work of other"
                        + " coordinators; trying again up to " + (MAX_FAILED_LOOKS - 1) + " times", failure);
            }
            return failed;
        } finally {
            lock.unlock();
        }
    }

    private void arm(LeaseTimer timer) {
        if (!armed.add(timer)) return;
        submit(() -> run(timer), "lease expiry timer failed for task " + timer.taskId()
                + " attempt " + timer.attempt());
    }

    /** A runtime task, which sleeps without the coordinator lock. */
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

    /**
     * Sleeps until the lease ends, and again if the clock was set back or a save was refused in
     * the meantime. The lock is free while it sleeps, and is held for one attempt at a time.
     */
    private void run(LeaseTimer timer) throws InterruptedException {
        Conflicts conflicts = new Conflicts();
        boolean again = true;
        while (again) {
            java.time.Duration delay = java.time.Duration.between(clock.instant(), timer.due());
            java.time.Duration pause = conflictPause(conflicts.count);
            if (pause.compareTo(delay) > 0) {
                delay = pause;
            }
            if (delay.isPositive()) {
                Thread.sleep(delay);
            }
            lock.lock();
            try {
                again = false;
                again = attempt(timer, conflicts);
            } finally {
                if (!again) {
                    armed.remove(timer);
                }
                lock.unlock();
            }
        }
    }

    /**
     * Expires the lease when it is due, or offers the expired task again when its expiry is
     * already stored: another coordinator may have saved it without a worker to offer the task
     * to, and no other timer is left for the task. Returns whether the timer has to try again.
     */
    private boolean attempt(LeaseTimer timer, Conflicts conflicts) {
        TaskRuntime task = state.tasks.get(timer.taskId());
        if (state.closed || state.publicationFenced() || task == null
                || task.attempt != timer.attempt() || !task.expiry.equals(timer.due())) {
            return false;
        }
        boolean expired = task.phase == DelegationReducer.Phase.EXPIRED;
        if (!expired && !isLeasedOrOffered(task)) {
            return false;
        }
        if (timer.due().isAfter(clock.instant()) && !expired) {
            return true;
        }
        if (task.phase == DelegationReducer.Phase.OFFERED) {
            // Nobody accepted here, but another coordinator may have a worker that did.
            lookAt(timer.due());
            return false;
        }
        try {
            if (expired) {
                offerAgain(task);
            } else {
                expire(task, "lease deadline elapsed");
            }
        } catch (TranscriptConflictException conflict) {
            onConflict.accept(conflict);
            conflicts.count++;
            conflicts.onReoffer = task.phase == DelegationReducer.Phase.EXPIRED;
            logConflict(timer, conflicts);
            return true;
        }
        if (conflicts.onReoffer && task.phase == DelegationReducer.Phase.EXPIRED) {
            LOG.log(System.Logger.Level.WARNING, "the re-offer of task " + timer.taskId()
                    + " attempt " + timer.attempt() + " was not saved, and it is not possible now;"
                    + " the task stays expired until a worker registers or someone offers it");
        }
        return false;
    }

    /**
     * Logs ever fewer of the refused saves of a timer. The first is nothing to warn about: that
     * is how a coordinator without the worker learns that another one has renewed the lease.
     */
    private static void logConflict(LeaseTimer timer, Conflicts conflicts) {
        if (Integer.bitCount(conflicts.count) == 1) {
            LOG.log(conflicts.count == 1 ? System.Logger.Level.DEBUG : System.Logger.Level.WARNING,
                    "another coordinator wrote to the transcript"
                    + " before the " + (conflicts.onReoffer ? "re-offer" : "expiry") + " of task "
                    + timer.taskId() + " attempt " + timer.attempt() + " was saved; refused "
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
