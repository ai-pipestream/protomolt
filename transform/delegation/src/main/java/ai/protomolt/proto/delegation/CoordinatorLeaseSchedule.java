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
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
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
    private final boolean scheduleLeaseExpiries;
    private final ExecutorService runtimeTasks;
    private final CoordinatorFrames frames;
    private Consumer<TaskRuntime> onLeaseExpired = task -> { };
    private Consumer<TranscriptConflictException> onConflict = conflict -> { };
    private Runnable onLook = () -> { };
    /** The timers that are not done yet. */
    private final Set<Timer> armed = new HashSet<>();
    /** The timer whose look failed and that tries again, for every timer that is due by then. */
    private Timer retryingLook;

    CoordinatorLeaseSchedule(ReentrantLock lock, DelegationCoordinatorState state, Clock clock,
            boolean scheduleLeaseExpiries, ExecutorService runtimeTasks,
            CoordinatorFrames frames) {
        this.lock = Objects.requireNonNull(lock, "lock");
        this.state = Objects.requireNonNull(state, "state");
        this.clock = Objects.requireNonNull(clock, "clock");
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
     * Registers a callback run under the coordinator lock when a timer has to know whether another
     * coordinator wrote to the transcript. It must take over what is new and arm the leases again.
     * It throws without a fence when the transcript cannot be loaded.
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

    /** One armed timer, by what it was armed for. */
    private sealed interface Timer {
        Instant due();

        /** What to log when it fails: it has no caller to throw to. */
        String failure();
    }

    /** The lease a timer was armed for, as the projection held it then. */
    private record LeaseTimer(String taskId, int attempt, Instant due) implements Timer {
        @Override
        public String failure() {
            return "lease expiry timer failed for task " + taskId + " attempt " + attempt;
        }
    }

    /** A time until which another coordinator can give a task a lease that this one cannot see. */
    private record LookTimer(Instant due) implements Timer {
        @Override
        public String failure() {
            return "look for the work of other coordinators failed";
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
     * Arms a timer that looks at the stored transcript once at {@code due}, unless this
     * coordinator has saved or loaded it since. Every task whose lease another coordinator can
     * start until then is found by one look. Callers hold the coordinator monitor.
     */
    void lookAt(Instant due) {
        if (scheduleLeaseExpiries && state.currentAsOf.isBefore(due)) {
            arm(new LookTimer(due));
        }
    }

    private void arm(Timer timer) {
        if (!armed.add(timer)) return;
        runtimeTasks.submit(() -> {
            try {
                run(timer);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException | Error failure) {
                LOG.log(System.Logger.Level.ERROR, timer.failure(), failure);
                throw failure;
            }
        });
    }

    /** The saves of one timer that were refused because another coordinator had written. */
    private static final class Conflicts {
        private int count;
        private int failedLooks;
        private boolean onReoffer;
    }

    /**
     * Sleeps until the lease ends, and again if the clock was set back or a save was refused in
     * the meantime. The lock is free while it sleeps, and is held for one attempt at a time.
     */
    private void run(Timer timer) throws InterruptedException {
        Conflicts conflicts = new Conflicts();
        boolean again = true;
        while (again) {
            java.time.Duration delay = java.time.Duration.between(clock.instant(), timer.due());
            java.time.Duration pause = conflictPause(conflicts.count + conflicts.failedLooks);
            if (pause.compareTo(delay) > 0) {
                delay = pause;
            }
            if (delay.isPositive()) {
                Thread.sleep(delay);
            }
            lock.lock();
            try {
                again = false;
                again = switch (timer) {
                    case LeaseTimer lease -> attempt(lease, conflicts);
                    case LookTimer look -> !state.closed && !state.publicationFenced()
                            && look(look, conflicts);
                };
            } finally {
                if (!again) {
                    armed.remove(timer);
                    if (retryingLook == timer) {
                        retryingLook = null;
                    }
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
            return look(timer, conflicts);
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
     * Makes sure that this coordinator knows everything that was stored until {@code timer} was
     * due. Nothing is loaded when a save or a load has shown that since, so timers that are due
     * together share one load. Returns whether the timer has to try again, which it also does
     * after a load, because the task it is for may have a lease now. A load that fails does not
     * fence publication. One timer tries it again after a pause and arms what it finds, so the
     * others that are due in the meantime end; its last failure is logged as an error.
     */
    private boolean look(Timer timer, Conflicts conflicts) {
        if (!state.currentAsOf.isBefore(timer.due())) {
            return false;
        }
        if (timer.due().isAfter(clock.instant())) {
            return true;
        }
        if (retryingLook != null && retryingLook != timer) {
            return false;
        }
        try {
            onLook.run();
        } catch (RuntimeException failure) {
            retryingLook = timer;
            if (state.publicationFenced() || ++conflicts.failedLooks == MAX_FAILED_LOOKS) {
                throw failure;
            }
            if (conflicts.failedLooks == 1) {
                LOG.log(System.Logger.Level.WARNING, "could not look for the work of other"
                        + " coordinators; trying again up to " + (MAX_FAILED_LOOKS - 1) + " times", failure);
            }
        }
        return true;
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
