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
import java.util.stream.Collectors;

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

    private final ReentrantLock lock;
    private final DelegationCoordinatorState state;
    private final Clock clock;
    private final boolean scheduleLeaseExpiries;
    private final ExecutorService runtimeTasks;
    private final CoordinatorFrames frames;
    private Consumer<TaskRuntime> onLeaseExpired = task -> { };
    private Consumer<TranscriptConflictException> onConflict = conflict -> { };
    /** The timers that are not done yet. */
    private final Set<LeaseTimer> armed = new HashSet<>();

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
        scheduleExpiry(task.taskId, task.attempt, task.leaseGeneration, next);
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
        Instant next = clock.instant().plus(lease);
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
        scheduleExpiry(task.taskId, task.attempt, task.leaseGeneration, task.expiry);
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
        onLeaseExpired.accept(task);
    }

    /**
     * Re-arms expiry timers for one session's restored leases: a lease that elapsed while
     * the coordinator was offline expires immediately; a live one gets its timer back. An open
     * offer gets its timer back too, because accepting it arms none. Callers hold the
     * coordinator monitor.
     */
    void resumeRestoredLeases(Session session) {
        for (TaskRuntime task : state.tasks.values()) {
            if (!task.workerId.equals(session.workerId) || !needsTimer(task)) {
                continue;
            }
            if (task.phase == DelegationReducer.Phase.LEASED
                    && !task.expiry.isAfter(clock.instant())) {
                expire(task, "lease deadline elapsed while the coordinator was offline");
            } else {
                scheduleExpiry(task.taskId, task.attempt, task.leaseGeneration, task.expiry);
            }
        }
    }

    /**
     * Re-arms every live lease and open offer after a transcript reload. The workers whose
     * streams were {@code carried} across resume as after a hello. A lease of any other worker
     * only gets its timer back, which fires at once when the lease has elapsed: that worker may
     * never return, and a failure to expire its lease must not fail the reload. Callers hold the
     * coordinator monitor.
     */
    void resumeReloadedLeases(List<Session> carried) {
        carried.forEach(this::resumeRestoredLeases);
        Set<String> resumed = carried.stream()
                .map(session -> session.workerId).collect(Collectors.toSet());
        for (TaskRuntime task : state.tasks.values()) {
            if (needsTimer(task) && !resumed.contains(task.workerId)) {
                scheduleExpiry(task.taskId, task.attempt, task.leaseGeneration, task.expiry);
            }
        }
    }

    private static boolean needsTimer(TaskRuntime task) {
        return task.phase == DelegationReducer.Phase.LEASED
                || task.phase == DelegationReducer.Phase.OFFERED;
    }

    /** One armed expiry timer: the lease it was armed for, as the projection held it then. */
    private record LeaseTimer(String taskId, int attempt, long generation, Instant expiry) {
    }

    /**
     * Whether the lease {@code timer} was armed for is still the task's open lease or offer.
     * Callers hold the coordinator monitor.
     */
    private boolean isCurrent(LeaseTimer timer) {
        TaskRuntime task = state.tasks.get(timer.taskId());
        return !state.closed && !state.publicationFenced()
                && task != null && task.attempt == timer.attempt()
                && task.leaseGeneration == timer.generation()
                && task.expiry.equals(timer.expiry())
                && needsTimer(task);
    }

    /**
     * Arms the expiry timer for one lease generation, unless it already has one: a runtime task
     * sleeps until the expiry and expires the lease only when the task is still on that attempt,
     * that generation, and still leased. The generation counter makes a stale timer a no-op.
     * The timer has no caller to throw to, so a failed expiry or re-offer is logged with its
     * cause. A timer that fires while publication is fenced does nothing: the lease is armed
     * again by the reload that lifts the fence, whether or not its worker is connected.
     * Callers hold the coordinator monitor.
     */
    void scheduleExpiry(String taskId, int attempt, long generation, Instant expiry) {
        if (!scheduleLeaseExpiries) return;
        LeaseTimer timer = new LeaseTimer(taskId, attempt, generation, expiry);
        if (!armed.add(timer)) return;
        runtimeTasks.submit(() -> {
            try {
                run(timer);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException | Error failure) {
                LOG.log(System.Logger.Level.ERROR,
                        "lease expiry timer failed for task " + taskId + " attempt " + attempt,
                        failure);
                throw failure;
            }
        });
    }

    /** The saves of one timer that were refused because another coordinator had written. */
    private static final class Conflicts {
        private int count;
        private boolean onReoffer;

        /** The pause after a refused save, so that a busy coordinator does not keep this one busy. */
        private java.time.Duration pause() {
            return count == 0 ? java.time.Duration.ZERO : java.time.Duration.ofMillis(Math.min(
                    MAX_CONFLICT_PAUSE_MILLIS, FIRST_CONFLICT_PAUSE_MILLIS << Math.min(count - 1, 16)));
        }
    }

    /**
     * Sleeps until the lease ends, and again if the clock was set back or a save was refused in
     * the meantime. The lock is free while it sleeps, and is held for one attempt at a time.
     */
    private void run(LeaseTimer timer) throws InterruptedException {
        Conflicts conflicts = new Conflicts();
        boolean again = true;
        while (again) {
            java.time.Duration delay = java.time.Duration.between(clock.instant(), timer.expiry());
            java.time.Duration pause = conflicts.pause();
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
        if (state.closed) {
            return false;
        }
        if (state.publicationFenced()) {
            // Only a timer that had a conflict waits for the reload, which arms no expired task.
            return conflicts.count > 0;
        }
        TaskRuntime task = state.tasks.get(timer.taskId());
        boolean expired = task != null && task.attempt == timer.attempt()
                && task.phase == DelegationReducer.Phase.EXPIRED;
        if (!expired) {
            if (!isCurrent(timer)) {
                return false;
            }
            if (timer.expiry().isAfter(clock.instant())) {
                return true;
            }
            if (task.phase != DelegationReducer.Phase.LEASED) {
                return false;
            }
        }
        try {
            if (expired) {
                onLeaseExpired.accept(task);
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

    /** Logs the first refused save of a timer, and then ever fewer of them. */
    private static void logConflict(LeaseTimer timer, Conflicts conflicts) {
        if (Integer.bitCount(conflicts.count) == 1) {
            LOG.log(System.Logger.Level.WARNING, "another coordinator wrote to the transcript"
                    + " before the " + (conflicts.onReoffer ? "re-offer" : "expiry") + " of task "
                    + timer.taskId() + " attempt " + timer.attempt() + " was saved; refused "
                    + conflicts.count + " time(s), looking at it again in "
                    + conflicts.pause().toMillis() + " ms");
        }
    }
}
