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

    private final ReentrantLock lock;
    private final DelegationCoordinatorState state;
    private final Clock clock;
    private final boolean scheduleLeaseExpiries;
    private final ExecutorService runtimeTasks;
    private final CoordinatorFrames frames;
    private Consumer<TaskRuntime> onLeaseExpired = task -> { };
    private Runnable onConflict = () -> { };
    /** The timers that have not fired yet. */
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
     * date, lift the fence and arm the leases again.
     */
    void onConflict(Runnable catchUp) {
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

    /** Sleeps until the lease ends, again if the clock was set back in the meantime. */
    private void run(LeaseTimer timer) throws InterruptedException {
        while (true) {
            java.time.Duration delay = java.time.Duration.between(clock.instant(), timer.expiry());
            if (delay.isPositive()) {
                Thread.sleep(delay);
            }
            lock.lock();
            try {
                if (isCurrent(timer) && timer.expiry().isAfter(clock.instant())) {
                    continue;
                }
                armed.remove(timer);
                if (isCurrent(timer)
                        && state.tasks.get(timer.taskId()).phase == DelegationReducer.Phase.LEASED) {
                    expireOrCatchUp(timer);
                }
                return;
            } finally {
                lock.unlock();
            }
        }
    }

    /**
     * Expires a lease that is due. When another coordinator has written to the transcript since
     * this one last read it, the save is refused. The projection then takes over what the other
     * one wrote, which arms the lease again if it is still live. An expiry that was saved before
     * the conflict gets its re-offer from here, because no timer is left for it. Callers hold the
     * coordinator monitor.
     */
    private void expireOrCatchUp(LeaseTimer timer) {
        TaskRuntime task = state.tasks.get(timer.taskId());
        try {
            expire(task, "lease deadline elapsed");
        } catch (TranscriptConflictException conflict) {
            onConflict.run();
            while (task.phase == DelegationReducer.Phase.EXPIRED) {
                task = state.tasks.get(timer.taskId());
                try {
                    onLeaseExpired.accept(task);
                    return;
                } catch (TranscriptConflictException again) {
                    onConflict.run();
                }
            }
        }
    }
}
