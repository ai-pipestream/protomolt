package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator.Event;
import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.DelegationWorkerView;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.RequestBinding;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.locks.Condition;
import java.util.function.Consumer;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

/**
 * The coordinator's durable transcript publication, frame emission, and cursor-addressable
 * event watch surface.
 *
 * <p>Every append reduces the candidate transcript with {@link DelegationReducer} and persists
 * it to {@link TranscriptRepository} before mutating {@link DelegationCoordinatorState} or
 * signaling waiting event consumers. A persistence failure wakes blocked watchers and fences
 * publication until the coordinator successfully reloads the authoritative transcript.
 */
final class CoordinatorPublication {

    private static final System.Logger LOG =
            System.getLogger(InProcessDelegationCoordinator.class.getName());

    private final ReentrantLock lock;
    private final Condition eventAvailable;
    private final DelegationCoordinatorState state;
    private final DelegationReducer reducer;
    private TranscriptRepository transcripts;
    private final Clock clock;
    private Runnable onCommit = () -> { };
    private Runnable onFence = () -> { };
    /**
     * The keyed catalog request the current thread is executing, if any. Every entry that
     * thread appends while it is set carries the binding, in the same transcript commit as
     * the frame itself.
     */
    private final ThreadLocal<RequestBinding> activeBinding = new ThreadLocal<>();

    CoordinatorPublication(ReentrantLock lock, DelegationCoordinatorState state,
            DelegationReducer reducer, TranscriptRepository transcripts, Clock clock) {
        this.lock = Objects.requireNonNull(lock, "lock");
        this.eventAvailable = lock.newCondition();
        this.state = Objects.requireNonNull(state, "state");
        this.reducer = Objects.requireNonNull(reducer, "reducer");
        this.transcripts = Objects.requireNonNull(transcripts, "transcripts");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    void onCommit(Runnable hook) {
        this.onCommit = Objects.requireNonNull(hook, "hook");
    }

    /** Registers a callback run under the coordinator lock whenever publication is fenced. */
    void onFence(Runnable hook) {
        this.onFence = Objects.requireNonNull(hook, "hook");
    }

    /**
     * Runs {@code work} on the calling thread with {@code binding} stamped onto every entry
     * that thread appends. Entries other threads append in the meantime (lease timers, other
     * workers' streams) are not stamped.
     */
    <T> T bound(RequestBinding binding, Callable<T> work) throws Exception {
        Objects.requireNonNull(binding, "binding");
        if (activeBinding.get() != null) {
            throw new IllegalStateException("a keyed request is already executing on this thread");
        }
        activeBinding.set(binding);
        try {
            return work.call();
        } finally {
            activeBinding.remove();
        }
    }

    /** Returns the shared single-monitor coordinator lock. */
    ReentrantLock lock() {
        return lock;
    }

    /** Returns the coordinator's mutable projection guarded by {@link #lock()}. */
    DelegationCoordinatorState state() {
        return state;
    }

    /** Returns the coordinator clock used for timestamps and lease checks. */
    Clock clock() {
        return clock;
    }

    /**
     * Sequences, validates, persists, and delivers one coordinator frame with no follow-up
     * projection mutation. Callers hold the coordinator monitor.
     */
    void emit(Session session, String taskId, int attempt,
            DelegateResponse.Builder payload) {
        emit(session, taskId, attempt, payload, () -> { });
    }

    /**
     * Sequences, validates, persists, and delivers one coordinator frame, running
     * {@code afterPersist} once the entry is durably recorded. Callers hold the monitor.
     */
    void emit(Session session, String taskId, int attempt,
            DelegateResponse.Builder payload, Runnable afterPersist) {
        DelegateResponse response = nextFrame(session, taskId, attempt, payload);
        append(entry(session, response));
        session.commitCoordinatorSeq(taskId, attempt, response.getSeq());
        afterPersist.run();
        deliver(session, response);
    }

    /**
     * Builds and checks the next coordinator frame of one scope, for a caller that stores it
     * together with another entry. The session does not count it yet. A payload that already has a
     * time keeps it: the caller has decided something at that time. Callers hold the monitor.
     */
    DelegateResponse nextFrame(Session session, String taskId, int attempt,
            DelegateResponse.Builder payload) {
        if (!payload.hasSentAt()) {
            payload.setSentAt(DelegationTimes.toTimestamp(clock.instant()));
        }
        DelegateResponse response = payload
                .setFrameId(UUID.randomUUID().toString())
                .setTaskId(taskId)
                .setSeq(session.peekNextCoordinatorSeq(taskId, attempt))
                .build();
        InvalidContentsException.check(() -> DelegationValidation.validate(response));
        return response;
    }

    /** The transcript entry of one coordinator frame. */
    static TranscriptEntry entry(Session session, DelegateResponse response) {
        return TranscriptEntry.newBuilder()
                .setWorkerId(session.workerId)
                .setLane(Lane.LANE_COORDINATOR)
                .setCoordinatorFrame(response)
                .build();
    }

    /**
     * Delivers an already-committed coordinator frame to a live worker stream. A stream that was
     * refused gets the refusal and no frame about a task. A stream delivery failure disconnects
     * the live observer without rolling back the persisted entry. Callers hold the coordinator
     * monitor.
     */
    void deliver(Session session, DelegateResponse response) {
        if (session.connected && (session.admitted || response.hasAdmission())) {
            try {
                session.responses.onNext(DelegationWorkerView.frame(withNextNumbers(session, response)));
            } catch (RuntimeException deliveryFailure) {
                // The transcript and live projection have already committed. A broken
                // stream cannot undo the decision; the worker can replay the event feed.
                session.connected = false;
                LOG.log(System.Logger.Level.WARNING,
                        "worker response stream failed for worker " + session.workerId
                                + "; recorded frame remains available for replay");
            }
        }
        // A dead stream gets nothing; the recorded frame is on the event feed and the
        // next stream for this worker continues the coordinator sequence past it.
    }

    /**
     * Adds the worker's next numbers to an offer, because an earlier program of the worker may have
     * sent messages about the task. The recorded frame stays without them, and so does an offer that
     * they would make too large.
     */
    private DelegateResponse withNextNumbers(Session session, DelegateResponse response) {
        if (!response.hasOffer()) {
            return response;
        }
        DelegateResponse numbered = response.toBuilder().setOpenTask(DelegationReplay.nextNumbers(
                DelegationReplay.workerResumption(state.entries, session.workerId),
                response.getTaskId(), response.getOffer().getAttempt())).build();
        return numbered.getSerializedSize() <= DelegationValidation.MAX_FRAME_BYTES ? numbered : response;
    }

    boolean matchesRequest(TranscriptEntry entry) {
        return Objects.equals(activeBinding.get(), entry.hasRequestBinding() ? entry.getRequestBinding() : null);
    }

    /** Review identity must hash the exact entry that the keyed request will commit. */
    TranscriptEntry bind(TranscriptEntry entry) {
        RequestBinding binding = activeBinding.get();
        if (binding == null || binding == entry.getRequestBinding()) {
            return entry;
        }
        // Settling an expired review can precede a retry. Its failure frame commits
        // independently and must never satisfy a retry whose start was not saved.
        if (DelegationReviewRetryAction.NAME.equals(binding.getOperation())
                && !entry.getCoordinatorFrame().hasReviewStarted()) {
            return entry;
        }
        return entry.toBuilder().setRequestBinding(binding).build();
    }

    /** Validates, persists, and records a single transcript entry. Callers hold the monitor. */
    void append(TranscriptEntry entry) {
        appendAll(List.of(entry));
    }

    /**
     * Validates, reduces, persists, and records a batch of transcript entries atomically under
     * the coordinator monitor, fencing publication if persistence fails.
     */
    void appendAll(List<TranscriptEntry> unbound) {
        state.requireOpen();
        List<TranscriptEntry> batch = activeBinding.get() == null
                ? unbound : unbound.stream().map(this::bind).toList();
        Transcript candidate = state.transcriptBuilder().addAllEntries(batch).build();
        DelegationReducer.Result result = reducer.reduce(candidate);
        if (!result.clean()) {
            DelegationReducer.Finding finding = result.findings().getFirst();
            throw new IllegalArgumentException(finding.kind() + ": " + finding.error());
        }
        Instant asked = clock.instant();
        try {
            transcripts.save(candidate);
        } catch (TranscriptConflictException conflict) {
            fencePublication(conflict);
            throw conflict;
        } catch (RuntimeException uncertain) {
            fencePublication(uncertain);
            if (isCasConflict(uncertain)) {
                throw new TranscriptConflictException(
                        "transcript compare-and-set revision conflict", uncertain);
            }
            throw new IllegalStateException("transcript publication is unavailable", uncertain);
        } catch (Error uncertain) {
            fencePublication(uncertain);
            throw uncertain;
        }
        state.currentAsOf = asked;
        for (TranscriptEntry entry : batch) {
            state.record(entry);
        }
        state.reduced = result;
        state.reducedVersion = state.transcriptVersion;
        onCommit.run();
        eventAvailable.signalAll();
    }

    /**
     * Recovers a coordinator (fenced or unfenced) by loading authoritative state from a fresh
     * repository view, replaying it into a new projection, and only when that replay succeeds
     * swapping it in and clearing the publication fence. A failed load or replay leaves the
     * current projection untouched and fenced. Live worker streams the transcript still admits
     * are carried across; {@code afterRestore} receives them. Callers hold the coordinator
     * monitor.
     */
    void recoverFromTranscript(Consumer<List<Session>> afterRestore) {
        recoverFromTranscript(loaded -> { }, afterRestore);
    }

    /**
     * Recovers as {@link #recoverFromTranscript(Consumer)} does, but asks {@code check} first. It
     * receives the loaded entries before they replace the projection, and refuses them by
     * throwing, which leaves the projection untouched and fenced.
     */
    void recoverFromTranscript(Consumer<List<TranscriptEntry>> check, Consumer<List<Session>> afterRestore) {
        if (state.closed) {
            throw new IllegalStateException("coordinator is closed");
        }
        Instant asked = clock.instant();
        TranscriptRepository fresh;
        Optional<Transcript> loaded;
        try {
            fresh = transcripts.freshForRecovery();
            loaded = fresh.load();
        } catch (RuntimeException | Error failure) {
            fencePublication(failure);
            throw failure;
        }
        restoreFrom(fresh, loaded, asked, check, afterRestore, true);
    }

    /**
     * Loads the stored transcript although no save was refused, and takes it over as
     * {@link #recoverFromTranscript(Consumer, Consumer)} does when it holds anything new. A load
     * that fails changes nothing: publication is not fenced, because no save is in doubt. The
     * coordinator monitor is free during the load. A save or a reload in that time has shown
     * more than this load, whose result is then dropped. Callers do not hold the monitor.
     *
     * @param fence whether what was loaded fences publication when it cannot be taken over
     */
    void lookForNewEntries(Consumer<List<TranscriptEntry>> check, Consumer<List<Session>> afterRestore,
            boolean fence) {
        Instant asked;
        long version;
        TranscriptRepository fresh;
        lock.lock();
        try {
            if (state.closed || state.publicationFenced()) return;
            asked = clock.instant();
            version = state.transcriptVersion;
            fresh = transcripts.freshForRecovery();
        } finally {
            lock.unlock();
        }
        Optional<Transcript> loaded = fresh.load();
        lock.lock();
        try {
            if (state.closed || state.publicationFenced() || state.transcriptVersion != version) return;
            if (loaded.map(Transcript::getEntriesList).orElse(List.of()).equals(state.entries)) {
                state.currentAsOf = asked;
                return;
            }
            restoreFrom(fresh, loaded, asked, check, afterRestore, fence);
        } finally {
            lock.unlock();
        }
    }

    private void restoreFrom(TranscriptRepository fresh, Optional<Transcript> loaded, Instant asked,
            Consumer<List<TranscriptEntry>> check, Consumer<List<Session>> afterRestore, boolean fence) {
        boolean restored = false;
        try {
            DelegationCoordinatorState rebuilt = new DelegationCoordinatorState();
            rebuilt.currentAsOf = asked;
            loaded.ifPresent(transcript -> DelegationReplay.restore(reducer, rebuilt, transcript));
            check.accept(rebuilt.entries);
            List<Session> carried = state.adoptReloaded(rebuilt);
            transcripts = fresh;
            restored = true;
            afterRestore.accept(carried);
        } catch (RuntimeException | Error failure) {
            // A save that failed after the restore has already fenced with its own cause.
            if (restored ? !state.publicationFenced() : fence) {
                fencePublication(failure);
            }
            throw failure;
        }
        eventAvailable.signalAll();
    }

    /** Signals all blocked event watchers when the coordinator closes. Callers hold the monitor. */
    void signalWatchers() {
        eventAvailable.signalAll();
    }

    /** Whether the feed goes at least up to this cursor. */
    boolean hasEventsUpTo(long cursor) {
        lock.lock();
        try {
            return cursor <= (state.events.isEmpty() ? 0 : state.events.getLast().cursor());
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns all events after a cursor, optionally restricted to one task and to one lane.
     *
     * @param lane the only lane to return, or {@link Lane#LANE_UNSPECIFIED} for both
     */
    List<Event> eventsAfter(String taskId, Lane lane, long afterCursor) {
        lock.lock();
        try {
            state.requireOpen();
            return matching(taskId, lane, afterCursor).toList();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Blocks until an event that {@link #eventsAfter} returns appears or the timeout elapses.
     */
    Optional<Event> waitForEvent(String taskId, Lane lane, long afterCursor, Duration timeout)
            throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        long remaining = timeout.toNanos();
        lock.lock();
        try {
            while (true) {
                state.requireOpen();
                Optional<Event> event = matching(taskId, lane, afterCursor).findFirst();
                if (event.isPresent() || remaining <= 0) {
                    return event;
                }
                remaining = eventAvailable.awaitNanos(remaining);
            }
        } finally {
            lock.unlock();
        }
    }

    private void fencePublication(Throwable failure) {
        state.publicationFailure = failure;
        eventAvailable.signalAll();
        onFence.run();
    }

    /**
     * Whether a save was refused for another reason than a stale revision: the repository reports
     * that one as {@code ABORTED}, and uses {@code FAILED_PRECONDITION} for a missing writer grant
     * and the like. Taking over the stored transcript does not help then.
     */
    static boolean isRefusedForGood(TranscriptConflictException conflict) {
        return conflict.getCause() instanceof StatusRuntimeException refused
                && refused.getStatus().getCode() == Status.Code.FAILED_PRECONDITION;
    }

    private static boolean isCasConflict(Throwable failure) {
        if (failure instanceof StatusRuntimeException sre) {
            Status.Code code = sre.getStatus().getCode();
            return code == Status.Code.ABORTED || code == Status.Code.FAILED_PRECONDITION;
        }
        return false;
    }

    private Stream<Event> matching(String taskId, Lane lane, long afterCursor) {
        return state.events.stream()
                .filter(event -> event.cursor() > afterCursor)
                .filter(event -> taskId == null || taskId.isEmpty()
                        || event.taskId().equals(taskId))
                .filter(event -> lane == Lane.LANE_UNSPECIFIED || event.entry().getLane() == lane);
    }
}
