package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.CandidateReviewer.ReviewContext;
import ai.protomolt.proto.delegation.CandidateReviewer.ReviewDecision;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.v1.CandidateReviewIdentity;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.ReviewDeferred;
import ai.protomolt.proto.delegation.v1.ReviewFailed;
import ai.protomolt.proto.delegation.v1.ReviewFailureCode;
import ai.protomolt.proto.delegation.v1.ReviewStarted;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;

import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

/**
 * The coordinator's candidate-review runtime: review-start frame construction, review
 * identity lookup against the recorded transcript, asynchronous reviewer dispatch, and
 * deadline/interruption/infrastructure failure recording. {@link CoordinatorLeaseSchedule} has
 * the timers of the review deadlines.
 *
 * <p>The single lock is preserved: every method either documents that its caller holds
 * the coordinator's {@code lock} (passed to the constructor) or acquires that same
 * lock itself. This class never creates a lock of its own. Frame emission and review
 * application stay with the coordinator behind {@link CoordinatorFrames}, so transcript
 * authority and reducer ordering are unchanged; this runtime decides <em>when</em> a
 * review frame is due, never how a frame becomes durable.
 */
final class CoordinatorReviewRuntime {

    private static final System.Logger LOG =
            System.getLogger(InProcessDelegationCoordinator.class.getName());

    private final ReentrantLock lock;
    private final DelegationCoordinatorState state;
    private final CandidateReviewer reviewer;
    private final Clock clock;
    private final java.time.Duration reviewWindow;
    private final ExecutorService runtimeTasks;
    private final DelegationReducer reducer;
    private final CoordinatorFrames frames;

    private Runnable wakeTimers = () -> { };

    CoordinatorReviewRuntime(ReentrantLock lock, DelegationCoordinatorState state,
            CandidateReviewer reviewer, Clock clock, java.time.Duration reviewWindow,
            ExecutorService runtimeTasks, DelegationReducer reducer, CoordinatorFrames frames) {
        this.lock = Objects.requireNonNull(lock, "lock");
        this.state = Objects.requireNonNull(state, "state");
        this.reviewer = Objects.requireNonNull(reviewer, "reviewer");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.reviewWindow = Objects.requireNonNull(reviewWindow, "reviewWindow");
        this.runtimeTasks = Objects.requireNonNull(runtimeTasks, "runtimeTasks");
        this.reducer = Objects.requireNonNull(reducer, "reducer");
        this.frames = Objects.requireNonNull(frames, "frames");
    }

    /**
     * Registers a callback run under the coordinator lock when a review has failed or was deferred,
     * and when its reviewer comes back after the deadline.
     */
    void wakeTimersWith(Runnable wakeTimers) {
        this.wakeTimers = Objects.requireNonNull(wakeTimers, "wakeTimers");
    }

    /** One pending reviewer invocation: the task under review and its recorded start. */
    record ReviewDispatch(String taskId, ReviewStarted started) {
    }

    /**
     * Builds the review-start payload for one candidate identity. Callers hold the
     * coordinator monitor. The deadline is the start instant plus the configured review
     * window; retry linkage fields appear exactly when a retry supplied them.
     */
    ReviewStarted newReviewStart(CandidateReviewIdentity identity,
            String previousInvocation, String retryId) {
        var startedAt = DelegationTimes.toTimestamp(clock.instant());
        ReviewStarted.Builder started = ReviewStarted.newBuilder()
                .setIdentity(identity).setStartedAt(startedAt)
                .setDeadline(DelegationTimes.toTimestamp(
                        DelegationTimes.toInstant(startedAt).plus(reviewWindow)));
        if (!previousInvocation.isEmpty()) started.setPreviousInvocationId(previousInvocation);
        if (!retryId.isEmpty()) started.setRetryId(retryId);
        return started.build();
    }

    /**
     * Builds and validates the coordinator frame carrying one review start. Callers hold
     * the coordinator monitor.
     */
    DelegateResponse reviewStartFrame(TaskRuntime task, long seq, ReviewStarted started) {
        DelegateResponse frame = DelegateResponse.newBuilder()
                .setFrameId(UUID.randomUUID().toString()).setTaskId(task.taskId)
                .setSeq(seq).setSentAt(started.getStartedAt())
                .setReviewStarted(started).build();
        DelegationValidation.validate(frame);
        return frame;
    }

    /** The transcript entry of the task's current offer. Callers hold the monitor. */
    TranscriptEntry selectedOfferEntry(TaskRuntime task) {
        for (int i = state.entries.size() - 1; i >= 0; i--) {
            TranscriptEntry entry = state.entries.get(i);
            if (entry.hasCoordinatorFrame() && entry.getCoordinatorFrame().hasOffer()
                    && entry.getCoordinatorFrame().getTaskId().equals(task.taskId)
                    && entry.getCoordinatorFrame().getOffer().getAttempt() == task.attempt
                    && entry.getWorkerId().equals(task.workerId)) return entry;
        }
        throw new IllegalStateException("current task offer is missing");
    }

    /** The transcript entry of the task's current candidate. Callers hold the monitor. */
    TranscriptEntry selectedCandidateEntry(TaskRuntime task) {
        for (int i = state.entries.size() - 1; i >= 0; i--) {
            TranscriptEntry entry = state.entries.get(i);
            if (entry.hasWorkerFrame() && entry.getWorkerFrame().hasCompletion()
                    && entry.getWorkerFrame().getTaskId().equals(task.taskId)
                    && entry.getWorkerFrame().getCompletion().getAttempt() == task.attempt
                    && entry.getWorkerFrame().getCompletion().getRevision()
                            == task.candidate.getRevision()
                    && entry.getWorkerId().equals(task.workerId)) return entry;
        }
        throw new IllegalStateException("current task candidate is missing");
    }

    /**
     * The task's review state as reduced from the recorded transcript. Callers hold the
     * coordinator monitor.
     */
    DelegationReducer.ReviewState currentReview(TaskRuntime task) {
        DelegationReducer.Result result = reduction();
        if (!result.clean() || !result.tasks().containsKey(task.taskId)) {
            throw new IllegalStateException("current review projection is unavailable");
        }
        return result.tasks().get(task.taskId).review();
    }

    /**
     * The transcript reduction at the current transcript version: when no entry has been
     * appended since the last reduction the cached {@link DelegationReducer.Result} (an
     * immutable value) is reused instead of copying and re-reducing the full history.
     * Callers hold the coordinator monitor.
     */
    private DelegationReducer.Result reduction() {
        if (state.reduced == null || state.reducedVersion != state.transcriptVersion) {
            state.reduced = reducer.reduce(state.transcriptBuilder().build());
            state.reducedVersion = state.transcriptVersion;
        }
        return state.reduced;
    }

    /**
     * Whether the task's open review is still the one {@code started} began, against the
     * live latches and the reduced transcript. Callers hold the coordinator monitor.
     */
    boolean isCurrentReview(TaskRuntime task, ReviewStarted started) {
        return !state.closed && !state.publicationFenced() && task != null
                && isRunning(task, started.getIdentity().getInvocationId());
    }

    /** Whether the review that the task waits for is this invocation. Callers hold the monitor. */
    boolean isRunning(TaskRuntime task, String invocationId) {
        if (task.phase != DelegationReducer.Phase.CANDIDATE) return false;
        DelegationReducer.ReviewState review = currentReview(task);
        return review.status() == DelegationReducer.ReviewStatus.RUNNING
                && review.started().getIdentity().getInvocationId().equals(invocationId);
    }

    /**
     * Records a deadline failure when the running review's deadline has passed, and
     * reports whether the review was settled that way. Callers hold the monitor.
     */
    boolean settleExpiredReview(TaskRuntime task) {
        return settleExpiredReview(task, clock.instant());
    }

    /**
     * Like {@link #settleExpiredReview(TaskRuntime)}, for a caller that has read the clock already.
     * The failure carries {@code now}: with a second read, a clock that is set back in between
     * would give it a time at which the review was not over.
     */
    boolean settleExpiredReview(TaskRuntime task, Instant now) {
        DelegationReducer.ReviewState review = currentReview(task);
        if (review.status() != DelegationReducer.ReviewStatus.RUNNING
                || !isOver(review.started(), now)) return false;
        recordReviewFailure(task, review.started(),
                ReviewFailureCode.REVIEW_FAILURE_CODE_DEADLINE, now);
        return true;
    }

    private static boolean isOver(ReviewStarted started, Instant now) {
        return !DelegationTimes.toInstant(started.getDeadline()).isAfter(now);
    }

    /**
     * Emits the review-failed frame for one started invocation. A review cannot end before it began,
     * so when the clock is behind the one that started it, the failure carries the time of the start.
     * Callers hold the monitor.
     */
    private void recordReviewFailure(TaskRuntime task, ReviewStarted started, ReviewFailureCode code,
            Instant now) {
        Timestamp failedAt = DelegationTimes.toTimestamp(now);
        if (Timestamps.compare(failedAt, started.getStartedAt()) < 0) {
            LOG.log(System.Logger.Level.WARNING, "the clock " + Timestamps.toString(failedAt)
                    + " is behind the coordinator that started the review of task " + task.taskId + " at "
                    + Timestamps.toString(started.getStartedAt())
                    + "; the failure of the review is recorded with the time of its start");
            failedAt = started.getStartedAt();
        }
        frames.emit(state.workerOf(task), task.taskId, task.attempt,
                DelegateResponse.newBuilder().setSentAt(failedAt).setReviewFailed(
                        ReviewFailed.newBuilder().setIdentity(started.getIdentity())
                                .setCode(code)));
        wakeTimers.run();
    }

    /**
     * Fails every review left running in the restored transcript as interrupted. Runs once
     * at coordinator construction, under the coordinator monitor, after replay.
     */
    void recordInterruptedReviews() {
        DelegationReducer.Result result = reduction();
        for (var snapshot : result.tasks().values()) {
            if (snapshot.phase() != DelegationReducer.Phase.CANDIDATE
                    || snapshot.review().status() != DelegationReducer.ReviewStatus.RUNNING)
                continue;
            TaskRuntime task = state.tasks.get(snapshot.taskId());
            recordReviewFailure(task, snapshot.review().started(),
                    ReviewFailureCode.REVIEW_FAILURE_CODE_INTERRUPTED, clock.instant());
        }
    }

    /** All running reviews by task id. Callers hold the coordinator monitor. */
    Map<String, ReviewStarted> runningReviews() {
        return reduction().tasks().values().stream()
                .filter(task -> task.phase() == DelegationReducer.Phase.CANDIDATE
                        && task.review().status() == DelegationReducer.ReviewStatus.RUNNING)
                .collect(Collectors.toMap(DelegationReducer.TaskState::taskId,
                        task -> task.review().started()));
    }

    /**
     * The time by the clock if the reviewer can still end this review, or empty. After the deadline
     * only the timer does that, because it takes over the stored transcript when its save is refused.
     * The timer is woken, in case the clock was set forward. Callers hold the coordinator monitor.
     */
    private Optional<Instant> timeBeforeDeadline(TaskRuntime task, ReviewStarted started) {
        if (!isCurrentReview(task, started)) return Optional.empty();
        Instant now = clock.instant();
        if (!isOver(started, now)) return Optional.of(now);
        wakeTimers.run();
        return Optional.empty();
    }

    /**
     * Fails a review whose reviewer gave no usable answer, unless that came too late. The failure
     * carries the time that was checked. Callers hold the coordinator monitor.
     */
    private void failInTime(TaskRuntime task, ReviewStarted started) {
        timeBeforeDeadline(task, started).ifPresent(now -> recordReviewFailure(task, started,
                ReviewFailureCode.REVIEW_FAILURE_CODE_INFRASTRUCTURE, now));
    }

    /**
     * Dispatches one started review to the configured reviewer on a runtime task. Its deadline
     * timer is armed already. Callers need not hold the coordinator monitor; every projection
     * access inside takes it. A reviewer callback that arrives after its invocation stopped
     * being current — deadline over, manual verdict applied, or coordinator closed —
     * changes nothing.
     */
    void dispatchReview(ReviewDispatch dispatch) {
        try {
            runtimeTasks.submit(() -> {
                ReviewContext context;
                lock.lock();
                try {
                    TaskRuntime task = state.tasks.get(dispatch.taskId());
                    if (timeBeforeDeadline(task, dispatch.started()).isEmpty()) return;
                    context = new ReviewContext(task.taskId, task.workerId,
                            task.offer.getSpec(), task.candidate);
                } finally {
                    lock.unlock();
                }
                ReviewDecision decision;
                try {
                    decision = reviewer.review(context);
                } catch (Exception failure) {
                    lock.lock();
                    try {
                        failInTime(state.tasks.get(dispatch.taskId()), dispatch.started());
                    } finally {
                        lock.unlock();
                    }
                    return;
                }
                lock.lock();
                try {
                    TaskRuntime task = state.tasks.get(dispatch.taskId());
                    if (decision == null) {
                        failInTime(task, dispatch.started());
                        return;
                    }
                    if (timeBeforeDeadline(task, dispatch.started()).isEmpty()) return;
                    try {
                        if (decision instanceof ReviewDecision.Pending) {
                            frames.emit(state.workerOf(task), task.taskId, task.attempt,
                                    DelegateResponse.newBuilder().setReviewDeferred(
                                            ReviewDeferred.newBuilder()
                                                    .setIdentity(dispatch.started().getIdentity())));
                            wakeTimers.run();
                        } else {
                            frames.applyReview(task, decision,
                                    dispatch.started().getIdentity().getInvocationId());
                        }
                    } catch (IllegalArgumentException invalidDecision) {
                        // Also refused when the deadline has passed just now.
                        failInTime(task, dispatch.started());
                    }
                } finally {
                    lock.unlock();
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException rejected) {
            lock.lock();
            try {
                TaskRuntime task = state.tasks.get(dispatch.taskId());
                if (isCurrentReview(task, dispatch.started())) {
                    recordReviewFailure(task, dispatch.started(),
                            ReviewFailureCode.REVIEW_FAILURE_CODE_INFRASTRUCTURE, clock.instant());
                }
            } finally {
                lock.unlock();
            }
        }
    }
}
