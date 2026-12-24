package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.CandidateReviewer.ReviewDecision;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.contract.ProfileScorecards;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.AgentDelegationServiceGrpc;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateRequestOrBuilder;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.DeliverableContract;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RequestBinding;
import ai.protomolt.proto.delegation.v1.RetryCandidateReviewRequest;
import ai.protomolt.proto.delegation.v1.RetryCandidateReviewResponse;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.TaskMessage;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import ai.protomolt.proto.grpc.workflow.v1.ArtifactReference;
import com.google.protobuf.util.JsonFormat;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * In-memory delegation coordinator for embedded servers, tests, and MCP long polling.
 * The wire transcript remains the source of truth and is checked by
 * {@link DelegationReducer} after every accepted frame.
 *
 * <p>The coordinator is a single-lock state machine: every projection mutation happens
 * under the one {@code lock}, whether driven by the live path or by transcript replay at
 * construction. The mutable projection lives in {@code DelegationCoordinatorState}, replay
 * in {@code DelegationReplay}, durable publication and event watching in
 * {@code CoordinatorPublication}, the candidate-review runtime and settlement in
 * {@code CoordinatorReviewRuntime} and {@code CoordinatorReviewSettlement}, the lease clock
 * in {@code CoordinatorLeaseSchedule}, task offer and cancellation dispatch in
 * {@code CoordinatorTaskDispatch}, and worker stream sessions in
 * {@code CoordinatorWorkerSessions}. All package-private collaborators share the
 * coordinator's lock and never create one of their own.
 */
public final class InProcessDelegationCoordinator
        extends AgentDelegationServiceGrpc.AgentDelegationServiceImplBase
        implements AutoCloseable {

    private static final Duration DEFAULT_REVIEW_WINDOW = Duration.ofSeconds(300);
    private static final long MIN_REVIEW_WINDOW_SECONDS = 1;
    private static final long MAX_REVIEW_WINDOW_SECONDS = 3600;

    private final ReentrantLock lock = new ReentrantLock();
    private final ExecutorService runtimeTasks = Executors.newVirtualThreadPerTaskExecutor();
    private final DelegationReducer reducer = new DelegationReducer();
    private final DelegationCoordinatorState projection = new DelegationCoordinatorState();
    private final CoordinatorFrames frames = new CoordinatorFrames() {
        @Override
        public void emit(Session session, String taskId, int attempt,
                DelegateResponse.Builder payload) {
            publication.emit(session, taskId, attempt, payload);
        }

        @Override
        public void emit(Session session, String taskId, int attempt,
                DelegateResponse.Builder payload, Runnable afterPersist) {
            publication.emit(session, taskId, attempt, payload, afterPersist);
        }

        @Override
        public void applyReview(TaskRuntime task, ReviewDecision decision,
                String invocationId) {
            reviewSettlement.applyReview(task, decision, invocationId);
        }
    };
    private final CoordinatorPublication publication;
    private final CoordinatorRoutingRuntime routing;
    private final CoordinatorReviewRuntime reviewRuntime;
    private final CoordinatorLeaseSchedule leaseSchedule;
    private final CoordinatorReviewSettlement reviewSettlement;
    private final CoordinatorTaskDispatch taskDispatch;
    private final CoordinatorWorkerSessions workerSessions;

    /** Selected worker, winning profile, and emitted offer for a policy-routed task. */
    public record RoutedOffer(String workerId, String profileId, TaskOffer offer) {
        public RoutedOffer {
            Objects.requireNonNull(workerId, "workerId");
            Objects.requireNonNull(profileId, "profileId");
            Objects.requireNonNull(offer, "offer");
        }
    }

    /** Material for a first offer, supplied only after committed replay has been ruled out. */
    public record InitialOffer(TaskSpec spec, Duration leaseDuration,
            String startBindingSha256) {
        public InitialOffer {
            Objects.requireNonNull(spec, "spec");
            Objects.requireNonNull(leaseDuration, "leaseDuration");
            Objects.requireNonNull(startBindingSha256, "startBindingSha256");
        }
    }

    /** Creates a coordinator that admits workers and leaves candidates for manual review. */
    public InProcessDelegationCoordinator() {
        this(AdmissionPolicy.allowAll(), CandidateReviewer.manual(), Clock.systemUTC(),
                new InMemoryTranscriptRepository());
    }

    /** Creates a coordinator with explicit admission and review policies. */
    public InProcessDelegationCoordinator(AdmissionPolicy admissionPolicy,
            CandidateReviewer reviewer) {
        this(admissionPolicy, reviewer, Clock.systemUTC(),
                new InMemoryTranscriptRepository());
    }

    /** Creates a coordinator with an injectable clock for deterministic lease tests. */
    public InProcessDelegationCoordinator(AdmissionPolicy admissionPolicy,
            CandidateReviewer reviewer, Clock clock) {
        this(admissionPolicy, reviewer, clock, new InMemoryTranscriptRepository());
    }

    /**
     * Creates a coordinator with an explicit durable transcript repository. Any transcript
     * already present is validated and restored into the live in-memory projection.
     */
    public InProcessDelegationCoordinator(AdmissionPolicy admissionPolicy,
            CandidateReviewer reviewer, Clock clock, TranscriptRepository transcripts) {
        this(admissionPolicy, reviewer, clock, transcripts,
                DEFAULT_REVIEW_WINDOW, true, true);
    }

    /**
     * Creates a coordinator with an explicit durable transcript repository and candidate
     * review deadline window.
     */
    public InProcessDelegationCoordinator(AdmissionPolicy admissionPolicy,
            CandidateReviewer reviewer, Clock clock, TranscriptRepository transcripts,
            Duration reviewWindow) {
        this(admissionPolicy, reviewer, clock, transcripts, reviewWindow, true, true);
    }

    // Allows tests to hold the expiry timer idle while advancing the injected clock.
    InProcessDelegationCoordinator(AdmissionPolicy admissionPolicy,
            CandidateReviewer reviewer, Clock clock, TranscriptRepository transcripts,
            boolean scheduleLeaseExpiries) {
        this(admissionPolicy, reviewer, clock, transcripts,
                DEFAULT_REVIEW_WINDOW, scheduleLeaseExpiries, true);
    }

    InProcessDelegationCoordinator(AdmissionPolicy admissionPolicy,
            CandidateReviewer reviewer, Clock clock, TranscriptRepository transcripts,
            Duration reviewWindow, boolean scheduleLeaseExpiries,
            boolean scheduleReviewDeadlines) {
        Objects.requireNonNull(admissionPolicy, "admissionPolicy");
        Objects.requireNonNull(reviewer, "reviewer");
        Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(transcripts, "transcripts");
        Objects.requireNonNull(reviewWindow, "reviewWindow");
        if (reviewWindow.getNano() != 0
                || reviewWindow.getSeconds() < MIN_REVIEW_WINDOW_SECONDS
                || reviewWindow.getSeconds() > MAX_REVIEW_WINDOW_SECONDS) {
            throw new IllegalArgumentException(
                    "review window must be whole seconds in 1..3600");
        }
        this.publication = new CoordinatorPublication(
                lock, projection, reducer, transcripts, clock);
        this.routing = new CoordinatorRoutingRuntime(
                publication, ModelProfileStore.inMemory());
        this.publication.onCommit(routing::syncPersistedProfiles);
        this.reviewRuntime = new CoordinatorReviewRuntime(lock, projection, reviewer, clock,
                reviewWindow, runtimeTasks, reducer, frames);
        this.leaseSchedule = new CoordinatorLeaseSchedule(lock, projection, clock,
                transcripts.saveTimeout(), scheduleLeaseExpiries, scheduleReviewDeadlines,
                runtimeTasks, frames, reviewRuntime);
        this.reviewRuntime.wakeTimersWith(leaseSchedule::wakeTimers);
        this.publication.onFence(leaseSchedule::endWaiting);
        this.reviewSettlement = new CoordinatorReviewSettlement(
                publication, reviewRuntime, leaseSchedule);
        this.taskDispatch = new CoordinatorTaskDispatch(publication, leaseSchedule, routing);
        CoordinatorCheckpointReoffer checkpointReoffer = new CoordinatorCheckpointReoffer(
                publication, taskDispatch, routing);
        this.leaseSchedule.onLeaseExpired(checkpointReoffer::reofferIfEligible);
        this.leaseSchedule.onConflict(this::catchUp);
        this.leaseSchedule.onLook(() -> look(true));
        this.workerSessions = new CoordinatorWorkerSessions(
                admissionPolicy, publication, reviewRuntime, leaseSchedule, routing,
                checkpointReoffer);
        lock.lock();
        try {
            transcripts.load().ifPresent(transcript ->
                    DelegationReplay.restore(reducer, projection, transcript));
            projection.sessions.values().stream()
                    .filter(s -> s.admitted)
                    .forEach(s -> routing.recordWorkerProfiles(s.hello));
            routing.syncPersistedProfiles();
            reviewRuntime.recordInterruptedReviews();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public StreamObserver<DelegateRequest> delegate(
            StreamObserver<DelegateResponse> responseObserver) {
        return workerSessions.delegate(responseObserver, false);
    }

    /** Opens a bridge-owned worker only if no admitted and connected session owns its identity. */
    StreamObserver<DelegateRequest> delegateIfNoConnectedSession(
            StreamObserver<DelegateResponse> responseObserver) {
        return workerSessions.delegate(responseObserver, true);
    }

    /** Exact live observer identity, not merely a matching worker hello. */
    boolean ownsCurrentSession(String workerId, StreamObserver<DelegateResponse> observer) {
        return workerSessions.ownsCurrentSession(workerId, observer);
    }

    /**
     * Offers a new task attempt to an admitted worker.
     *
     * @return the emitted offer
     */
    public TaskOffer offer(String workerId, String taskId, TaskSpec spec,
            Duration leaseDuration) {
        return offer(workerId, taskId, spec, leaseDuration, null);
    }

    /**
     * Offers a new task attempt with an optional checkpoint from a prior attempt.
     *
     * @return the emitted offer
     */
    public TaskOffer offer(String workerId, String taskId, TaskSpec spec,
            Duration leaseDuration, CheckpointReference resumeFrom) {
        return confirmRefusal(() ->
                taskDispatch.offer(workerId, taskId, spec, leaseDuration, resumeFrom));
    }

    /** Offers a task attempt binding {@code startBindingSha256} inside the authoritative offer. */
    public TaskOffer offerIdempotent(String workerId, String taskId, TaskSpec spec,
            Duration leaseDuration, CheckpointReference resumeFrom, String startBindingSha256) {
        return confirmRefusal(() -> taskDispatch.offer(workerId, taskId, spec, leaseDuration,
                resumeFrom, startBindingSha256));
    }

    /**
     * Routes a task attempt across connected, admitted workers using the coordinator's
     * registered poster {@link RoutingPolicy} (or {@code policyOverride} when non-null).
     */
    public RoutedOffer routeOffer(String taskId, TaskSpec spec, Duration leaseDuration,
            CheckpointReference resumeFrom, RoutingPolicy policyOverride) {
        return routeOffer(taskId, spec, leaseDuration, resumeFrom, policyOverride, "");
    }

    /** Routes a task attempt binding {@code startBindingSha256} inside the authoritative offer. */
    public RoutedOffer routeOffer(String taskId, TaskSpec spec, Duration leaseDuration,
            CheckpointReference resumeFrom, RoutingPolicy policyOverride,
            String startBindingSha256) {
        var request = new CoordinatorTaskDispatch.RouteRequest(
                taskId, spec, leaseDuration, resumeFrom, policyOverride, startBindingSha256);
        return confirmRefusal(() -> taskDispatch.routeOffer(request));
    }

    /** Attaches a backing {@link ModelProfileStore} and synchronizes empirical scorecards. */
    public InProcessDelegationCoordinator attachProfileStore(ModelProfileStore store) {
        lock.lock();
        try {
            projection.requireOpen();
            routing.attachProfileStore(store);
            return this;
        } finally {
            lock.unlock();
        }
    }

    /** Registers a {@link ModelProfile} in the coordinator's catalog. */
    public void registerProfile(ModelProfile profile) {
        lock.lock();
        try {
            projection.requireOpen();
            routing.registerProfile(profile);
        } finally {
            lock.unlock();
        }
    }

    /** Registers multiple {@link ModelProfile}s in the coordinator's catalog. */
    public void registerProfiles(java.util.Collection<ModelProfile> profiles) {
        lock.lock();
        try {
            projection.requireOpen();
            routing.registerProfiles(profiles);
        } finally {
            lock.unlock();
        }
    }

    /** Compiles and installs the poster's {@link RoutingPolicy} enforced on offers and accepts. */
    public void setRoutingPolicy(RoutingPolicy policy) {
        lock.lock();
        try {
            projection.requireOpen();
            routing.setPosterPolicy(policy);
        } finally {
            lock.unlock();
        }
    }

    /** Returns the currently installed poster {@link RoutingPolicy}. */
    public RoutingPolicy routingPolicy() {
        lock.lock();
        try {
            projection.requireOpen();
            return routing.posterPolicy();
        } finally {
            lock.unlock();
        }
    }

    /** Returns all registered {@link ModelProfile}s overlaid with empirical scorecards. */
    public List<ModelProfile> profiles() {
        lock.lock();
        try {
            projection.requireOpen();
            return routing.profiles();
        } finally {
            lock.unlock();
        }
    }

    /** Looks up one registered {@link ModelProfile} overlaid with empirical scorecards. */
    public Optional<ModelProfile> profile(String profileId) {
        lock.lock();
        try {
            projection.requireOpen();
            return routing.profile(profileId);
        } finally {
            lock.unlock();
        }
    }

    /** Returns the servable {@link ModelProfile}s of one registered worker with live scores. */
    public List<ModelProfile> workerProfiles(String workerId) {
        Objects.requireNonNull(workerId, "workerId");
        lock.lock();
        try {
            projection.requireOpen();
            Session session = projection.sessions.get(workerId);
            return session == null ? List.of() : routing.workerProfiles(session);
        } finally {
            lock.unlock();
        }
    }

    /** Returns the authoritative settlement summary for one task's latest attempt. */
    public Optional<ProfileScorecards.SettlementSummary> settlement(String taskId) {
        lock.lock();
        try {
            projection.requireOpen();
            return routing.settlement(taskId);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Creates exactly one first offer for a caller-persisted task UUID. An exact retry
     * reads the original committed offer under the publication lock; it never calls
     * {@code newOffer}, checks current admission, renews the lease or publishes a frame.
     * The predicate must be pure and verify the domain-separated request/spec/lease
     * binding. The supplier must be read-only; both run while publication is locked.
     */
    public TaskOffer offerOnce(String workerId, String taskId,
            Predicate<TaskOffer> matchesCommitted, Supplier<InitialOffer> newOffer) {
        return taskDispatch.offerOnce(workerId, taskId, matchesCommitted, newOffer);
    }

    /** Applies an external review decision to its identified completion candidate. */
    public void review(String taskId, int attempt, int revision, ReviewDecision decision) {
        confirmRefusal(() -> {
            reviewSettlement.review(taskId, attempt, revision, decision);
            return null;
        });
    }

    /** Retries only the latest failed invocation of the current candidate. */
    public RetryCandidateReviewResponse retryCandidateReview(
            RetryCandidateReviewRequest request) {
        return confirmRefusal(() -> reviewSettlement.retryCandidateReview(request));
    }

    /**
     * Sends a non-transitioning task message from the coordinator to one worker.
     * The message is recorded and sequenced like any other frame but never moves
     * the lifecycle; the task must be assigned to the worker, and the worker must be
     * admitted. A disconnected worker reads it from the event feed when it reconnects.
     *
     * @return the emitted message, with its generated id and timestamp
     */
    public TaskMessage sendMessage(String workerId, String taskId, TaskMessageKind kind,
            String text, String replyTo, List<ArtifactReference> artifacts) {
        var message = new CoordinatorTaskDispatch.OutboundMessage(taskId, kind, text, replyTo, artifacts);
        return confirmRefusal(() -> taskDispatch.sendMessage(workerId, message));
    }

    /** A snapshot of one worker stream's registration state. */
    public record WorkerView(String workerId, boolean admitted, boolean connected,
            WorkerHello hello) {
        public WorkerView {
            Objects.requireNonNull(workerId, "workerId");
            Objects.requireNonNull(hello, "hello");
        }
    }

    /**
     * One (task, attempt) sequence scope of a worker stream. Session frames
     * (hello, admission) use the empty task id and attempt 0; task messages
     * sequence in their task's attempt-0 scope.
     */
    public record Scope(String taskId, int attempt) {
        public Scope {
            Objects.requireNonNull(taskId, "taskId");
        }
    }

    /**
     * One worker's sender-side high-water marks, rebuilt from the recorded
     * transcript: the last recorded frame sequence of each worker-lane scope, and
     * the last recorded progress and checkpoint sequence of each task scope. A
     * replacement stream for the same worker id seeds its counters from these
     * values so it continues the scopes instead of rewinding them; a worker the
     * transcript has never seen gets empty maps and starts every scope at 1.
     */
    public record WorkerResumption(Map<Scope, Long> sequences,
            Map<Scope, Integer> progressSequences,
            Map<Scope, Integer> checkpointSequences) {
        public WorkerResumption {
            sequences = Map.copyOf(Objects.requireNonNull(sequences, "sequences"));
            progressSequences = Map.copyOf(
                    Objects.requireNonNull(progressSequences, "progressSequences"));
            checkpointSequences = Map.copyOf(
                    Objects.requireNonNull(checkpointSequences, "checkpointSequences"));
        }

        /** The last recorded sequence of one scope, 0 when the scope has no frames. */
        public long lastSequence(Scope scope) {
            return sequences.getOrDefault(scope, 0L);
        }

        /** The last recorded progress sequence of one scope, 0 when none. */
        public int lastProgressSequence(Scope scope) {
            return progressSequences.getOrDefault(scope, 0);
        }

        /** The last recorded checkpoint sequence of one scope, 0 when none. */
        public int lastCheckpointSequence(Scope scope) {
            return checkpointSequences.getOrDefault(scope, 0);
        }
    }

    /**
     * Rebuilds one worker's sender-side sequence state from the recorded
     * transcript. The transcript is the source of truth: a frame the coordinator
     * never accepted is not in it, so a replacement stream seeded from this
     * resumption can neither replay a recorded frame nor skip one. Seeding a
     * replacement stream from the resumption is what lets a same-worker
     * re-registration after a coordinator restart or a stream failure continue
     * the transcript's sequence scopes instead of rewinding them.
     */
    public WorkerResumption workerResumption(String workerId) {
        return workerSessions.workerResumption(workerId);
    }

    /** Returns the current worker registrations, in first-seen order. */
    public List<WorkerView> workers() {
        return workerSessions.workers();
    }

    /**
     * Refuses a worker's frame that no later moment can make valid, before it goes to the worker's
     * stream. The stream refuses it as well, but it ends with that, and its answer is the same as
     * for a failed save. A coordinator that cannot publish knows too little to refuse here, so the
     * stream answers then. It also answers a sender that is not admitted or not the worker's current
     * stream, because such a sender is told nothing about any task.
     */
    void requireStillOpenFor(String workerId, StreamObserver<DelegateResponse> sender, String taskId,
            DelegateRequestOrBuilder frame) {
        lock.lock();
        try {
            if (projection.closed || projection.publicationFenced()
                    || !ownsCurrentSession(workerId, sender)) {
                return;
            }
            TaskRuntime task = projection.requireTask(taskId);
            task.requireAssignedTo(workerId);
            task.requireStillOpenFor(frame, publication.clock().instant());
        } finally {
            lock.unlock();
        }
    }

    /** Cancels the current offer or lease. */
    public void cancel(String taskId, String reason) {
        confirmRefusal(() -> {
            taskDispatch.cancel(taskId, reason);
            return null;
        });
    }

    /**
     * Expires every live lease whose declared expiry is at or before {@code now}. The
     * lease clock covers the worker's obligation only: a submitted candidate waits for
     * its review without a deadline, so a task in the candidate phase never expires
     * here, and a revision request re-arms the lease when it hands the task back.
     */
    public int expireLeases(Instant now) {
        Objects.requireNonNull(now, "now");
        lock.lock();
        try {
            projection.requireOpen();
            return leaseSchedule.expireLeases(now);
        } finally {
            lock.unlock();
        }
    }

    /**
     * The deliverable types the offered tasks declare, as a proto3 JSON type registry.
     *
     * <p>A deliverable's type is declared by the offer, not by this process's build, so a
     * caller sending or reading one as JSON needs the types the live tasks name and nothing
     * else can supply them. A contract that does not link contributes no type: every
     * candidate against it is refused by the reducer anyway.
     *
     * @return a registry over every distinct deliverable type the coordinator's tasks declare
     */
    public JsonFormat.TypeRegistry deliverableTypes() {
        return taskDispatch.deliverableTypes();
    }

    /** The current offer's contract for one task, if its offer declared one. */
    public Optional<DeliverableContract> deliverableContract(String taskId) {
        return taskDispatch.deliverableContract(taskId);
    }

    /** Returns the current replayable transcript. */
    public Transcript transcript() {
        lock.lock();
        try {
            projection.requireOpen();
            return projection.transcriptBuilder().build();
        } finally {
            lock.unlock();
        }
    }

    /** Returns all events after a cursor, optionally restricted to one task. */
    public List<Event> eventsAfter(String taskId, long afterCursor) {
        return eventsAfter(taskId, Lane.LANE_UNSPECIFIED, afterCursor);
    }

    /** Like {@link #eventsAfter(String, long)}, restricted to one lane unless it is unspecified. */
    List<Event> eventsAfter(String taskId, Lane lane, long afterCursor) {
        return publication.eventsAfter(taskId, lane, afterCursor);
    }

    /**
     * Blocks until a matching event appears after {@code afterCursor} or the timeout
     * elapses. Blocking is safe on a virtual thread and maps directly to an MCP
     * long-poll tool.
     */
    public Optional<Event> waitForEvent(String taskId, long afterCursor, Duration timeout)
            throws InterruptedException {
        return waitForEvent(taskId, Lane.LANE_UNSPECIFIED, afterCursor, timeout);
    }

    /** Like {@link #waitForEvent(String, long, Duration)}, restricted to one lane unless it is unspecified. */
    Optional<Event> waitForEvent(String taskId, Lane lane, long afterCursor, Duration timeout)
            throws InterruptedException {
        return publication.waitForEvent(taskId, lane, afterCursor, timeout);
    }

    /** Reduces the current transcript for diagnostics or persistence gates. */
    public DelegationReducer.Result state() {
        lock.lock();
        try {
            projection.requireOpen();
            return reducer.reduce(projection.transcriptBuilder().build());
        } finally {
            lock.unlock();
        }
    }

    /**
     * Runs a request that this coordinator can refuse for good because of what it knows of a task.
     * Another coordinator on the same stored transcript can know more, so after such a refusal this
     * one looks at what is stored and runs the request a second time. The second answer counts. A
     * request that goes through costs no look.
     *
     * <p>A thread that already holds the publication lock gets the refusal as it is: the load would
     * keep everybody waiting. It is inside a keyed request, whose outer part does this.
     *
     * @throws TranscriptUnreadException when the stored transcript cannot be read, or does not
     *     continue the one that this coordinator knows. Neither fences publication.
     */
    <T, E extends Exception> T confirmRefusal(Request<T, E> request) throws E {
        try {
            return request.run();
        } catch (Exception refusal) {
            if (!StateRefusal.is(refusal) || lock.isHeldByCurrentThread()) {
                throw refusal;
            }
            try {
                lookFor("confirm this refusal: " + refusal.getMessage());
            } catch (TranscriptUnreadException unread) {
                unread.addSuppressed(refusal);
                throw unread;
            }
        }
        return request.run();
    }

    /**
     * Looks at what is stored when a caller has read further in the event feed than this coordinator
     * knows it: the caller has read those events at another coordinator on the same transcript.
     *
     * @throws TranscriptUnreadException as {@link #confirmRefusal} does
     */
    void catchUpWithReaderOf(long cursor) {
        if (!publication.hasEventsUpTo(cursor)) {
            lookFor("find event " + cursor + " of the feed");
        }
    }

    private void lookFor(String purpose) {
        try {
            look(false);
        } catch (RuntimeException unread) {
            throw new TranscriptUnreadException(purpose, unread);
        }
    }

    /** A request that has changed nothing when it is refused. */
    @FunctionalInterface
    interface Request<T, E extends Exception> {
        T run() throws E;
    }

    /** How often this coordinator has replaced what it knew with a stored transcript. */
    long reloads() {
        lock.lock();
        try {
            return projection.reloads;
        } finally {
            lock.unlock();
        }
    }

    /** Returns {@code true} when transcript publication is fenced after a conflict or failure. */
    public boolean isPublicationFenced() {
        lock.lock();
        try {
            return projection.publicationFenced();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reconciles this coordinator from authoritative persisted transcript storage, clearing any
     * publication fence without overwriting newer committed events from competing coordinators.
     */
    public void reloadFromTranscript() {
        lock.lock();
        try {
            publication.recoverFromTranscript(this::afterReload);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Re-derives what a reload replaced: routing profiles of admitted workers, interrupted
     * reviews, and the timer of every task that waits for one, whether or not its worker is
     * connected. Callers hold the coordinator monitor.
     */
    private void afterReload(List<Session> carried) {
        restoreProfiles();
        reviewRuntime.recordInterruptedReviews();
        leaseSchedule.resumeReloadedTasks(carried);
    }

    /**
     * Takes over what another coordinator wrote when that made the save of a lease timer fail.
     * A refusal that taking over cannot cure is thrown again, and publication stays fenced with
     * it: the repository reports a stale revision as {@code ABORTED}, and uses
     * {@code FAILED_PRECONDITION} for a missing writer grant and the like. Another coordinator
     * only adds entries, so a stored transcript that does not continue this one was not written
     * by one. Callers hold the coordinator monitor.
     */
    private void catchUp(TranscriptConflictException conflict) {
        if (conflict.getCause() instanceof StatusRuntimeException refused
                && refused.getStatus().getCode() == Status.Code.FAILED_PRECONDITION) {
            throw conflict;
        }
        try {
            publication.recoverFromTranscript(
                    loaded -> requireContinuation(loaded, conflict), carried -> afterCatchUp());
        } catch (RuntimeException | Error failure) {
            if (failure != conflict) {
                failure.addSuppressed(conflict);
            }
            throw failure;
        }
    }

    /**
     * Takes over what another coordinator wrote without a refused save. Callers do not hold the
     * coordinator monitor, because the load can take long.
     *
     * @param fence whether a stored transcript that cannot be taken over fences publication
     */
    private void look(boolean fence) {
        publication.lookForNewEntries(loaded -> requireContinuation(loaded, new TranscriptConflictException(
                "the stored transcript does not continue the one that this coordinator saved")),
                carried -> afterCatchUp(), fence);
    }

    private void requireContinuation(List<TranscriptEntry> loaded, TranscriptConflictException refusal) {
        List<TranscriptEntry> known = projection.entries;
        if (loaded.size() <= known.size() || !loaded.subList(0, known.size()).equals(known)) {
            throw refusal;
        }
    }

    /**
     * Like {@link #afterReload}, but does not interrupt running reviews: the coordinator that wrote
     * the newer entries may still be running them. They get a timer, in case it is gone. An elapsed
     * lease is left to its timer, which can take another conflict. The other coordinator can hand a
     * candidate back with a new lease until the deadline of its review, so this one looks again
     * then. Callers hold the coordinator monitor.
     */
    private void afterCatchUp() {
        restoreProfiles();
        leaseSchedule.resumeReloadedTasks(List.of());
        leaseSchedule.scheduleAdoptedReviews();
    }

    private void restoreProfiles() {
        projection.sessions.values().stream()
                .filter(s -> s.admitted)
                .forEach(s -> routing.recordWorkerProfiles(s.hello));
        routing.syncPersistedProfiles();
    }

    /**
     * The lock that guards the projection and every append. A keyed request holds it from the
     * search for an earlier commit to its own commit. It is taken after a bridge's mutation lock.
     */
    ReentrantLock publicationLock() {
        return lock;
    }

    /**
     * Runs one keyed catalog request with {@code binding} recorded on every transcript entry
     * its commit appends on the calling thread.
     */
    <T> T executeBound(RequestBinding binding, Callable<T> work) throws Exception {
        return publication.bound(binding, work);
    }

    /**
     * The entries a keyed catalog request with the same caller, operation, scope and key committed,
     * with the binding it committed them under, or empty when no such request committed.
     */
    Optional<DelegationCoordinatorState.BoundCommit> committedRequest(RequestBinding binding) {
        Objects.requireNonNull(binding, "binding");
        lock.lock();
        try {
            projection.requireOpen();
            DelegationCoordinatorState.BoundCommit commit = projection.boundCommits.get(
                    DelegationIdempotency.key(binding));
            return commit == null
                    ? Optional.empty()
                    : Optional.of(new DelegationCoordinatorState.BoundCommit(
                            commit.binding(), List.copyOf(commit.entries())));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reconciles this coordinator from authoritative persisted transcript storage and returns the
     * authoritative reduced state of {@code taskId}, if present.
     */
    public Optional<DelegationReducer.TaskState> reloadTaskFromTranscript(String taskId) {
        Objects.requireNonNull(taskId, "taskId");
        lock.lock();
        try {
            publication.recoverFromTranscript(this::afterReload);
            DelegationReducer.Result reduced = reducer.reduce(
                    projection.transcriptBuilder().build());
            return Optional.ofNullable(reduced.tasks().get(taskId));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() {
        lock.lock();
        try {
            if (projection.closed) {
                return;
            }
            projection.closed = true;
            projection.sessions.values().stream().filter(session -> session.connected)
                    .forEach(session -> session.responses.onCompleted());
            projection.sessions.values().forEach(session -> session.connected = false);
            publication.signalWatchers();
        } finally {
            lock.unlock();
        }
        runtimeTasks.shutdownNow();
    }

    /** One cursor-addressable transcript event. */
    public record Event(long cursor, TranscriptEntry entry) {
        public Event {
            Objects.requireNonNull(entry, "entry");
        }

        /** Task id, empty for session events. */
        public String taskId() {
            return entry.getLane() == Lane.LANE_WORKER
                    ? entry.getWorkerFrame().getTaskId()
                    : entry.getCoordinatorFrame().getTaskId();
        }

        /** Worker stream that carried the event. */
        public String workerId() {
            return entry.getWorkerId();
        }
    }
}
