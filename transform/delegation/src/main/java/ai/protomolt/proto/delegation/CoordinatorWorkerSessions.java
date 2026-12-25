package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator.Scope;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator.WorkerResumption;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator.WorkerView;
import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.DelegationReviewBindings;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.v1.AdmissionDecision;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.OpenTask;
import ai.protomolt.proto.delegation.v1.ReviewStarted;
import ai.protomolt.proto.delegation.v1.SessionResumption;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Worker session and stream lifecycle management: stream observer binding, admission
 * handshakes, resumption state queries, and worker-lane frame recording and dispatch.
 *
 * <p>All projection reads and mutations execute under {@link CoordinatorPublication#lock()};
 * reviewer execution is dispatched only after releasing that monitor.
 */
final class CoordinatorWorkerSessions {

    private static final System.Logger LOG =
            System.getLogger(InProcessDelegationCoordinator.class.getName());

    private final AdmissionPolicy admissionPolicy;
    private final CoordinatorPublication publication;
    private final CoordinatorReviewRuntime reviewRuntime;
    private final CoordinatorLeaseSchedule leaseSchedule;
    private final CoordinatorRoutingRuntime routing;
    private final CoordinatorCheckpointReoffer checkpointReoffer;

    CoordinatorWorkerSessions(AdmissionPolicy admissionPolicy,
            CoordinatorPublication publication,
            CoordinatorReviewRuntime reviewRuntime,
            CoordinatorLeaseSchedule leaseSchedule,
            CoordinatorRoutingRuntime routing,
            CoordinatorCheckpointReoffer checkpointReoffer) {
        this.admissionPolicy = Objects.requireNonNull(admissionPolicy, "admissionPolicy");
        this.publication = Objects.requireNonNull(publication, "publication");
        this.reviewRuntime = Objects.requireNonNull(reviewRuntime, "reviewRuntime");
        this.leaseSchedule = Objects.requireNonNull(leaseSchedule, "leaseSchedule");
        this.routing = Objects.requireNonNull(routing, "routing");
        this.checkpointReoffer = Objects.requireNonNull(checkpointReoffer, "checkpointReoffer");
    }

    /** Opens a worker request observer, optionally refusing replacement of a live session. */
    StreamObserver<DelegateRequest> delegate(
            StreamObserver<DelegateResponse> responseObserver, boolean conditionalOpen) {
        Objects.requireNonNull(responseObserver, "responseObserver");
        return new WorkerStreamObserver(responseObserver, conditionalOpen);
    }

    /** Checks exact live observer identity, not merely a matching worker hello. */
    boolean ownsCurrentSession(String workerId, StreamObserver<DelegateResponse> observer) {
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            Session current = state.sessions.get(workerId);
            return current != null && current.connected && current.admitted
                    && current.responses == observer;
        } finally {
            publication.lock().unlock();
        }
    }

    /** Rebuilds one worker's sender-side sequence state from the recorded transcript. */
    WorkerResumption workerResumption(String workerId) {
        Objects.requireNonNull(workerId, "workerId");
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            return DelegationReplay.workerResumption(state.entries, workerId);
        } finally {
            publication.lock().unlock();
        }
    }

    /** Returns the current worker registrations in first-seen order. */
    List<WorkerView> workers() {
        publication.lock().lock();
        try {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            return state.sessions.values().stream()
                    .map(session -> new WorkerView(session.workerId, session.admitted,
                            session.connected, session.hello))
                    .toList();
        } finally {
            publication.lock().unlock();
        }
    }

    /**
     * Checks one hello, asks the admission policy about it, and stores it with the answer, in one
     * save. Nothing else is stored before that, so a refused hello, or one that cannot be saved,
     * leaves the worker's current session as it is. That includes a hello that the policy refuses
     * while an admitted worker is connected under the same id: storing the refusal would shut
     * that worker out. A stream that was refused earlier and is still open does not hold the id.
     *
     * <p>Only the first refusal of a worker after an admission is stored. A worker that keeps
     * trying would fill the transcript with the others.
     *
     * <p>A frame id or a number that is wrong counts before the policy does, because a refusal
     * tells the worker that its number is still free.
     *
     * @throws HelloRefusedException if the hello is refused and not stored
     * @throws HelloUsedException if the hello is not stored because its number is too low
     * @throws HelloAheadException if the hello is not stored because its number is too high
     */
    private DelegateResponse recordHello(Session session, DelegateRequest frame, boolean conditionalOpen) {
        DelegationCoordinatorState state = publication.state();
        Session current = state.sessions.get(session.workerId);
        boolean live = current != null && current.connected && current.admitted;
        if (conditionalOpen && live) {
            throw new WorkerRegistrationConflictException();
        }
        ByteString bytes = frame.toByteString();
        if (isRecorded(frame, bytes)) {
            throw new IllegalArgumentException(
                    "this hello was already recorded; a new stream needs a new hello");
        }
        requireNextNumber(session.workerId, frame.getSeq(), live);
        // After a restart, the leases of a worker have no timer until its next hello.
        leaseSchedule.armRestoredLeases(session.workerId);
        AdmissionPolicy.Decision decision = decide(session.hello);
        DelegationReplay.restoreCoordinatorSequences(state, session);
        DelegateResponse answer = admissionFrame(session, decision);
        if (!decision.admitted() && live) {
            LOG.log(System.Logger.Level.WARNING, "refused a second stream for worker "
                    + session.workerId + ", which stays connected: " + decision.reason());
            throw new HelloRefusedException(decision.reason());
        }
        if (!decision.admitted() && current != null && current.refused) {
            LOG.log(System.Logger.Level.INFO, "refused worker " + session.workerId
                    + " again: " + decision.reason());
            throw new HelloRefusedException(decision.reason());
        }
        publication.appendAll(List.of(workerEntry(session.workerId, frame),
                CoordinatorPublication.entry(session, answer)));
        state.workerFrames.put(frame.getFrameId(), bytes);
        session.commitCoordinatorSeq("", 0, answer.getSeq());
        session.answered(decision.admitted());
        return answer;
    }

    private void requireNextNumber(String workerId, long number, boolean live) {
        long expected = 1 + DelegationReplay.workerResumption(publication.state().entries, workerId)
                .lastSequence(new Scope("", 0));
        if (number > expected) {
            throw new HelloAheadException(number, expected, live);
        }
        if (number < expected) {
            throw new HelloUsedException(number, expected, live);
        }
    }

    /** An argument that the policy cannot handle says nothing against the hello or its number. */
    private AdmissionPolicy.Decision decide(WorkerHello hello) {
        try {
            return admissionPolicy.admit(hello);
        } catch (IllegalArgumentException failure) {
            throw new IllegalStateException("the admission policy failed: " + failure.getMessage(), failure);
        }
    }

    private DelegateResponse admissionFrame(Session session, AdmissionPolicy.Decision decision) {
        try {
            return publication.nextFrame(session, "", 0, DelegateResponse.newBuilder()
                    .setAdmission(AdmissionDecision.newBuilder()
                            .setAdmitted(decision.admitted())
                            .setReason(decision.reason())
                            .setSessionId(decision.admitted() ? UUID.randomUUID().toString() : "")));
        } catch (IllegalArgumentException invalid) {
            LOG.log(System.Logger.Level.WARNING, "the admission decision for worker "
                    + session.workerId + " cannot be stored", invalid);
            throw new HelloRefusedException(
                    "the admission decision cannot be stored: " + invalid.getMessage());
        }
    }

    /**
     * Makes {@code session}, whose hello and answer are stored, the current session of its worker,
     * sends the answer, and resumes the tasks that waited for the worker. A refused worker may never
     * return, so its leases are left to their timers.
     */
    private void openSession(Session session, DelegateResponse answer) {
        Session previous = publication.state().sessions.put(session.workerId, session);
        if (previous != null) {
            previous.connected = false;
        }
        if (session.admitted) {
            routing.recordWorkerProfiles(session.hello);
        }
        publication.deliver(session, withNextNumbers(session, answer));
        if (session.admitted) {
            leaseSchedule.resumeRestoredLeases(session);
            checkpointReoffer.reofferPendingForConnectedWorker(session);
        }
    }

    /**
     * Adds what the worker needs to go on: its open tasks, and the numbers of its next frames. That
     * goes to the stream alone. The transcript has it already, and a coordinator of an earlier
     * version refuses to load fields that it does not know.
     */
    private DelegateResponse withNextNumbers(Session session, DelegateResponse answer) {
        if (!session.admitted) {
            return answer;
        }
        DelegationCoordinatorState state = publication.state();
        List<TaskRuntime> open = state.tasks.values().stream()
                .filter(task -> task.workerId.equals(session.workerId) && isOpen(task.phase)).toList();
        if (open.size() > DelegationValidation.MAX_OPEN_TASKS) {
            // A part of them would tell the worker that the others are over.
            return answer;
        }
        WorkerResumption recorded = DelegationReplay.workerResumption(state.entries, session.workerId);
        SessionResumption.Builder resumption = SessionResumption.newBuilder();
        for (TaskRuntime task : open) {
            Scope attempt = new Scope(task.taskId, task.attempt);
            resumption.addOpenTasks(OpenTask.newBuilder()
                    .setTaskId(task.taskId)
                    .setAttempt(task.attempt)
                    .setNextSeq(recorded.lastSequence(attempt) + 1)
                    .setNextMessageSeq(recorded.lastSequence(new Scope(task.taskId, 0)) + 1)
                    .setNextProgressSeq(recorded.lastProgressSequence(attempt) + 1)
                    .setNextCheckpointSeq(recorded.lastCheckpointSequence(attempt) + 1));
        }
        return answer.toBuilder()
                .setAdmission(answer.getAdmission().toBuilder().setResumption(resumption)).build();
    }

    private static boolean isOpen(DelegationReducer.Phase phase) {
        return switch (phase) {
            case OFFERED, LEASED, CANDIDATE -> true;
            case REJECTED, BLOCKED, FAILED, CANCELLED, EXPIRED, ACCEPTED -> false;
        };
    }

    /** Whether this very frame is stored. Refuses another frame that uses its id. */
    private boolean isRecorded(DelegateRequest frame, ByteString bytes) {
        ByteString prior = publication.state().workerFrames.get(frame.getFrameId());
        if (prior != null && !prior.equals(bytes)) {
            throw new IllegalArgumentException(
                    "frame id was already used with a different payload");
        }
        return prior != null;
    }

    private static TranscriptEntry workerEntry(String workerId, DelegateRequest frame) {
        return TranscriptEntry.newBuilder()
                .setWorkerId(workerId)
                .setLane(Lane.LANE_WORKER)
                .setWorkerFrame(frame)
                .build();
    }

    private boolean recordWorkerFrame(String workerId, DelegateRequest frame) {
        DelegationCoordinatorState state = publication.state();
        ByteString bytes = frame.toByteString();
        if (isRecorded(frame, bytes)) {
            return false;
        }
        // The reducer accepts a task message or a cancelled notice from any admitted worker,
        // so a frame about another worker's task has to be refused here, before it is stored.
        TaskRuntime task = state.tasks.get(frame.getTaskId());
        if (task != null) {
            task.requireAssignedTo(workerId);
        }
        // The timer can wake late. Check new lease-bound frames against the
        // current clock while holding the same lock that publishes the frame.
        // A committed identical retry returned above must remain replayable.
        if (task != null && !task.expiry.isAfter(publication.clock().instant())
                && ((frame.hasAccept() && task.phase == DelegationReducer.Phase.OFFERED
                        && frame.getAccept().getAttempt() == task.attempt)
                    || (frame.hasCheckpoint() && task.phase == DelegationReducer.Phase.LEASED
                        && frame.getCheckpoint().getAttempt() == task.attempt)
                    || (frame.hasCompletion() && task.phase == DelegationReducer.Phase.LEASED
                        && frame.getCompletion().getAttempt() == task.attempt))) {
            throw new IllegalArgumentException("task lease has expired");
        }
        if (task != null && frame.hasAccept()
                && task.phase == DelegationReducer.Phase.OFFERED
                && frame.getAccept().getAttempt() == task.attempt) {
            Session activeSession = state.sessions.get(workerId);
            if (activeSession != null && activeSession.admitted) {
                routing.verifyAcceptance(activeSession, task, frame.getAccept());
            }
        }
        TranscriptEntry workerEntry = workerEntry(workerId, frame);
        if (frame.hasCompletion()) {
            recordCompletion(workerId, frame, bytes, task, publication.bind(workerEntry));
            return true;
        }
        publication.append(workerEntry);
        state.workerFrames.put(frame.getFrameId(), bytes);
        return true;
    }

    private void recordCompletion(String workerId, DelegateRequest frame, ByteString bytes,
            TaskRuntime task, TranscriptEntry workerEntry) {
        if (task == null) {
            throw new IllegalArgumentException("completion names no task");
        }
        DelegationCoordinatorState state = publication.state();
        Session session = state.requireAdmittedWorker(workerId);
        TranscriptEntry offerEntry = reviewRuntime.selectedOfferEntry(task);
        var identity = DelegationReviewBindings.identity(offerEntry, workerEntry,
                UUID.randomUUID().toString());
        ReviewStarted started = reviewRuntime.newReviewStart(identity, "", "");
        long seq = session.peekNextCoordinatorSeq(task.taskId, task.attempt);
        DelegateResponse startFrame = reviewRuntime.reviewStartFrame(task, seq, started);
        publication.appendAll(List.of(workerEntry, CoordinatorPublication.entry(session, startFrame)));
        session.commitCoordinatorSeq(task.taskId, task.attempt, seq);
        state.workerFrames.put(frame.getFrameId(), bytes);
        task.phase = DelegationReducer.Phase.CANDIDATE;
        task.candidate = frame.getCompletion();
        leaseSchedule.scheduleReviewDeadline(task.taskId, started);
        publication.deliver(session, startFrame);
    }

    private CoordinatorReviewRuntime.ReviewDispatch handleWorkerFrame(Session session,
            DelegateRequest frame) {
        if (!session.admitted) {
            throw new IllegalArgumentException("worker was not admitted");
        }
        TaskRuntime task = publication.state().requireTask(frame.getTaskId());
        if (frame.hasSettlement()) {
            if (!frame.getSettlement().getProfileId().isEmpty()
                    && task.acceptedProfileId.isEmpty()) {
                task.acceptedProfileId = frame.getSettlement().getProfileId();
            }
            if (!frame.getSettlement().getModelUsed().isEmpty()) {
                task.latestModelUsed = frame.getSettlement().getModelUsed();
            }
        }
        switch (frame.getPayloadCase()) {
            case ACCEPT -> {
                task.phase = DelegationReducer.Phase.LEASED;
                if (!frame.getAccept().getProfileId().isEmpty()) {
                    task.acceptedProfileId = frame.getAccept().getProfileId();
                }
                // The timer of the offer serves the lease too, unless the clock was set back after it.
                leaseSchedule.scheduleExpiry(task);
            }
            case REJECT -> {
                task.phase = DelegationReducer.Phase.REJECTED;
                task.leaseGeneration++;
            }
            case HEARTBEAT -> leaseSchedule.renew(task);
            case PROGRESS -> {
                // The transcript and event feed carry the full update.
            }
            case CHECKPOINT -> {
                Checkpoint cp = frame.getCheckpoint();
                if (cp.getAttempt() == task.attempt) {
                    task.latestCheckpoint = CheckpointReference.newBuilder()
                            .setAttempt(cp.getAttempt())
                            .setCheckpointSeq(cp.getCheckpointSeq())
                            .setResumeToken(cp.getResumeToken())
                            .build();
                }
            }
            case BLOCKED -> {
                task.phase = DelegationReducer.Phase.BLOCKED;
                task.leaseGeneration++;
            }
            case FAILED -> {
                task.phase = DelegationReducer.Phase.FAILED;
                task.leaseGeneration++;
            }
            case CANCELLED -> {
                // Cancellation is already terminal when the coordinator emits it.
            }
            case TASK_MESSAGE -> {
                if (frame.getTaskMessage().hasSettlement()
                        && !frame.getTaskMessage().getSettlement().getModelUsed().isEmpty()) {
                    task.latestModelUsed =
                            frame.getTaskMessage().getSettlement().getModelUsed();
                }
            }
            case COMPLETION -> {
                return new CoordinatorReviewRuntime.ReviewDispatch(task.taskId,
                        reviewRuntime.currentReview(task).started());
            }
            default -> throw new IllegalArgumentException("unexpected worker payload");
        }
        return null;
    }

    private final class WorkerStreamObserver implements StreamObserver<DelegateRequest> {

        private final StreamObserver<DelegateResponse> responseObserver;
        private final boolean conditionalOpen;
        private String workerId = "";
        private Session session;
        private boolean ended;

        WorkerStreamObserver(StreamObserver<DelegateResponse> responseObserver,
                boolean conditionalOpen) {
            this.responseObserver = responseObserver;
            this.conditionalOpen = conditionalOpen;
        }

        @Override
        public void onNext(DelegateRequest frame) {
            if (ended) {
                return;
            }
            boolean unread = false;
            try {
                CoordinatorReviewRuntime.ReviewDispatch dispatch;
                publication.lock().lock();
                try {
                    unread = publication.state().publicationFenced();
                    dispatch = acceptFrame(frame);
                } finally {
                    publication.lock().unlock();
                }
                if (dispatch != null) {
                    reviewRuntime.dispatchReview(dispatch);
                }
            } catch (WorkerRegistrationConflictException e) {
                ended = true;
                responseObserver.onError(Status.ALREADY_EXISTS
                        .withDescription("worker already has a connected session")
                        .asRuntimeException());
            } catch (HelloRefusedException e) {
                ended = true;
                responseObserver.onError(Status.PERMISSION_DENIED
                        .withDescription(e.getMessage()).asRuntimeException());
            } catch (HelloAheadException e) {
                ended = true;
                responseObserver.onError(Status.FAILED_PRECONDITION.withDescription(e.getMessage())
                        .asRuntimeException(HelloNumbers.trailers(e.refusal())));
            } catch (HelloUsedException e) {
                ended = true;
                responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage())
                        .asRuntimeException(HelloNumbers.trailers(e.refusal())));
            } catch (IllegalArgumentException e) {
                ended = true;
                disconnectSession();
                responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage())
                        .asRuntimeException(e instanceof RefusedFrameException refused ? refused.trailers() : null));
            } catch (RuntimeException e) {
                ended = true;
                disconnectSession();
                String cause = e.getClass().getSimpleName();
                if (e.getMessage() != null) {
                    cause += ": " + e.getMessage();
                }
                LOG.log(System.Logger.Level.WARNING,
                        workerId.isEmpty()
                                ? "worker stream failed before its hello: " + cause
                                : "worker stream failed for worker " + workerId + ": " + cause,
                        e);
                responseObserver.onError(Status.INTERNAL
                        .withDescription("delegation coordinator failed: " + cause)
                        .withCause(e).asRuntimeException(unread || e instanceof TranscriptConflictException conflict
                                && !CoordinatorPublication.isRefusedForGood(conflict)
                                ? RefusedFrameException.noFrameToBlame() : null));
            }
        }

        private CoordinatorReviewRuntime.ReviewDispatch acceptFrame(DelegateRequest frame) {
            DelegationCoordinatorState state = publication.state();
            state.requireOpen();
            DelegationValidation.validate(frame);
            if (session == null) {
                if (!frame.hasHello()) {
                    throw new IllegalArgumentException(
                            "the first worker frame must be hello");
                }
                workerId = frame.getHello().getWorkerId();
                Session opened = new Session(frame.getHello(), responseObserver);
                try {
                    DelegateResponse answer = recordHello(opened, frame, conditionalOpen);
                    session = opened;
                    openSession(session, answer);
                } finally {
                    leaseSchedule.wakeTimers();
                }
                return null;
            }
            if (frame.hasHello()) {
                throw new IllegalArgumentException(
                        "hello may only be the first frame on a stream");
            }
            // A later hello can replace this stream's session. Reject an
            // old sender before recording even a valid next-sequence frame;
            // closing the old stream must not disconnect its replacement.
            if (state.sessions.get(session.workerId) != session
                    || !session.connected || !session.admitted) {
                throw new RefusedFrameException("", "worker stream is superseded or not admitted", null);
            }
            try {
                return takeFrame(frame);
            } catch (IllegalArgumentException refused) {
                throw new RefusedFrameException(frame.getFrameId(), refused.getMessage(), refused);
            }
        }

        private CoordinatorReviewRuntime.ReviewDispatch takeFrame(DelegateRequest frame) {
            if (recordWorkerFrame(session.workerId, frame)) {
                CoordinatorReviewRuntime.ReviewDispatch dispatch = handleWorkerFrame(session, frame);
                switch (frame.getPayloadCase()) {
                    case ACCEPT, PROGRESS, CHECKPOINT, TASK_MESSAGE, CANCELLED -> {
                        // These end no lease and change no expiry. The timer of an offer also serves its lease.
                    }
                    default -> leaseSchedule.wakeTimers();
                }
                return dispatch;
            }
            return null;
        }

        private void disconnectSession() {
            publication.lock().lock();
            try {
                if (session != null) {
                    session.connected = false;
                }
            } finally {
                publication.lock().unlock();
            }
        }

        @Override
        public void onError(Throwable throwable) {
            ended = true;
            disconnectSession();
        }

        @Override
        public void onCompleted() {
            ended = true;
            disconnectSession();
            responseObserver.onCompleted();
        }
    }
}
