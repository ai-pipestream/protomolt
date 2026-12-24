package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.DelegationCoordinatorState.Session;
import ai.protomolt.proto.delegation.DelegationCoordinatorState.TaskRuntime;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator.WorkerResumption;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator.WorkerView;
import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.DelegationReviewBindings;
import ai.protomolt.proto.delegation.v1.AdmissionDecision;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.ReviewStarted;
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
     * Asks the admission policy about one hello and stores the hello. Nothing else changes before
     * the hello is stored, so a refused one leaves the worker's current session as it is. That
     * includes a hello that the policy refuses while an admitted worker is connected under the
     * same id: storing the refusal would shut that worker out.
     */
    private AdmissionDecision recordHello(DelegateRequest frame, boolean conditionalOpen) {
        WorkerHello hello = frame.getHello();
        Session current = publication.state().sessions.get(hello.getWorkerId());
        boolean live = current != null && current.connected;
        if (conditionalOpen && live) {
            throw new WorkerRegistrationConflictException();
        }
        AdmissionPolicy.Decision decision = admissionPolicy.admit(hello);
        AdmissionDecision admission = AdmissionDecision.newBuilder()
                .setAdmitted(decision.admitted())
                .setReason(decision.reason())
                .setSessionId(decision.admitted() ? UUID.randomUUID().toString() : "")
                .build();
        DelegationValidation.validate(admission);
        if (!decision.admitted() && live && current.admitted) {
            LOG.log(System.Logger.Level.WARNING, "refused a second stream for worker "
                    + hello.getWorkerId() + ", which stays connected: " + decision.reason());
            throw new IllegalArgumentException("worker was not admitted: " + decision.reason());
        }
        if (!recordWorkerFrame(hello.getWorkerId(), frame)) {
            throw new IllegalArgumentException(
                    "this hello was already recorded; a new stream needs a new hello");
        }
        return admission;
    }

    /** Makes {@code session}, whose hello is stored, the current session of its worker. */
    private void replaceSession(Session session) {
        DelegationCoordinatorState state = publication.state();
        DelegationReplay.restoreCoordinatorSequences(state, session);
        Session previous = state.sessions.put(session.workerId, session);
        if (previous != null) {
            previous.connected = false;
        }
    }

    /** Emits the admission decision, then resumes the tasks that waited for the worker. */
    private void admit(Session session, AdmissionDecision admission) {
        publication.emit(session, "", 0, DelegateResponse.newBuilder().setAdmission(admission), () -> {
            session.admitted = admission.getAdmitted();
            if (session.admitted) {
                routing.recordWorkerProfiles(session.hello);
            }
        });
        leaseSchedule.resumeRestoredLeases(session);
        if (session.admitted) {
            checkpointReoffer.reofferPendingForConnectedWorker(session);
        }
    }

    private boolean recordWorkerFrame(String workerId, DelegateRequest frame) {
        DelegationCoordinatorState state = publication.state();
        ByteString bytes = frame.toByteString();
        ByteString prior = state.workerFrames.get(frame.getFrameId());
        if (prior != null) {
            if (!prior.equals(bytes)) {
                throw new IllegalArgumentException(
                        "frame id was already used with a different payload");
            }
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
        TranscriptEntry workerEntry = TranscriptEntry.newBuilder()
                .setWorkerId(workerId)
                .setLane(Lane.LANE_WORKER)
                .setWorkerFrame(frame)
                .build();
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
        TranscriptEntry startEntry = TranscriptEntry.newBuilder()
                .setWorkerId(workerId)
                .setLane(Lane.LANE_COORDINATOR)
                .setCoordinatorFrame(startFrame)
                .build();
        publication.appendAll(List.of(workerEntry, startEntry));
        session.commitCoordinatorSeq(task.taskId, task.attempt, seq);
        state.workerFrames.put(frame.getFrameId(), bytes);
        task.phase = DelegationReducer.Phase.CANDIDATE;
        task.candidate = frame.getCompletion();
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
            try {
                CoordinatorReviewRuntime.ReviewDispatch dispatch;
                publication.lock().lock();
                try {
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
            } catch (IllegalArgumentException e) {
                ended = true;
                disconnectSession();
                responseObserver.onError(Status.INVALID_ARGUMENT
                        .withDescription(e.getMessage()).asRuntimeException());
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
                        .withCause(e).asRuntimeException());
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
                AdmissionDecision admission = recordHello(frame, conditionalOpen);
                session = new Session(frame.getHello(), responseObserver);
                replaceSession(session);
                admit(session, admission);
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
                throw new IllegalArgumentException(
                        "worker stream is superseded or not admitted");
            }
            if (recordWorkerFrame(session.workerId, frame)) {
                return handleWorkerFrame(session, frame);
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
