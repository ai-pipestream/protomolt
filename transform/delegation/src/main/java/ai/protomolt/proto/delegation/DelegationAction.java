package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.ProtoAction;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.delegation.v1.ObservedEvent;
import ai.protomolt.proto.delegation.v1.RequestBinding;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import com.google.protobuf.Message;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/** Shared base for the delegation catalog actions: the bridge plus event rendering. */
abstract class DelegationAction implements ProtoAction {

    @FunctionalInterface
    interface ActionExecution<T extends Message> {
        T run(RequestBinding binding) throws ActionException;
    }

    /**
     * Rebuilds a keyed request's response from the transcript entries its first execution
     * committed. The request is the one being retried, which has the same digest as the
     * first, so response fields that echo the request may be taken from it.
     */
    @FunctionalInterface
    interface CommittedResponse<T extends Message> {
        T from(List<TranscriptEntry> committed) throws ActionException;
    }

    final DelegationBridge bridge;

    DelegationAction(DelegationBridge bridge) {
        this.bridge = Objects.requireNonNull(bridge, "bridge");
    }

    @Override
    public Message execute(Message input, ActionContext context) throws ActionException {
        throw new ActionException("permission-denied", name() + " requires caller identity");
    }

    /**
     * Executes one mutating action with optional caller-supplied idempotency.
     *
     * <p>When {@code idempotencyKey} is empty, {@code execution} runs directly. Otherwise the
     * request's {@link RequestBinding} (principal, action, scope, key and the request's SHA-256) is
     * written onto every transcript entry the execution commits, in the same transcript commit
     * as the entries themselves. A retry first looks for that binding in the coordinator's
     * transcript: a commit under the same key and digest is answered from its entries without
     * executing again, and a commit under the same key with another digest is refused. There
     * is no second ledger that could disagree with the transcript.</p>
     *
     * <p>The coordinator's publication lock is held from that search to the commit. Otherwise a
     * lease timer could take over another coordinator's commit of the same request in between,
     * and the request would run twice.</p>
     *
     * <p>When an execution fails with publication fenced (a compare-and-set conflict or a save
     * whose acknowledgement was lost), the coordinator reloads the authoritative transcript.
     * If the write landed, the retry is answered from it; if it did not, the execution runs
     * once more against the reloaded state. If that attempt is fenced too, a final reload
     * can confirm a matching commit, but the mutation is never attempted a third time.
     * While the authoritative transcript cannot be reached the request fails with
     * {@code delegation-unavailable}, and the same request can be sent again later.</p>
     *
     * <p>A request that is refused for what this coordinator knows of the task runs once more after
     * a look at the stored transcript, see {@link InProcessDelegationCoordinator#confirmRefusal}.
     * Another coordinator can have committed this very request, so the search runs again too. Both
     * locks are free during the look.</p>
     */
    final <T extends Message> T executeIdempotent(String scope, String idempotencyKey,
                                                  Message request,
                                                  Caller caller,
                                                  CommittedResponse<T> committedResponse,
                                                  ActionExecution<T> execution)
            throws ActionException {
        if (idempotencyKey == null || idempotencyKey.isEmpty()) {
            return execution.run(null);
        }
        RequestBinding binding = DelegationIdempotency.binding(caller, name(), scope,
                idempotencyKey, request);
        InProcessDelegationCoordinator coordinator = bridge.coordinator();
        try {
            return coordinator.confirmRefusal(
                    () -> executeKeyed(coordinator, binding, committedResponse, execution));
        } catch (RefusalNotConfirmedException unread) {
            throw failure(unread);
        }
    }

    private <T extends Message> T executeKeyed(InProcessDelegationCoordinator coordinator,
                                               RequestBinding binding,
                                               CommittedResponse<T> committedResponse,
                                               ActionExecution<T> execution) throws ActionException {
        ReentrantLock lock = bridge.mutationLock();
        ReentrantLock publicationLock = coordinator.publicationLock();
        lock.lock();
        publicationLock.lock();
        try {
            reloadIfFenced(coordinator);
            Optional<T> replayed = replayCommitted(coordinator, binding, committedResponse);
            if (replayed.isPresent()) {
                return replayed.get();
            }
            for (int attempt = 1; ; attempt++) {
                try {
                    return runBound(coordinator, binding, execution);
                } catch (ActionException | RuntimeException failure) {
                    if (!coordinator.isPublicationFenced()) {
                        throw failure;
                    }
                    reload(coordinator, failure);
                    Optional<T> landed = replayCommitted(coordinator, binding, committedResponse);
                    if (landed.isPresent()) {
                        return landed.get();
                    }
                    if (attempt == 2) {
                        throw failure;
                    }
                }
            }
        } finally {
            publicationLock.unlock();
            lock.unlock();
        }
    }

    private static <T extends Message> T runBound(InProcessDelegationCoordinator coordinator,
                                                  RequestBinding binding,
                                                  ActionExecution<T> execution)
            throws ActionException {
        try {
            return coordinator.executeBound(binding, () -> execution.run(binding));
        } catch (ActionException | RuntimeException failure) {
            throw failure;
        } catch (Exception unexpected) {
            throw new IllegalStateException("keyed delegation request failed", unexpected);
        }
    }

    private <T extends Message> Optional<T> replayCommitted(
            InProcessDelegationCoordinator coordinator, RequestBinding binding,
            CommittedResponse<T> committedResponse) throws ActionException {
        Optional<DelegationCoordinatorState.BoundCommit> committed =
                coordinator.committedRequest(binding);
        if (committed.isEmpty()) {
            return Optional.empty();
        }
        if (!committed.get().binding().getRequestSha256().equals(binding.getRequestSha256())) {
            throw DelegationFailures.idempotencyConflict(name(), binding.getIdempotencyKey());
        }
        return Optional.of(committedResponse.from(committed.get().entries()));
    }

    private void reloadIfFenced(InProcessDelegationCoordinator coordinator)
            throws ActionException {
        if (coordinator.isPublicationFenced()) {
            reload(coordinator, null);
        }
    }

    private void reload(InProcessDelegationCoordinator coordinator, Exception cause)
            throws ActionException {
        try {
            coordinator.reloadFromTranscript();
        } catch (RuntimeException unavailable) {
            if (cause != null) {
                unavailable.addSuppressed(cause);
            }
            throw DelegationFailures.unavailable(name()
                    + " cannot reach the authoritative transcript to settle a keyed retry: "
                    + (unavailable.getMessage() == null
                            ? unavailable.getClass().getSimpleName() : unavailable.getMessage()),
                    unavailable);
        }
    }

    /**
     * The one committed frame of the given kind among a keyed request's entries, or a
     * failure naming the action when the commit holds none.
     */
    final TranscriptEntry committedFrame(List<TranscriptEntry> committed,
                                         java.util.function.Predicate<TranscriptEntry> kind,
                                         String frameName) throws ActionException {
        for (TranscriptEntry entry : committed) {
            if (kind.test(entry)) {
                return entry;
            }
        }
        throw DelegationFailures.rejected(name() + " idempotency key was bound to a commit"
                + " that holds no " + frameName + " frame");
    }

    @Override
    public String requiredScope() {
        return Scopes.WORKER_COORDINATE;
    }

    /**
     * The deliverable types the coordinator's live tasks declare.
     *
     * <p>A candidate's {@code result} is an {@code Any} whose type the offer named, so it is
     * not on this process's classpath and the default registry resolves nothing. Every
     * delegation verb publishes the coordinator's own types: the candidate verb needs them to
     * parse a submitted deliverable, and the watch and transcript verbs need them to print a
     * recorded one back.
     */
    @Override
    public com.google.protobuf.util.JsonFormat.TypeRegistry typeRegistry() {
        return bridge.deliverableTypes();
    }

    /** One cursor-addressable transcript event as its declared contract message. */
    static ObservedEvent observed(InProcessDelegationCoordinator.Event event) {
        return ObservedEvent.newBuilder()
                .setCursor(event.cursor())
                .setWorkerId(event.workerId())
                .setTaskId(event.taskId())
                .setLane(event.entry().getLane())
                .setEntry(event.entry())
                .build();
    }

    /** The resumption cursor for a returned run: the last event's, or 0 when empty. */
    static long resumeCursor(List<InProcessDelegationCoordinator.Event> events) {
        return events.isEmpty() ? 0 : events.getLast().cursor();
    }

    /** Maps bridge and coordinator failures onto the stable delegation error codes. */
    static ActionException failure(String workerId, RuntimeException e) {
        String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
        if (e instanceof TaskNotAssignedException refusal) {
            return DelegationFailures.notAssigned(message, refusal);
        }
        if (e instanceof TaskMovedOnException refusal) {
            return DelegationFailures.movedOn(message, refusal);
        }
        if (e instanceof NotRecordedException refusal) {
            return DelegationFailures.notRecorded(message, refusal);
        }
        if (e instanceof RefusalNotConfirmedException) {
            return DelegationFailures.unavailable(message, e);
        }
        if (e instanceof InvalidContentsException) {
            return DelegationFailures.invalidContents(message);
        }
        if (message.startsWith("worker is not registered")) {
            return DelegationFailures.unknownWorker(workerId);
        }
        if (message.startsWith("worker stream")) {
            return DelegationFailures.streamFailed(workerId, message);
        }
        return DelegationFailures.rejected(message);
    }

    /** Maps coordinator-side failures onto the stable delegation error codes. */
    static ActionException failure(RuntimeException e) {
        return failure("", e);
    }
}
