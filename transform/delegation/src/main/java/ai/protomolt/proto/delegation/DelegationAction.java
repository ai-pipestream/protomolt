package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.ProtoAction;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.v1.ObservedEvent;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/** Shared base for the delegation catalog actions: the bridge plus event rendering. */
abstract class DelegationAction implements ProtoAction {

    @FunctionalInterface
    interface ActionExecution<T extends Message> {
        T run() throws ActionException;
    }

    final DelegationBridge bridge;

    DelegationAction(DelegationBridge bridge) {
        this.bridge = Objects.requireNonNull(bridge, "bridge");
    }

    /**
     * Executes one mutating action with optional caller-supplied idempotency tracking.
     *
     * <p>When {@code idempotencyKey} is empty, {@code execution} runs directly. Otherwise the
     * canonical SHA-256 fingerprint of {@code request} is checked against the bridge's
     * {@link DelegationIdempotencyStore}: exact replays return the stored response without
     * re-executing or duplicating transcript events, and conflicting payloads fail closed.</p>
     */
    final <T extends Message> T executeIdempotent(String scope, String idempotencyKey,
                                                  Message request, Parser<T> responseParser,
                                                  ActionExecution<T> execution)
            throws ActionException {
        if (idempotencyKey == null || idempotencyKey.isEmpty()) {
            return execution.run();
        }
        String normalizedScope = scope == null ? "" : scope;
        DelegationIdempotencyStore.Key key = new DelegationIdempotencyStore.Key(
                name(), normalizedScope, idempotencyKey);
        String fingerprint = DelegationIdempotencyStore.fingerprint(request);
        ReentrantLock lock = bridge.mutationLock();
        lock.lock();
        try {
            Optional<DelegationIdempotencyStore.Entry> existing =
                    bridge.idempotencyStore().find(key);
            if (existing.isPresent()) {
                return replayStored(existing.get(), fingerprint, idempotencyKey, responseParser);
            }
            if (bridge.coordinator().isPublicationFenced()) {
                bridge.coordinator().reloadFromTranscript();
            }
            T response = runWithConflictRecovery(key, fingerprint, idempotencyKey,
                    responseParser, execution);
            bridge.idempotencyStore().record(new DelegationIdempotencyStore.Entry(
                    key, fingerprint, response.getDescriptorForType().getFullName(),
                    response.toByteArray()));
            return response;
        } finally {
            lock.unlock();
        }
    }

    private <T extends Message> T runWithConflictRecovery(
            DelegationIdempotencyStore.Key key, String fingerprint, String idempotencyKey,
            Parser<T> responseParser, ActionExecution<T> execution) throws ActionException {
        try {
            return execution.run();
        } catch (TranscriptConflictException conflict) {
            bridge.coordinator().reloadFromTranscript();
            Optional<DelegationIdempotencyStore.Entry> afterReload =
                    bridge.idempotencyStore().find(key);
            if (afterReload.isPresent()) {
                return replayStored(afterReload.get(), fingerprint, idempotencyKey, responseParser);
            }
            try {
                return execution.run();
            } catch (TranscriptConflictException secondConflict) {
                throw failure(secondConflict);
            }
        }
    }

    private <T extends Message> T replayStored(DelegationIdempotencyStore.Entry stored,
                                               String fingerprint, String idempotencyKey,
                                               Parser<T> responseParser) throws ActionException {
        if (!stored.requestSha256().equals(fingerprint)) {
            throw DelegationFailures.idempotencyConflict(name(), idempotencyKey);
        }
        return parseStoredResponse(stored, responseParser);
    }

    private <T extends Message> T parseStoredResponse(DelegationIdempotencyStore.Entry stored,
                                                      Parser<T> responseParser)
            throws ActionException {
        try {
            return responseParser.parseFrom(stored.responseBytes());
        } catch (InvalidProtocolBufferException e) {
            throw DelegationFailures.rejected(
                    "stored idempotency response is corrupt for " + name());
        }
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
