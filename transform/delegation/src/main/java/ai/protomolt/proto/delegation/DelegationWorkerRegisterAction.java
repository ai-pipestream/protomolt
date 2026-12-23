package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.delegation.v1.RegisterWorkerRequest;
import ai.protomolt.proto.delegation.v1.RegisterWorkerResponse;
import ai.protomolt.proto.delegation.v1.RequestBinding;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Registers a worker on the delegation bridge: opens a real delegation stream, sends
 * the hello, and returns the coordinator's admission decision. The worker session
 * outlives any MCP session; one live stream per worker id.
 */
final class DelegationWorkerRegisterAction extends DelegationAction {

    /** The only delegation protocol version that exists. */
    private static final int PROTOCOL_VERSION = 1;

    DelegationWorkerRegisterAction(DelegationBridge bridge) {
        super(bridge);
    }

    @Override
    public String name() {
        return "delegation-worker-register";
    }

    @Override
    public String description() {
        return "Registers this agent as a delegation worker: opens the worker stream, sends "
                + "the hello (identity, provider metadata, capabilities), and returns the "
                + "coordinator's admission decision. Check 'admitted' before accepting work.";
    }

    @Override
    public Descriptor requestType() {
        return RegisterWorkerRequest.getDescriptor();
    }

    @Override
    public Descriptor responseType() {
        return RegisterWorkerResponse.getDescriptor();
    }

    @Override
    public Message execute(Message input, ActionContext context, Caller caller)
            throws ActionException {
        RegisterWorkerRequest request = CatalogContract.as(
                input, RegisterWorkerRequest.getDefaultInstance(), name());
        String idempotencyKey = request.getIdempotencyKey();
        if (idempotencyKey.isEmpty()) {
            return executeRegister(request, null);
        }
        RequestBinding binding = DelegationIdempotency.binding(
                caller, name(), request.getWorkerId(), idempotencyKey, request);
        ReentrantLock lock = bridge.mutationLock();
        lock.lock();
        try {
            // A registration is a live session, not a recorded result: the same key answers
            // with the session it opened only while that session is still this worker's
            // current, admitted, connected stream. After a restart or a dropped stream the
            // same key opens a new session instead of returning a dead one.
            Optional<DelegationBridge.KeyedRegistration> live =
                    bridge.liveKeyedRegistration(request.getWorkerId());
            if (live.isPresent() && DelegationIdempotency.key(live.get().binding())
                    .equals(DelegationIdempotency.key(binding))) {
                if (!live.get().binding().getRequestSha256()
                        .equals(binding.getRequestSha256())) {
                    throw DelegationFailures.idempotencyConflict(name(), idempotencyKey);
                }
                return response(live.get().registration());
            }
            return executeRegister(request, binding);
        } finally {
            lock.unlock();
        }
    }

    private RegisterWorkerResponse executeRegister(RegisterWorkerRequest request,
                                                   RequestBinding binding)
            throws ActionException {
        WorkerHello hello = WorkerHello.newBuilder()
                .setWorkerId(request.getWorkerId())
                .setProtocolVersion(PROTOCOL_VERSION)
                .setProvider(request.getProvider())
                .setModel(request.getModel())
                .setModelVersion(request.getModelVersion())
                .addAllCapabilities(request.getCapabilitiesList())
                .addAllProfileIds(request.getProfileIdsList())
                .addAllProfiles(request.getProfilesList())
                .build();
        DelegationBridge.WorkerRegistration registration;
        try {
            registration = bridge.registerWorker(hello, binding);
        } catch (RuntimeException e) {
            throw failure(hello.getWorkerId(), e);
        }
        return response(registration);
    }

    private static RegisterWorkerResponse response(
            DelegationBridge.WorkerRegistration registration) {
        RegisterWorkerResponse.Builder response = RegisterWorkerResponse.newBuilder()
                .setOk(true)
                .setWorkerId(registration.workerId())
                .setAdmitted(registration.admitted());
        if (registration.admitted()) {
            response.setSessionId(registration.sessionId());
        } else {
            response.setReason(registration.reason());
        }
        return response.build();
    }
}
