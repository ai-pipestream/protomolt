package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.DeliverableContracts;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.OfferTaskRequest;
import ai.protomolt.proto.delegation.v1.OfferTaskResponse;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import com.google.protobuf.Message;

import com.google.protobuf.Descriptors.Descriptor;
import java.time.Duration;
import java.util.UUID;

/** Offers one bounded task attempt to an admitted worker, with its lease. */
final class DelegationOfferAction extends DelegationAction {

    /** The lease an offer runs on when the request does not choose one. */
    static final int DEFAULT_LEASE_SECONDS = 300;

    DelegationOfferAction(DelegationBridge bridge) {
        super(bridge);
    }

    @Override
    public String name() {
        return "delegation-offer";
    }

    @Override
    public String description() {
        return "Offers a bounded task to an admitted worker: the task spec (objective, scope, "
                + "constraints, required acceptance checks, context artifacts), the lease in "
                + "seconds, and an optional resume checkpoint, as a proto3-JSON "
                + "OfferTaskRequest. A spec may also declare a deliverable contract: a "
                + "serialized FileDescriptorSet as base64 bytes plus the full name of the "
                + "message the candidate must produce. The returned offer carries that "
                + "contract's JSON schema, rendered from the descriptor set. Returns the "
                + "emitted offer. The coordinator owns the lifecycle; this only adapts.";
    }

    @Override
    public Descriptor requestType() {
        return OfferTaskRequest.getDescriptor();
    }

    @Override
    public Descriptor responseType() {
        return OfferTaskResponse.getDescriptor();
    }

    @Override
    public Message execute(Message input, ActionContext context) throws ActionException {
        OfferTaskRequest request = CatalogContract.as(
                input, OfferTaskRequest.getDefaultInstance(), name());
        String scope = request.getTaskId().isEmpty() ? request.getWorkerId() : request.getTaskId();
        return executeIdempotent(scope, request.getIdempotencyKey(), request,
                committed -> {
                    TranscriptEntry offer = committedFrame(committed,
                            entry -> entry.getCoordinatorFrame().hasOffer(), "offer");
                    return OfferTaskResponse.newBuilder()
                            .setOk(true)
                            .setTaskId(offer.getCoordinatorFrame().getTaskId())
                            .setOffer(offer.getCoordinatorFrame().getOffer())
                            .build();
                },
                () -> executeOffer(request, scope));
    }

    private OfferTaskResponse executeOffer(OfferTaskRequest request, String scope)
            throws ActionException {
        String idempotencyKey = request.getIdempotencyKey();
        String taskId = resolveTaskId(request, scope, idempotencyKey);
        int leaseSeconds = request.getLeaseSeconds() == 0
                ? DEFAULT_LEASE_SECONDS
                : request.getLeaseSeconds();
        if (request.getSpec().hasContract()) {
            try {
                DeliverableContracts.compile(request.getSpec().getContract());
            } catch (IllegalArgumentException e) {
                throw new ActionException("invalid-input",
                        name() + " cannot use the spec's deliverable contract: "
                                + e.getMessage());
            }
        }
        CheckpointReference resumeFrom = request.hasResumeFrom() ? request.getResumeFrom() : null;
        String startBinding = idempotencyKey.isEmpty()
                ? ""
                : DelegationIdempotency.fingerprint(request);
        TaskOffer offer;
        try {
            offer = bridge.offerIdempotent(request.getWorkerId(), taskId, request.getSpec(),
                    Duration.ofSeconds(leaseSeconds), resumeFrom, startBinding);
        } catch (TaskStartConflictException conflict) {
            throw DelegationFailures.idempotencyConflict(name(), idempotencyKey);
        } catch (RuntimeException e) {
            throw failure(request.getWorkerId(), e);
        }
        return OfferTaskResponse.newBuilder()
                .setOk(true)
                .setTaskId(taskId)
                .setOffer(offer)
                .build();
    }

    private String resolveTaskId(OfferTaskRequest request, String scope, String idempotencyKey) {
        if (!request.getTaskId().isEmpty()) {
            return request.getTaskId();
        }
        if (!idempotencyKey.isEmpty()) {
            return DelegationIdempotency.deterministicTaskId(name(), scope, idempotencyKey);
        }
        return UUID.randomUUID().toString();
    }
}
