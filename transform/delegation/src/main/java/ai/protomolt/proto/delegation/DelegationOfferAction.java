package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.delegation.contract.DeliverableContracts;
import ai.protomolt.proto.delegation.lifecycle.DelegationWorkerView;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.OfferTaskRequest;
import ai.protomolt.proto.delegation.v1.OfferTaskResponse;
import ai.protomolt.proto.delegation.v1.RequestBinding;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.descriptors.MessageFingerprints;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

import java.time.Duration;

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
                + "emitted offer. For workflow author assignments omit idempotency_key. "
                + "Author discovery needs the exact offer entry and cannot "
                + "expose a private request binding or routing policy.";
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
    public Message execute(Message input, ActionContext context, Caller caller)
            throws ActionException {
        OfferTaskRequest request = CatalogContract.as(
                input, OfferTaskRequest.getDefaultInstance(), name());
        String scope = request.getTaskId().isEmpty() ? request.getWorkerId() : request.getTaskId();
        return executeIdempotent(scope, request.getIdempotencyKey(), request, caller,
                committed -> {
                    TranscriptEntry offer = committedFrame(committed,
                            entry -> entry.getCoordinatorFrame().hasOffer(), "offer");
                    return OfferTaskResponse.newBuilder()
                            .setOk(true)
                            .setTaskId(offer.getCoordinatorFrame().getTaskId())
                            .setOffer(DelegationWorkerView.offer(offer.getCoordinatorFrame().getOffer()))
                            .build();
                },
                binding -> executeOffer(request, binding));
    }

    private OfferTaskResponse executeOffer(OfferTaskRequest request, RequestBinding binding)
            throws ActionException {
        String idempotencyKey = request.getIdempotencyKey();
        String taskId = DelegationIdempotency.taskId(request.getTaskId(), binding);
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
        String startBinding = binding == null ? "" : MessageFingerprints.fingerprint(binding);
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
                .setOffer(DelegationWorkerView.offer(offer))
                .build();
    }
}
