package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.delegation.contract.DeliverableContracts;
import ai.protomolt.proto.delegation.contract.RoutingPolicies;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.RouteTaskRequest;
import ai.protomolt.proto.delegation.v1.RouteTaskResponse;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

import java.time.Duration;
import java.util.UUID;

/**
 * Routes and offers a bounded task across connected workers by evaluating the poster's
 * {@link RoutingPolicy} over their registered {@code ModelProfile}s.
 */
final class DelegationRouteAction extends DelegationAction {

    DelegationRouteAction(DelegationBridge bridge) {
        super(bridge);
    }

    @Override
    public String name() {
        return "delegation-route";
    }

    @Override
    public String description() {
        return "Routes a bounded task offer across connected, admitted workers by evaluating "
                + "the poster's CEL RoutingPolicy over their registered ModelProfiles "
                + "(REQUIRE/EXCLUDE filtering, PREFER weight summing, and deterministic cost "
                + "plus profile_id tie breaking). Returns the selected worker, winning "
                + "profile, and emitted TaskOffer.";
    }

    @Override
    public Descriptor requestType() {
        return RouteTaskRequest.getDescriptor();
    }

    @Override
    public Descriptor responseType() {
        return RouteTaskResponse.getDescriptor();
    }

    @Override
    public Message execute(Message input, ActionContext context) throws ActionException {
        RouteTaskRequest request = CatalogContract.as(
                input, RouteTaskRequest.getDefaultInstance(), name());
        String scope = request.getTaskId().isEmpty() ? "global" : request.getTaskId();
        return executeIdempotent(scope, request.getIdempotencyKey(), request,
                committed -> {
                    TranscriptEntry offer = committedFrame(committed,
                            entry -> entry.getCoordinatorFrame().hasOffer(), "offer");
                    return RouteTaskResponse.newBuilder()
                            .setOk(true)
                            .setTaskId(offer.getCoordinatorFrame().getTaskId())
                            .setWorkerId(offer.getWorkerId())
                            .setProfileId(offer.getCoordinatorFrame().getOffer()
                                    .getSelectedProfileId())
                            .setOffer(offer.getCoordinatorFrame().getOffer())
                            .build();
                },
                () -> executeRoute(request, scope));
    }

    private RouteTaskResponse executeRoute(RouteTaskRequest request, String scope)
            throws ActionException {
        String idempotencyKey = request.getIdempotencyKey();
        String taskId = resolveTaskId(request, scope, idempotencyKey);
        int leaseSeconds = request.getLeaseSeconds() == 0
                ? DelegationOfferAction.DEFAULT_LEASE_SECONDS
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
        RoutingPolicy policyOverride = null;
        if (request.hasPolicy()) {
            try {
                RoutingPolicies.compile(request.getPolicy());
                policyOverride = request.getPolicy();
            } catch (IllegalArgumentException e) {
                throw new ActionException("invalid-input",
                        name() + " rejected routing policy: " + e.getMessage());
            }
        }
        CheckpointReference resumeFrom = request.hasResumeFrom() ? request.getResumeFrom() : null;
        String startBinding = idempotencyKey.isEmpty()
                ? ""
                : DelegationIdempotency.fingerprint(request);
        InProcessDelegationCoordinator.RoutedOffer routed;
        try {
            routed = bridge.routeOffer(taskId, request.getSpec(),
                    Duration.ofSeconds(leaseSeconds), resumeFrom, policyOverride, startBinding);
        } catch (TaskStartConflictException conflict) {
            throw DelegationFailures.idempotencyConflict(name(), idempotencyKey);
        } catch (RuntimeException e) {
            throw failure(e);
        }
        return RouteTaskResponse.newBuilder()
                .setOk(true)
                .setTaskId(taskId)
                .setWorkerId(routed.workerId())
                .setProfileId(routed.profileId())
                .setOffer(routed.offer())
                .build();
    }

    private String resolveTaskId(RouteTaskRequest request, String scope, String idempotencyKey) {
        if (!request.getTaskId().isEmpty()) {
            return request.getTaskId();
        }
        if (!idempotencyKey.isEmpty()) {
            return DelegationIdempotency.deterministicTaskId(name(), scope, idempotencyKey);
        }
        return UUID.randomUUID().toString();
    }
}
