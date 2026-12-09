package ai.protomolt.proto.delegation.contract;

import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.RoutingContractMetadata;
import ai.protomolt.proto.delegation.v1.RoutingOffer;
import ai.protomolt.proto.delegation.v1.RoutingSpec;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSpec;

import java.time.Duration;
import java.util.Objects;

/**
 * Projects a {@link TaskOffer} or {@link TaskSpec} plus lease metadata into the typed
 * {@link RoutingOffer} bound to {@code offer} during CEL routing evaluation.
 */
public final class RoutingOffers {

    private RoutingOffers() {
    }

    /** Projects an emitted {@link TaskOffer} into a {@link RoutingOffer}. */
    public static RoutingOffer fromOffer(TaskOffer offer) {
        Objects.requireNonNull(offer, "offer");
        com.google.protobuf.Duration protoLease = offer.getLeaseDuration();
        Duration lease = Duration.ofSeconds(protoLease.getSeconds(), protoLease.getNanos());
        return fromSpec(offer.getSpec(), lease, Math.max(1, offer.getAttempt()));
    }

    /**
     * Projects a {@link TaskSpec}, lease duration, and 1-based attempt number into a
     * {@link RoutingOffer}.
     */
    public static RoutingOffer fromSpec(TaskSpec spec, Duration leaseDuration, int attempt) {
        Objects.requireNonNull(spec, "spec");
        Objects.requireNonNull(leaseDuration, "leaseDuration");
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be positive");
        }
        RoutingSpec.Builder projectedSpec = RoutingSpec.newBuilder()
                .setObjective(spec.getObjective())
                .addAllAllowedScope(spec.getAllowedScopeList())
                .addAllConstraints(spec.getConstraintsList());
        for (AcceptanceCheck check : spec.getRequiredChecksList()) {
            projectedSpec.addRequiredChecks(check.getName());
        }
        if (spec.hasDeadline()) {
            projectedSpec.setDeadline(spec.getDeadline());
        }
        boolean hasContract = spec.hasContract();
        String contractTypeName = "";
        if (hasContract) {
            contractTypeName = spec.getContract().getTypeName();
            projectedSpec.setContract(RoutingContractMetadata.newBuilder()
                    .setTypeName(contractTypeName)
                    .build());
        }
        WorkTags.ParsedConstraints parsed = WorkTags.parseSpec(spec);
        return RoutingOffer.newBuilder()
                .setSpec(projectedSpec.build())
                .setLeaseDuration(com.google.protobuf.Duration.newBuilder()
                        .setSeconds(leaseDuration.getSeconds())
                        .setNanos(leaseDuration.getNano())
                        .build())
                .setHasContract(hasContract)
                .setContractTypeName(contractTypeName)
                .setTier(parsed.tier())
                .addAllRequiredTags(parsed.requiredTags())
                .setAttempt(attempt)
                .build();
    }
}
