package ai.protomolt.proto.delegation.contract;

import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingOffer;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Deterministic routing evaluator shared by coordinator acceptance/routing and provider-host
 * bidding.
 *
 * <p>Evaluation applies every {@code REQUIRE} and {@code EXCLUDE} rule as a hard filter
 * (recording refusal diagnostics for filtered profiles), sums {@code PREFER} rule weights over
 * surviving profiles, and breaks ties deterministically on unit cost
 * ({@code cost_input + cost_output} per million tokens, then {@code cost_input}, then
 * {@code currency}), and finally lexicographically on {@code profile_id}.
 */
public final class RoutingEvaluator {

    private static final Comparator<RankedProfile> RANK_ORDER = Comparator
            .comparingDouble(RankedProfile::preferenceWeight).reversed()
            .thenComparingDouble(RankedProfile::unitCost)
            .thenComparingDouble(r -> r.profile().getCostInput())
            .thenComparing(r -> r.profile().getCurrency())
            .thenComparing(r -> r.profile().getProfileId());

    private RoutingEvaluator() {
    }

    /** Diagnostic recorded when a {@code REQUIRE} or {@code EXCLUDE} rule filters a profile. */
    public record RuleRefusal(String profileId, String ruleId, RoutingAction action,
                              String reason) {
        public RuleRefusal {
            Objects.requireNonNull(profileId, "profileId");
            Objects.requireNonNull(ruleId, "ruleId");
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(reason, "reason");
        }
    }

    /** A surviving profile paired with its summed {@code PREFER} weight and unit cost. */
    public record RankedProfile(ModelProfile profile, double preferenceWeight, double unitCost) {
        public RankedProfile {
            Objects.requireNonNull(profile, "profile");
        }
    }

    /**
     * Complete outcome of evaluating a {@link RoutingOffer} against candidate profiles.
     *
     * @param eligible surviving profiles ordered from highest preference to lowest
     * @param refusals every hard-filter refusal recorded across rejected profiles
     */
    public record Evaluation(List<RankedProfile> eligible, List<RuleRefusal> refusals) {
        public Evaluation {
            eligible = List.copyOf(Objects.requireNonNull(eligible, "eligible"));
            refusals = List.copyOf(Objects.requireNonNull(refusals, "refusals"));
        }

        /** Top-ranked surviving profile, or empty when every candidate was filtered out. */
        public Optional<ModelProfile> winner() {
            return eligible.isEmpty()
                    ? Optional.empty()
                    : Optional.of(eligible.getFirst().profile());
        }

        /** Surviving profile IDs in deterministic preference order. */
        public List<String> allowedProfileIds() {
            return eligible.stream()
                    .map(r -> r.profile().getProfileId())
                    .toList();
        }

        /** True when {@code profileId} survived every {@code REQUIRE} and {@code EXCLUDE} rule. */
        public boolean allows(String profileId) {
            return eligible.stream()
                    .anyMatch(r -> r.profile().getProfileId().equals(profileId));
        }

        /** Human-readable refusal summary explaining why no profiles survived. */
        public String refusalSummary() {
            if (refusals.isEmpty()) {
                return "no eligible model profiles are registered";
            }
            return refusals.stream()
                    .map(r -> r.profileId() + " [" + r.ruleId() + "]: " + r.reason())
                    .collect(Collectors.joining("; "));
        }
    }

    /** Compiles {@code policy} and evaluates {@code offer} across {@code profiles}. */
    public static Evaluation evaluate(RoutingPolicy policy, RoutingOffer offer,
                                      Collection<ModelProfile> profiles) {
        return evaluate(RoutingPolicies.compile(policy), offer, profiles);
    }

    /**
     * Evaluates a precompiled {@link RoutingPolicies.CompiledPolicy} against {@code offer} and
     * {@code profiles}. Also enforces declared work-tag capability coverage when the offer
     * specifies a {@code tier} or {@code required_tags} from {@code docs/design/work-tags.md}.
     */
    public static Evaluation evaluate(RoutingPolicies.CompiledPolicy policy, RoutingOffer offer,
                                      Collection<ModelProfile> profiles) {
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(offer, "offer");
        Objects.requireNonNull(profiles, "profiles");
        Map<String, ModelProfile> deduplicated = new LinkedHashMap<>();
        for (ModelProfile profile : profiles) {
            DelegationValidation.validate(profile);
            deduplicated.putIfAbsent(profile.getProfileId(), profile);
        }
        List<RankedProfile> surviving = new ArrayList<>();
        List<RuleRefusal> refusals = new ArrayList<>();
        for (ModelProfile profile : deduplicated.values()) {
            evaluateSingle(policy, offer, profile, surviving, refusals);
        }
        surviving.sort(RANK_ORDER);
        return new Evaluation(surviving, refusals);
    }

    private static void evaluateSingle(RoutingPolicies.CompiledPolicy policy,
                                       RoutingOffer offer,
                                       ModelProfile profile,
                                       List<RankedProfile> surviving,
                                       List<RuleRefusal> refusals) {
        boolean rejected = false;
        if (!offer.getTier().isEmpty() && !profile.getTierTagsList().contains(offer.getTier())) {
            refusals.add(new RuleRefusal(profile.getProfileId(), "work-tier",
                    RoutingAction.ROUTING_ACTION_REQUIRE,
                    "profile is not rated for tier '" + offer.getTier() + "'"));
            rejected = true;
        }
        for (String tag : offer.getRequiredTagsList()) {
            if (!profile.getSkillTagsList().contains(tag)) {
                refusals.add(new RuleRefusal(profile.getProfileId(), "work-skill-" + tag,
                        RoutingAction.ROUTING_ACTION_REQUIRE,
                        "profile does not hold required skill tag '" + tag + "'"));
                rejected = true;
            }
        }
        double weight = 0.0;
        for (RoutingPolicies.CompiledRule rule : policy.rules()) {
            boolean matched = rule.matches(offer, profile);
            switch (rule.action()) {
                case ROUTING_ACTION_REQUIRE -> {
                    if (!matched) {
                        refusals.add(new RuleRefusal(profile.getProfileId(), rule.id(),
                                RoutingAction.ROUTING_ACTION_REQUIRE, rule.reason()));
                        rejected = true;
                    }
                }
                case ROUTING_ACTION_EXCLUDE -> {
                    if (matched) {
                        refusals.add(new RuleRefusal(profile.getProfileId(), rule.id(),
                                RoutingAction.ROUTING_ACTION_EXCLUDE, rule.reason()));
                        rejected = true;
                    }
                }
                case ROUTING_ACTION_PREFER -> {
                    if (matched) {
                        weight += rule.weight();
                    }
                }
                default -> throw new IllegalStateException(
                        "unexpected routing action " + rule.action());
            }
        }
        if (!rejected) {
            double unitCost = profile.getCostInput() + profile.getCostOutput();
            surviving.add(new RankedProfile(profile, weight, unitCost));
        }
    }
}
