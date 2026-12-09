package ai.protomolt.proto.delegation.contract;

import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.ModelProfileCatalog;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.RoutingRule;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.TagScorecard;
import ai.protomolt.proto.delegation.v1.TaskSettlement;
import ai.protomolt.proto.formats.Formats;
import com.google.protobuf.Duration;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Structural and work-tag validation for {@link ModelProfile}, {@link TagScorecard},
 * {@link RoutingPolicy}, {@link RoutingRule}, and {@link TaskSettlement}.
 */
final class RoutingValidation {

    private static final int MAX_PROFILES = 256;
    private static final int MAX_WORKER_PROFILES = 64;
    private static final int MAX_RULES = 256;
    private static final int MAX_TAGS = 64;
    private static final int MAX_MODEL_ID_LEN = 256;
    private static final int MAX_MODEL_VERSION_LEN = 512;
    private static final int MAX_WHEN_LEN = 4_096;
    private static final int MAX_MESSAGE_LEN = 2_048;
    private static final long MAX_CONTEXT_WINDOW = 100_000_000L;
    private static final long MAX_TURN_SECONDS = 86_400L;

    private RoutingValidation() {
    }

    static void validateWorkerProfiles(List<String> profileIds, List<ModelProfile> profiles) {
        ValidationChecks.require(profileIds.size() <= MAX_WORKER_PROFILES,
                "hello.profile_ids exceeds the maximum of " + MAX_WORKER_PROFILES);
        Set<String> ids = new HashSet<>();
        for (String id : profileIds) {
            ValidationChecks.validateName(id, "hello.profile_ids");
            ValidationChecks.require(ids.add(id), "duplicate profile_id: " + id);
        }
        ValidationChecks.require(profiles.size() <= MAX_WORKER_PROFILES,
                "hello.profiles exceeds the maximum of " + MAX_WORKER_PROFILES);
        Set<String> inlineIds = new HashSet<>();
        for (ModelProfile profile : profiles) {
            validate(profile);
            ValidationChecks.require(inlineIds.add(profile.getProfileId()),
                    "duplicate profile in hello.profiles: " + profile.getProfileId());
        }
    }

    static void validateOfferProfiles(String selectedProfileId, List<String> allowedProfileIds) {
        if (!selectedProfileId.isEmpty()) {
            ValidationChecks.validateName(selectedProfileId, "offer.selected_profile_id");
        }
        ValidationChecks.require(allowedProfileIds.size() <= MAX_WORKER_PROFILES,
                "offer.allowed_profile_ids exceeds the maximum of " + MAX_WORKER_PROFILES);
        Set<String> seen = new HashSet<>();
        for (String id : allowedProfileIds) {
            ValidationChecks.validateName(id, "offer.allowed_profile_ids");
            ValidationChecks.require(seen.add(id),
                    "duplicate allowed_profile_id: " + id);
        }
    }

    static void validate(ModelProfileCatalog catalog) {
        ValidationChecks.require(catalog != null, "catalog must not be null");
        ValidationChecks.require(catalog.getProfilesCount() <= MAX_PROFILES,
                "catalog.profiles exceeds the maximum of " + MAX_PROFILES);
        Set<String> ids = new HashSet<>();
        for (ModelProfile profile : catalog.getProfilesList()) {
            validate(profile);
            ValidationChecks.require(ids.add(profile.getProfileId()),
                    "duplicate profile_id in catalog: " + profile.getProfileId());
        }
    }

    static void validate(ModelProfile profile) {
        ValidationChecks.require(profile != null, "profile must not be null");
        ValidationChecks.validateName(profile.getProfileId(), "profile.profile_id");
        ValidationChecks.validateName(profile.getProvider(), "profile.provider");
        ValidationChecks.require(isModelIdentifier(profile.getModelId()),
                "profile.model_id must be a bounded model identifier: " + profile.getModelId());
        ValidationChecks.bounded(profile.getModelVersion(), MAX_MODEL_VERSION_LEN,
                "profile.model_version");
        validateTierTags(profile.getTierTagsList());
        validateSkillTags(profile.getSkillTagsList());
        ValidationChecks.require(
                profile.getStructuredOutput() != StructuredOutput.STRUCTURED_OUTPUT_UNSPECIFIED
                        && profile.getStructuredOutput() != StructuredOutput.UNRECOGNIZED,
                "profile.structured_output must be a defined mode");
        ValidationChecks.require(profile.getContextWindow() >= 1
                        && profile.getContextWindow() <= MAX_CONTEXT_WINDOW,
                "profile.context_window must be in 1.." + MAX_CONTEXT_WINDOW);
        ValidationChecks.require(
                profile.getLatencyClass() != LatencyClass.LATENCY_CLASS_UNSPECIFIED
                        && profile.getLatencyClass() != LatencyClass.UNRECOGNIZED,
                "profile.latency_class must be a defined class");
        ValidationChecks.require(profile.hasMaxTurn(), "profile.max_turn must be set");
        validateTurnDuration(profile.getMaxTurn());
        ValidationChecks.require(Double.isFinite(profile.getCostInput())
                        && profile.getCostInput() >= 0.0,
                "profile.cost_input must be a finite non-negative value");
        ValidationChecks.require(Double.isFinite(profile.getCostOutput())
                        && profile.getCostOutput() >= 0.0,
                "profile.cost_output must be a finite non-negative value");
        ValidationChecks.require(isUppercaseCurrency(profile.getCurrency()),
                "profile.currency must be a 3-letter ISO 4217 currency code: "
                        + profile.getCurrency());
        validateScoreMap(profile.getScoreMap());
    }

    private static void validateTierTags(List<String> tiers) {
        ValidationChecks.require(!tiers.isEmpty(),
                "profile.tier_tags must declare at least one rated tier");
        ValidationChecks.require(tiers.size() <= WorkTags.TIER_TAGS.size(),
                "profile.tier_tags exceeds maximum count");
        Set<String> seen = new HashSet<>();
        for (String tier : tiers) {
            ValidationChecks.require(WorkTags.isTierTag(tier),
                    "profile.tier_tags contains unrecognized tier tag: " + tier);
            ValidationChecks.require(seen.add(tier),
                    "duplicate tier tag on profile: " + tier);
        }
    }

    private static void validateSkillTags(List<String> skills) {
        ValidationChecks.require(skills.size() <= MAX_TAGS,
                "profile.skill_tags exceeds the maximum of " + MAX_TAGS);
        Set<String> seen = new HashSet<>();
        for (String skill : skills) {
            ValidationChecks.require(WorkTags.isSkillTag(skill),
                    "profile.skill_tags contains unrecognized skill tag: " + skill);
            ValidationChecks.require(seen.add(skill),
                    "duplicate skill tag on profile: " + skill);
        }
    }

    private static void validateScoreMap(Map<String, TagScorecard> scores) {
        ValidationChecks.require(scores.size() <= MAX_TAGS,
                "profile.score exceeds the maximum of " + MAX_TAGS + " entries");
        for (Map.Entry<String, TagScorecard> entry : scores.entrySet()) {
            ValidationChecks.require(WorkTags.isWorkTag(entry.getKey()),
                    "profile.score key must be a defined work tag: " + entry.getKey());
            validate(entry.getValue());
        }
    }

    static void validate(TagScorecard scorecard) {
        ValidationChecks.require(scorecard != null, "scorecard must not be null");
        ValidationChecks.require(scorecard.getAccepted() >= 0
                        && scorecard.getRevised() >= 0
                        && scorecard.getCancelled() >= 0
                        && scorecard.getFailed() >= 0
                        && scorecard.getInputTokens() >= 0
                        && scorecard.getOutputTokens() >= 0,
                "scorecard counters must be non-negative");
        if (scorecard.hasWallTime()) {
            Duration d = scorecard.getWallTime();
            ValidationChecks.require(d.getSeconds() >= 0 && d.getNanos() >= 0
                            && d.getNanos() < 1_000_000_000,
                    "scorecard.wall_time must be non-negative");
        }
    }

    static void validate(RoutingPolicy policy) {
        ValidationChecks.require(policy != null, "policy must not be null");
        if (!policy.getPolicyId().isEmpty()) {
            ValidationChecks.validateName(policy.getPolicyId(), "policy.policy_id");
        }
        ValidationChecks.require(policy.getRulesCount() <= MAX_RULES,
                "policy.rules exceeds the maximum of " + MAX_RULES);
        Set<String> ruleIds = new HashSet<>();
        for (RoutingRule rule : policy.getRulesList()) {
            validate(rule);
            ValidationChecks.require(ruleIds.add(rule.getId()),
                    "duplicate routing rule id: " + rule.getId());
        }
    }

    static void validate(RoutingRule rule) {
        ValidationChecks.require(rule != null, "rule must not be null");
        ValidationChecks.validateName(rule.getId(), "rule.id");
        ValidationChecks.require(!rule.getWhen().isBlank(), "rule.when must not be blank");
        ValidationChecks.bounded(rule.getWhen(), MAX_WHEN_LEN, "rule.when");
        ValidationChecks.require(rule.getAction() != RoutingAction.ROUTING_ACTION_UNSPECIFIED
                        && rule.getAction() != RoutingAction.UNRECOGNIZED,
                "rule.action must be REQUIRE, EXCLUDE, or PREFER");
        ValidationChecks.require(Double.isFinite(rule.getWeight()),
                "rule.weight must be finite");
        if (rule.getAction() == RoutingAction.ROUTING_ACTION_PREFER) {
            ValidationChecks.require(rule.getWeight() > 0.0,
                    "PREFER rule '" + rule.getId() + "' requires a positive weight");
        } else {
            ValidationChecks.require(rule.getWeight() == 0.0,
                    rule.getAction() + " rule '" + rule.getId() + "' must have zero weight");
        }
        ValidationChecks.bounded(rule.getMessage(), MAX_MESSAGE_LEN, "rule.message");
    }

    static void validate(TaskSettlement settlement) {
        ValidationChecks.require(settlement != null, "settlement must not be null");
        if (!settlement.getProfileId().isEmpty()) {
            ValidationChecks.validateName(settlement.getProfileId(), "settlement.profile_id");
        }
        if (!settlement.getModelUsed().isEmpty()) {
            ValidationChecks.require(isModelIdentifier(settlement.getModelUsed()),
                    "settlement.model_used must be a bounded model identifier: "
                            + settlement.getModelUsed());
        }
        ValidationChecks.require(settlement.getInputTokens() >= 0,
                "settlement.input_tokens must be non-negative");
        ValidationChecks.require(settlement.getOutputTokens() >= 0,
                "settlement.output_tokens must be non-negative");
    }

    static boolean isModelIdentifier(String value) {
        if (value == null || value.isEmpty() || value.length() > MAX_MODEL_ID_LEN) {
            return false;
        }
        char first = value.charAt(0);
        if (!isAsciiAlphaNumeric(first)) {
            return false;
        }
        for (int i = 1; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!isAsciiAlphaNumeric(c)
                    && c != '.' && c != '_' && c != ':' && c != '/' && c != '-') {
                return false;
            }
        }
        return true;
    }

    private static boolean isAsciiAlphaNumeric(char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
    }

    private static boolean isUppercaseCurrency(String value) {
        return value != null
                && value.length() == 3
                && value.charAt(0) >= 'A' && value.charAt(0) <= 'Z'
                && value.charAt(1) >= 'A' && value.charAt(1) <= 'Z'
                && value.charAt(2) >= 'A' && value.charAt(2) <= 'Z'
                && Formats.isCurrencyCode(value);
    }

    private static void validateTurnDuration(Duration duration) {
        long seconds = duration.getSeconds();
        int nanos = duration.getNanos();
        ValidationChecks.require(seconds >= 0 && nanos >= 0 && nanos < 1_000_000_000
                        && (seconds > 0 || nanos > 0),
                "profile.max_turn must be positive");
        ValidationChecks.require(seconds < MAX_TURN_SECONDS
                        || (seconds == MAX_TURN_SECONDS && nanos == 0),
                "profile.max_turn must be at most 86400 seconds");
    }
}
