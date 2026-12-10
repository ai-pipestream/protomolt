package ai.protomolt.proto.delegation.contract;

import ai.protomolt.proto.delegation.v1.TaskSpec;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Work tier and skill tag vocabulary and zero-regex constraint-line parser matching
 * {@code docs/design/work-tags.md}.
 */
public final class WorkTags {

    private static final int MAX_TAG_LENGTH = 128;
    private static final String TIER_PREFIX = "tier:";
    private static final String TAGS_PREFIX = "tags:";

    /** Ordered tier tags defined by {@code docs/design/work-tags.md}. */
    public static final List<String> TIER_TAGS = List.of(
            "tier-0", "tier-1", "tier-2", "tier-3");

    /** Skill tags defined by {@code docs/design/work-tags.md}. */
    public static final List<String> SKILL_TAGS = List.of(
            "java-gradle",
            "rust-cargo",
            "cpp-cmake",
            "node-vite",
            "proto-buf",
            "grpc",
            "git-forgejo",
            "forgejo-ci",
            "deploy-portainer",
            "docs",
            "review",
            "gpu-cuda",
            "gpu-intel",
            "arm64",
            "local-model");

    private static final Set<String> TIER_SET = Set.copyOf(TIER_TAGS);
    private static final Set<String> SKILL_SET = Set.copyOf(SKILL_TAGS);
    private static final Set<String> ALL_SET;

    static {
        Set<String> all = new LinkedHashSet<>(TIER_TAGS);
        all.addAll(SKILL_TAGS);
        ALL_SET = Set.copyOf(all);
    }

    private WorkTags() {
    }

    /** Returns every defined work tag (tiers followed by skills). */
    public static Set<String> allTags() {
        return ALL_SET;
    }

    /**
     * Checks whether {@code value} satisfies the hyphen-slug grammar: 1..128 characters of
     * lowercase ASCII letters and digits separated by single {@code '-'} characters.
     */
    public static boolean isHyphenSlug(String value) {
        if (value == null || value.isEmpty() || value.length() > MAX_TAG_LENGTH) {
            return false;
        }
        boolean previousHyphen = true;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '-') {
                if (previousHyphen || i == value.length() - 1) {
                    return false;
                }
                previousHyphen = true;
            } else if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
                previousHyphen = false;
            } else {
                return false;
            }
        }
        return !previousHyphen;
    }

    /** True when {@code value} is one of the rated tier tags in {@code docs/design/work-tags.md}. */
    public static boolean isTierTag(String value) {
        return value != null && isHyphenSlug(value) && TIER_SET.contains(value);
    }

    /** True when {@code value} is one of the skill tags in {@code docs/design/work-tags.md}. */
    public static boolean isSkillTag(String value) {
        return value != null && isHyphenSlug(value) && SKILL_SET.contains(value);
    }

    /** True when {@code value} is a recognized tier or skill tag. */
    public static boolean isWorkTag(String value) {
        return value != null && isHyphenSlug(value) && ALL_SET.contains(value);
    }

    /**
     * Parsed work tier and required skill tags extracted from a task's constraints.
     *
     * @param tier         declared tier slug, or empty when omitted
     * @param requiredTags deduplicated required skill tags in declaration order
     */
    public record ParsedConstraints(String tier, List<String> requiredTags) {
        public ParsedConstraints {
            Objects.requireNonNull(tier, "tier");
            requiredTags = List.copyOf(Objects.requireNonNull(requiredTags, "requiredTags"));
        }

        /** All valid work tags carried by the task (tier first when present, then skills). */
        public List<String> allWorkTags() {
            List<String> tags = new ArrayList<>(requiredTags.size() + 1);
            if (!tier.isEmpty() && isTierTag(tier)) {
                tags.add(tier);
            }
            for (String skill : requiredTags) {
                if (isWorkTag(skill) && !tags.contains(skill)) {
                    tags.add(skill);
                }
            }
            return List.copyOf(tags);
        }
    }

    /** Extracts the tier and required skill tags from {@code spec.getConstraintsList()}. */
    public static ParsedConstraints parseSpec(TaskSpec spec) {
        Objects.requireNonNull(spec, "spec");
        return parseConstraints(spec.getConstraintsList());
    }

    /**
     * Parses the {@code tier: <tier>; tags: <tag1>, <tag2>} header from the first constraint
     * line that declares {@code tier:} or {@code tags:}.
     */
    public static ParsedConstraints parseConstraints(List<String> constraints) {
        if (constraints == null || constraints.isEmpty()) {
            return new ParsedConstraints("", List.of());
        }
        for (String rawLine : constraints) {
            if (rawLine == null || rawLine.isBlank()) {
                continue;
            }
            String firstLine = firstLine(rawLine).trim();
            if (!startsWithClause(firstLine)) {
                continue;
            }
            return parseHeaderLine(firstLine);
        }
        return new ParsedConstraints("", List.of());
    }

    private static boolean startsWithClause(String line) {
        return line.startsWith(TIER_PREFIX) || line.startsWith(TAGS_PREFIX);
    }

    private static ParsedConstraints parseHeaderLine(String line) {
        String tier = "";
        Set<String> tags = new LinkedHashSet<>();
        for (String clause : splitChar(line, ';')) {
            String trimmed = clause.trim();
            if (trimmed.startsWith(TIER_PREFIX)) {
                String candidate = trimmed.substring(TIER_PREFIX.length()).trim();
                if (!candidate.isEmpty()) {
                    tier = candidate;
                }
            } else if (trimmed.startsWith(TAGS_PREFIX)) {
                String list = trimmed.substring(TAGS_PREFIX.length()).trim();
                for (String item : splitChar(list, ',')) {
                    String tag = item.trim();
                    if (!tag.isEmpty()) {
                        tags.add(tag);
                    }
                }
            }
        }
        return new ParsedConstraints(tier, List.copyOf(tags));
    }

    private static String firstLine(String text) {
        int newline = text.indexOf('\n');
        int cr = text.indexOf('\r');
        int end = text.length();
        if (newline >= 0 && newline < end) {
            end = newline;
        }
        if (cr >= 0 && cr < end) {
            end = cr;
        }
        return text.substring(0, end);
    }

    private static List<String> splitChar(String input, char delimiter) {
        List<String> parts = new ArrayList<>();
        int start = 0;
        for (int i = 0; i < input.length(); i++) {
            if (input.charAt(i) == delimiter) {
                parts.add(input.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(input.substring(start));
        return parts;
    }
}
