package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.StabilityTier;

import java.util.Objects;

/**
 * Lineage coordinate of one carved element or map entry along an {@link IndexShape}'s
 * {@link IndexSplitRule} chain.
 *
 * @param binding split binding variable name
 * @param kind resolved split kind ({@code REPEATED} or {@code MAP})
 * @param ordinal 0-based position within the carved collection or canonical sorted map
 * @param subKey deterministic string sub-identifier used to derive the child document ID
 */
@ApiStability(StabilityTier.STABLE)
public record SplitCoordinate(
        String binding,
        IndexSplitKind kind,
        int ordinal,
        String subKey) {

    /** Validates the split coordinate. */
    public SplitCoordinate {
        Objects.requireNonNull(binding, "binding");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(subKey, "subKey");
        if (binding.isBlank()) {
            throw new IllegalArgumentException("binding must not be blank");
        }
        if (ordinal < 0) {
            throw new IllegalArgumentException("ordinal must be non-negative");
        }
        if (subKey.isBlank()) {
            throw new IllegalArgumentException("subKey must not be blank");
        }
    }
}
