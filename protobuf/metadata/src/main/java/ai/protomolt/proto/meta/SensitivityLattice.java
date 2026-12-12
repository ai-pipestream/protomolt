package ai.protomolt.proto.meta;

import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.StabilityTier;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Total sensitivity lattice used to prevent sensitivity downgrades on {@code TRANSFERABLE}
 * copies and compute strict ceiling joins on {@code DERIVED} combinations.
 *
 * <p>Unclassified values normalize to the empty string ({@code ""}) at the bottom of every
 * lattice. Any non-empty sensitivity class is strictly more restrictive than unclassified.
 * Custom classes that do not appear in the configured ordering compare equal only to
 * themselves and fail closed when combined or compared with a distinct sensitivity class.</p>
 */
@ApiStability(StabilityTier.STABLE)
public final class SensitivityLattice {

    /** Canonical sensitivity tiers ordered from least to most restrictive. */
    public static final List<String> DEFAULT_ORDER = List.of(
            "public",
            "internal",
            "confidential",
            "screened",
            "pii",
            "restricted",
            "secret");

    private static final SensitivityLattice DEFAULT = new SensitivityLattice(DEFAULT_ORDER);

    private final List<String> orderedClasses;
    private final Map<String, Integer> ranks;

    private SensitivityLattice(List<String> orderedClasses) {
        Map<String, Integer> map = new LinkedHashMap<>();
        List<String> normalizedList = new ArrayList<>(orderedClasses.size());
        int rank = 1;
        for (String raw : orderedClasses) {
            String normalized = normalize(raw);
            if (normalized.isEmpty()) {
                throw new IllegalArgumentException("Sensitivity lattice order cannot contain blank entries");
            }
            if (map.putIfAbsent(normalized, rank) != null) {
                throw new IllegalArgumentException("Duplicate sensitivity class in lattice: " + normalized);
            }
            normalizedList.add(normalized);
            rank++;
        }
        this.orderedClasses = List.copyOf(normalizedList);
        this.ranks = Map.copyOf(map);
    }

    /**
     * Returns the default ProtoMolt sensitivity lattice ({@link #DEFAULT_ORDER}).
     *
     * @return the default sensitivity lattice
     */
    public static SensitivityLattice defaults() {
        return DEFAULT;
    }

    /**
     * Builds a lattice from an explicit least-to-most-restrictive sensitivity class list.
     * An empty list returns {@link #defaults()}.
     *
     * @param order sensitivity classes ordered from least to most restrictive
     * @return the sensitivity lattice
     */
    public static SensitivityLattice of(List<String> order) {
        Objects.requireNonNull(order, "order");
        if (order.isEmpty()) {
            return DEFAULT;
        }
        return new SensitivityLattice(order);
    }

    /**
     * Normalizes a sensitivity string by trimming whitespace and lowercasing in
     * {@link Locale#ROOT}. Null normalizes to {@code ""}.
     *
     * @param sensitivity raw sensitivity label
     * @return normalized sensitivity label
     */
    public static String normalize(String sensitivity) {
        if (sensitivity == null) {
            return "";
        }
        return sensitivity.trim().toLowerCase(Locale.ROOT);
    }

    /**
     * Ordered sensitivity classes configured in this lattice, from least to most restrictive.
     *
     * @return immutable list of normalized sensitivity class names
     */
    public List<String> orderedClasses() {
        return orderedClasses;
    }

    /**
     * Checks whether {@code targetSensitivity} is at least as restrictive as
     * {@code requiredSensitivity}.
     *
     * <ul>
     *   <li>If {@code requiredSensitivity} is empty, any target sensitivity is permitted.</li>
     *   <li>If {@code targetSensitivity} equals {@code requiredSensitivity}, it is permitted
     *       even for custom classes outside {@link #orderedClasses()}.</li>
     *   <li>If {@code targetSensitivity} is empty while {@code requiredSensitivity} is non-empty,
     *       returns {@code false} (dropping a declared sensitivity class is a downgrade).</li>
     *   <li>Otherwise both classes must belong to this lattice with
     *       {@code rank(target) >= rank(required)}; unknown incomparable classes return
     *       {@code false}.</li>
     * </ul>
     *
     * @param targetSensitivity sensitivity declared on the destination
     * @param requiredSensitivity minimum sensitivity required by the source or derived ceiling
     * @return {@code true} when {@code targetSensitivity} preserves or strengthens policy
     */
    public boolean isAtLeastAsRestrictive(String targetSensitivity, String requiredSensitivity) {
        String required = normalize(requiredSensitivity);
        if (required.isEmpty()) {
            return true;
        }
        String target = normalize(targetSensitivity);
        if (target.isEmpty()) {
            return false;
        }
        if (target.equals(required)) {
            return true;
        }
        Integer targetRank = ranks.get(target);
        Integer requiredRank = ranks.get(required);
        if (targetRank == null || requiredRank == null) {
            return false;
        }
        return targetRank >= requiredRank;
    }

    /**
     * Computes the least upper bound (strictest sensitivity ceiling) across all contributing
     * input sensitivities for a {@code DERIVED} output.
     *
     * @param operation governed operation boundary for error reporting
     * @param subjectPath target field or schema path for error reporting
     * @param inputSensitivities sensitivity labels of all contributing input fields
     * @return the normalized ceiling sensitivity class, or {@code ""} when all inputs are unclassified
     * @throws MetadataPropagationException if two distinct contributing classes are incomparable
     *         under this lattice
     */
    public String join(
            PropagationOperation operation,
            String subjectPath,
            Collection<String> inputSensitivities) {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(subjectPath, "subjectPath");
        Objects.requireNonNull(inputSensitivities, "inputSensitivities");
        Set<String> distinct = new LinkedHashSet<>();
        for (String raw : inputSensitivities) {
            String normalized = normalize(raw);
            if (!normalized.isEmpty()) {
                distinct.add(normalized);
            }
        }
        if (distinct.isEmpty()) {
            return "";
        }
        if (distinct.size() == 1) {
            return distinct.iterator().next();
        }
        String ceiling = "";
        int maxRank = -1;
        for (String candidate : distinct) {
            Integer rank = ranks.get(candidate);
            if (rank == null) {
                throw new MetadataPropagationException(
                        operation,
                        subjectPath,
                        PropagationClass.PROPAGATION_CLASS_DERIVED,
                        "Cannot derive sensitivity ceiling for '" + subjectPath
                                + "': contributing sensitivity class '" + candidate
                                + "' is not ordered in lattice " + orderedClasses
                                + " alongside " + distinct);
            }
            if (rank > maxRank) {
                maxRank = rank;
                ceiling = candidate;
            }
        }
        return ceiling;
    }
}
