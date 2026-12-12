package ai.protomolt.proto.meta;

import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.StabilityTier;

import java.util.Objects;

/**
 * Thrown when a field or schema violates metadata propagation rules across a projection,
 * merge, join, inference, fan-out, or indexing boundary.
 */
@ApiStability(StabilityTier.STABLE)
public final class MetadataPropagationException extends IllegalArgumentException {

    private final PropagationOperation operation;
    private final String subjectPath;
    private final PropagationClass classification;

    /**
     * Creates a propagation refusal for the named operation and field or message path.
     *
     * @param operation the governed boundary that refused the propagation
     * @param subjectPath the field path or message name that violated policy
     * @param classification the propagation class involved in the refusal
     * @param message human-readable diagnostic explaining the policy conflict
     */
    public MetadataPropagationException(
            PropagationOperation operation,
            String subjectPath,
            PropagationClass classification,
            String message) {
        super(Objects.requireNonNull(message, "message"));
        this.operation = Objects.requireNonNull(operation, "operation");
        this.subjectPath = Objects.requireNonNull(subjectPath, "subjectPath");
        this.classification = Objects.requireNonNull(classification, "classification");
    }

    /**
     * The governed boundary where propagation failed.
     *
     * @return the operation boundary
     */
    public PropagationOperation operation() {
        return operation;
    }

    /**
     * The field path or schema element name that triggered the refusal.
     *
     * @return the field or schema path
     */
    public String subjectPath() {
        return subjectPath;
    }

    /**
     * The propagation class governing the refused element.
     *
     * @return the propagation classification
     */
    public PropagationClass classification() {
        return classification;
    }
}
