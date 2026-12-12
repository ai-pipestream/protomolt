package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.StabilityTier;

import java.util.Objects;

/**
 * Thrown when an {@link IndexShape} fails compile-time validation, type-checking, or
 * metadata-propagation checks, or fails fail-closed runtime projection invariants.
 */
@ApiStability(StabilityTier.STABLE)
public final class IndexShapeException extends RuntimeException {

    private final String shapeId;
    private final String location;

    /**
     * Creates an {@code IndexShape} failure for the named shape and field or split location.
     *
     * @param shapeId the {@code IndexShape.shape_id} (may be empty before validation)
     * @param location the field name, split binding, or attribute that failed
     * @param message descriptive diagnostic
     */
    public IndexShapeException(String shapeId, String location, String message) {
        super(formatMessage(shapeId, location, message));
        this.shapeId = shapeId == null ? "" : shapeId;
        this.location = location == null ? "" : location;
    }

    /**
     * Creates an {@code IndexShape} failure preserving the underlying cause.
     *
     * @param shapeId the {@code IndexShape.shape_id}
     * @param location the field name, split binding, or attribute that failed
     * @param message descriptive diagnostic
     * @param cause underlying validation, CEL, or metadata propagation exception
     */
    public IndexShapeException(String shapeId, String location, String message, Throwable cause) {
        super(formatMessage(shapeId, location, message), cause);
        this.shapeId = shapeId == null ? "" : shapeId;
        this.location = location == null ? "" : location;
    }

    private static String formatMessage(String shapeId, String location, String message) {
        Objects.requireNonNull(message, "message");
        String prefix = (shapeId == null || shapeId.isEmpty())
                ? "IndexShape"
                : "IndexShape '" + shapeId + "'";
        if (location != null && !location.isEmpty()) {
            prefix = prefix + " [" + location + "]";
        }
        return prefix + ": " + message;
    }

    /**
     * Identifier of the shape that failed, or empty if unset.
     *
     * @return the shape identifier
     */
    public String shapeId() {
        return shapeId;
    }

    /**
     * Field, split binding, or attribute within the shape where the error occurred.
     *
     * @return the location within the shape
     */
    public String location() {
        return location;
    }
}
