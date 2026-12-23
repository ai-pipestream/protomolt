package ai.protomolt.proto.sources;

import java.io.Serial;

/**
 * Thrown when two {@link ProtoSource} entries share the same import path with differing content.
 */
public final class ProtoSourceConflictException extends IllegalStateException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * Creates an exception naming the conflicting import path and both source origins.
     *
     * @param message diagnostic description of the path conflict and origins
     */
    public ProtoSourceConflictException(String message) {
        super(message);
    }
}
