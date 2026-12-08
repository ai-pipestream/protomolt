package ai.protomolt.proto.registry;

import java.util.Objects;

/**
 * Raised when a caller reuses an {@code operationId} with a different target subject, entry file,
 * or {@code FileDescriptorSet} payload than the previously committed operation.
 */
public final class OperationConflictException extends RegistryStoreException {

    private static final long serialVersionUID = 1L;

    private final String operationId;
    private final String existingSubject;
    private final String existingSha256;

    /**
     * Creates a conflict exception naming the colliding operation and its committed target.
     *
     * @param operationId     conflicting caller-supplied operation identifier
     * @param existingSubject subject recorded under {@code operationId}
     * @param existingSha256  descriptor SHA-256 recorded under {@code operationId}
     * @param detail          concise mismatch reason
     */
    public OperationConflictException(
            String operationId,
            String existingSubject,
            String existingSha256,
            String detail) {
        super("Operation '" + Objects.requireNonNull(operationId, "operationId")
                + "' conflicts with an existing registration on subject '"
                + Objects.requireNonNull(existingSubject, "existingSubject")
                + "' (sha256 " + Objects.requireNonNull(existingSha256, "existingSha256")
                + "): " + Objects.requireNonNull(detail, "detail"));
        this.operationId = operationId;
        this.existingSubject = existingSubject;
        this.existingSha256 = existingSha256;
    }

    /** Conflicting operation identifier. */
    public String operationId() {
        return operationId;
    }

    /** Subject committed for {@link #operationId()}. */
    public String existingSubject() {
        return existingSubject;
    }

    /** Descriptor-set SHA-256 committed for {@link #operationId()}. */
    public String existingSha256() {
        return existingSha256;
    }
}
