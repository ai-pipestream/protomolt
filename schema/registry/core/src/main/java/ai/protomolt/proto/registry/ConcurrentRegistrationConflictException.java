package ai.protomolt.proto.registry;

/**
 * Raised when a concurrent write advances the backing store's optimistic compare-and-swap head
 * before this registration commits. Callers should refresh and retry rather than treating the
 * refusal as an internal datastore error.
 */
public final class ConcurrentRegistrationConflictException extends RegistryStoreException {

    private static final long serialVersionUID = 1L;

    /**
     * Creates a concurrent compare-and-swap conflict exception.
     *
     * @param message diagnostic message
     * @param cause   underlying compare-and-swap failure
     */
    public ConcurrentRegistrationConflictException(String message, Throwable cause) {
        super(message, cause);
    }
}
