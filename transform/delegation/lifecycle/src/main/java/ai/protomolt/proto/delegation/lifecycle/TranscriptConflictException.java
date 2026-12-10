package ai.protomolt.proto.delegation.lifecycle;

/**
 * Thrown when a compare-and-set transcript write loses a race against a competing coordinator
 * that committed a newer storage revision.
 *
 * <p>A conflicting write leaves storage untouched and fences the losing coordinator instance so
 * stale in-memory state cannot overwrite newer committed events. Callers recover by reloading
 * authoritative state from the backing transcript store.</p>
 */
public final class TranscriptConflictException extends IllegalStateException {

    /** Creates a conflict exception with a sanitized message and underlying store cause. */
    public TranscriptConflictException(String message, Throwable cause) {
        super(message, cause);
    }

    /** Creates a conflict exception with a sanitized message. */
    public TranscriptConflictException(String message) {
        super(message);
    }
}
