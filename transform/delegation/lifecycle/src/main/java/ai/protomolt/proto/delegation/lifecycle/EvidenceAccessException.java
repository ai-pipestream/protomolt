package ai.protomolt.proto.delegation.lifecycle;

import java.util.Objects;

/**
 * Sanitized failure raised by a configured repository or artifact evidence store.
 *
 * <p>Messages are bounded, caller-safe categories and never include bearer tokens, private keys,
 * or raw infrastructure credentials.</p>
 */
public final class EvidenceAccessException extends RuntimeException {

    /** Bounded classification for evidence lookup failures. */
    public enum Reason {
        NOT_FOUND,
        UNAUTHORIZED,
        WRONG_REVISION,
        CORRUPT,
        UNAVAILABLE
    }

    private final Reason reason;

    /** Creates an evidence access failure with a bounded reason and sanitized message. */
    public EvidenceAccessException(Reason reason, String message) {
        super(requireSafeMessage(message));
        this.reason = Objects.requireNonNull(reason, "reason");
    }

    /** Creates an evidence access failure wrapping an internal cause. */
    public EvidenceAccessException(Reason reason, String message, Throwable cause) {
        super(requireSafeMessage(message), cause);
        this.reason = Objects.requireNonNull(reason, "reason");
    }

    /** Returns the bounded failure category. */
    public Reason reason() {
        return reason;
    }

    private static String requireSafeMessage(String message) {
        if (message == null || message.isBlank()) {
            throw new IllegalArgumentException("message must not be blank");
        }
        return message;
    }
}
