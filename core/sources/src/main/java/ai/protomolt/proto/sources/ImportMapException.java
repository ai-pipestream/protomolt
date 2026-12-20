package ai.protomolt.proto.sources;

import java.io.Serial;

/**
 * Thrown when an {@link ImportMap} fails strict parsing, path validation, root confinement,
 * file readability checks, byte-limit guards, or SHA-256 digest verification.
 *
 * <p>Resolution failures fail closed immediately so callers never silently fall back to
 * remote or unverified schema origins when a mapped import is missing or tampered with.</p>
 */
public final class ImportMapException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * Creates an exception with the given diagnostic message.
     *
     * @param message failure description naming the offending field, import key, or digest mismatch
     */
    public ImportMapException(String message) {
        super(message);
    }

    /**
     * Creates an exception with the given diagnostic message and underlying cause.
     *
     * @param message failure description naming the offending field, import key, or file path
     * @param cause   underlying I/O or decoding failure
     */
    public ImportMapException(String message, Throwable cause) {
        super(message, cause);
    }
}
