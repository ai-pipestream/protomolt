package ai.protomolt.proto.nlp.turboembed;

import java.util.Objects;

/**
 * Typed domain exception raised by NLP envelope validation, retention, historical
 * reading, mTLS credential resolution, or PII-release audit enforcement.
 *
 * <p>Messages are safe for logs and wire errors: they never include protected PII
 * values, raw document text, or private key material.
 */
public final class NlpRetentionException extends RuntimeException {

    /** Categorized failure code for fail-closed handling. */
    public enum Code {
        INVALID_BINDING,
        UNVERIFIED_PROVENANCE,
        INVALID_EDIT_CHAIN,
        INVALID_OFFSET,
        DIGEST_MISMATCH,
        INCOMPLETE_RECEIPT,
        OPERATION_KEY_CONFLICT,
        HISTORICAL_ARTIFACT_UNAVAILABLE,
        UNSUPPORTED_READER_VERSION,
        DISCLOSURE_VIOLATION,
        AUDIT_REQUIRED,
        AUDIT_FAILED,
        PERMISSION_DENIED,
        CREDENTIAL_UNAVAILABLE,
        STORAGE_FAILURE,
        /** More than one retained envelope answers a lookup that names no operation key. */
        AMBIGUOUS_ENVELOPE,
        /** The envelope breaks a rule its protobuf schema declares (validate.v1 or buf.validate). */
        SCHEMA_VIOLATION
    }

    private final Code code;

    /** Creates an exception with the given error code and safe message. */
    public NlpRetentionException(Code code, String message) {
        super(Objects.requireNonNull(message, "message"));
        this.code = Objects.requireNonNull(code, "code");
    }

    /** Creates an exception with the given error code, safe message, and cause. */
    public NlpRetentionException(Code code, String message, Throwable cause) {
        super(Objects.requireNonNull(message, "message"), cause);
        this.code = Objects.requireNonNull(code, "code");
    }

    /** Returns the categorized failure code. */
    public Code code() {
        return code;
    }
}
