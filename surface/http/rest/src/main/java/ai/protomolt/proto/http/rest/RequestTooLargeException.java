package ai.protomolt.proto.http.rest;

/**
 * Thrown when a request exceeds a size limit: the host's configured limit for every body, or
 * the one of the caller.
 * Maps to {@code 413 Content Too Large}.
 */
public final class RequestTooLargeException extends ProtoRestException {

    private final long maxRequestBytes;

    public RequestTooLargeException(long maxRequestBytes) {
        super("Request body exceeds the limit of " + maxRequestBytes + " bytes");
        this.maxRequestBytes = maxRequestBytes;
    }

    /**
     * A limit that is not the host's, named by {@code message}.
     *
     * @param maxRequestBytes the limit in bytes, or 0 when it is not known
     */
    public RequestTooLargeException(String message, long maxRequestBytes, Throwable cause) {
        super(message, cause);
        this.maxRequestBytes = maxRequestBytes;
    }

    public long maxRequestBytes() {
        return maxRequestBytes;
    }
}
