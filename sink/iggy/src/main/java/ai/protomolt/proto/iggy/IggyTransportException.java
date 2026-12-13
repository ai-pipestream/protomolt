package ai.protomolt.proto.iggy;

/**
 * Unchecked failure raised when connecting to, authenticating against, publishing to,
 * or reading from an Apache Iggy server over its native binary TCP protocol.
 */
public final class IggyTransportException extends RuntimeException {

    /**
     * Creates a transport exception with a diagnostic message.
     *
     * @param message redacted diagnostic message
     */
    public IggyTransportException(String message) {
        super(message);
    }

    /**
     * Creates a transport exception preserving the underlying cause.
     *
     * @param message redacted diagnostic message
     * @param cause underlying failure
     */
    public IggyTransportException(String message, Throwable cause) {
        super(message, cause);
    }
}
