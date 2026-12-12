package ai.protomolt.proto.graph.spi;

import ai.protomolt.proto.graph.v1.GraphCapability;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Objects;

/**
 * Typed failure thrown by {@link GraphProvider} operations and capability guards.
 * Preserves the canonical gRPC {@link Status.Code} and underlying cause without
 * silently downgrading unsupported capabilities, RDF 1.2 terms, or resource limits.
 */
public final class GraphProviderException extends RuntimeException {
    private final Status.Code code;
    private final boolean staleRevision;

    /**
     * Constructs a provider exception with an explicit status code and message.
     *
     * @param code non-OK gRPC status code classifying the failure
     * @param message diagnostic description
     */
    public GraphProviderException(Status.Code code, String message) {
        this(code, message, null);
    }

    /**
     * Constructs a provider exception with an explicit status code, message, and cause.
     *
     * @param code non-OK gRPC status code classifying the failure
     * @param message diagnostic description
     * @param cause optional root cause
     */
    public GraphProviderException(Status.Code code, String message, Throwable cause) {
        this(code, message, cause, false);
    }

    private GraphProviderException(Status.Code code, String message, Throwable cause, boolean staleRevision) {
        super(Objects.requireNonNull(message, "message"), cause);
        this.code = Objects.requireNonNull(code, "code");
        if (code == Status.Code.OK) {
            throw new IllegalArgumentException("GraphProviderException code must not be OK");
        }
        this.staleRevision = staleRevision;
    }

    /** Returns the canonical gRPC status code for this failure. */
    public Status.Code code() {
        return code;
    }

    /**
     * Whether the target already holds a newer revision than the one offered: a
     * {@code FAILED_PRECONDITION} a projector skips rather than retries. Set only by
     * {@link #staleRevision(String)}, never inferred from the message.
     */
    public boolean isStaleRevision() {
        return staleRevision;
    }

    /** Refuses a publication older than the revision the target already holds. */
    public static GraphProviderException staleRevision(String message) {
        return new GraphProviderException(Status.Code.FAILED_PRECONDITION, message, null, true);
    }

    /** Converts this exception into a gRPC {@link StatusRuntimeException}. */
    public StatusRuntimeException toStatusRuntimeException() {
        Status status = Status.fromCode(code).withDescription(getMessage());
        if (getCause() != null) {
            status = status.withCause(getCause());
        }
        return status.asRuntimeException();
    }

    /** Fails closed when a caller invokes an undeclared provider capability. */
    public static GraphProviderException unimplemented(GraphCapability capability, String providerName) {
        Objects.requireNonNull(capability, "capability");
        return new GraphProviderException(
                Status.Code.UNIMPLEMENTED,
                "Provider '" + providerName + "' does not declare capability " + capability.name());
    }

    /** Fails closed when a request precondition (RDF version, revision guard, or transaction state) fails. */
    public static GraphProviderException failedPrecondition(String message) {
        return new GraphProviderException(Status.Code.FAILED_PRECONDITION, message);
    }

    /** Fails closed when a request or response exceeds declared byte or batch-row budgets. */
    public static GraphProviderException resourceExhausted(String message) {
        return new GraphProviderException(Status.Code.RESOURCE_EXHAUSTED, message);
    }

    /** Fails closed when a query or operation references an unauthorized named graph or SERVICE endpoint. */
    public static GraphProviderException permissionDenied(String message) {
        return new GraphProviderException(Status.Code.PERMISSION_DENIED, message);
    }

    /** Fails closed on malformed SPARQL syntax, malformed wire frames, or invalid arguments. */
    public static GraphProviderException invalidArgument(String message, Throwable cause) {
        return new GraphProviderException(Status.Code.INVALID_ARGUMENT, message, cause);
    }

    /** Fails closed on absent named graphs when explicit existence is required. */
    public static GraphProviderException notFound(String message) {
        return new GraphProviderException(Status.Code.NOT_FOUND, message);
    }

    /** Reports caller or stream cancellation. */
    public static GraphProviderException cancelled(String message, Throwable cause) {
        return new GraphProviderException(Status.Code.CANCELLED, message, cause);
    }

    /** Translates a gRPC {@link StatusRuntimeException} into a {@link GraphProviderException}. */
    public static GraphProviderException fromGrpc(StatusRuntimeException error) {
        Objects.requireNonNull(error, "error");
        Status status = error.getStatus();
        Status.Code mapped = status.getCode() == Status.Code.OK ? Status.Code.INTERNAL : status.getCode();
        String description = status.getDescription();
        String message = (description != null && !description.isBlank())
                ? description
                : "Remote graph provider failed with status " + mapped;
        return new GraphProviderException(mapped, message, error);
    }
}
