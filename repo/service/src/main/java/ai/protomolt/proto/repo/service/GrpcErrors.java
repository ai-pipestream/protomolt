package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.blob.spi.BlobStore;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Supplier;

/**
 * Bridge between the blocking handler bodies and the gRPC {@link StreamObserver}
 * unary contract, plus the service's single place for exception→status mapping.
 *
 * <p>Mapping policy (the wire contract of both services):
 * <ul>
 *   <li>explicit {@link StatusRuntimeException}/{@link StatusException} pass
 *   through unchanged; handler code raises INVALID_ARGUMENT / NOT_FOUND /
 *   FAILED_PRECONDITION / UNAVAILABLE at the decision point;</li>
 *   <li>a {@code RepositoryException} maps by its code: CONFLICT → ABORTED,
 *   UNSUPPORTED → UNIMPLEMENTED, every other code to the gRPC code of the
 *   same name;</li>
 *   <li>{@link IllegalArgumentException} → INVALID_ARGUMENT (validation that
 *   slipped through, e.g. the archive put and get admission checks);</li>
 *   <li>{@link BlobStore.BlobNotFoundException} → NOT_FOUND;</li>
 *   <li>anything else → INTERNAL with only the exception message, never a
 *   stack trace, in the status description.</li>
 * </ul>
 *
 * <p>Each gRPC service boundary (account, intake, parse, repo) keeps its own
 * small {@code GrpcErrors} rather than sharing one mapper, because each one
 * translates a different domain exception type over a different wire contract:
 * this copy is the only one that knows
 * {@link ai.protomolt.proto.repo.spi.RepositoryException} and
 * {@link BlobStore.BlobNotFoundException}. Sharing a mapper would force every
 * service onto the union of all domain exception types and couple their wire
 * contracts together; a status-mapping change here must not change what the
 * account or intake services put on the wire.
 */
final class GrpcErrors {

    private static final Logger LOG = LoggerFactory.getLogger(GrpcErrors.class);

    private GrpcErrors() {
    }

    /**
     * Runs {@code work} on the current (virtual) server thread, sends its
     * result, and converts any failure to a gRPC status error.
     *
     * @param <T> the response message type
     * @param observer the unary response observer
     * @param work the blocking handler body
     */
    static <T> void run(StreamObserver<T> observer, Supplier<T> work) {
        try {
            observer.onNext(work.get());
            observer.onCompleted();
        } catch (Throwable t) {
            observer.onError(map(t));
        }
    }

    /** Maps a handler failure to the gRPC status error per the policy above. */
    static Throwable map(Throwable t) {
        if (t instanceof StatusRuntimeException || t instanceof StatusException) {
            return t;
        }
        Status status = switch (t) {
            case ai.protomolt.proto.repo.spi.RepositoryException failure -> switch (failure.code()) {
                case INVALID_ARGUMENT -> Status.INVALID_ARGUMENT;
                case NOT_FOUND -> Status.NOT_FOUND;
                case FAILED_PRECONDITION -> Status.FAILED_PRECONDITION;
                case PERMISSION_DENIED -> Status.PERMISSION_DENIED;
                case CONFLICT -> Status.ABORTED;
                case UNSUPPORTED -> Status.UNIMPLEMENTED;
                case UNAVAILABLE -> Status.UNAVAILABLE;
                case INTERNAL -> Status.INTERNAL;
                case CANCELLED, UNKNOWN, DEADLINE_EXCEEDED, ALREADY_EXISTS, RESOURCE_EXHAUSTED,
                        OUT_OF_RANGE, DATA_LOSS, UNAUTHENTICATED -> Status.fromCode(Status.Code.valueOf(failure.code().name()));
            };

            case IllegalArgumentException _ -> Status.INVALID_ARGUMENT;
            case ai.protomolt.proto.repo.accession.external.ExternalProviderVerifier
                            .ProviderVerificationException
                    _ -> Status.FAILED_PRECONDITION;
            case BlobStore.BlobNotFoundException _ -> Status.NOT_FOUND;
            default -> {
                LOG.error("Unhandled handler failure", t);
                yield Status.INTERNAL;
            }
        };
        return describe(status, t);
    }

    /** Raises {@code status} carrying only the failure's message, when it has one. */
    static StatusRuntimeException describe(Status status, Throwable t) {
        String message = t.getMessage();
        if (message != null && !message.isBlank()) {
            status = status.withDescription(message);
        }
        return status.asRuntimeException();
    }

    static StatusRuntimeException invalidArgument(String message) {
        return Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException();
    }

    static StatusRuntimeException notFound(String message) {
        return Status.NOT_FOUND.withDescription(message).asRuntimeException();
    }

    static StatusRuntimeException failedPrecondition(String message) {
        return Status.FAILED_PRECONDITION.withDescription(message).asRuntimeException();
    }
}
