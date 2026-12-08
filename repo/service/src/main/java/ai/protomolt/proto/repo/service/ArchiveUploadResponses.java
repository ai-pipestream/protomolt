package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.archive.v1.UploadRenditionResponse;
import ai.protomolt.proto.repo.spi.RepositoryException;
import com.google.protobuf.MessageLite;
import com.sun.net.httpserver.HttpExchange;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.concurrent.TimeUnit;

/**
 * HTTP status mapping, {@code WWW-Authenticate} challenge emission, binary protobuf
 * response serialization, and bounded unread-body draining for {@link UploadHttpServer}'s
 * archive rendition upload route.
 */
final class ArchiveUploadResponses {

    static final int HTTP_OK = 200;
    static final int HTTP_BAD_REQUEST = 400;
    static final int HTTP_UNAUTHORIZED = 401;
    static final int HTTP_FORBIDDEN = 403;
    static final int HTTP_NOT_FOUND = 404;
    static final int HTTP_METHOD_NOT_ALLOWED = 405;
    static final int HTTP_CONFLICT = 409;
    static final int HTTP_LENGTH_REQUIRED = 411;
    static final int HTTP_TOO_MANY_REQUESTS = 429;
    static final int HTTP_BAD_GATEWAY = 502;
    static final int HTTP_UNAVAILABLE = 503;

    static final int STREAM_CHUNK_BYTES = 64 * 1024;

    private static final String HEADER_ALLOW = "Allow";
    private static final String HEADER_CONNECTION = "Connection";
    private static final String CONNECTION_CLOSE = "close";
    private static final String HEADER_CONTENT_TYPE = "Content-Type";
    private static final String PROTOBUF_MEDIA_TYPE = "application/protobuf";
    private static final String HEADER_WWW_AUTHENTICATE = "WWW-Authenticate";
    private static final String HEADER_OPERATION_ID = "X-Operation-Id";
    private static final String HEADER_REPLAYED = "X-Replayed";
    private static final String DEFAULT_ERROR_MESSAGE = "archive upload failed";

    /** Maximum bytes of an unconsumed request body read after a response so the client receives the response. */
    private static final long LINGER_MAX_BYTES = 64L * 1024 * 1024;
    /** Maximum duration after a response during which an unconsumed request body is drained. */
    private static final long LINGER_NANOS = TimeUnit.SECONDS.toNanos(2);

    private ArchiveUploadResponses() {
    }

    /**
     * An HTTP refusal raised at the validation or authentication decision point with its target HTTP status code.
     */
    static final class HttpError extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private final int status;

        HttpError(int status, String message) {
            super(message);
            this.status = status;
        }

        int status() {
            return status;
        }
    }

    /**
     * Builds the 405 refusal for a method the route does not declare and attaches the required
     * {@code Allow} header (RFC 9110 section 15.5.6) before the error response is written.
     */
    static HttpError methodNotAllowed(HttpExchange exchange, String allow) {
        exchange.getResponseHeaders().set(HEADER_ALLOW, allow);
        return new HttpError(HTTP_METHOD_NOT_ALLOWED, "method not allowed: " + exchange.getRequestMethod());
    }

    /** Marks the HTTP exchange connection for closure after the response completes. */
    static void closeConnection(HttpExchange exchange) {
        exchange.getResponseHeaders().set(HEADER_CONNECTION, CONNECTION_CLOSE);
    }

    /**
     * Writes a successful binary protobuf {@link UploadRenditionResponse} together with its
     * {@code X-Operation-Id} and {@code X-Replayed} metadata headers.
     */
    static void writeRenditionResponse(HttpExchange exchange, int status, UploadRenditionResponse response)
            throws IOException {
        exchange.getResponseHeaders().set(HEADER_OPERATION_ID, response.getOperationId());
        exchange.getResponseHeaders().set(HEADER_REPLAYED, Boolean.toString(response.getReplayed()));
        writeProtobuf(exchange, status, response);
    }

    /** Translates a {@link RepositoryException} onto its archive HTTP status and protobuf error body. */
    static void writeRepositoryError(HttpExchange exchange, RepositoryException exception) throws IOException {
        int status = switch (exception.code()) {
            case INVALID_ARGUMENT -> HTTP_BAD_REQUEST;
            case NOT_FOUND -> HTTP_NOT_FOUND;
            case PERMISSION_DENIED -> HTTP_FORBIDDEN;
            case FAILED_PRECONDITION, CONFLICT -> HTTP_CONFLICT;
            default -> HTTP_BAD_GATEWAY;
        };
        writeError(exchange, status, exception.getMessage());
    }

    /**
     * Flattens an archive gRPC {@link StatusRuntimeException} onto HTTP, preserving packed
     * {@code com.google.rpc.Status} details and emitting {@code WWW-Authenticate} on 401.
     */
    static void writeGrpcStatusError(HttpExchange exchange, StatusRuntimeException exception) throws IOException {
        int status = switch (exception.getStatus().getCode()) {
            case INVALID_ARGUMENT -> HTTP_BAD_REQUEST;
            case UNAUTHENTICATED -> HTTP_UNAUTHORIZED;
            case PERMISSION_DENIED -> HTTP_FORBIDDEN;
            case NOT_FOUND -> HTTP_NOT_FOUND;
            case ALREADY_EXISTS, FAILED_PRECONDITION, ABORTED -> HTTP_CONFLICT;
            case RESOURCE_EXHAUSTED -> HTTP_TOO_MANY_REQUESTS;
            case UNAVAILABLE -> HTTP_UNAVAILABLE;
            default -> HTTP_BAD_GATEWAY;
        };
        closeConnection(exchange);
        challengeIfUnauthorized(exchange, status);
        writeProtobuf(exchange, status, StatusProto.fromThrowable(exception));
    }

    /**
     * Writes a {@code com.google.rpc.Status} binary protobuf error response without reading an
     * untrusted request body prior to sending the refusal headers.
     */
    static void writeError(HttpExchange exchange, int status, String message) throws IOException {
        closeConnection(exchange);
        challengeIfUnauthorized(exchange, status);
        int code = switch (status) {
            case HTTP_BAD_REQUEST, HTTP_LENGTH_REQUIRED -> Status.Code.INVALID_ARGUMENT.value();
            case HTTP_UNAUTHORIZED -> Status.Code.UNAUTHENTICATED.value();
            case HTTP_FORBIDDEN -> Status.Code.PERMISSION_DENIED.value();
            case HTTP_NOT_FOUND -> Status.Code.NOT_FOUND.value();
            case HTTP_METHOD_NOT_ALLOWED -> Status.Code.UNIMPLEMENTED.value();
            case HTTP_CONFLICT -> Status.Code.FAILED_PRECONDITION.value();
            case HTTP_TOO_MANY_REQUESTS -> Status.Code.RESOURCE_EXHAUSTED.value();
            case HTTP_UNAVAILABLE -> Status.Code.UNAVAILABLE.value();
            default -> Status.Code.INTERNAL.value();
        };
        com.google.rpc.Status body = com.google.rpc.Status.newBuilder()
                .setCode(code)
                .setMessage(message == null ? DEFAULT_ERROR_MESSAGE : message)
                .build();
        writeProtobuf(exchange, status, body);
    }

    private static void writeProtobuf(HttpExchange exchange, int status, MessageLite response) throws IOException {
        exchange.getResponseHeaders().set(HEADER_CONTENT_TYPE, PROTOBUF_MEDIA_TYPE);
        exchange.sendResponseHeaders(status, response.getSerializedSize());
        try (OutputStream body = exchange.getResponseBody()) {
            response.writeTo(body);
            body.flush();
            discardUnreadBody(exchange);
        }
    }

    /**
     * Reads and discards remaining client body bytes that the route did not consume, after the
     * response is on the wire and before the connection closes. The JDK HTTP server drains at
     * most 64 KiB on close; closing with more unread bytes resets the connection under a client
     * still transmitting, causing JDK {@code HttpClient} to fail the exchange without delivering
     * the response. Bounded by {@link #LINGER_MAX_BYTES} and {@link #LINGER_NANOS}.
     */
    private static void discardUnreadBody(HttpExchange exchange) {
        byte[] buffer = new byte[STREAM_CHUNK_BYTES];
        long deadline = System.nanoTime() + LINGER_NANOS;
        long discarded = 0L;
        try {
            InputStream body = exchange.getRequestBody();
            int read;
            while (discarded < LINGER_MAX_BYTES
                    && System.nanoTime() - deadline < 0
                    && (read = body.read(buffer)) != -1) {
                discarded += read;
            }
        } catch (IOException closedOrReset) {
            // Already consumed and closed, or the client disconnected.
        }
    }

    /** Attaches {@code WWW-Authenticate} on 401 responses (RFC 9110 section 15.5.2) and never on other statuses. */
    private static void challengeIfUnauthorized(HttpExchange exchange, int status) {
        if (status == HTTP_UNAUTHORIZED) {
            exchange.getResponseHeaders().set(HEADER_WWW_AUTHENTICATE, UploadHttpServer.WWW_AUTHENTICATE);
        }
    }
}
