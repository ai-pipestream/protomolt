package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.descriptors.HttpRouteContract;
import ai.protomolt.proto.repo.archive.DocumentArchive;
import ai.protomolt.proto.repo.archive.RenditionUploads;
import ai.protomolt.proto.repo.archive.v1.UploadRenditionRequest;
import ai.protomolt.proto.repo.archive.v1.UploadRenditionResponse;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.spi.RepositoryException;
import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * HTTP handler for {@link UploadHttpServer#ARCHIVE_UPLOAD_PATH}, streaming one rendition's
 * body with flow control through {@link RenditionUploads} under the resolved caller's
 * {@link ArchiveCallerHandoff} context and answering with binary protobuf
 * {@link UploadRenditionResponse}.
 */
final class ArchiveUploadHttpHandler implements HttpHandler {

    private static final Logger LOG = LoggerFactory.getLogger(ArchiveUploadHttpHandler.class);
    private static final long UPLOAD_READY_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(60);

    private record ActiveUploadStream(
            RenditionUploads.FlowControlledUpload stream,
            CompletableFuture<UploadRenditionResponse> responseFuture) {
    }

    private final RenditionUploads archiveUploads;
    private final HttpRouteContract routeContract;
    private final ArchiveCallerAuthenticator authenticator;

    ArchiveUploadHttpHandler(
            DocumentArchive archive,
            HttpRouteContract routeContract,
            ArchiveCallerAuthenticator authenticator) {
        Objects.requireNonNull(archive, "archive");
        this.routeContract = Objects.requireNonNull(routeContract, "routeContract");
        this.authenticator = Objects.requireNonNull(authenticator, "authenticator");
        RenditionUploads baseUploads = new RenditionUploads(archive);
        this.archiveUploads = new RenditionUploads(
                archive,
                ArchiveCallerHandoff.interceptChannel(baseUploads.channel()));
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            ArchiveCallerAuthenticator.ResolvedCaller resolved = authenticator.authenticate(exchange);
            ArchiveUploadRequests.ParsedUpload upload =
                    ArchiveUploadRequests.parse(exchange, routeContract, resolved.caller());
            UploadRenditionResponse response = executeUpload(exchange, resolved, upload);
            ArchiveUploadResponses.writeRenditionResponse(
                    exchange, ArchiveUploadResponses.HTTP_OK, response);
        } catch (ArchiveUploadResponses.HttpError e) {
            ArchiveUploadResponses.writeError(exchange, e.status(), e.getMessage());
        } catch (RepositoryException e) {
            ArchiveUploadResponses.writeRepositoryError(exchange, e);
        } catch (StatusRuntimeException e) {
            ArchiveUploadResponses.writeGrpcStatusError(exchange, e);
        } catch (RuntimeException | IOException e) {
            LOG.warn("archive upload failed: {}", e.getMessage());
            ArchiveUploadResponses.writeError(
                    exchange,
                    ArchiveUploadResponses.HTTP_BAD_GATEWAY,
                    "backing store failure: " + e.getMessage());
        } finally {
            exchange.close();
        }
    }

    private UploadRenditionResponse executeUpload(
            HttpExchange exchange,
            ArchiveCallerAuthenticator.ResolvedCaller resolved,
            ArchiveUploadRequests.ParsedUpload upload) throws IOException {
        CompletableFuture<UploadRenditionResponse> responseFuture = new CompletableFuture<>();
        StreamObserver<UploadRenditionResponse> responseObserver = singleResponseObserver(responseFuture);
        return ArchiveCallerHandoff.callWithCaller(
                resolved.caller(),
                resolved.authenticated(),
                () -> {
                    ActiveUploadStream active = new ActiveUploadStream(
                            archiveUploads.uploadFlowControlled(responseObserver),
                            responseFuture);
                    pumpRequestBody(exchange, resolved.caller(), upload, active);
                    return awaitUploadResponse(responseFuture);
                });
    }

    private static void pumpRequestBody(
            HttpExchange exchange,
            RepositoryCaller caller,
            ArchiveUploadRequests.ParsedUpload upload,
            ActiveUploadStream active) throws IOException {
        RenditionUploads.FlowControlledUpload stream = active.stream();
        CompletableFuture<UploadRenditionResponse> responseFuture = active.responseFuture();
        long contentLength = upload.contentLength();
        InputStream body = exchange.getRequestBody();
        long bytesRead = 0L;
        try {
            stream.onNext(UploadRenditionRequest.newBuilder().setHeader(upload.header()).build());
            requireWritableCaller(exchange, caller, active);
            byte[] buffer = new byte[ArchiveUploadResponses.STREAM_CHUNK_BYTES];
            while (bytesRead < contentLength && !responseFuture.isDone()) {
                awaitStreamReady(active);
                // awaitReady returns for a refused or replayed header only after the response
                // observer has been notified, so checking responseFuture here avoids blocking on
                // body.read when a client waits for an early status response before streaming bytes.
                if (responseFuture.isDone()) {
                    break;
                }
                int toRead = (int) Math.min(buffer.length, contentLength - bytesRead);
                int read = body.read(buffer, 0, toRead);
                if (read == -1) {
                    break;
                }
                if (read > 0) {
                    bytesRead += read;
                    stream.onNext(UploadRenditionRequest.newBuilder()
                            .setChunk(ByteString.copyFrom(buffer, 0, read))
                            .build());
                }
            }
            finishRequestStream(exchange, body, contentLength, bytesRead, active);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            ArchiveUploadResponses.closeConnection(exchange);
            StatusRuntimeException cancelled = Status.CANCELLED
                    .withDescription("archive upload interrupted")
                    .withCause(interrupted)
                    .asRuntimeException();
            stream.onError(cancelled);
            throw cancelled;
        } catch (IOException ioFailure) {
            handleStreamReadFailure(exchange, ioFailure, bytesRead, contentLength, stream);
        } catch (RuntimeException failure) {
            if (bytesRead < contentLength) {
                ArchiveUploadResponses.closeConnection(exchange);
            }
            stream.onError(failure);
            throw failure;
        }
    }

    private static void requireWritableCaller(
            HttpExchange exchange, RepositoryCaller caller, ActiveUploadStream active) {
        if (!active.responseFuture().isDone()
                && !caller.processAuthority()
                && caller.credentialBinding().isEmpty()) {
            ArchiveUploadResponses.closeConnection(exchange);
            StatusRuntimeException denied = Status.PERMISSION_DENIED
                    .withDescription("Saving requires a credential-bound caller or process authority")
                    .asRuntimeException();
            active.stream().onError(denied);
            throw denied;
        }
    }

    private static void awaitStreamReady(ActiveUploadStream active) throws InterruptedException {
        if (!active.stream().awaitReady(UPLOAD_READY_TIMEOUT_NANOS)) {
            StatusRuntimeException timeout = Status.DEADLINE_EXCEEDED
                    .withDescription("timed out waiting for archive upload stream readiness")
                    .asRuntimeException();
            active.stream().onError(timeout);
            throw timeout;
        }
    }

    private static void finishRequestStream(
            HttpExchange exchange,
            InputStream body,
            long contentLength,
            long bytesRead,
            ActiveUploadStream active) throws IOException {
        if (!active.responseFuture().isDone()) {
            if (bytesRead < contentLength) {
                ArchiveUploadResponses.closeConnection(exchange);
                StatusRuntimeException truncated = Status.INVALID_ARGUMENT
                        .withDescription("truncated HTTP upload stream: expected "
                                + contentLength + " bytes, got " + bytesRead)
                        .asRuntimeException();
                active.stream().onError(truncated);
                throw new ArchiveUploadResponses.HttpError(
                        ArchiveUploadResponses.HTTP_BAD_REQUEST,
                        truncated.getStatus().getDescription());
            }
            active.stream().onCompleted();
            body.close();
        } else if (bytesRead < contentLength) {
            // Early termination (such as an immediate idempotent replay or header-time refusal):
            // answer immediately and mark the connection for close; unread body bytes are drained after writing.
            ArchiveUploadResponses.closeConnection(exchange);
        } else {
            body.close();
        }
    }

    private static void handleStreamReadFailure(
            HttpExchange exchange,
            IOException ioFailure,
            long bytesRead,
            long contentLength,
            RenditionUploads.FlowControlledUpload stream) throws IOException {
        ArchiveUploadResponses.closeConnection(exchange);
        if (bytesRead < contentLength) {
            StatusRuntimeException truncated = Status.INVALID_ARGUMENT
                    .withDescription("truncated HTTP upload stream after "
                            + bytesRead + " of " + contentLength + " bytes: "
                            + ioFailure.getMessage())
                    .withCause(ioFailure)
                    .asRuntimeException();
            stream.onError(truncated);
            throw new ArchiveUploadResponses.HttpError(
                    ArchiveUploadResponses.HTTP_BAD_REQUEST,
                    truncated.getStatus().getDescription());
        }
        stream.onError(Status.INTERNAL
                .withDescription("failed to read HTTP upload stream: " + ioFailure.getMessage())
                .withCause(ioFailure)
                .asRuntimeException());
        throw ioFailure;
    }

    private static StreamObserver<UploadRenditionResponse> singleResponseObserver(
            CompletableFuture<UploadRenditionResponse> responseFuture) {
        return new StreamObserver<>() {
            private UploadRenditionResponse value;

            @Override
            public void onNext(UploadRenditionResponse response) {
                this.value = response;
            }

            @Override
            public void onError(Throwable t) {
                responseFuture.completeExceptionally(t);
            }

            @Override
            public void onCompleted() {
                if (value == null) {
                    responseFuture.completeExceptionally(Status.INTERNAL
                            .withDescription("upload completed without a response")
                            .asRuntimeException());
                } else {
                    responseFuture.complete(value);
                }
            }
        };
    }

    private static UploadRenditionResponse awaitUploadResponse(
            CompletableFuture<UploadRenditionResponse> responseFuture) throws IOException {
        try {
            return responseFuture.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED
                    .withDescription("archive upload interrupted")
                    .withCause(interrupted)
                    .asRuntimeException();
        } catch (ExecutionException failed) {
            Throwable cause = failed.getCause();
            if (cause instanceof StatusRuntimeException sre) {
                throw sre;
            }
            if (cause instanceof RepositoryException re) {
                throw re;
            }
            if (cause instanceof ArchiveUploadResponses.HttpError httpError) {
                throw httpError;
            }
            if (cause instanceof IOException io) {
                throw io;
            }
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException("archive upload failed", cause);
        }
    }
}
