package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.repo.stack.StackDataLoss;
import ai.protomolt.proto.repo.v2.BlobHeader;
import ai.protomolt.proto.repo.v2.ReadBlobResponse;
import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Flow-controlled server-streaming session for one {@code ReadBlob} call.
 * <p>
 * Emits the whole-blob {@link BlobHeader} first, then raw byte chunks of at most
 * {@link DocumentStreams#CHUNK_SIZE} bytes while the outbound gRPC observer is ready,
 * closing the underlying stack stream immediately on client cancellation or error.
 */
final class StreamBlobSession {
    private final StreamObserver<ReadBlobResponse> observer;
    private final ServerCallStreamObserver<ReadBlobResponse> serverObserver;
    private final BlobHeader header;
    private final InputStream stream;
    private final byte[] buffer = new byte[DocumentStreams.CHUNK_SIZE];
    private final ReentrantLock pumpLock = new ReentrantLock();

    private final Context context = Context.current();
    private final Context.CancellationListener cancelListener = ignored -> cancel();
    private final AtomicBoolean cancellationStarted = new AtomicBoolean();
    private volatile boolean cancelled;
    private boolean completed;
    private boolean pumping;
    private boolean headerSent;

    StreamBlobSession(
            StreamObserver<ReadBlobResponse> observer,
            ServerCallStreamObserver<ReadBlobResponse> serverObserver,
            DocumentStreams.PreparedBlobRead prepared) {
        this.observer = observer;
        this.serverObserver = serverObserver;
        this.header = prepared.header();
        this.stream = prepared.stream();
    }

    void listenForCancellation() {
        // gRPC serializes onCancel behind the initial handler/onReady callback.
        // Context cancellation is dispatched independently, so it can close a
        // stream while that callback is blocked inside a provider read. Keep
        // the existing synchronous pump and its bounded flow-control behavior.
        context.addListener(cancelListener, Runnable::run);
    }

    void cancel() {
        cancel(null);
    }

    void cancel(Throwable failure) {
        if (!cancellationStarted.compareAndSet(false, true)) return;
        cancelled = true;
        context.removeListener(cancelListener);
        if (failure == null) DocumentStreams.closeOnCancel(stream);
        else DocumentStreams.closeOnFailure(stream, failure);
    }

    void pump() {
        pumpLock.lock();
        try {
            pumpLocked();
        } finally {
            pumpLock.unlock();
        }
    }

    private void pumpLocked() {
        if (pumping || cancelled || completed) return;
        pumping = true;
        try {
            while (!cancelled && !completed && (serverObserver == null || serverObserver.isReady())) {
                if (!headerSent) {
                    headerSent = true;
                    observer.onNext(ReadBlobResponse.newBuilder().setHeader(header).build());
                    continue;
                }
                int read = DocumentStreams.readChunk(stream, buffer);
                if (cancelled) {
                    DocumentStreams.closeOnCancel(stream);
                    return;
                }
                if (read < 0) {
                    completed = true;
                    stream.close();
                    context.removeListener(cancelListener);
                    observer.onCompleted();
                    return;
                }
                observer.onNext(ReadBlobResponse.newBuilder()
                        .setData(ByteString.copyFrom(buffer, 0, read))
                        .build());
            }
        } catch (StackDataLoss loss) {
            completed = true;
            DocumentStreams.closeOnFailure(stream, loss);
            if (!cancelled) {
                observer.onError(AccessionGrpcService.toStatus(
                        new AccessionException(Status.Code.DATA_LOSS, loss.getMessage(), null, loss)));
            }
        } catch (IOException failure) {
            completed = true;
            DocumentStreams.closeOnFailure(stream, failure);
            if (!cancelled) {
                observer.onError(AccessionGrpcService.toStatus(
                        new AccessionException(Status.Code.UNAVAILABLE, "Stack read failed", null, failure)));
            }
        } catch (AccessionException failure) {
            completed = true;
            DocumentStreams.closeOnFailure(stream, failure);
            if (!cancelled) {
                observer.onError(AccessionGrpcService.toStatus(failure));
            }
        } catch (RuntimeException failure) {
            completed = true;
            DocumentStreams.closeOnFailure(stream, failure);
            if (!cancelled) {
                observer.onError(Status.INTERNAL
                        .withDescription("Repository failure")
                        .withCause(failure)
                        .asRuntimeException());
            }
        } finally {
            if (cancelled || completed) context.removeListener(cancelListener);
            pumping = false;
        }
    }
}
