package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.repo.admission.DocumentAdmissionReservations;
import ai.protomolt.proto.repo.stack.StackDataLoss;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.PartData;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.ReadComplete;
import ai.protomolt.proto.repo.v2.ReadDocumentResponse;
import ai.protomolt.proto.repo.v2.StackRef;
import ai.protomolt.proto.repo.v2.StoredPartEntry;
import com.google.protobuf.ByteString;
import com.google.protobuf.UnsafeByteOperations;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Flow-controlled server-streaming session for one {@code ReadDocument} call.
 * <p>
 * Emits the pinned {@link DocumentManifest}, then {@link PartData} chunks for each
 * selected present part in manifest order, and finally {@link ReadComplete}. Typed
 * parts are buffered under an admission reservation and verified against their stack
 * digest and retained schemas before any frame of that part is sent; opaque parts
 * stream under a two-chunk reservation with one-chunk lookahead so end-of-stream
 * digest verification runs before the part's final chunk is emitted.
 */
final class StreamDocumentSession {
    private final DocumentReads reads;
    private final StreamObserver<ReadDocumentResponse> observer;
    private final ServerCallStreamObserver<ReadDocumentResponse> serverObserver;
    private final DocumentReads.RetainedRead retained;
    private final DocumentManifest manifest;
    private final List<StoredPartEntry> selectedParts;
    private final Object stateLock = new Object();
    private final ReentrantLock pumpLock = new ReentrantLock();

    private final Context context = Context.current();
    private final Context.CancellationListener cancelListener = ignored -> cancel();
    private final AtomicBoolean cancellationStarted = new AtomicBoolean();
    private volatile boolean cancelled;
    private volatile InputStream activeStream;
    private boolean completed;
    private boolean pumping;
    private boolean inPump;
    private boolean manifestSent;
    private int partIndex;
    private PartSelector currentSelector;
    private ByteString currentBytes;
    private DocumentAdmissionReservations.Lease currentLease;
    private long currentOffset;
    // Streaming state of an opaque part: the open stack stream, the chunk waiting to
    // be emitted, and the one-chunk lookahead that detects end of stream (where the
    // stack verifies length and digest) before the final chunk goes out. The two
    // buffers are allocated for the part under its two-chunk reservation and discarded
    // before that reservation is released.
    private InputStream opaqueStream;
    private byte[] pendingChunk;
    private byte[] lookaheadChunk;
    private int pendingLength = -1;
    private boolean opaqueEof;

    StreamDocumentSession(
            DocumentReads reads,
            StreamObserver<ReadDocumentResponse> observer,
            ServerCallStreamObserver<ReadDocumentResponse> serverObserver,
            DocumentStreams.PreparedDocumentRead prepared) {
        this.reads = reads;
        this.observer = observer;
        this.serverObserver = serverObserver;
        this.retained = reads.new RetainedRead(prepared.stored());
        this.manifest = prepared.manifest();
        this.selectedParts = prepared.selectedParts();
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
        var stream = activeStream;
        activeStream = null;
        if (failure == null) DocumentStreams.closeOnCancel(stream);
        else DocumentStreams.closeOnFailure(stream, failure);
        DocumentAdmissionReservations.Lease leaseToRelease = null;
        synchronized (stateLock) {
            cancelled = true;
            if (!inPump) {
                currentSelector = null;
                currentBytes = null;
                opaqueStream = null;
                pendingChunk = null;
                lookaheadChunk = null;
                pendingLength = -1;
                opaqueEof = false;
                leaseToRelease = currentLease;
                currentLease = null;
            }
        }
        if (leaseToRelease != null) {
            leaseToRelease.close();
        }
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
        synchronized (stateLock) {
            if (pumping || cancelled || completed) return;
            pumping = true;
            inPump = true;
        }
        try {
            while (!cancelled && !completed && (serverObserver == null || serverObserver.isReady())) {
                if (!manifestSent) {
                    manifestSent = true;
                    observer.onNext(ReadDocumentResponse.newBuilder().setManifest(manifest).build());
                    continue;
                }
                if (currentBytes == null && pendingLength < 0) {
                    if (partIndex >= selectedParts.size()) {
                        completed = true;
                        observer.onNext(ReadDocumentResponse.newBuilder()
                                .setComplete(ReadComplete.getDefaultInstance())
                                .build());
                        context.removeListener(cancelListener);
                        observer.onCompleted();
                        return;
                    }
                    var nextPart = selectedParts.get(partIndex);
                    DocumentReads.guarded(() -> {
                        loadPart(nextPart);
                        return null;
                    });
                    if (cancelled || (currentBytes == null && pendingLength < 0)) {
                        releaseLease();
                        return;
                    }
                }

                if (currentBytes != null) {
                    int length = (int) Math.min(DocumentStreams.CHUNK_SIZE, currentBytes.size() - currentOffset);
                    boolean isLast = currentOffset + length == currentBytes.size();
                    var partData = PartData.newBuilder()
                            .setSelector(currentSelector)
                            .setOffset(currentOffset)
                            .setData(currentBytes.substring((int) currentOffset, (int) currentOffset + length))
                            .setLast(isLast)
                            .build();
                    currentOffset += length;
                    observer.onNext(ReadDocumentResponse.newBuilder().setPartData(partData).build());
                    if (isLast) {
                        releaseLease();
                        partIndex++;
                    }
                } else {
                    emitOpaqueChunk();
                    if (cancelled) {
                        releaseLease();
                        return;
                    }
                }
            }
        } catch (AccessionException failure) {
            failWith(failure, AccessionGrpcService.toStatus(failure));
        } catch (RuntimeException failure) {
            failWith(failure, Status.INTERNAL
                    .withDescription("Repository failure")
                    .withCause(failure)
                    .asRuntimeException());
        } finally {
            if (cancelled || completed) context.removeListener(cancelListener);
            DocumentAdmissionReservations.Lease leaseToRelease = null;
            InputStream streamToClose = null;
            synchronized (stateLock) {
                pumping = false;
                inPump = false;
                if (cancelled || completed) {
                    streamToClose = activeStream;
                    activeStream = null;
                    currentSelector = null;
                    currentBytes = null;
                    opaqueStream = null;
                    pendingChunk = null;
                    lookaheadChunk = null;
                    pendingLength = -1;
                    opaqueEof = false;
                    leaseToRelease = currentLease;
                    currentLease = null;
                }
            }
            DocumentStreams.closeOnCancel(streamToClose);
            if (leaseToRelease != null) {
                leaseToRelease.close();
            }
        }
    }

    /**
     * Prepares one part for emission. A non-opaque part is read in full and verified
     * before any of its frames go out: the stack stream checks length and digest at
     * end of stream, and the part is then decoded against its retained schemas. Its
     * catalog length is checked against the part ceiling (negative is DATA_LOSS,
     * above {@code maxFragmentBytes} is RESOURCE_EXHAUSTED) and then reserved before
     * the stack is opened; the part is buffered in one array of exactly that length,
     * and the reservation is held until the part's final frame callback returns. A
     * refused reservation fails the read before any buffering.
     * An opaque part has no retained-schema check, so it streams chunk by chunk
     * under a fixed two-chunk reservation covering its pending and lookahead chunk
     * buffers; the stack stream verifies length and digest at end of stream, which
     * the one-chunk lookahead reaches before the part's final chunk is emitted.
     */
    private void loadPart(StoredPartEntry part) {
        var entry = part.getEntry();
        var ref = part.getRef();
        boolean opaque = entry.getOpaque();
        if (!opaque) reads.requirePartWithinCeiling(ref);
        long reserved = opaque ? 2L * DocumentStreams.CHUNK_SIZE : ref.getLength();
        var lease = Objects.requireNonNull(
                reads.reservations().reserve(reserved), "reservation lease");
        synchronized (stateLock) {
            if (cancelled) {
                lease.close();
                return;
            }
            currentLease = lease;
        }
        if (opaque) {
            openOpaquePart(entry.getSelector(), ref);
            return;
        }
        InputStream stream = null;
        final ByteString bytes;
        try {
            stream = reads.drives().byId(ref.getStackId()).open(ref);
            activeStream = stream;
            if (cancelled) {
                activeStream = null;
                DocumentStreams.closeOnCancel(stream);
                return;
            }
            bytes = readFully(stream, ref.getLength());
            activeStream = null;
            if (cancelled) {
                DocumentStreams.closeOnCancel(stream);
                return;
            }
            stream.close();
        } catch (StackDataLoss loss) {
            activeStream = null;
            DocumentStreams.closeOnFailure(stream, loss);
            throw new AccessionException(Status.Code.DATA_LOSS, loss.getMessage(), null, loss);
        } catch (IOException failure) {
            activeStream = null;
            DocumentStreams.closeOnFailure(stream, failure);
            throw new AccessionException(Status.Code.UNAVAILABLE, "Stack read failed", null, failure);
        }
        if (cancelled) return;
        retained.decode(entry.getSelector(), bytes);
        synchronized (stateLock) {
            if (cancelled) return;
            currentSelector = entry.getSelector();
            currentBytes = bytes;
            currentOffset = 0L;
        }
    }

    /** Opens an opaque part's stack stream and reads its first chunk, without buffering the part. */
    private void openOpaquePart(PartSelector selector, StackRef ref) {
        pendingChunk = new byte[DocumentStreams.CHUNK_SIZE];
        lookaheadChunk = new byte[DocumentStreams.CHUNK_SIZE];
        InputStream stream = null;
        final int first;
        try {
            stream = reads.drives().byId(ref.getStackId()).open(ref);
            activeStream = stream;
            if (cancelled) {
                activeStream = null;
                DocumentStreams.closeOnCancel(stream);
                return;
            }
            first = DocumentStreams.readChunk(stream, pendingChunk);
            if (cancelled) {
                activeStream = null;
                DocumentStreams.closeOnCancel(stream);
                return;
            }
            if (first < 0) {
                // Empty part: end of stream already verified length and digest.
                activeStream = null;
                stream.close();
                stream = null;
            }
        } catch (StackDataLoss loss) {
            activeStream = null;
            DocumentStreams.closeOnFailure(stream, loss);
            throw new AccessionException(Status.Code.DATA_LOSS, loss.getMessage(), null, loss);
        } catch (IOException failure) {
            activeStream = null;
            DocumentStreams.closeOnFailure(stream, failure);
            throw new AccessionException(Status.Code.UNAVAILABLE, "Stack read failed", null, failure);
        }
        synchronized (stateLock) {
            if (cancelled) {
                var open = stream;
                activeStream = null;
                DocumentStreams.closeOnCancel(open);
                return;
            }
            currentSelector = selector;
            currentOffset = 0L;
            opaqueStream = stream;
            pendingLength = Math.max(first, 0);
            opaqueEof = first < 0;
        }
    }

    /**
     * Emits the pending chunk of the streaming opaque part, after reading one chunk
     * ahead: end of stream, where the stack verifies length and digest, is therefore
     * reached before the final chunk is emitted, so a corrupt part fails the stream
     * without its {@code last} frame ever going out.
     */
    private void emitOpaqueChunk() {
        if (!opaqueEof) {
            var stream = opaqueStream;
            final int next;
            try {
                next = DocumentStreams.readChunk(stream, lookaheadChunk);
                if (next < 0) {
                    activeStream = null;
                    opaqueStream = null;
                    opaqueEof = true;
                    stream.close();
                }
            } catch (StackDataLoss loss) {
                activeStream = null;
                opaqueStream = null;
                DocumentStreams.closeOnFailure(stream, loss);
                throw new AccessionException(Status.Code.DATA_LOSS, loss.getMessage(), null, loss);
            } catch (IOException failure) {
                activeStream = null;
                opaqueStream = null;
                DocumentStreams.closeOnFailure(stream, failure);
                throw new AccessionException(Status.Code.UNAVAILABLE, "Stack read failed", null, failure);
            }
            if (cancelled) return;
            var partData = PartData.newBuilder()
                    .setSelector(currentSelector)
                    .setOffset(currentOffset)
                    .setData(ByteString.copyFrom(pendingChunk, 0, pendingLength))
                    .setLast(opaqueEof)
                    .build();
            currentOffset += pendingLength;
            if (opaqueEof) {
                pendingLength = -1;
            } else {
                var emitted = pendingChunk;
                pendingChunk = lookaheadChunk;
                lookaheadChunk = emitted;
                pendingLength = next;
            }
            observer.onNext(ReadDocumentResponse.newBuilder().setPartData(partData).build());
            if (partData.getLast()) {
                releaseLease();
                opaqueEof = false;
                partIndex++;
            }
            return;
        }
        // Empty part verified at end of stream: one empty frame carries last = true.
        var partData = PartData.newBuilder()
                .setSelector(currentSelector)
                .setOffset(currentOffset)
                .setData(ByteString.empty())
                .setLast(true)
                .build();
        pendingLength = -1;
        opaqueEof = false;
        observer.onNext(ReadDocumentResponse.newBuilder().setPartData(partData).build());
        releaseLease();
        partIndex++;
    }

    /**
     * Reads the stream into a single array of exactly {@code expectedLength} bytes,
     * the catalog length {@code loadPart} checked against the part ceiling and
     * reserved before this method runs, so the read allocates no scratch chunk and no
     * growable output beyond the reserved bytes. The array fills at most one chunk
     * per read call so cancellation is checked between reads, and the returned
     * {@link ByteString} wraps the array without copying it. Reading to end of
     * stream lets the verifying stack stream check length and digest; a stream that
     * ends early or runs past {@code expectedLength} is a {@link StackDataLoss}.
     * A cancelled read returns an empty string that the caller discards.
     */
    private ByteString readFully(InputStream stream, long expectedLength) throws IOException {
        var bytes = new byte[Math.toIntExact(expectedLength)];
        int filled = 0;
        while (!cancelled && filled < bytes.length) {
            int n = stream.read(bytes, filled, Math.min(DocumentStreams.CHUNK_SIZE, bytes.length - filled));
            if (n < 0) break;
            filled += n;
        }
        if (cancelled) return ByteString.EMPTY;
        if (filled != bytes.length || stream.read() >= 0)
            throw new StackDataLoss("Stored object length differs from its reference: "
                    + expectedLength + " bytes");
        return UnsafeByteOperations.unsafeWrap(bytes);
    }

    private void failWith(Throwable primary, RuntimeException statusError) {
        completed = true;
        var stream = activeStream;
        activeStream = null;
        DocumentStreams.closeOnFailure(stream, primary);
        releaseLease();
        if (!cancelled) {
            observer.onError(statusError);
        }
    }

    private void releaseLease() {
        final DocumentAdmissionReservations.Lease lease;
        synchronized (stateLock) {
            currentSelector = null;
            currentBytes = null;
            opaqueStream = null;
            pendingChunk = null;
            lookaheadChunk = null;
            pendingLength = -1;
            opaqueEof = false;
            lease = currentLease;
            currentLease = null;
        }
        if (lease != null) {
            lease.close();
        }
    }
}
