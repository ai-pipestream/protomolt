package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.stack.StackDataLoss;
import ai.protomolt.proto.repo.v2.BlobHeader;
import ai.protomolt.proto.repo.v2.BlobObjectRef;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.PartData;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.ReadBlobRequest;
import ai.protomolt.proto.repo.v2.ReadBlobResponse;
import ai.protomolt.proto.repo.v2.ReadComplete;
import ai.protomolt.proto.repo.v2.ReadDocumentRequest;
import ai.protomolt.proto.repo.v2.ReadDocumentResponse;
import ai.protomolt.proto.repo.v2.StoredManifest;
import ai.protomolt.proto.repo.v2.StoredPartEntry;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Server-streaming read handlers for {@code ReadDocument} and {@code ReadBlob}
 * (requirements §6, §8, §15.10, §15.11, §15.12).
 * <p>
 * Both streaming reads resolve and pin the target revision once before sending the
 * first response frame, enforce gRPC outbound flow control via {@link ServerCallStreamObserver},
 * and close underlying stack streams immediately on client cancellation.
 * <p>
 * {@code ReadDocument} buffers each selected non-opaque part in full, verifies its
 * stack digest and retained schemas, and only then emits the first frame of that part,
 * so a corrupt typed part fails the stream without any of its bytes reaching the
 * client, matching the frame contract documented on
 * {@link DocumentReads#readDocument(RepositoryCaller, ReadDocumentRequest, java.util.function.Consumer)}.
 * The per-part buffer is bounded by an admission reservation taken before the part is
 * read and held until the part's final {@link PartData} frame callback returns (after
 * {@code onNext} returns, any remaining transport buffering is governed by gRPC flow
 * control). An opaque part has no retained-schema check and may far exceed what a host
 * wants to buffer, so it streams chunk by chunk under a fixed two-chunk reservation;
 * the stack stream verifies length and digest at end of stream, reached before the
 * part's final chunk is emitted, so a corrupt opaque part terminates the stream with
 * an error and never delivers its {@code last} frame or {@link ReadComplete}.
 * {@code ReadBlob} streams raw bytes as they arrive and verifies the digest at end of
 * stream, since a raw blob may far exceed what a host can buffer.
 */
public final class DocumentStreams {
    private static final System.Logger LOG = System.getLogger(DocumentStreams.class.getName());

    /** Maximum byte payload per streamed {@code PartData} or {@code ReadBlobResponse} chunk (64 KiB). */
    public static final int CHUNK_SIZE = 64 * 1024;

    private final DocumentReads reads;

    /**
     * Constructs a streaming read handler backed by the given {@link DocumentReads}.
     *
     * @param reads the document read coordinator
     */
    public DocumentStreams(DocumentReads reads) {
        this.reads = Objects.requireNonNull(reads, "reads");
    }

    /**
     * Executes a server-streaming {@code ReadDocument} call: frame 1 is the revision's
     * {@link DocumentManifest}, followed by {@link PartData} chunks for each selected
     * {@code PART_STATE_PRESENT} part in manifest order, and a final {@link ReadComplete}
     * frame once all selected parts have been verified.
     *
     * @param caller the authenticated repository caller
     * @param request the streaming document read request
     * @param observer the response stream observer
     */
    public void readDocument(
            RepositoryCaller caller,
            ReadDocumentRequest request,
            StreamObserver<ReadDocumentResponse> observer) {
        Objects.requireNonNull(caller, "caller");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(observer, "observer");
        final PreparedDocumentRead prepared;
        try {
            prepared = DocumentReads.guarded(() -> prepareDocumentRead(caller, request));
        } catch (AccessionException failure) {
            observer.onError(AccessionGrpcService.toStatus(failure));
            return;
        } catch (RuntimeException failure) {
            observer.onError(Status.INTERNAL
                    .withDescription("Repository failure")
                    .withCause(failure)
                    .asRuntimeException());
            return;
        }

        var serverObserver = observer instanceof ServerCallStreamObserver<ReadDocumentResponse> s ? s : null;
        var session = new StreamDocumentSession(reads, observer, serverObserver, prepared);
        try {
            session.listenForCancellation();
            if (serverObserver != null) {
                serverObserver.setOnCancelHandler(session::cancel);
                serverObserver.setOnReadyHandler(session::pump);
            }
            session.pump();
        } catch (Throwable failure) {
            try {
                session.cancel(failure);
            } catch (Throwable cleanupFailure) {
                if (cleanupFailure != failure) failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    /**
     * Executes a server-streaming {@code ReadBlob} call: frame 1 is a {@link BlobHeader}
     * carrying the whole blob's length and SHA-256, followed by raw byte chunks for the
     * requested range.
     *
     * @param caller the authenticated repository caller
     * @param request the streaming blob read request
     * @param observer the response stream observer
     */
    public void readBlob(
            RepositoryCaller caller,
            ReadBlobRequest request,
            StreamObserver<ReadBlobResponse> observer) {
        Objects.requireNonNull(caller, "caller");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(observer, "observer");
        final PreparedBlobRead prepared;
        try {
            prepared = DocumentReads.guarded(() -> prepareBlobRead(caller, request));
        } catch (AccessionException failure) {
            observer.onError(AccessionGrpcService.toStatus(failure));
            return;
        } catch (RuntimeException failure) {
            observer.onError(Status.INTERNAL
                    .withDescription("Repository failure")
                    .withCause(failure)
                    .asRuntimeException());
            return;
        }

        var serverObserver = observer instanceof ServerCallStreamObserver<ReadBlobResponse> s ? s : null;
        var session = new StreamBlobSession(observer, serverObserver, prepared);
        try {
            session.listenForCancellation();
            if (serverObserver != null) {
                serverObserver.setOnCancelHandler(session::cancel);
                serverObserver.setOnReadyHandler(session::pump);
            }
            session.pump();
        } catch (Throwable failure) {
            try {
                session.cancel(failure);
            } catch (Throwable cleanupFailure) {
                if (cleanupFailure != failure) failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private PreparedDocumentRead prepareDocumentRead(RepositoryCaller caller, ReadDocumentRequest request) {
        DocumentSaves.requireNoUnknownCommandFields(request);
        DocumentReads.valid(request);
        var stored = reads.resolve(caller, request.getAddress(), request.getRevision());
        var selected = DocumentReads.selected(request.getSelection());
        var selectedParts = new ArrayList<StoredPartEntry>();
        for (var part : stored.getPartsList()) {
            var entry = part.getEntry();
            if (!selected.apply(entry.getSelector()) || entry.getState() != PartState.PART_STATE_PRESENT) {
                continue;
            }
            if (entry.getOpaque() && !request.getAllowOpaque()) {
                throw new AccessionException(
                        Status.Code.FAILED_PRECONDITION,
                        "The revision holds opaque content; request its opaque representation explicitly",
                        null);
            }
            selectedParts.add(part);
        }
        var manifest = DocumentReads.manifest(stored, selected);
        return new PreparedDocumentRead(stored, manifest, List.copyOf(selectedParts));
    }

    private PreparedBlobRead prepareBlobRead(RepositoryCaller caller, ReadBlobRequest request) {
        DocumentSaves.requireNoUnknownCommandFields(request);
        DocumentReads.valid(request);
        var stored = reads.resolve(caller, request.getAddress(), request.getRevision());
        StoredPartEntry blobsPart = null;
        for (var part : stored.getPartsList()) {
            if (part.getEntry().getSelector().getPart() == DocumentPart.DOCUMENT_PART_BLOBS
                    && part.getEntry().getState() == PartState.PART_STATE_PRESENT) {
                blobsPart = part;
                break;
            }
        }
        if (blobsPart == null) {
            throw DocumentReads.notFound("Blob not found: " + request.getBlobId());
        }
        BlobObjectRef blobRef = null;
        for (var ref : blobsPart.getBlobRefsList()) {
            if (ref.getBlobId().equals(request.getBlobId())) {
                blobRef = ref;
                break;
            }
        }
        if (blobRef == null) {
            throw DocumentReads.notFound("Blob not found: " + request.getBlobId());
        }
        final RawBlobs.Metadata metadata;
        try (var _ = Objects.requireNonNull(
                reads.reservations().reserve(blobsPart.getRef().getLength()), "reservation lease")) {
            var blobsFragment = reads.read(blobsPart.getRef());
            metadata = RawBlobs.metadata(blobsFragment, request.getBlobId());
        }
        var stackRef = blobRef.getRef();
        long totalLength = stackRef.getLength();
        long offset = request.getOffset();
        long length = request.getLength();
        if (offset < 0 || length < 0 || offset > totalLength || length > totalLength - offset) {
            throw new AccessionException(
                    Status.Code.INVALID_ARGUMENT,
                    "Requested byte range [" + offset + ", +" + length + ") is outside blob length " + totalLength,
                    null);
        }

        var stack = reads.drives().byId(stackRef.getStackId());
        final InputStream stream;
        try {
            if (offset == 0 && length == 0) {
                stream = stack.open(stackRef);
            } else {
                long rangeLength = length == 0 ? totalLength - offset : length;
                stream = stack.openRange(stackRef, offset, rangeLength);
            }
        } catch (StackDataLoss loss) {
            throw new AccessionException(Status.Code.DATA_LOSS, loss.getMessage(), null, loss);
        } catch (IOException failure) {
            throw new AccessionException(Status.Code.UNAVAILABLE, "Stack read failed", null, failure);
        }

        var header = BlobHeader.newBuilder()
                .setRevision(stored.getRevision())
                .setTotalLength(totalLength)
                .setSha256(stackRef.getSha256())
                .setMimeType(metadata.mimeType())
                .setFilename(metadata.filename())
                .build();
        return new PreparedBlobRead(header, stream);
    }

    record PreparedDocumentRead(
            StoredManifest stored,
            DocumentManifest manifest,
            List<StoredPartEntry> selectedParts) {}

    record PreparedBlobRead(BlobHeader header, InputStream stream) {}

    /**
     * Reads up to one full buffer, returning {@code -1} only at end of stream with no
     * bytes read. End of stream after a partial buffer returns the partial count; the
     * next call returns {@code -1}.
     */
    static int readChunk(InputStream stream, byte[] buffer) throws IOException {
        int total = 0;
        while (total < buffer.length) {
            int n = stream.read(buffer, total, buffer.length - total);
            if (n < 0) {
                return total == 0 ? -1 : total;
            }
            total += n;
        }
        return total;
    }

    static void closeOnFailure(InputStream stream, Throwable primary) {
        if (stream == null) return;
        try {
            stream.close();
        } catch (IOException | RuntimeException closeFailure) {
            if (primary != null && primary != closeFailure) {
                primary.addSuppressed(closeFailure);
            }
        }
    }

    static void closeOnCancel(InputStream stream) {
        if (stream == null) return;
        try {
            stream.close();
        } catch (IOException | RuntimeException closeFailure) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "Failed to close active stack stream during client cancellation",
                    closeFailure);
        }
    }
}
