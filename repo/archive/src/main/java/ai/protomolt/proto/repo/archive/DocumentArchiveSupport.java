package ai.protomolt.proto.repo.archive;

import ai.protomolt.proto.asset.characterize.ByteWindows;
import ai.protomolt.proto.asset.characterize.WindowCapture;
import ai.protomolt.proto.asset.v1.Classification;
import ai.protomolt.proto.asset.v1.FormatFact;
import ai.protomolt.proto.asset.v1.ObjectStoreOrigin;
import ai.protomolt.proto.repo.archive.v1.ArchiveEntryFacts;
import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.VersioningPolicy;
import ai.protomolt.proto.repo.archive.v1.WriteAttribution;
import ai.protomolt.proto.repo.v1.Blob;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v1.WriteProvenance;
import ai.protomolt.proto.repo.v2.Accession;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeRequest;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeResponse;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.ListRevisionsRequest;
import ai.protomolt.proto.repo.v2.PartSelection;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.ReadBlobRequest;
import ai.protomolt.proto.repo.v2.ReadBlobResponse;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.RevisionSelector;
import ai.protomolt.proto.repo.v2.RevisionSummary;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.SaveRejection;
import ai.protomolt.proto.repo.v2.WriteAction;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import com.google.rpc.Code;
import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.io.IOException;
import java.io.InputStream;
import java.time.Clock;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Shared v2 document client access, validate.v1 request and view checks, CORE and
 * blob carry-forward assembly, blob stream windowing, and idempotent outcome replay
 * for {@link DocumentArchive}.
 */
final class DocumentArchiveSupport {

    static final int DEFAULT_PAGE_SIZE = 100;
    static final int STATS_SCAN_PAGE_SIZE = 500;
    static final int MAX_CONCURRENT_DOCUMENT_READS = 16;
    private static final String DEFAULT_DATASOURCE_ID = "ds-archive";
    private static final int WINDOW_BUFFER_BYTES = 8192;

    private static final ProtoValidator VALIDATOR = ProtoValidator.create();

    static final PartSelection CORE_AND_BLOBS = PartSelection.newBuilder()
            .addSelectors(ArchiveCoordinates.CORE)
            .addSelectors(ArchiveCoordinates.BLOBS)
            .build();
    static final PartSelection BLOBS_ONLY = PartSelection.newBuilder()
            .addSelectors(ArchiveCoordinates.BLOBS)
            .build();

    private final DocumentServiceGrpc.DocumentServiceBlockingStub documents;
    private final DocumentServiceGrpc.DocumentServiceFutureStub futureDocuments;
    private final ArchiveBindings bindings;
    private final ArchiveViews views;
    private final Clock clock;

    DocumentArchiveSupport(Channel documents, ArchiveBindings bindings, Clock clock) {
        this.documents = DocumentServiceGrpc.newBlockingStub(documents);
        this.futureDocuments = DocumentServiceGrpc.newFutureStub(documents);
        this.bindings = bindings instanceof DocumentArchiveBindings
                ? bindings
                : ArchiveBindings.overDocuments(
                        documents, DEFAULT_DATASOURCE_ID, "", (acct, drive) -> true, bindings);
        this.clock = clock;
        this.views = new ArchiveViews();
    }

    /** User-writable CORE search metadata updates for an archive save. */
    record CoreUpdate(
            String title,
            String contentType,
            String sourceUri,
            Timestamp sourceModifiedAt,
            Map<String, String> metadata) {
        static CoreUpdate empty() {
            return new CoreUpdate("", "", "", null, Map.of());
        }
    }

    /** Format declaration, object-store origin, and classification written to CORE. */
    record CoreFacts(
            FormatFact declared, ObjectStoreOrigin origin, Classification classification) {}

    /** Identity and currency rule of one idempotent archive write operation. */
    record OperationIntent(
            NodeAddress address,
            String operationId,
            String contentSha256,
            boolean derivedLastWriteWins) {}

    /** A recorded outcome replayed by an archive write: its revision and unchanged flag. */
    record Recorded(GetDocumentResponse revision, boolean unchanged) {}

    DocumentServiceGrpc.DocumentServiceBlockingStub documents() {
        return documents;
    }

    DocumentServiceGrpc.DocumentServiceFutureStub futureDocuments() {
        return futureDocuments;
    }

    ArchiveBindings bindings() {
        return bindings;
    }

    ArchiveViews views() {
        return views;
    }

    Clock clock() {
        return clock;
    }

    Timestamp now() {
        Instant instant = clock.instant();
        return Timestamp.newBuilder()
                .setSeconds(instant.getEpochSecond())
                .setNanos(instant.getNano())
                .build();
    }

    ArchiveBinding binding(EntryAddress address) {
        return binding(address.getAccountId(), address.getArchive());
    }

    ArchiveBinding binding(String accountId, String archive) {
        return bindings.find(accountId, archive).orElseThrow(() -> ArchiveErrors.notFound(
                "Account " + accountId + " has no archive " + archive));
    }

    /**
     * The revision a read at {@code version} serves: the current one for 0, and
     * under {@code VERSIONING_POLICY_NONE} only the current one.
     */
    GetDocumentResponse served(
            ArchiveBinding binding, NodeAddress address, GetDocumentResponse current, long version) {
        long currentRevision = current.getManifest().getRevision();
        if (version == 0 || version == currentRevision) {
            return current;
        }
        if (binding.versioning() == VersioningPolicy.VERSIONING_POLICY_NONE) {
            throw ArchiveErrors.failedPrecondition("Archive " + binding.archive()
                    + " keeps VERSIONING_POLICY_NONE and serves only its current version " + currentRevision
                    + "; version " + version + " is kept by the repository but not served by the archive");
        }
        return read(address, revision(version), CORE_AND_BLOBS);
    }

    GetDocumentResponse read(NodeAddress address, RevisionSelector revision, PartSelection selection) {
        return documents.getDocument(GetDocumentRequest.newBuilder()
                .setAddress(address)
                .setRevision(revision)
                .setSelection(selection)
                .build());
    }

    Optional<GetDocumentResponse> readCurrent(NodeAddress address) {
        try {
            return Optional.of(read(address, current(), CORE_AND_BLOBS));
        } catch (StatusRuntimeException failure) {
            if (failure.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return Optional.empty();
            }
            throw failure;
        }
    }

    /**
     * The expected revision of a last-write-wins save ({@code expected_version} 0):
     * the current revision of a live entry, the deletion's revision when the entry
     * is tombstoned, or none when the entry has no revisions.
     */
    ExpectedRevision lastWriteWins(NodeAddress address, Optional<GetDocumentResponse> current) {
        if (current.isPresent()) {
            return ExpectedRevision.newBuilder()
                    .setRevision(current.get().getManifest().getRevision())
                    .build();
        }
        ExpectedRevision none = ExpectedRevision.newBuilder().setNone(true).build();
        try {
            return documents.listRevisions(
                            ListRevisionsRequest.newBuilder().setAddress(address).setPageSize(1).build())
                    .getRevisionsList().stream().findFirst()
                    .filter(RevisionSummary::getTombstone)
                    .map(deletion -> ExpectedRevision.newBuilder().setRevision(deletion.getRevision()).build())
                    .orElse(none);
        } catch (StatusRuntimeException failure) {
            if (failure.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return none;
            }
            throw failure;
        }
    }

    /**
     * Builds the CORE part of a save: the current revision's CORE with each field
     * the request sets replacing its stored value. {@code created_at} is stamped on
     * the creating save and carried after.
     */
    Document.Builder core(
            ArchiveBinding binding,
            EntryAddress entry,
            Optional<GetDocumentResponse> current,
            CoreUpdate update,
            CoreFacts facts) {
        OwnershipContext.Builder ownership = OwnershipContext.newBuilder()
                .setAccountId(binding.accountId())
                .setDatasourceId(binding.datasourceId());
        current.filter(read -> read.getDocument().getOwnership().hasSecurity())
                .ifPresent(read -> ownership.setSecurity(read.getDocument().getOwnership().getSecurity()));
        Document.Builder document = Document.newBuilder()
                .setDocId(entry.getEntryId())
                .setOwnership(ownership);
        SearchMetadata.Builder search = current
                .map(read -> read.getDocument().getSearchMetadata().toBuilder())
                .orElseGet(() -> SearchMetadata.newBuilder().setCreationDate(now()));
        if (!update.title().isEmpty()) {
            search.setTitle(update.title());
        }
        if (!update.contentType().isEmpty()) {
            search.setSourceMimeType(update.contentType());
        }
        if (!update.sourceUri().isEmpty()) {
            search.setSourceUri(update.sourceUri());
        }
        if (update.sourceModifiedAt() != null) {
            search.setLastModifiedDate(update.sourceModifiedAt());
        }
        if (!update.metadata().isEmpty()) {
            Map<String, String> previousMeta = current
                    .map(read -> read.getDocument().getSearchMetadata().getMetadataMap())
                    .orElse(Map.of());
            search.clearMetadata().putAllMetadata(update.metadata());
            RepositorySinkProvenanceCodec.preserveSystemSearchMetadata(previousMeta, search, false);
        }
        if (facts.classification() != null) {
            search.putMetadata(
                    ArchiveClassifications.CLASSIFICATION_METADATA_KEY,
                    ArchiveClassifications.encodeClassification(facts.classification()));
            search.putMetadata(
                    ArchiveClassifications.CLASSIFICATION_STATE_METADATA_KEY,
                    facts.classification().getState().name());
        }
        document.setSearchMetadata(search);
        ArchiveEntryFacts.Builder stored = current
                .filter(read -> read.getDocument().hasStructuredData())
                .map(read -> unpackFacts(read.getDocument().getStructuredData()).toBuilder())
                .orElseGet(ArchiveEntryFacts::newBuilder);
        if (facts.declared() != null) {
            stored.setDeclared(facts.declared());
        }
        if (facts.origin() != null) {
            stored.setOrigin(facts.origin());
        }
        if (!stored.build().equals(ArchiveEntryFacts.getDefaultInstance())) {
            document.setStructuredData(Any.pack(stored.build()));
        }
        return document;
    }

    private static ArchiveEntryFacts unpackFacts(Any structured) {
        if (!structured.is(ArchiveEntryFacts.class)) {
            throw ArchiveErrors.failedPrecondition("The entry's structured_data is " + structured.getTypeUrl()
                    + ", not " + ArchiveEntryFacts.getDescriptor().getFullName() + "; it is not an archive entry");
        }
        try {
            return structured.unpack(ArchiveEntryFacts.class);
        } catch (InvalidProtocolBufferException e) {
            throw ArchiveErrors.dataLoss("The entry's stored ArchiveEntryFacts do not decode", e);
        }
    }

    /**
     * Looks up a recorded outcome for {@code intent.operationId()} and compares its
     * recorded archive content digest against {@code intent.contentSha256()}.
     */
    Optional<Recorded> recordedOutcome(OperationIntent intent) {
        GetOperationOutcomeResponse outcome = documents.getOperationOutcome(
                GetOperationOutcomeRequest.newBuilder()
                        .setAccountId(intent.address().getAccountId())
                        .setOperationId(intent.operationId())
                        .build());
        if (!outcome.hasCommitted()) {
            return Optional.empty();
        }
        RecordedOutcome recorded = outcome.getCommitted();
        String recordedDigest =
                recorded.getRequestMetadataOrDefault(DocumentArchive.CONTENT_SHA256_METADATA, "");
        if (!recordedDigest.equals(intent.contentSha256())) {
            throw ArchiveErrors.alreadyExists("operation_id", intent.operationId()
                    + " is recorded for a request with other content");
        }
        if (recorded.hasRejection()) {
            throw recordedRejection(recorded.getRejection());
        }
        Accession accession = recorded.hasUnchanged() ? recorded.getUnchanged() : recorded.getAccession();
        if (!accession.getAddress().equals(intent.address())) {
            throw ArchiveErrors.alreadyExists("operation_id", intent.operationId() + " is recorded for "
                    + accession.getAddress().getGraphId() + "/" + accession.getAddress().getGraphAddressId()
                    + "/" + accession.getAddress().getDocId() + ", not this entry");
        }
        if (intent.derivedLastWriteWins()) {
            requireStillCurrent(intent.address(), intent.operationId(), accession.getRevision());
        }
        return Optional.of(new Recorded(
                read(intent.address(), revision(accession.getRevision()), CORE_AND_BLOBS),
                recorded.hasUnchanged()));
    }

    /**
     * Refuses to replay a derived last-write-wins operation ID whose recorded
     * version has since been replaced.
     */
    void requireStillCurrent(NodeAddress address, String operationId, long recordedVersion) {
        RevisionSummary newest = documents.listRevisions(ListRevisionsRequest.newBuilder()
                        .setAddress(address).setPageSize(1).build())
                .getRevisionsList().stream().findFirst()
                .orElseThrow(() -> ArchiveErrors.dataLoss("Entry " + address.getDocId()
                        + " has a recorded outcome but no revisions", null));
        if (newest.getRevision() == recordedVersion) {
            return;
        }
        throw ArchiveErrors.failedPrecondition("operation_id " + operationId + " was derived from this content,"
                + " which was written as version " + recordedVersion + " and has since been replaced by "
                + (newest.getTombstone() ? "a deletion at " : "") + "version " + newest.getRevision()
                + ". To write it again, send expected_version = " + newest.getRevision() + " or a new operation_id.");
    }

    /**
     * Re-checks the recorded outcome once after a save fails with {@code ABORTED} or
     * {@code ALREADY_EXISTS} in case a concurrent attempt of the same operation won.
     */
    Recorded afterLostRace(OperationIntent intent, StatusRuntimeException failure) {
        Status.Code code = failure.getStatus().getCode();
        if (code != Status.Code.ABORTED && code != Status.Code.ALREADY_EXISTS) {
            throw failure;
        }
        Optional<Recorded> winner;
        try {
            // Two attempts of one operation raced: the winner has just committed.
            winner = recordedOutcome(new OperationIntent(
                    intent.address(), intent.operationId(), intent.contentSha256(), false));
        } catch (StatusRuntimeException lookupFailure) {
            failure.addSuppressed(lookupFailure);
            throw failure;
        }
        Recorded recorded = winner.orElseThrow(() -> failure);
        if (intent.derivedLastWriteWins()) {
            requireStillCurrent(
                    intent.address(), intent.operationId(), recorded.revision().getManifest().getRevision());
        }
        return recorded;
    }

    static StatusRuntimeException recordedRejection(SaveRejection rejection) {
        Code code = switch (rejection.getReason()) {
            case REJECTION_REASON_MALFORMED_REQUEST, REJECTION_REASON_VALIDATION_FAILED,
                 REJECTION_REASON_INVALID_BYTES, REJECTION_REASON_UPLOAD_MISMATCH -> Code.INVALID_ARGUMENT;
            case REJECTION_REASON_OPAQUE_NOT_ALLOWED, REJECTION_REASON_WRITE_DENIED -> Code.PERMISSION_DENIED;
            default -> Code.FAILED_PRECONDITION;
        };
        return StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                .setCode(code.getNumber())
                .setMessage("The operation was rejected: " + rejection.getMessage())
                .addDetails(Any.pack(rejection))
                .build());
    }

    ByteWindows readBlobWindows(NodeAddress address, long revision, String blobId) {
        try (WindowCapture capture = new WindowCapture(openBlobStream(address, revision, blobId))) {
            byte[] buffer = new byte[WINDOW_BUFFER_BYTES];
            while (capture.read(buffer) >= 0) {
                // WindowCapture records leading and trailing byte windows as the stream passes.
            }
            return capture.windows();
        } catch (StatusRuntimeException storageFailure) {
            throw storageFailure;
        } catch (IOException e) {
            if (e.getCause() instanceof StatusRuntimeException storageFailure) {
                throw storageFailure;
            }
            throw Status.INTERNAL.withCause(e).asRuntimeException();
        }
    }

    InputStream openBlobStream(NodeAddress address, long revision, String blobId) {
        Context.CancellableContext callContext = Context.current().withCancellation();
        try {
            Iterator<ReadBlobResponse> frames = callContext.call(() -> documents.readBlob(
                    ReadBlobRequest.newBuilder()
                            .setAddress(address)
                            .setRevision(revision(revision))
                            .setBlobId(blobId)
                            .build()));
            return new BlobFrameInputStream(callContext, frames);
        } catch (RuntimeException e) {
            callContext.close();
            throw e;
        } catch (Exception e) {
            callContext.close();
            throw new IllegalStateException(e);
        }
    }

    /**
     * A current blob listed by ID for blob-level carry-forward without server-filled
     * read facts (storage reference, size, checksum, write record).
     */
    static Blob.Builder carriedStub(Blob blob) {
        return blob.toBuilder()
                .clearStorageRef()
                .clearWritten()
                .clearSizeBytes()
                .clearChecksum()
                .clearChecksumType();
    }

    static String effectiveFilename(String requestedFilename, List<Blob> currentBlobs) {
        if (requestedFilename != null && !requestedFilename.isEmpty()) {
            return requestedFilename;
        }
        for (Blob blob : currentBlobs) {
            if (blob.getBlobId().equals(ArchiveCoordinates.ORIGINAL) && blob.hasFilename()) {
                return blob.getFilename();
            }
        }
        return "";
    }

    static PartWrite put(PartSelector selector) {
        return PartWrite.newBuilder().setSelector(selector).setAction(WriteAction.WRITE_ACTION_PUT).build();
    }

    static SaveOwner owner(ArchiveBinding binding, WriteAttribution writtenBy) {
        if (!writtenBy.getModule().isEmpty()) {
            return SaveOwner.newBuilder()
                    .setStep(WriteProvenance.newBuilder().setModuleId(writtenBy.getModule()))
                    .build();
        }
        return SaveOwner.newBuilder()
                .setIntake(IntakeOrigin.newBuilder().setDatasourceId(binding.datasourceId()))
                .build();
    }

    static RevisionSelector current() {
        return RevisionSelector.newBuilder().setCurrent(true).build();
    }

    static RevisionSelector revision(long revision) {
        return RevisionSelector.newBuilder().setRevision(revision).build();
    }

    static int pageSize(int limit) {
        return limit == 0 ? DEFAULT_PAGE_SIZE : limit;
    }

    static void requireValid(Message request) {
        ValidationResult result = VALIDATOR.validate(request);
        if (!result.valid()) {
            String violations = result.violations().stream()
                    .map(violation -> violation.path() + " (" + violation.ruleId() + ": " + violation.message() + ")")
                    .collect(Collectors.joining("; "));
            throw Status.INVALID_ARGUMENT.withDescription(violations).asRuntimeException();
        }
    }

    static void requireValidView(Message view) {
        ValidationResult result = VALIDATOR.validate(view);
        if (!result.valid()) {
            String violations = result.violations().stream()
                    .map(violation -> violation.path() + " (" + violation.ruleId() + ": " + violation.message() + ")")
                    .collect(Collectors.joining("; "));
            throw ArchiveErrors.dataLoss(view.getDescriptorForType().getFullName()
                    + " breaks its own rules: " + violations, null);
        }
    }

    private static final class BlobFrameInputStream extends InputStream {
        private final Context.CancellableContext callContext;
        private final Iterator<ReadBlobResponse> frames;
        private ByteString current = ByteString.EMPTY;
        private int position;

        BlobFrameInputStream(Context.CancellableContext callContext, Iterator<ReadBlobResponse> frames) {
            this.callContext = callContext;
            this.frames = frames;
        }

        @Override
        public int read() {
            if (!advance()) {
                return -1;
            }
            return current.byteAt(position++) & 0xFF;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) {
            Objects.checkFromIndexSize(offset, length, buffer.length);
            if (length == 0) {
                return 0;
            }
            if (!advance()) {
                return -1;
            }
            int toCopy = Math.min(length, current.size() - position);
            current.substring(position, position + toCopy).copyTo(buffer, offset);
            position += toCopy;
            return toCopy;
        }

        private boolean advance() {
            while (position >= current.size()) {
                if (!frames.hasNext()) {
                    return false;
                }
                ReadBlobResponse frame = frames.next();
                if (frame.hasData() && !frame.getData().isEmpty()) {
                    current = frame.getData();
                    position = 0;
                    return true;
                }
            }
            return true;
        }

        @Override
        public void close() {
            callContext.close();
        }
    }
}
