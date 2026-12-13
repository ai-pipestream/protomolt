package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.repo.admission.DocumentAdmissionReservations;
import ai.protomolt.proto.repo.admission.DocumentCandidateAdmission;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.catalog.Catalog;
import ai.protomolt.proto.repo.catalog.CatalogRecords;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.stack.Stack;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.*;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Coordinates upload header prechecking, deterministic header-only replay, trailer
 * validation, raw-blob and encoded-part streaming, digest and length tracking, and
 * unreferenced upload cleanup.
 */
final class SaveUploadExecution {
    private final Catalog catalog;
    private final DocumentSaves.Drives drives;
    private final DocumentSchemaAdmission.Limits limits;
    private final DocumentAdmissionReservations reservations;
    private final SaveAuthorityGate authorityGate;
    private final SaveCandidateValidator validator;
    private final SaveOutcomes outcomes;
    private final FinishCallback finishCallback;

    /** Callback completing candidate admission, staging, and catalog commit for a staged upload. */
    @FunctionalInterface
    interface FinishCallback {
        SaveDocumentResponse finish(FinishContext context);
    }

    /** Collaborators required by upload prechecking, streaming, and commit completion. */
    record Collaborators(
            SaveAuthorityGate authorityGate,
            SaveCandidateValidator validator,
            SaveOutcomes outcomes,
            FinishCallback finishCallback) {}

    /** Target address, schema container, stack, authorization, and any pre-existing outcome. */
    record TargetContext(
            NodeAddress address,
            SaveCandidateValidator.ContainerSchema container,
            Stack stack,
            SaveAuthorityGate.AuthorizedWrite writeAuth,
            CatalogRecords.Outcome recorded) {}

    /** Split fragments and extracted inline raw blobs captured during upload prechecking. */
    record PayloadState(
            Map<PartSelector, WriteAction> writes,
            Map<PartSelector, ByteString> fragments,
            Map<PartSelector, ByteString> storedFragments,
            BlobBag storedBlobBag,
            List<RawBlobs.Raw> rawBlobs) {}

    /** Staged fragment bytes, blob bag, inline blobs, and pre-uploaded blob references. */
    record StagedFragments(
            Map<PartSelector, ByteString> storedFragments,
            BlobBag storedBlobBag,
            List<RawBlobs.Raw> rawBlobs,
            List<BlobObjectRef> preUploadedBlobs) {}

    /** Complete context handed to {@link DocumentSaves} to finish candidate validation and commit. */
    record FinishContext(
            SaveOutcomes.Attempt attempt,
            SaveCandidateValidator.ContainerSchema container,
            Map<PartSelector, WriteAction> writes,
            SaveAuthorityGate.AuthorizedWrite writeAuth,
            StagedFragments staged) {}

    private record StreamControls(BooleanSupplier cancelled, Supplier<UploadTrailer> trailer, BooleanSupplier commit) {}

    private record BufferedPart(ByteString bytes, String sha256, long length) {}

    SaveUploadExecution(
            Catalog catalog,
            DocumentSaves.Drives drives,
            DocumentSchemaAdmission.Limits limits,
            DocumentAdmissionReservations reservations,
            Collaborators collaborators) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.drives = Objects.requireNonNull(drives, "drives");
        this.limits = Objects.requireNonNull(limits, "limits");
        this.reservations = Objects.requireNonNull(reservations, "reservations");
        Objects.requireNonNull(collaborators, "collaborators");
        this.authorityGate = Objects.requireNonNull(collaborators.authorityGate(), "authorityGate");
        this.validator = Objects.requireNonNull(collaborators.validator(), "validator");
        this.outcomes = Objects.requireNonNull(collaborators.outcomes(), "outcomes");
        this.finishCallback = Objects.requireNonNull(collaborators.finishCallback(), "finishCallback");
    }

    /** Pre-validates and authorizes an upload header before payload bytes are consumed. */
    DocumentSaves.PreparedUpload precheck(RepositoryCaller caller, UploadHeader header) {
        Objects.requireNonNull(header, "header");
        var headerStructure = DocumentSaves.VALIDATOR.validate(header);
        if (!headerStructure.valid()) {
            throw SaveOutcomes.malformedException("Invalid upload header: " + headerStructure.violations().getFirst());
        }
        SaveRequestParts.requireNoUnknownCommandFields(header);
        var request = header.getSave();
        var structure = DocumentSaves.VALIDATOR.validate(request);
        if (!structure.valid()) {
            throw SaveOutcomes.malformedException("Invalid save request: " + structure.violations().getFirst());
        }
        DocumentReads.requireBinding(caller);
        var writes = SaveRequestParts.selectors(request);
        validateTrailerAnnouncement(header, writes);
        var document = SaveRequestParts.normalizedDocument(request);
        var container = validator.latestContainer();
        var address = SaveRequestParts.resolveAddress(request, document);
        var account = address.getAccountId();
        DocumentReads.requireAccount(caller, account);
        var stack = drives.resolve(account, request.getDrive());
        var payload = extractPayload(header, document, container.documentType(), writes);

        var recorded = catalog.outcome(account, request.getOperationId());
        if (recorded.isPresent()) {
            authorityGate.verifyUploadRecordedAccess(caller, recorded.get());
            return new DocumentSaves.PreparedUpload(
                    caller, header, request, new TargetContext(address, container, stack, null, recorded.get()), payload);
        }
        PartSelector streamedPart = header.hasEncodedPart()
                ? SaveRequestParts.supported(header.getEncodedPart().getSelector()) : null;
        var writeAuth = authorityGate.authorizeUploadHeader(caller, header, address, document, streamedPart);
        return new DocumentSaves.PreparedUpload(
                caller, header, request, new TargetContext(address, container, stack, writeAuth, null), payload);
    }

    private static void validateTrailerAnnouncement(UploadHeader header, Map<PartSelector, WriteAction> writes) {
        if (header.hasStreamed() && header.getStreamed().getCoreInTrailer()) {
            if (writes.get(SaveRequestParts.CORE_SELECTOR) != WriteAction.WRITE_ACTION_PUT) {
                throw SaveOutcomes.malformedException("A CORE trailer needs a CORE PUT write");
            }
            if (header.hasEncodedPart() && SaveRequestParts.CORE_SELECTOR.equals(
                    SaveRequestParts.supported(header.getEncodedPart().getSelector()))) {
                throw SaveOutcomes.malformedException("A streamed CORE part cannot also arrive in a trailer");
            }
        }
    }

    private static PayloadState extractPayload(
            UploadHeader header,
            Document document,
            Descriptors.Descriptor documentType,
            Map<PartSelector, WriteAction> writes) {
        if (header.hasBlobId()) {
            var blobId = header.getBlobId();
            if (blobId.isBlank()) {
                throw SaveOutcomes.malformedException("Uploaded blob_id must not be blank");
            }
            if (writes.get(SaveRequestParts.BLOBS_SELECTOR) != WriteAction.WRITE_ACTION_PUT) {
                throw SaveOutcomes.malformedException("Uploading a raw blob requires a BLOBS PUT write");
            }
            var fragments = SaveRequestParts.splitParts(document, documentType, writes, null);
            var extracted = RawBlobs.extractForUpload(fragments.get(SaveRequestParts.BLOBS_SELECTOR), blobId);
            var storedFragments = new LinkedHashMap<>(fragments);
            storedFragments.put(SaveRequestParts.BLOBS_SELECTOR, extracted.stored());
            return new PayloadState(writes, fragments, storedFragments, extracted.bag(), extracted.blobs());
        }
        if (header.hasEncodedPart()) {
            var streamedPart = SaveRequestParts.supported(header.getEncodedPart().getSelector());
            if (writes.get(streamedPart) != WriteAction.WRITE_ACTION_PUT) {
                throw SaveOutcomes.malformedException(
                        "Streamed part " + SaveRequestParts.describe(streamedPart) + " must be listed as a PUT write");
            }
            var fragments = SaveRequestParts.splitParts(document, documentType, writes, streamedPart);
            var storedFragments = new LinkedHashMap<>(fragments);
            BlobBag storedBlobBag = null;
            List<RawBlobs.Raw> rawBlobs = List.of();
            if (!streamedPart.equals(SaveRequestParts.BLOBS_SELECTOR)
                    && fragments.containsKey(SaveRequestParts.BLOBS_SELECTOR)) {
                var extracted = RawBlobs.extract(fragments.get(SaveRequestParts.BLOBS_SELECTOR));
                storedFragments.put(SaveRequestParts.BLOBS_SELECTOR, extracted.stored());
                storedBlobBag = extracted.bag();
                rawBlobs = extracted.blobs();
            }
            return new PayloadState(writes, fragments, storedFragments, storedBlobBag, rawBlobs);
        }
        throw SaveOutcomes.malformedException("An upload carries a raw blob or an encoded part");
    }

    /** Replays a recorded upload immediately when the header alone fixes length and SHA-256. */
    Optional<SaveDocumentResponse> headerReplay(DocumentSaves.PreparedUpload prepared) {
        if (prepared.target().recorded() == null || !prepared.header().hasStreamed()
                || prepared.header().getStreamed().getCoreInTrailer()
                || !prepared.header().hasDeclaredLength() || prepared.header().getExpectedSha256().isEmpty()) {
            return Optional.empty();
        }
        var expectedSha = prepared.header().getExpectedSha256().toLowerCase(Locale.ROOT);
        long declaredLen = prepared.header().getDeclaredLength();
        return Optional.of(DocumentSaves.guarded(() -> outcomes.replay(
                prepared.caller(), prepared.request(),
                uploadIntentSha(prepared, expectedSha, declaredLen), prepared.target().recorded())));
    }

    /** Applies an announced {@link UploadTrailer}, verifying that only CORE content changed. */
    DocumentSaves.PreparedUpload withTrailer(
            DocumentSaves.PreparedUpload prepared, UploadTrailer trailer, boolean admit) {
        boolean announced = prepared.header().hasStreamed() && prepared.header().getStreamed().getCoreInTrailer();
        if (trailer == null) {
            if (announced) {
                throw SaveOutcomes.malformedException("The upload ended without the UploadTrailer its header announced");
            }
            return prepared;
        }
        if (!announced) {
            throw SaveOutcomes.malformedException("The upload header announced no UploadTrailer");
        }
        var structure = DocumentSaves.VALIDATOR.validate(trailer);
        if (!structure.valid()) {
            throw SaveOutcomes.malformedException("Invalid upload trailer: " + structure.violations().getFirst());
        }
        if (!trailer.getUnknownFields().asMap().isEmpty()) {
            throw SaveOutcomes.malformedException(
                    "Unsupported field in the command: " + UploadTrailer.getDescriptor().getName());
        }
        var request = prepared.request().toBuilder().setDocument(trailer.getDocument()).build();
        var document = SaveRequestParts.normalizedDocument(request);
        var address = SaveRequestParts.resolveAddress(request, document);
        if (!address.equals(prepared.target().address())) {
            throw SaveOutcomes.malformedException("The upload trailer names another address");
        }
        var streamedPart = prepared.header().hasEncodedPart()
                ? SaveRequestParts.supported(prepared.header().getEncodedPart().getSelector()) : null;
        var fragments = SaveRequestParts.splitParts(
                document, prepared.target().container().documentType(), prepared.payload().writes(), streamedPart);
        if (!fragments.keySet().equals(prepared.payload().fragments().keySet())) {
            throw SaveOutcomes.malformedException("The upload trailer writes other parts than its header");
        }
        for (var fragment : fragments.entrySet()) {
            if (!fragment.getKey().equals(SaveRequestParts.CORE_SELECTOR)
                    && !fragment.getValue().equals(prepared.payload().fragments().get(fragment.getKey()))) {
                throw SaveOutcomes.malformedException(
                        "The upload trailer changes " + SaveRequestParts.describe(fragment.getKey()) + "; only CORE may differ");
            }
        }
        var storedFragments = new LinkedHashMap<>(prepared.payload().storedFragments());
        storedFragments.put(SaveRequestParts.CORE_SELECTOR, fragments.get(SaveRequestParts.CORE_SELECTOR));
        var writeAuth = admit
                ? authorityGate.authorizeTrailer(prepared.caller(), request, address, document, prepared.target().writeAuth())
                : prepared.target().writeAuth();
        var target = new TargetContext(
                address, prepared.target().container(), prepared.target().stack(), writeAuth, prepared.target().recorded());
        var payload = new PayloadState(prepared.payload().writes(), fragments, storedFragments,
                prepared.payload().storedBlobBag(), prepared.payload().rawBlobs());
        return new DocumentSaves.PreparedUpload(prepared.caller(), prepared.header(), request, target, payload);
    }

    /** Streams the upload body, verifies digests and trailers, and commits or replays the save. */
    DocumentSaves.UploadResult execute(
            DocumentSaves.PreparedUpload prepared,
            InputStream body,
            BooleanSupplier cancelled,
            Supplier<UploadTrailer> trailer,
            BooleanSupplier commit) {
        Objects.requireNonNull(trailer, "trailer");
        Objects.requireNonNull(commit, "commit");
        var controls = new StreamControls(cancelled, trailer, commit);
        return DocumentSaves.guarded(() -> {
            long expectedLength = prepared.header().hasDeclaredLength()
                    ? prepared.header().getDeclaredLength() : Stack.UNKNOWN_LENGTH;
            var tracker = new UploadStreamTracker(body, expectedLength, cancelled);
            if (prepared.target().recorded() != null) {
                return executeRecordedReplay(prepared, tracker, controls);
            }
            if (prepared.header().hasBlobId()) {
                return executeRawBlobUpload(prepared, tracker, controls);
            }
            return executeEncodedPartUpload(prepared, tracker, controls);
        });
    }

    private DocumentSaves.UploadResult executeRecordedReplay(
            DocumentSaves.PreparedUpload prepared, UploadStreamTracker tracker, StreamControls controls) {
        byte[] buffer = new byte[DocumentStreams.CHUNK_SIZE];
        try {
            while (tracker.read(buffer) >= 0) {
                // Drain in bounded chunks to compute the retry stream's digest and byte count.
            }
            tracker.verifyAtEnd();
        } catch (DocumentSaves.CancelledUploadException cancel) {
            throw new AccessionException(Status.Code.CANCELLED, "Upload cancelled", null, cancel);
        } catch (DocumentSaves.UploadProtocolException protocol) {
            throw protocol.accession();
        } catch (DocumentSaves.UploadMismatchException mismatch) {
            throw SaveOutcomes.rejectionException(
                    SaveOutcomes.rejection(RejectionReason.REJECTION_REASON_UPLOAD_MISMATCH, mismatch.getMessage()));
        } catch (IOException failure) {
            throw translateStreamFailure(controls.cancelled(), "Upload stream read failed", failure);
        }
        var actualSha256 = tracker.sha256Hex();
        long actualLength = tracker.count();
        var trailed = withTrailer(prepared, controls.trailer().get(), false);
        var intentSha = uploadIntentSha(trailed, actualSha256, actualLength);
        var replayed = outcomes.replay(trailed.caller(), trailed.request(), intentSha, trailed.target().recorded());
        if (!trailed.header().getExpectedSha256().isEmpty()
                && !actualSha256.equalsIgnoreCase(trailed.header().getExpectedSha256())) {
            throw SaveOutcomes.rejectionException(SaveOutcomes.rejection(
                    RejectionReason.REJECTION_REASON_UPLOAD_MISMATCH,
                    "Uploaded SHA-256 " + actualSha256 + " differs from expected " + trailed.header().getExpectedSha256()));
        }
        return new DocumentSaves.UploadResult(
                UploadDocumentResponse.newBuilder().setSaved(replayed).build(), actualSha256, actualLength);
    }

    private DocumentSaves.UploadResult executeRawBlobUpload(
            DocumentSaves.PreparedUpload prepared, UploadStreamTracker tracker, StreamControls controls) {
        final StackRef uploadedRef;
        try {
            uploadedRef = prepared.target().stack().put(tracker, tracker.expectedLength());
            tracker.verifyAtEnd();
        } catch (DocumentSaves.CancelledUploadException cancel) {
            throw new AccessionException(Status.Code.CANCELLED, "Upload cancelled", null, cancel);
        } catch (DocumentSaves.UploadProtocolException protocol) {
            throw protocol.accession();
        } catch (DocumentSaves.UploadMismatchException mismatch) {
            rejectUploadMismatch(prepared, tracker.sha256Hex(), tracker.count(), mismatch.getMessage(), null);
            throw new AssertionError("unreachable");
        } catch (IOException failure) {
            throw translateStreamFailure(controls.cancelled(), "Stack write failed", failure);
        }
        verifyUploadedBlobFacts(prepared, uploadedRef);
        final DocumentSaves.PreparedUpload trailed;
        try {
            trailed = withTrailer(prepared, controls.trailer().get(), true);
        } catch (RuntimeException refused) {
            var cleanupFailure = SaveBlobStaging.deleteUnreferenced(prepared.target().stack(), uploadedRef);
            if (cleanupFailure != null) {
                refused.addSuppressed(cleanupFailure);
            }
            throw refused;
        }
        var intentSha = uploadIntentSha(trailed, uploadedRef.getSha256(), uploadedRef.getLength());
        var concurrent = catalog.outcome(trailed.target().address().getAccountId(), trailed.request().getOperationId());
        if (concurrent.isPresent()) {
            var cleanupFailure = SaveBlobStaging.deleteUnreferenced(trailed.target().stack(), uploadedRef);
            var replayed = SaveBlobStaging.withCleanupSuppressed(
                    cleanupFailure, () -> outcomes.replay(trailed.caller(), trailed.request(), intentSha, concurrent.get()));
            return new DocumentSaves.UploadResult(UploadDocumentResponse.newBuilder().setSaved(replayed).build(),
                    uploadedRef.getSha256(), uploadedRef.getLength());
        }
        if (!controls.commit().getAsBoolean()) {
            var withdrawn = new AccessionException(Status.Code.CANCELLED, "Upload cancelled", null);
            var cleanupFailure = SaveBlobStaging.deleteUnreferenced(trailed.target().stack(), uploadedRef);
            if (cleanupFailure != null) {
                withdrawn.addSuppressed(cleanupFailure);
            }
            throw withdrawn;
        }
        var blobRef = BlobObjectRef.newBuilder().setBlobId(trailed.header().getBlobId()).setRef(uploadedRef).build();
        var attempt = new SaveOutcomes.Attempt(trailed.caller(), trailed.request(),
                trailed.target().address(), intentSha, trailed.target().writeAuth().authorized());
        var staged = new StagedFragments(trailed.payload().storedFragments(),
                trailed.payload().storedBlobBag(), trailed.payload().rawBlobs(), List.of(blobRef));
        var saved = finishCallback.finish(new FinishContext(
                attempt, trailed.target().container(), trailed.payload().writes(), trailed.target().writeAuth(), staged));
        return new DocumentSaves.UploadResult(UploadDocumentResponse.newBuilder().setSaved(saved).build(),
                uploadedRef.getSha256(), uploadedRef.getLength());
    }

    private void verifyUploadedBlobFacts(DocumentSaves.PreparedUpload prepared, StackRef uploadedRef) {
        if (prepared.header().hasDeclaredLength() && uploadedRef.getLength() != prepared.header().getDeclaredLength()) {
            var cleanup = SaveBlobStaging.deleteUnreferenced(prepared.target().stack(), uploadedRef);
            rejectUploadMismatch(prepared, uploadedRef.getSha256(), uploadedRef.getLength(),
                    "Uploaded length " + uploadedRef.getLength() + " differs from declared length "
                            + prepared.header().getDeclaredLength(), cleanup);
        }
        if (!prepared.header().getExpectedSha256().isEmpty()
                && !uploadedRef.getSha256().equalsIgnoreCase(prepared.header().getExpectedSha256())) {
            var cleanup = SaveBlobStaging.deleteUnreferenced(prepared.target().stack(), uploadedRef);
            rejectUploadMismatch(prepared, uploadedRef.getSha256(), uploadedRef.getLength(),
                    "Uploaded SHA-256 " + uploadedRef.getSha256() + " differs from expected "
                            + prepared.header().getExpectedSha256(), cleanup);
        }
        var declared = RawBlobs.stored(prepared.payload().storedBlobBag(), prepared.header().getBlobId())
                .orElseThrow(() -> new IllegalStateException("Uploaded blob is absent from its checked BLOBS fragment"));
        var declaredMismatch = RawBlobs.declaredMismatch(declared, uploadedRef.getLength(), uploadedRef::getSha256);
        if (declaredMismatch.isPresent()) {
            var cleanup = SaveBlobStaging.deleteUnreferenced(prepared.target().stack(), uploadedRef);
            rejectUploadMismatch(prepared, uploadedRef.getSha256(), uploadedRef.getLength(), declaredMismatch.get(), cleanup);
        }
    }

    private void rejectUploadMismatch(
            DocumentSaves.PreparedUpload prepared, String sha256, long length, String message, Exception cleanupFailure) {
        var intentSha = uploadIntentSha(prepared, sha256, length);
        var attempt = new SaveOutcomes.Attempt(prepared.caller(), prepared.request(),
                prepared.target().address(), intentSha, prepared.target().writeAuth().authorized());
        var detail = SaveOutcomes.Rejection.of(RejectionReason.REJECTION_REASON_UPLOAD_MISMATCH, message);
        SaveBlobStaging.withCleanupSuppressed(cleanupFailure, () -> outcomes.reject(attempt, detail));
    }

    private DocumentSaves.UploadResult executeEncodedPartUpload(
            DocumentSaves.PreparedUpload prepared, UploadStreamTracker tracker, StreamControls controls) {
        var streamedPart = SaveRequestParts.supported(prepared.header().getEncodedPart().getSelector());
        var leases = new ArrayList<DocumentAdmissionReservations.Lease>();
        try {
            var buffered = bufferEncodedStream(prepared, tracker, controls.cancelled(), leases);
            var trailed = withTrailer(prepared, controls.trailer().get(), true);
            var intentSha = uploadIntentSha(trailed, buffered.sha256(), buffered.length());
            var concurrent = catalog.outcome(trailed.target().address().getAccountId(), trailed.request().getOperationId());
            if (concurrent.isPresent()) {
                var replayed = outcomes.replay(trailed.caller(), trailed.request(), intentSha, concurrent.get());
                return new DocumentSaves.UploadResult(UploadDocumentResponse.newBuilder().setSaved(replayed).build(),
                        buffered.sha256(), buffered.length());
            }
            return commitStreamedPart(trailed, streamedPart, buffered, intentSha, controls.commit());
        } finally {
            for (int i = leases.size() - 1; i >= 0; i--) {
                leases.get(i).close();
            }
        }
    }

    private BufferedPart bufferEncodedStream(
            DocumentSaves.PreparedUpload prepared,
            UploadStreamTracker tracker,
            BooleanSupplier cancelled,
            List<DocumentAdmissionReservations.Lease> leases) {
        long maxBytes = limits.maxFragmentBytes();
        var out = ByteString.newOutput();
        byte[] buffer = new byte[DocumentStreams.CHUNK_SIZE];
        boolean budgetExceeded = false;
        try {
            int r;
            while ((r = tracker.read(buffer)) >= 0) {
                if (!budgetExceeded) {
                    if (out.size() + r > maxBytes) {
                        budgetExceeded = true;
                    } else {
                        if (r > 0) {
                            leases.add(Objects.requireNonNull(reservations.reserve(r), "reservation lease"));
                        }
                        out.write(buffer, 0, r);
                    }
                }
            }
            tracker.verifyAtEnd();
        } catch (DocumentSaves.CancelledUploadException cancel) {
            throw new AccessionException(Status.Code.CANCELLED, "Upload cancelled", null, cancel);
        } catch (DocumentSaves.UploadProtocolException protocol) {
            throw protocol.accession();
        } catch (DocumentSaves.UploadMismatchException mismatch) {
            rejectUploadMismatch(prepared, tracker.sha256Hex(), tracker.count(), mismatch.getMessage(), null);
            throw new AssertionError("unreachable");
        } catch (IOException failure) {
            throw translateStreamFailure(cancelled, "Upload stream read failed", failure);
        }
        var actualSha256 = tracker.sha256Hex();
        long actualLength = tracker.count();
        if (!prepared.header().getExpectedSha256().isEmpty()
                && !actualSha256.equalsIgnoreCase(prepared.header().getExpectedSha256())) {
            rejectUploadMismatch(prepared, actualSha256, actualLength,
                    "Uploaded SHA-256 " + actualSha256 + " differs from expected " + prepared.header().getExpectedSha256(), null);
        }
        if (budgetExceeded) {
            throw new AccessionException(Status.Code.RESOURCE_EXHAUSTED,
                    "Admission host budget exhausted: candidate fragments exceed byte limit", null);
        }
        var streamedBytes = out.toByteString();
        var streamedPart = SaveRequestParts.supported(prepared.header().getEncodedPart().getSelector());
        if (streamedBytes.isEmpty()) {
            throw SaveOutcomes.malformedException(
                    "PUT " + SaveRequestParts.describe(streamedPart) + " has no content; write EMPTY instead");
        }
        return new BufferedPart(streamedBytes, actualSha256, actualLength);
    }

    private DocumentSaves.UploadResult commitStreamedPart(
            DocumentSaves.PreparedUpload trailed,
            PartSelector streamedPart,
            BufferedPart buffered,
            String intentSha,
            BooleanSupplier commit) {
        final Document parsedFragment;
        try {
            parsedFragment = Document.parseFrom(buffered.bytes());
        } catch (InvalidProtocolBufferException invalid) {
            var attempt = new SaveOutcomes.Attempt(trailed.caller(), trailed.request(),
                    trailed.target().address(), intentSha, trailed.target().writeAuth().authorized());
            outcomes.reject(attempt, SaveOutcomes.Rejection.of(RejectionReason.REJECTION_REASON_VALIDATION_FAILED,
                    "The composed document cannot be admitted: "
                            + SaveRequestParts.describe(streamedPart) + " fragment does not parse"));
            throw new AssertionError("unreachable");
        }
        var search = parsedFragment.getSearchMetadata();
        if (search.getSemanticResultsCount() > 0 || search.getSegmentationsCount() > 0
                || search.getEmbeddingSetsCount() > 0) {
            throw SaveOutcomes.malformedException(
                    "Semantic results, segmentations and embedding sets are not supported by this server yet");
        }
        try {
            DocumentCandidateAdmission.requireStructure(parsedFragment);
        } catch (DocumentCandidateAdmission.ContentRefused refused) {
            throw SaveOutcomes.malformedException(refused.getMessage());
        }
        var writeAuth = streamedPart.equals(SaveRequestParts.CORE_SELECTOR)
                ? authorityGate.authorizeStreamedCore(trailed.caller(), trailed.request(),
                        trailed.target().address(), parsedFragment, trailed.target().writeAuth().baseState())
                : trailed.target().writeAuth();
        var storedFragments = new LinkedHashMap<>(trailed.payload().storedFragments());
        var storedBlobBag = trailed.payload().storedBlobBag();
        var rawBlobs = trailed.payload().rawBlobs();
        if (streamedPart.equals(SaveRequestParts.BLOBS_SELECTOR)) {
            var extracted = RawBlobs.extract(buffered.bytes(), parsedFragment);
            storedFragments.put(SaveRequestParts.BLOBS_SELECTOR, extracted.stored());
            storedBlobBag = extracted.bag();
            rawBlobs = extracted.blobs();
        } else {
            storedFragments.put(streamedPart, buffered.bytes());
        }
        if (!commit.getAsBoolean()) {
            throw new AccessionException(Status.Code.CANCELLED, "Upload cancelled", null);
        }
        var attempt = new SaveOutcomes.Attempt(
                trailed.caller(), trailed.request(), trailed.target().address(), intentSha, writeAuth.authorized());
        var staged = new StagedFragments(storedFragments, storedBlobBag, rawBlobs, List.of());
        var saved = finishCallback.finish(new FinishContext(
                attempt, trailed.target().container(), trailed.payload().writes(), writeAuth, staged));
        return new DocumentSaves.UploadResult(UploadDocumentResponse.newBuilder().setSaved(saved).build(),
                buffered.sha256(), buffered.length());
    }

    private static AccessionException translateStreamFailure(
            BooleanSupplier cancelled, String message, IOException failure) {
        if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
            return new AccessionException(Status.Code.CANCELLED, "Upload cancelled", null, failure);
        }
        return new AccessionException(Status.Code.UNAVAILABLE, message, null, failure);
    }

    static String uploadIntentSha(DocumentSaves.PreparedUpload prepared, String payloadSha256, long payloadLength) {
        var contents = new HashMap<Integer, SaveIntents.Content>();
        var streamedPart = prepared.header().hasEncodedPart()
                ? SaveRequestParts.supported(prepared.header().getEncodedPart().getSelector()) : null;
        for (int index = 0; index < prepared.request().getWritesCount(); index++) {
            var write = prepared.request().getWrites(index);
            if (write.getAction() != WriteAction.WRITE_ACTION_PUT) {
                continue;
            }
            var selector = write.getSelector();
            if (prepared.header().hasBlobId() && selector.equals(SaveRequestParts.BLOBS_SELECTOR)) {
                contents.put(index, RawBlobs.uploadedContent(
                        prepared.payload().storedFragments().get(SaveRequestParts.BLOBS_SELECTOR),
                        prepared.payload().rawBlobs(), prepared.header().getBlobId(), payloadSha256, payloadLength));
            } else if (selector.equals(streamedPart)) {
                contents.put(index, new SaveIntents.Content(payloadSha256, payloadLength));
            } else {
                var bytes = prepared.payload().fragments().get(selector);
                contents.put(index, new SaveIntents.Content(SaveOutcomes.sha256(bytes), bytes.size()));
            }
        }
        return SaveIntents.sha256(SaveIntents.intent(prepared.request(), prepared.target().address(), contents));
    }

    private static final class UploadStreamTracker extends InputStream {
        private final InputStream in;
        private final long declaredLength;
        private final BooleanSupplier cancelled;
        private final MessageDigest digest = SaveIntents.newSha256();
        private long count;
        private boolean eofSeen;

        UploadStreamTracker(InputStream in, long declaredLength, BooleanSupplier cancelled) {
            this.in = Objects.requireNonNull(in, "in");
            this.declaredLength = declaredLength;
            this.cancelled = Objects.requireNonNull(cancelled, "cancelled");
        }

        long expectedLength() { return declaredLength; }

        long count() { return count; }

        String sha256Hex() {
            try {
                var clone = (MessageDigest) digest.clone();
                return HexFormat.of().formatHex(clone.digest());
            } catch (CloneNotSupportedException fallback) {
                return HexFormat.of().formatHex(digest.digest());
            }
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            checkActive();
            if (length == 0) {
                return 0;
            }
            final int read;
            try {
                read = in.read(buffer, offset, length);
            } catch (DocumentSaves.CancelledUploadException
                    | DocumentSaves.UploadProtocolException
                    | DocumentSaves.UploadMismatchException passthrough) {
                throw passthrough;
            } catch (IOException failure) {
                if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
                    throw new DocumentSaves.CancelledUploadException("Upload stream cancelled");
                }
                throw failure;
            }
            checkActive();
            if (read < 0) {
                eofSeen = true;
                if (declaredLength >= 0 && count < declaredLength) {
                    throw new DocumentSaves.UploadMismatchException(
                            "Uploaded stream ended at " + count + " of " + declaredLength + " declared bytes");
                }
                return -1;
            }
            digest.update(buffer, offset, read);
            count += read;
            if (declaredLength >= 0 && count > declaredLength) {
                throw new DocumentSaves.UploadMismatchException(
                        "Uploaded stream exceeded declared length of " + declaredLength + " bytes");
            }
            return read;
        }

        void verifyAtEnd() throws IOException {
            checkActive();
            if (!eofSeen && read() >= 0) {
                throw new DocumentSaves.UploadMismatchException(
                        "Uploaded stream exceeded declared length of " + declaredLength + " bytes");
            }
            if (declaredLength >= 0 && count != declaredLength) {
                throw new DocumentSaves.UploadMismatchException(
                        "Uploaded stream length " + count + " differs from declared length " + declaredLength);
            }
        }

        private void checkActive() throws DocumentSaves.CancelledUploadException {
            if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
                throw new DocumentSaves.CancelledUploadException("Upload stream cancelled");
            }
        }
    }
}
