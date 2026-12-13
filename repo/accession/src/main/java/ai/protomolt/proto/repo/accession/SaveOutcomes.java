package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.descriptors.MessageFingerprints;
import ai.protomolt.proto.repo.catalog.Catalog;
import ai.protomolt.proto.repo.catalog.CatalogRecords;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.stack.Stack;
import ai.protomolt.proto.repo.v1.BlobWrite;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v2.Accession;
import ai.protomolt.proto.repo.v2.Accessioned;
import ai.protomolt.proto.repo.v2.BlobObjectRef;
import ai.protomolt.proto.repo.v2.ChangeKind;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import ai.protomolt.proto.repo.v2.DocumentLookup;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.FieldViolation;
import ai.protomolt.proto.repo.v2.OperationReuse;
import ai.protomolt.proto.repo.v2.PartChange;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.RejectionReason;
import ai.protomolt.proto.repo.v2.RevisionConflict;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentResponse;
import ai.protomolt.proto.repo.v2.SaveRejection;
import ai.protomolt.proto.repo.v2.StackRef;
import ai.protomolt.proto.repo.v2.StoredManifest;
import ai.protomolt.proto.repo.v2.StoredPartEntry;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Assembles and records revision commits, unchanged outcomes, idempotent replays,
 * revision conflicts, and recorded rejection outcomes for document saves.
 */
final class SaveOutcomes {
    private static final ByteString EVENT_ID_NAMESPACE = ByteString.copyFromUtf8("protomolt/accession/v1\0");

    private final Catalog catalog;
    private final Clock clock;

    /**
     * Creates an outcome coordinator backed by the repository catalog and host clock.
     *
     * @param catalog the repository catalog storing manifests, outcomes, and outbox events
     * @param clock the clock stamping commit and outcome timestamps
     */
    SaveOutcomes(Catalog catalog, Clock clock) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Authorized operation context shared across commit, unchanged, and rejection recording. */
    record Attempt(
            RepositoryCaller caller,
            SaveDocumentRequest request,
            NodeAddress address,
            String intentSha,
            WriterAuthority.Authorized authorized) {}

    /** A save refusal reason, summary message, and optional field-level violations. */
    record Rejection(RejectionReason reason, String message, List<FieldViolation> violations) {
        static Rejection of(RejectionReason reason, String message) {
            return new Rejection(reason, message, List.of());
        }
    }

    /** Revision state and validation metadata assembled for a new manifest commit. */
    record RevisionPlan(
            long currentRevision,
            OwnershipContext ownership,
            RevisionValidation validation,
            Map<PartSelector, StoredPartEntry> parts,
            Map<PartSelector, ChangeKind> kinds) {}

    /** Staged object references, new blob bindings, and retained schema artifacts for a commit. */
    record CommitPayload(
            List<StoredPartEntry> orderedParts,
            Set<DocumentSaves.BindingKey> newBindings,
            List<StackRef> newObjects,
            List<StackRef> carriedObjects,
            Map<String, ByteString> artifacts) {}

    /** Catalog lookup projection, static link rows, and concept tag rows for a CORE write. */
    record CatalogProjection(
            Optional<DocumentLookup> lookup,
            List<CatalogRecords.Link> linkRows,
            List<CatalogRecords.ConceptTag> conceptRows) {}

    /**
     * Replays a previously recorded outcome for the operation ID after checking intent
     * equality and current read or rejection access.
     *
     * @param caller the repository caller replaying the operation
     * @param request the incoming save request
     * @param intentSha the SHA-256 hex digest of the incoming save intent
     * @param recorded the recorded catalog outcome
     * @return the replayed save response when the recorded outcome succeeded
     */
    SaveDocumentResponse replay(
            RepositoryCaller caller,
            SaveDocumentRequest request,
            String intentSha,
            CatalogRecords.Outcome recorded) {
        if (recorded.outcome().hasRejection()) {
            RejectionAccess.require(catalog, caller, recorded);
        }
        if (!recorded.intentSha256().equals(intentSha)) {
            throw new AccessionException(
                    Status.Code.ALREADY_EXISTS,
                    "Operation ID was used with a different intent",
                    OperationReuse.newBuilder()
                            .setOperationId(request.getOperationId())
                            .setRecordedIntentSha256(recorded.intentSha256())
                            .setRequestIntentSha256(intentSha)
                            .build());
        }
        var outcome = recorded.outcome();
        if (outcome.hasRejection()) {
            throw rejectionException(outcome.getRejection());
        }
        // An authorized replay needs current read access, not the original writer grant.
        var accession = recordedAccession(outcome);
        var address = accession.getAddress();
        var current = catalog.current(address)
                .flatMap(state -> catalog.manifest(address, state.revision()));
        if (current.isEmpty() || !DocumentReads.canRead(caller, address, current.get().getOwnership())) {
            throw new AccessionException(Status.Code.PERMISSION_DENIED, "The caller may not read this document", null);
        }
        return SaveDocumentResponse.newBuilder()
                .setOperationId(request.getOperationId())
                .setAccession(accession)
                .setReplayed(true)
                .setUnchanged(outcome.hasUnchanged())
                .build();
    }

    /**
     * Resolves an expected-revision mismatch by replaying a concurrent recorded outcome
     * for the same operation ID if one landed, or throwing an {@code ABORTED} conflict.
     *
     * @param caller the repository caller
     * @param request the save request
     * @param intentSha the computed intent digest
     * @param address the target document address
     * @return a replayed response when the operation ID already committed
     */
    SaveDocumentResponse conflict(
            RepositoryCaller caller,
            SaveDocumentRequest request,
            String intentSha,
            NodeAddress address) {
        var recorded = catalog.outcome(address.getAccountId(), request.getOperationId());
        if (recorded.isPresent()) {
            return replay(caller, request, intentSha, recorded.get());
        }
        var current = catalog.current(address);
        throw aborted(
                address,
                request.getExpected(),
                current.map(CatalogRecords.Current::revision).orElse(0L),
                current.map(CatalogRecords.Current::tombstone).orElse(false));
    }

    /**
     * Records a rejection outcome against the operation ID and surfaces the refusal
     * through {@link #replay} (or directly for upload mismatches).
     *
     * @param attempt the authorized operation attempt
     * @param detail the rejection reason, message, and violations
     * @return the replayed response if a prior non-rejection outcome won a race
     */
    SaveDocumentResponse reject(Attempt attempt, Rejection detail) {
        var rejection = SaveRejection.newBuilder()
                .setReason(detail.reason())
                .setMessage(detail.message())
                .addAllViolations(detail.violations())
                .build();
        var outcome = RecordedOutcome.newBuilder()
                .setRejection(rejection)
                .setRecordedAt(timestamp(clock.instant()))
                .putAllRequestMetadata(attempt.request().getMetadataMap())
                .build();
        var result = catalog.recordRejection(
                attempt.address().getAccountId(),
                attempt.request().getOperationId(),
                attempt.intentSha(),
                outcome,
                attempt.authorized().grantIds(),
                attempt.authorized().credential(),
                attempt.address(),
                attempt.request().getExpected().hasNone());
        return switch (result) {
            case CatalogRecords.Recorded stored -> {
                var replayed = replay(attempt.caller(), attempt.request(), attempt.intentSha(), stored.outcome());
                if (detail.reason() == RejectionReason.REJECTION_REASON_UPLOAD_MISMATCH) {
                    throw rejectionException(rejection);
                }
                yield replayed;
            }
            case CatalogRecords.WriteDenied denied -> throw WriterAuthority.denied(denied.reason());
        };
    }

    /**
     * Deletes any unreferenced pre-uploaded blob objects before recording a rejection,
     * attaching any cleanup failure as a suppressed exception on the thrown rejection.
     *
     * @param attempt the authorized operation attempt
     * @param stack the stack holding the pre-uploaded blob objects
     * @param preUploadedBlobs the staged blob references to delete
     * @param detail the rejection to record
     * @return the rejection replay outcome if not thrown
     */
    SaveDocumentResponse rejectWithUploadCleanup(
            Attempt attempt,
            Stack stack,
            List<BlobObjectRef> preUploadedBlobs,
            Rejection detail) {
        Exception cleanupFailure = null;
        for (var uploaded : preUploadedBlobs) {
            var next = SaveBlobStaging.deleteUnreferenced(stack, uploaded.getRef());
            if (next != null) {
                if (cleanupFailure == null) {
                    cleanupFailure = next;
                } else {
                    cleanupFailure.addSuppressed(next);
                }
            }
        }
        return SaveBlobStaging.withCleanupSuppressed(cleanupFailure, () -> reject(attempt, detail));
    }

    /**
     * Records the outcome of an unchanged save under the operation ID without creating
     * a new revision, outbox event, or current-revision pointer transition.
     *
     * @param attempt the authorized operation attempt
     * @param base the matched expected revision's manifest
     * @return the unchanged save response
     */
    SaveDocumentResponse recordUnchanged(Attempt attempt, StoredManifest base) {
        var accession = DocumentReads.accession(base);
        var outcome = RecordedOutcome.newBuilder()
                .setUnchanged(accession)
                .setRecordedAt(timestamp(clock.instant()))
                .putAllRequestMetadata(attempt.request().getMetadataMap())
                .build();
        var checked = DocumentSaves.VALIDATOR.validate(outcome);
        if (!checked.valid()) {
            throw new IllegalStateException("Built record is invalid: " + checked.violations().getFirst());
        }
        var result = catalog.recordUnchanged(
                attempt.address(),
                attempt.request().getOperationId(),
                attempt.intentSha(),
                base.getRevision(),
                outcome,
                attempt.authorized().grantIds(),
                attempt.authorized().credential());
        return translateCommitResult(attempt, accession, true, result);
    }

    /**
     * Stamps new part and blob writes, builds the manifest, outcome, and outbox event,
     * validates each built record, verifies CORE lookup storability, and commits the
     * revision in one catalog transaction.
     *
     * @param attempt the authorized operation attempt
     * @param plan the revision plan carrying part entries, change kinds, and validation
     * @param payload the staged objects, new blob bindings, and schema artifacts
     * @param lookupSupplier evaluates the CORE catalog lookup projection and storability check
     * @return the committed or replayed save response
     */
    SaveDocumentResponse commitRevision(
            Attempt attempt,
            RevisionPlan plan,
            CommitPayload payload,
            Supplier<SaveCandidateValidator.LookupResult> lookupSupplier) {
        long revision = plan.currentRevision() + 1;
        var committedAt = timestamp(clock.instant());
        var writtenBuilder = BlobWrite.newBuilder().setRevision(revision).setCommittedAt(committedAt);
        if (attempt.request().getOwner().hasStep()) {
            writtenBuilder.setStep(attempt.request().getOwner().getStep());
        }
        var written = writtenBuilder.build();
        var stamped = payload.orderedParts().stream()
                .map(part -> stampNewWrites(part, revision, written, payload.newBindings()))
                .toList();
        var stored = StoredManifest.newBuilder()
                .setAddress(attempt.address())
                .setRevision(revision)
                .setPreviousRevision(plan.currentRevision())
                .addAllParts(stamped)
                .setValidation(plan.validation())
                .setOperationId(attempt.request().getOperationId())
                .setIntentSha256(attempt.intentSha())
                .setOwner(attempt.request().getOwner())
                .addAllDerivedFrom(attempt.request().getDerivedFromList())
                .setOwnership(plan.ownership())
                .setCommittedAt(committedAt)
                .putAllMetadata(attempt.request().getMetadataMap())
                .build();
        var accession = DocumentReads.accession(stored);
        var outcome = RecordedOutcome.newBuilder()
                .setAccession(accession)
                .setRecordedAt(committedAt)
                .putAllRequestMetadata(attempt.request().getMetadataMap())
                .build();
        var event = buildAccessionedEvent(attempt, plan, revision, committedAt);
        for (Message record : List.of(stored, accession, event)) {
            var checked = DocumentSaves.VALIDATOR.validate(record);
            if (!checked.valid()) {
                throw new IllegalStateException("Built record is invalid: " + checked.violations().getFirst());
            }
        }
        var lookupResult = lookupSupplier.get();
        if (lookupResult.rejection() != null) {
            return reject(attempt, lookupResult.rejection());
        }
        var projection = lookupResult.projection();
        var hasLookup = projection.lookup().isPresent();
        var result = catalog.commit(new CatalogRecords.Commit(
                attempt.address(),
                attempt.request().getOperationId(),
                attempt.intentSha(),
                attempt.request().getExpected(),
                stored,
                outcome,
                event,
                payload.newObjects(),
                payload.carriedObjects(),
                payload.artifacts(),
                attempt.authorized().grantIds(),
                attempt.authorized().credential(),
                projection.lookup(),
                hasLookup ? projection.linkRows() : List.of(),
                hasLookup ? projection.conceptRows() : List.of()));
        return translateCommitResult(attempt, accession, false, result);
    }

    private static DocumentEvent buildAccessionedEvent(
            Attempt attempt,
            RevisionPlan plan,
            long revision,
            Timestamp committedAt) {
        var changes = new ArrayList<PartChange>();
        for (var change : plan.kinds().entrySet()) {
            changes.add(PartChange.newBuilder()
                    .setSelector(change.getKey())
                    .setKind(change.getValue())
                    .setSha256(plan.parts().get(change.getKey()).getEntry().getSha256())
                    .build());
        }
        changes.sort((left, right) -> SaveRequestParts.CODEC_ORDER.compare(left.getSelector(), right.getSelector()));
        return DocumentEvent.newBuilder()
                .setEventId(eventId(attempt.address(), revision))
                .setAddress(attempt.address())
                .setRevision(revision)
                .setPreviousRevision(plan.currentRevision())
                .setOperationId(attempt.request().getOperationId())
                .setOccurredAt(committedAt)
                .setAccessioned(Accessioned.newBuilder()
                        .addAllChanges(changes)
                        .setValidationStatus(plan.validation().getStatus()))
                .build();
    }

    private SaveDocumentResponse translateCommitResult(
            Attempt attempt,
            Accession accession,
            boolean unchanged,
            CatalogRecords.CommitResult result) {
        return switch (result) {
            case CatalogRecords.Committed ignored -> {
                var builder = SaveDocumentResponse.newBuilder()
                        .setOperationId(attempt.request().getOperationId())
                        .setAccession(accession);
                if (unchanged) {
                    builder.setUnchanged(true);
                }
                yield builder.build();
            }
            case CatalogRecords.Recorded again -> replay(
                    attempt.caller(), attempt.request(), attempt.intentSha(), again.outcome());
            case CatalogRecords.Conflict conflict -> throw aborted(
                    attempt.address(),
                    attempt.request().getExpected(),
                    conflict.currentRevision(),
                    conflict.currentTombstone());
            case CatalogRecords.SourcePurged ignored -> reject(
                    attempt,
                    Rejection.of(RejectionReason.REJECTION_REASON_SOURCE_PURGED, "A carried object is purged"));
            case CatalogRecords.TargetPurged ignored -> reject(
                    attempt,
                    Rejection.of(RejectionReason.REJECTION_REASON_SOURCE_PURGED, "The destination document was purged"));
            case CatalogRecords.WriteDenied denied -> throw WriterAuthority.denied(denied.reason());
        };
    }

    /**
     * Returns the part with this revision's write timestamps applied to entries and raw
     * blob bindings created in this revision, leaving carried entries untouched.
     */
    static StoredPartEntry stampNewWrites(
            StoredPartEntry part,
            long revision,
            BlobWrite written,
            Set<DocumentSaves.BindingKey> newBindings) {
        var selector = part.getEntry().getSelector();
        boolean entryWritten = part.getEntry().getWrittenInRevision() == revision && !part.getEntry().hasWrittenAt();
        boolean bindingsWritten = part.getBlobRefsList().stream()
                .anyMatch(ref -> newBindings.contains(new DocumentSaves.BindingKey(selector, ref.getBlobId())));
        if (!entryWritten && !bindingsWritten) {
            return part;
        }
        var stamped = part.toBuilder();
        if (entryWritten) {
            stamped.getEntryBuilder().setWrittenAt(written.getCommittedAt());
        }
        for (int index = 0; index < stamped.getBlobRefsCount(); index++) {
            if (newBindings.contains(new DocumentSaves.BindingKey(selector, stamped.getBlobRefs(index).getBlobId()))) {
                stamped.getBlobRefsBuilder(index).setWritten(written);
            }
        }
        return stamped.build();
    }

    /** Returns the accession recorded on a committed or unchanged outcome. */
    static Accession recordedAccession(RecordedOutcome outcome) {
        if (outcome.hasAccession()) {
            return outcome.getAccession();
        }
        if (outcome.hasUnchanged()) {
            return outcome.getUnchanged();
        }
        throw new IllegalArgumentException("A rejection names no accession");
    }

    static AccessionException aborted(NodeAddress address, ExpectedRevision expected, long current, boolean tombstone) {
        return new AccessionException(
                Status.Code.ABORTED,
                "Expected revision is stale; current revision is " + current,
                RevisionConflict.newBuilder()
                        .setAddress(address)
                        .setExpected(expected)
                        .setCurrentRevision(current)
                        .setCurrentIsTombstone(tombstone)
                        .build());
    }

    static AccessionException rejectionException(SaveRejection rejection) {
        var code = switch (rejection.getReason()) {
            case REJECTION_REASON_MALFORMED_REQUEST,
                 REJECTION_REASON_VALIDATION_FAILED,
                 REJECTION_REASON_INVALID_BYTES,
                 REJECTION_REASON_UPLOAD_MISMATCH -> Status.Code.INVALID_ARGUMENT;
            case REJECTION_REASON_OPAQUE_NOT_ALLOWED,
                 REJECTION_REASON_WRITE_DENIED -> Status.Code.PERMISSION_DENIED;
            default -> Status.Code.FAILED_PRECONDITION;
        };
        return new AccessionException(code, rejection.getMessage(), rejection);
    }

    static SaveRejection rejection(RejectionReason reason, String message) {
        return SaveRejection.newBuilder().setReason(reason).setMessage(message).build();
    }

    static SaveRejection malformed(String message) {
        return rejection(RejectionReason.REJECTION_REASON_MALFORMED_REQUEST, message);
    }

    static AccessionException malformedException(String message) {
        return new AccessionException(Status.Code.INVALID_ARGUMENT, message, malformed(message));
    }

    static String eventId(NodeAddress address, long revision) {
        // Protobuf field lengths keep separators inside address components unambiguous.
        var identity = Accession.newBuilder().setAddress(address).setRevision(revision).build();
        var name = EVENT_ID_NAMESPACE.concat(ByteString.copyFrom(MessageFingerprints.deterministicBytes(identity)));
        return UUID.nameUUIDFromBytes(name.toByteArray()).toString();
    }

    static String sha256(ByteString bytes) {
        return SaveIntents.sha256Hex(bytes);
    }

    static Timestamp timestamp(Instant instant) {
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }
}
