package ai.protomolt.proto.repo.archive;

import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.BLOBS_ONLY;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.current;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.put;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.recordedRejection;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.requireValid;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.requireValidView;

import ai.protomolt.proto.repo.archive.v1.ArchiveMutationKind;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationReceipt;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationRequest;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationResponse;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationState;
import ai.protomolt.proto.repo.archive.v1.DeleteEntryRequest;
import ai.protomolt.proto.repo.archive.v1.DeleteRenditionRequest;
import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.GetArchiveMutationRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveMutationResponse;
import ai.protomolt.proto.repo.archive.v1.PruneVersionsRequest;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.Accession;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.DeleteDocumentResponse;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeRequest;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeResponse;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.ListRevisionsRequest;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.SourceRevision;
import ai.protomolt.proto.repo.v2.ValidationMode;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Optional;
import java.util.UUID;

/**
 * Durable archive mutations ({@code ArchiveMutation}, {@code DeleteEntry},
 * {@code DeleteRendition}, {@code PruneVersions}, and {@code GetArchiveMutation})
 * executed and recorded over v2 documents.
 */
final class DocumentArchiveMutations {

    private static final String MUTATION_GRAPH_PREFIX = "archive-mutation:";
    private static final String DELETE_RENDITION_REFUSAL =
            "DeleteRendition is not supported by the archive over v2 documents under keep-forever retention;"
                    + " destructive byte removal across versions requires per-blob purge or section 13 retention";
    private static final String PRUNE_VERSIONS_REFUSAL =
            "PruneVersions is not supported by the archive over v2 documents under keep-forever retention;"
                    + " removing retained versions requires section 13 retention";

    private final DocumentArchiveSupport support;

    DocumentArchiveMutations(DocumentArchiveSupport support) {
        this.support = support;
    }

    private record DeleteIntent(
            EntryAddress entryAddress,
            NodeAddress address,
            String operationId,
            long expectedVersion,
            boolean derivedLastWriteWins) {}

    private record RefusedMutation(
            EntryAddress entryAddress,
            String operationId,
            String kind,
            String commandSha256,
            String refusalMessage) {}

    ArchiveMutationResponse archiveMutation(ArchiveMutationRequest request) {
        requireValid(request);
        String operationId = parseOperationId(request.getOperationId());
        return switch (request.getMutationCase()) {
            case DELETE_ENTRY -> deleteEntry(
                    operationId,
                    request.getDeleteEntry(),
                    request.getDeleteEntry().getExpectedVersion(),
                    ArchiveOperationKeys.DELETE_ENTRY);
            case DELETE_RENDITION -> deleteRendition(operationId, request.getDeleteRendition());
            case PRUNE_VERSIONS -> pruneVersions(operationId, request.getPruneVersions());
            case MUTATION_NOT_SET -> throw ArchiveErrors.invalid("mutation", "must be set");
        };
    }

    ArchiveMutationResponse deleteEntry(
            String operationId, DeleteEntryRequest request, long expectedVersion, String reason) {
        requireValid(request);
        if (request.hasExpectedVersion() && request.getExpectedVersion() != expectedVersion) {
            throw ArchiveErrors.invalid("expected_version", "request and explicit argument disagree");
        }
        if (expectedVersion < 0) {
            throw ArchiveErrors.invalid(
                    "expected_version", "must not be negative: " + expectedVersion);
        }
        boolean suppliedId = operationId != null && !operationId.isEmpty();
        boolean derivedLastWriteWins = !suppliedId && expectedVersion == 0;
        String resolvedId = suppliedId
                ? parseOperationId(operationId)
                : ArchiveOperationKeys.operationId("", request, expectedVersion);
        String deleteReason = reason == null || reason.isBlank()
                ? ArchiveOperationKeys.DELETE_ENTRY
                : reason.trim();
        EntryAddress entryAddress = request.getAddress();
        NodeAddress address = ArchiveCoordinates.address(entryAddress);
        DeleteIntent intent = new DeleteIntent(
                entryAddress, address, resolvedId, expectedVersion, derivedLastWriteWins);

        Optional<ArchiveMutationReceipt> recorded = recordedDeleteOutcome(intent);
        if (recorded.isPresent()) {
            ArchiveMutationResponse response =
                    ArchiveMutationResponse.newBuilder().setReceipt(recorded.get()).build();
            requireValidView(response);
            return response;
        }

        support.binding(entryAddress);
        Optional<GetDocumentResponse> current = expectedVersion > 0
                ? Optional.empty()
                : support.readCurrent(address);
        ExpectedRevision expected = expectedDeleteRevision(address, current, expectedVersion);
        DeleteDocumentResponse deleted;
        try {
            deleted = support.documents().deleteDocument(DeleteDocumentRequest.newBuilder()
                    .setOperationId(resolvedId)
                    .setAddress(address)
                    .setExpected(expected)
                    .setReason(deleteReason)
                    .build());
        } catch (StatusRuntimeException failure) {
            ArchiveMutationReceipt winner = afterLostDeleteRace(intent, failure);
            ArchiveMutationResponse response =
                    ArchiveMutationResponse.newBuilder().setReceipt(winner).build();
            requireValidView(response);
            return response;
        }
        if (deleted.getReplayed() && derivedLastWriteWins) {
            support.requireStillCurrent(address, resolvedId, deleted.getAccession().getRevision());
        }
        ArchiveMutationReceipt receipt = deleteReceipt(
                resolvedId, entryAddress, deleted.getAccession().getCommittedAt());
        ArchiveMutationResponse response =
                ArchiveMutationResponse.newBuilder().setReceipt(receipt).build();
        requireValidView(response);
        return response;
    }

    ArchiveMutationResponse deleteRendition(String operationId, DeleteRenditionRequest request) {
        requireValid(request);
        if (request.getReason().isBlank()) {
            throw ArchiveErrors.invalid("reason", "must not be blank");
        }
        String resolvedId = operationId != null && !operationId.isEmpty()
                ? parseOperationId(operationId)
                : ArchiveOperationKeys.operationId("", request);
        String commandSha256 = ArchiveOperationKeys.deleteRenditionCommandSha256(request);
        throw refuseUnsupportedMutation(new RefusedMutation(
                request.getAddress(),
                resolvedId,
                ArchiveMutationKind.ARCHIVE_MUTATION_KIND_DELETE_RENDITION.name(),
                commandSha256,
                DELETE_RENDITION_REFUSAL));
    }

    ArchiveMutationResponse pruneVersions(String operationId, PruneVersionsRequest request) {
        requireValid(request);
        String resolvedId = operationId != null && !operationId.isEmpty()
                ? parseOperationId(operationId)
                : ArchiveOperationKeys.operationId("", request);
        String commandSha256 = ArchiveOperationKeys.pruneVersionsCommandSha256(request);
        throw refuseUnsupportedMutation(new RefusedMutation(
                request.getAddress(),
                resolvedId,
                ArchiveMutationKind.ARCHIVE_MUTATION_KIND_PRUNE_VERSIONS.name(),
                commandSha256,
                PRUNE_VERSIONS_REFUSAL));
    }

    GetArchiveMutationResponse getArchiveMutation(GetArchiveMutationRequest request) {
        requireValid(request);
        String operationId = parseOperationId(request.getOperationId());
        GetOperationOutcomeResponse outcome = support.documents().getOperationOutcome(
                GetOperationOutcomeRequest.newBuilder()
                        .setAccountId(request.getAccountId())
                        .setOperationId(operationId)
                        .build());
        if (!outcome.hasCommitted()) {
            throw ArchiveErrors.notFound("Archive mutation " + operationId + " does not exist");
        }
        RecordedOutcome recorded = outcome.getCommitted();
        if (recorded.hasRejection()) {
            if (recorded.getRequestMetadataMap().containsKey(DocumentArchive.MUTATION_KIND_METADATA)) {
                throw mutationRejection(recorded);
            }
            throw ArchiveErrors.notFound("Archive mutation " + operationId + " does not exist");
        }
        if (!recorded.hasAccession() || !recorded.getAccession().getTombstone()) {
            throw ArchiveErrors.notFound("Archive mutation " + operationId + " does not exist");
        }
        Accession accession = recorded.getAccession();
        EntryAddress entryAddress = ArchiveCoordinates.entryAddress(accession.getAddress())
                .orElseThrow(() -> ArchiveErrors.notFound(
                        "Archive mutation " + operationId + " does not exist"));
        Timestamp observedAt = recorded.hasRecordedAt()
                ? recorded.getRecordedAt()
                : accession.getCommittedAt();
        ArchiveMutationReceipt receipt = deleteReceipt(operationId, entryAddress, observedAt);
        GetArchiveMutationResponse response =
                GetArchiveMutationResponse.newBuilder().setReceipt(receipt).build();
        requireValidView(response);
        return response;
    }

    private Optional<ArchiveMutationReceipt> recordedDeleteOutcome(DeleteIntent intent) {
        GetOperationOutcomeResponse outcome = support.documents().getOperationOutcome(
                GetOperationOutcomeRequest.newBuilder()
                        .setAccountId(intent.address().getAccountId())
                        .setOperationId(intent.operationId())
                        .build());
        if (!outcome.hasCommitted()) {
            return Optional.empty();
        }
        RecordedOutcome recorded = outcome.getCommitted();
        if (recorded.hasRejection()) {
            String recordedKind =
                    recorded.getRequestMetadataOrDefault(DocumentArchive.MUTATION_KIND_METADATA, "");
            String recordedSha256 =
                    recorded.getRequestMetadataOrDefault(DocumentArchive.MUTATION_SHA256_METADATA, "");
            String commandSha256 = ArchiveOperationKeys.deleteEntryCommandSha256(intent.entryAddress());
            if (recordedKind.equals(ArchiveMutationKind.ARCHIVE_MUTATION_KIND_DELETE_ENTRY.name())
                    && !recordedSha256.isEmpty()
                    && recordedSha256.equals(commandSha256)) {
                throw mutationRejection(recorded);
            }
            throw ArchiveErrors.alreadyExists(
                    "operation_id", intent.operationId() + " is recorded for a non-delete operation");
        }
        if (!recorded.hasAccession() || !recorded.getAccession().getTombstone()) {
            throw ArchiveErrors.alreadyExists(
                    "operation_id", intent.operationId() + " is recorded for a non-delete operation");
        }
        Accession accession = recorded.getAccession();
        if (!accession.getAddress().equals(intent.address())) {
            throw ArchiveErrors.alreadyExists("operation_id", intent.operationId() + " is recorded for "
                    + accession.getAddress().getGraphId() + "/" + accession.getAddress().getGraphAddressId()
                    + "/" + accession.getAddress().getDocId() + ", not this entry");
        }
        if (intent.expectedVersion() > 0 && accession.getPreviousRevision() != intent.expectedVersion()) {
            throw ArchiveErrors.alreadyExists("operation_id", intent.operationId()
                    + " is recorded for expected_version " + accession.getPreviousRevision()
                    + ", not " + intent.expectedVersion());
        }
        if (intent.derivedLastWriteWins()) {
            support.requireStillCurrent(intent.address(), intent.operationId(), accession.getRevision());
        }
        Timestamp observedAt = recorded.hasRecordedAt()
                ? recorded.getRecordedAt()
                : accession.getCommittedAt();
        return Optional.of(deleteReceipt(intent.operationId(), intent.entryAddress(), observedAt));
    }

    private ArchiveMutationReceipt afterLostDeleteRace(
            DeleteIntent intent, StatusRuntimeException failure) {
        Status.Code code = failure.getStatus().getCode();
        if (code != Status.Code.ABORTED && code != Status.Code.ALREADY_EXISTS) {
            throw failure;
        }
        Optional<ArchiveMutationReceipt> winner;
        try {
            winner = recordedDeleteOutcome(intent);
        } catch (StatusRuntimeException lookupFailure) {
            failure.addSuppressed(lookupFailure);
            throw failure;
        }
        return winner.orElseThrow(() -> failure);
    }

    private ExpectedRevision expectedDeleteRevision(
            NodeAddress address, Optional<GetDocumentResponse> current, long expectedVersion) {
        if (expectedVersion > 0) {
            return ExpectedRevision.newBuilder().setRevision(expectedVersion).build();
        }
        if (current.isPresent()) {
            return ExpectedRevision.newBuilder()
                    .setRevision(current.get().getManifest().getRevision())
                    .build();
        }
        try {
            return support.documents().listRevisions(
                            ListRevisionsRequest.newBuilder().setAddress(address).setPageSize(1).build())
                    .getRevisionsList().stream().findFirst()
                    .map(newest -> ExpectedRevision.newBuilder().setRevision(newest.getRevision()).build())
                    .orElseGet(() -> ExpectedRevision.newBuilder().setRevision(1L).build());
        } catch (StatusRuntimeException failure) {
            if (failure.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return ExpectedRevision.newBuilder().setRevision(1L).build();
            }
            throw failure;
        }
    }

    private StatusRuntimeException refuseUnsupportedMutation(RefusedMutation mutation) {
        GetOperationOutcomeResponse outcome = support.documents().getOperationOutcome(
                GetOperationOutcomeRequest.newBuilder()
                        .setAccountId(mutation.entryAddress().getAccountId())
                        .setOperationId(mutation.operationId())
                        .build());
        if (outcome.hasCommitted()) {
            RecordedOutcome recorded = outcome.getCommitted();
            String recordedKind =
                    recorded.getRequestMetadataOrDefault(DocumentArchive.MUTATION_KIND_METADATA, "");
            String recordedSha256 =
                    recorded.getRequestMetadataOrDefault(DocumentArchive.MUTATION_SHA256_METADATA, "");
            if (recorded.hasRejection()
                    && recordedKind.equals(mutation.kind())
                    && !recordedSha256.isEmpty()
                    && recordedSha256.equals(mutation.commandSha256())) {
                return mutationRejection(recorded);
            }
            return ArchiveErrors.alreadyExists(
                    "operation_id", mutation.operationId() + " is already recorded for another operation");
        }
        ArchiveBinding archiveBinding = support.binding(mutation.entryAddress());
        support.read(ArchiveCoordinates.address(mutation.entryAddress()), current(), BLOBS_ONLY);
        recordRefusedMutationInDocuments(archiveBinding, mutation);
        return ArchiveErrors.failedPrecondition(mutation.refusalMessage());
    }

    private void recordRefusedMutationInDocuments(ArchiveBinding binding, RefusedMutation mutation) {
        SaveDocumentRequest request = buildRefusedMutationSaveRequest(binding, mutation);
        try {
            support.documents().saveDocument(request);
            throw Status.INTERNAL
                    .withDescription(
                            "Refused archive mutation save unexpectedly succeeded for "
                                    + mutation.operationId())
                    .asRuntimeException();
        } catch (StatusRuntimeException failure) {
            Status.Code code = failure.getStatus().getCode();
            if (code != Status.Code.FAILED_PRECONDITION && code != Status.Code.ALREADY_EXISTS) {
                throw failure;
            }
            GetOperationOutcomeResponse recorded;
            try {
                recorded = support.documents().getOperationOutcome(
                        GetOperationOutcomeRequest.newBuilder()
                                .setAccountId(mutation.entryAddress().getAccountId())
                                .setOperationId(mutation.operationId())
                                .build());
            } catch (StatusRuntimeException lookupFailure) {
                failure.addSuppressed(lookupFailure);
                throw failure;
            }
            if (recorded.hasCommitted()
                    && recorded.getCommitted().hasRejection()
                    && recorded.getCommitted()
                            .getRequestMetadataOrDefault(DocumentArchive.MUTATION_KIND_METADATA, "")
                            .equals(mutation.kind())
                    && recorded.getCommitted()
                            .getRequestMetadataOrDefault(DocumentArchive.MUTATION_SHA256_METADATA, "")
                            .equals(mutation.commandSha256())) {
                return;
            }
            if (code == Status.Code.ALREADY_EXISTS || recorded.hasCommitted()) {
                throw ArchiveErrors.alreadyExists(
                        "operation_id",
                        mutation.operationId() + " is already recorded for another operation");
            }
            throw failure;
        }
    }

    private SaveDocumentRequest buildRefusedMutationSaveRequest(
            ArchiveBinding binding, RefusedMutation mutation) {
        EntryAddress entryAddress = mutation.entryAddress();
        String operationId = mutation.operationId();
        String datasourceId = binding.datasourceId();
        NodeAddress syntheticAddress = NodeAddress.newBuilder()
                .setAccountId(entryAddress.getAccountId())
                .setGraphId(MUTATION_GRAPH_PREFIX + entryAddress.getAccountId())
                .setGraphAddressId(entryAddress.getArchive())
                .setDocId(operationId)
                .build();
        return SaveDocumentRequest.newBuilder()
                .setOperationId(operationId)
                .setTarget(DocumentTarget.newBuilder().setAddress(syntheticAddress))
                .setExpected(ExpectedRevision.newBuilder().setNone(true))
                .setDocument(Document.newBuilder()
                        .setDocId(operationId)
                        .setOwnership(OwnershipContext.newBuilder()
                                .setAccountId(entryAddress.getAccountId())
                                .setDatasourceId(datasourceId))
                        .setSearchMetadata(SearchMetadata.newBuilder()
                                .setTitle(mutation.kind())
                                .setCreationDate(support.now())))
                .addWrites(put(ArchiveCoordinates.CORE))
                .addDerivedFrom(SourceRevision.newBuilder()
                        .setAddress(syntheticAddress)
                        .setRevision(1L))
                .setOwner(SaveOwner.newBuilder()
                        .setIntake(IntakeOrigin.newBuilder().setDatasourceId(datasourceId)))
                .setValidationMode(ValidationMode.VALIDATION_MODE_TYPED)
                .setDrive(binding.drive())
                .putMetadata(DocumentArchive.MUTATION_KIND_METADATA, mutation.kind())
                .putMetadata(DocumentArchive.MUTATION_SHA256_METADATA, mutation.commandSha256())
                .putMetadata(DocumentArchive.MUTATION_REFUSAL_METADATA, mutation.refusalMessage())
                .build();
    }

    private static StatusRuntimeException mutationRejection(RecordedOutcome recorded) {
        String refusal = recorded.getRequestMetadataOrDefault(DocumentArchive.MUTATION_REFUSAL_METADATA, "");
        if (!refusal.isEmpty()) {
            return ArchiveErrors.failedPrecondition(refusal);
        }
        return recordedRejection(recorded.getRejection());
    }

    private ArchiveMutationReceipt deleteReceipt(
            String operationId, EntryAddress address, Timestamp observedAt) {
        Timestamp timestamp = observedAt != null
                        && (observedAt.getSeconds() != 0 || observedAt.getNanos() != 0)
                ? observedAt
                : support.now();
        ArchiveMutationReceipt receipt = ArchiveMutationReceipt.newBuilder()
                .setOperationId(operationId)
                .setAddress(address)
                .setKind(ArchiveMutationKind.ARCHIVE_MUTATION_KIND_DELETE_ENTRY)
                .setState(ArchiveMutationState.ARCHIVE_MUTATION_STATE_COMPLETED)
                .setCommandSha256(ArchiveOperationKeys.deleteEntryCommandSha256(address))
                .setEntryDeleted(true)
                .setVersionsRemoved(0L)
                .setVersionsTombstoned(0L)
                .setObjectsTargeted(0L)
                .setObjectsPending(0L)
                .setObjectsConfirmedAbsent(0L)
                .setObservedAt(timestamp)
                .setStatusRevision(1L)
                .build();
        requireValidView(receipt);
        return receipt;
    }

    private static String parseOperationId(String operationId) {
        try {
            return UUID.fromString(operationId.trim()).toString();
        } catch (IllegalArgumentException invalid) {
            throw ArchiveErrors.invalid("operation_id", "must be a valid UUID: " + operationId);
        }
    }
}
