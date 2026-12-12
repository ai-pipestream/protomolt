package ai.protomolt.proto.repo.accession.external;

import ai.protomolt.proto.repo.external.v1.ExternalAttemptTrigger;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAttempt;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.PartSelection;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.ValidationMode;
import ai.protomolt.proto.repo.v2.WriteAction;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.UnaryOperator;

/**
 * Loads and compare-and-swaps {@code ExternalPublicationLedger} documents in
 * {@code external-publications:<account_id>}, and holds the pure operation and attempt
 * helpers shared across publication, deletion, and serving-observation workflows.
 */
final class ExternalLedgerStore {

    /** Stored in place of a diagnostic message that looked like it carried a credential. */
    static final String WITHHELD_DIAGNOSTIC =
            "Message withheld: it contained credential-like text";

    private static final int MAX_CAS_RETRIES = 8;
    private static final int MAX_DIAGNOSTIC_LEN = 512;
    private static final int MAX_TITLE_DOC_ID_LEN = 200;
    private static final int MAX_SAVE_OP_ID_LEN = 190;
    private static final int TRUNCATED_OP_ID_PREFIX_LEN = 120;

    private static final ProtoValidator VALIDATOR = ProtoValidator.create(
            List.of(new ProtomoltRuleSource(), new ProtovalidateRuleSource()));

    private static final PartSelector CORE_SELECTOR =
            PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE).build();

    private static final PartSelection CORE_SELECTION =
            PartSelection.newBuilder().addSelectors(CORE_SELECTOR).build();

    private static final PartWrite CORE_PUT = PartWrite.newBuilder()
            .setSelector(CORE_SELECTOR)
            .setAction(WriteAction.WRITE_ACTION_PUT)
            .build();

    private final DocumentServiceGrpc.DocumentServiceBlockingStub documents;
    private final String drive;
    private final SaveOwner saveOwner;
    private final Clock clock;

    ExternalLedgerStore(
            DocumentServiceGrpc.DocumentServiceBlockingStub documents,
            String drive,
            SaveOwner saveOwner,
            Clock clock) {
        this.documents = documents;
        this.drive = drive;
        this.saveOwner = saveOwner;
        this.clock = clock;
    }

    /** Canonical ledger repository coordinates and associated source-document binding slot. */
    record LedgerTarget(NodeAddress ledgerAddress, NodeAddress sourceAddress, String bindingId) {

        LedgerTarget {
            Objects.requireNonNull(ledgerAddress, "ledgerAddress");
            Objects.requireNonNull(sourceAddress, "sourceAddress");
            Objects.requireNonNull(bindingId, "bindingId");
        }

        static LedgerTarget of(NodeAddress sourceAddress, String bindingId) {
            return new LedgerTarget(
                    ExternalPublicationCoordinates.ledgerAddress(
                            sourceAddress.getAccountId(), bindingId, sourceAddress),
                    sourceAddress,
                    bindingId);
        }
    }

    record LoadedLedger(
            ExternalPublicationLedger ledger,
            long documentRevision,
            DocumentSecurity security) {
    }

    ExternalPublicationLedger appendReconciliationAttemptOnly(
            LedgerTarget target,
            LedgerAccess security,
            String operationId,
            ExternalPublicationAttempt attempt) {
        return updateLedgerWithCas(
                target,
                security,
                "ext-reconcile:" + operationId + ":" + attempt.getAttemptNumber() + ":" + UUID.randomUUID(),
                current -> {
                    ExternalPublicationOperationRecord op =
                            findOperation(current, operationId).orElseThrow();
                    if (isTerminalOutcome(op.getOutcome())) {
                        return current;
                    }
                    if (!ExternalLedgerCapacity.hasRoomForUnsettledAttempt(op)) {
                        // This lookup settled nothing, and the one attempt slot left is for
                        // the receipt that ends the operation, so it is not recorded.
                        return current;
                    }
                    ExternalPublicationOperationRecord updatedOp = op.toBuilder()
                            .setOutcome(attempt.getOutcome())
                            .setPendingPhase(attempt.getPendingPhase())
                            .addAttempts(attempt)
                            .setUpdatedAt(attempt.hasFinishedAt()
                                    ? attempt.getFinishedAt()
                                    : attempt.getStartedAt())
                            .build();
                    return replaceOperation(current, updatedOp);
                });
    }

    ExternalPublicationLedger updateLedgerWithCas(
            LedgerTarget target,
            LedgerAccess access,
            String saveOperationPrefix,
            UnaryOperator<ExternalPublicationLedger> mutator) {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(access, "access");
        StatusRuntimeException lastConflict = null;
        for (int attempt = 0; attempt < MAX_CAS_RETRIES; attempt++) {
            Optional<LoadedLedger> existing = loadOptionalLedger(
                    target.ledgerAddress(), target.sourceAddress());
            ExternalPublicationLedger base = existing.isPresent()
                    ? existing.get().ledger()
                    : emptyLedger(target);
            ExpectedRevision expected = existing.isPresent()
                    ? ExpectedRevision.newBuilder()
                            .setRevision(existing.get().documentRevision())
                            .build()
                    : ExpectedRevision.newBuilder().setNone(true).build();

            ExternalPublicationLedger next = mutator.apply(base);
            if (next.equals(base)) {
                return next;
            }
            validateLedgerTransition(base, next);
            Document doc = buildLedgerDocument(
                    target, next, securityToSave(access, existing));
            String repoSaveOpId = truncateOpId(saveOperationPrefix + "#" + attempt);
            try {
                documents.saveDocument(SaveDocumentRequest.newBuilder()
                        .setOperationId(repoSaveOpId)
                        .setTarget(DocumentTarget.newBuilder().setAddress(target.ledgerAddress()))
                        .setExpected(expected)
                        .setDocument(doc)
                        .addWrites(CORE_PUT)
                        .setValidationMode(ValidationMode.VALIDATION_MODE_TYPED)
                        .setDrive(drive)
                        .setOwner(saveOwner)
                        .build());
                return next;
            } catch (StatusRuntimeException refused) {
                // Only a stale expected revision is a lost race worth retrying; the repository
                // reports it as ABORTED. Any other refusal is the answer and is passed on as is.
                if (refused.getStatus().getCode() == Status.Code.ABORTED) {
                    lastConflict = refused;
                    continue;
                }
                throw refused;
            }
        }
        throw Status.ABORTED
                .withDescription("Exceeded optimistic concurrency retries updating ExternalPublicationLedger")
                .withCause(lastConflict)
                .asRuntimeException();
    }

    private static ExternalPublicationLedger emptyLedger(LedgerTarget target) {
        NodeAddress sourceAddress = target.sourceAddress();
        return ExternalPublicationLedger.newBuilder()
                .setAccountId(sourceAddress.getAccountId())
                .setBindingId(target.bindingId())
                .setSourceAddress(sourceAddress)
                .setLogicalSourceKey(ByteString.copyFrom(
                        ExternalPublicationCoordinates.logicalSourceKey(sourceAddress)))
                .setHighestFencedSourceRevision(0L)
                .build();
    }

    private static void validateLedgerTransition(
            ExternalPublicationLedger base, ExternalPublicationLedger next) {
        if (base.hasPurgeWithSourceStartedAt()) {
            // Nothing was outstanding when the purge was decided, and the ledger is about to
            // go. A change recorded now would be purged with it, unseen.
            throw Status.FAILED_PRECONDITION
                    .withDescription("External publication ledger is being purged with its source; "
                            + "nothing more is recorded on it")
                    .asRuntimeException();
        }
        ValidationResult valid = VALIDATOR.validate(next);
        if (!valid.valid()) {
            throw Status.INTERNAL
                    .withDescription("Invalid ExternalPublicationLedger transition: "
                            + valid.violations())
                    .asRuntimeException();
        }
    }

    private Document buildLedgerDocument(
            LedgerTarget target,
            ExternalPublicationLedger next,
            DocumentSecurity effectiveSecurity) {
        String datasourceId = saveOwner.hasIntake()
                ? saveOwner.getIntake().getDatasourceId()
                : ExternalPublicationCoordinates.DEFAULT_PUBLICATIONS_DATASOURCE_ID;
        NodeAddress sourceAddress = target.sourceAddress();
        return Document.newBuilder()
                .setDocId(target.ledgerAddress().getDocId())
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(sourceAddress.getAccountId())
                        .setDatasourceId(datasourceId)
                        .setSecurity(effectiveSecurity))
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle(target.bindingId() + "->" + truncateTitle(sourceAddress.getDocId()))
                        .setDocumentType("external-publication-ledger")
                        .setCreationDate(timestamp(clock.instant())))
                .setStructuredData(Any.pack(next))
                .build();
    }

    /**
     * The access rules a ledger save writes.
     * <ul>
     *   <li>A purge preparation writes the rules it read from the source, exactly.</li>
     *   <li>Once a purge is prepared, every other save keeps the prepared rules. An operation
     *       that captured older rules before then, and settles now, must not put them back:
     *       they may hold a grant the source has since revoked.</li>
     *   <li>Rules from the source's live revision are written exactly, even with no explicit
     *       grant: that is a revocation, not an absence of rules.</li>
     *   <li>With no live rules to give, the ledger keeps its own. A ledger that does not exist
     *       yet has none, so callers that may create one pass live rules.</li>
     * </ul>
     */
    static DocumentSecurity securityToSave(LedgerAccess access, Optional<LoadedLedger> existing) {
        if (access.kind() == LedgerAccess.Kind.PURGE_PREPARATION) {
            return access.rules();
        }
        if (existing.isPresent() && existing.get().ledger().hasPurgePreparation()) {
            return existing.get().security();
        }
        if (access.kind() == LedgerAccess.Kind.LIVE_SOURCE) {
            return access.rules();
        }
        return existing.map(LoadedLedger::security).orElse(DocumentSecurity.getDefaultInstance());
    }

    Optional<LoadedLedger> loadOptionalLedger(
            NodeAddress ledgerAddr, NodeAddress expectedSourceOrNull) {
        try {
            GetDocumentResponse resp = documents.getDocument(
                    GetDocumentRequest.newBuilder()
                            .setAddress(ledgerAddr)
                            .setSelection(CORE_SELECTION)
                            .build());
            Document doc = resp.getDocument();
            if (!doc.hasStructuredData()) {
                throw Status.DATA_LOSS
                        .withDescription("Ledger document missing structured_data")
                        .asRuntimeException();
            }
            ExternalPublicationLedger unpacked = doc.getStructuredData()
                    .unpack(ExternalPublicationLedger.class);
            if (expectedSourceOrNull != null
                    && !unpacked.getSourceAddress().equals(expectedSourceOrNull)) {
                throw Status.DATA_LOSS
                        .withDescription("Ledger source_address collision or corruption detected")
                        .asRuntimeException();
            }
            return Optional.of(new LoadedLedger(
                    unpacked,
                    resp.getManifest().getRevision(),
                    doc.getOwnership().getSecurity()));
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return Optional.empty();
            }
            throw e;
        } catch (InvalidProtocolBufferException corrupt) {
            throw Status.DATA_LOSS
                    .withDescription("Failed unpacking ExternalPublicationLedger")
                    .withCause(corrupt)
                    .asRuntimeException();
        }
    }

    /** Retains each non-secret dispatch identity once, before any call can reach the provider. */
    static ExternalPublicationOperationRecord withDispatchIdentity(
            ExternalPublicationOperationRecord operation, String fingerprint) {
        if (operation.getDispatchCredentialBindingSha256SList().contains(fingerprint)) {
            return operation;
        }
        return operation.toBuilder().addDispatchCredentialBindingSha256S(fingerprint).build();
    }

    static boolean isTerminalOutcome(ExternalPublicationOutcome outcome) {
        return outcome == ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED
                || outcome == ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED
                || outcome == ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED;
    }

    static Optional<ExternalPublicationOperationRecord> findOperation(
            ExternalPublicationLedger ledger, String operationId) {
        for (ExternalPublicationOperationRecord record : ledger.getOperationsList()) {
            if (record.getOperationId().equals(operationId)) {
                return Optional.of(record);
            }
        }
        return Optional.empty();
    }

    static ExternalPublicationLedger replaceOperation(
            ExternalPublicationLedger ledger, ExternalPublicationOperationRecord updated) {
        ExternalPublicationLedger.Builder builder = ledger.toBuilder().clearOperations();
        boolean replaced = false;
        for (ExternalPublicationOperationRecord existing : ledger.getOperationsList()) {
            if (existing.getOperationId().equals(updated.getOperationId())) {
                builder.addOperations(updated);
                replaced = true;
            } else {
                builder.addOperations(existing);
            }
        }
        if (!replaced) {
            builder.addOperations(updated);
        }
        return builder.build();
    }

    static ExternalPublicationOperationRecord.Builder replaceAttempt(
            ExternalPublicationOperationRecord op, ExternalPublicationAttempt updatedAttempt) {
        ExternalPublicationOperationRecord.Builder builder = op.toBuilder().clearAttempts();
        boolean replaced = false;
        for (ExternalPublicationAttempt existing : op.getAttemptsList()) {
            if (existing.getAttemptNumber() == updatedAttempt.getAttemptNumber()) {
                builder.addAttempts(updatedAttempt);
                replaced = true;
            } else {
                builder.addAttempts(existing);
            }
        }
        if (!replaced) {
            builder.addAttempts(updatedAttempt);
        }
        return builder;
    }

    /**
     * The trigger of attempt {@code attemptNumber}: the attempt a result belongs to, not the
     * newest one, which may be a later retry or a status query.
     *
     * @throws IllegalStateException when the operation records no such attempt
     */
    static ExternalAttemptTrigger attemptTrigger(
            ExternalPublicationOperationRecord op, int attemptNumber) {
        return attempt(op, attemptNumber).getTrigger();
    }

    /**
     * When attempt {@code attemptNumber} started.
     *
     * @throws IllegalStateException when the operation records no such attempt
     */
    static Timestamp attemptStartedAt(ExternalPublicationOperationRecord op, int attemptNumber) {
        return attempt(op, attemptNumber).getStartedAt();
    }

    private static ExternalPublicationAttempt attempt(
            ExternalPublicationOperationRecord op, int attemptNumber) {
        for (ExternalPublicationAttempt attempt : op.getAttemptsList()) {
            if (attempt.getAttemptNumber() == attemptNumber) {
                return attempt;
            }
        }
        throw new IllegalStateException("Operation '" + op.getOperationId()
                + "' records no attempt " + attemptNumber);
    }

    /**
     * Whether an attempt other than {@code settledAttempt} sent the operation to the provider
     * (an initial send or a retry, not a status query) and has not learned its outcome. An
     * attempt already settled, refused or answered, does not count.
     */
    static boolean anotherSendIsUnresolved(ExternalPublicationOperationRecord op, int settledAttempt) {
        for (ExternalPublicationAttempt attempt : op.getAttemptsList()) {
            boolean send = attempt.getTrigger()
                            == ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_INITIAL
                    || attempt.getTrigger()
                            == ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_RETRY;
            boolean unresolved = attempt.getOutcome()
                            == ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING
                    || attempt.getOutcome()
                            == ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING;
            if (send && unresolved && attempt.getAttemptNumber() != settledAttempt) {
                return true;
            }
        }
        return false;
    }

    /**
     * The operation after attempt {@code attemptNumber} was refused, by the provider or here
     * before it was sent. A refused first attempt fails the operation. A refused retry does not
     * when an earlier send remains unresolved. An operation already settled is returned unchanged.
     */
    static ExternalPublicationOperationRecord withRefusedAttempt(
            ExternalPublicationOperationRecord op,
            int attemptNumber,
            Timestamp finishedAt,
            String diagnosticCode,
            String diagnosticMessage) {
        if (isTerminalOutcome(op.getOutcome())) {
            return op;
        }
        String message = sanitizeMessage(diagnosticMessage);
        ExternalPublicationAttempt refusedAttempt = ExternalPublicationAttempt.newBuilder()
                .setAttemptNumber(attemptNumber)
                .setTrigger(attemptTrigger(op, attemptNumber))
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED)
                .setStartedAt(attemptStartedAt(op, attemptNumber))
                .setFinishedAt(finishedAt)
                .setDiagnosticCode(diagnosticCode)
                .setDiagnosticMessage(message)
                .build();
        if (anotherSendIsUnresolved(op, attemptNumber)) {
            // This attempt was refused, but the operation is only still open because an
            // earlier attempt was sent and never answered. That one may have gone through,
            // so the refusal is recorded against this attempt and the operation stays
            // unresolved for reconciliation to ask the provider.
            boolean deleting = op.getOutcome()
                    == ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING;
            return replaceAttempt(op, refusedAttempt)
                    .setPendingPhase(deleting
                            ? ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DELETION_IN_FLIGHT
                            : ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNRESOLVED_LOST_REPLY)
                    .setUpdatedAt(finishedAt)
                    .build();
        }
        return replaceAttempt(op, refusedAttempt)
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED)
                .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNSPECIFIED)
                .setFailureCode(diagnosticCode)
                .setFailureMessage(message)
                .setUpdatedAt(finishedAt)
                .build();
    }

    static Optional<ExternalLink> optionalCurrentLink(ExternalPublicationLedger ledger) {
        return ledger.hasCurrentLink() ? Optional.of(ledger.getCurrentLink()) : Optional.empty();
    }

    static String sanitizeMessage(String raw) {
        if (raw == null || raw.isBlank()) {
            return "External provider failure";
        }
        StringBuilder clean = new StringBuilder(Math.min(raw.length(), MAX_DIAGNOSTIC_LEN));
        for (int i = 0; i < raw.length() && clean.length() < MAX_DIAGNOSTIC_LEN; i++) {
            char ch = raw.charAt(i);
            if (ch == '\0' || ch == '\r' || ch == '\n') {
                clean.append(' ');
            } else {
                clean.append(ch);
            }
        }
        String result = clean.toString().trim();
        if (result.isEmpty()) {
            return "External provider failure";
        }
        if (ExternalPublicationCoordinates.containsCredentialMaterial(raw)) {
            // Providers and transports echo requests into their errors. The ledger is read by
            // everyone with access to the source, so a message that reads as carrying a
            // credential is not stored at all; the diagnostic code beside it still is.
            return WITHHELD_DIAGNOSTIC;
        }
        return result;
    }

    static String truncateTitle(String docId) {
        return docId.length() <= MAX_TITLE_DOC_ID_LEN
                ? docId
                : docId.substring(0, MAX_TITLE_DOC_ID_LEN);
    }

    static String truncateOpId(String opId) {
        if (opId.length() <= MAX_SAVE_OP_ID_LEN) {
            return opId;
        }
        return opId.substring(0, TRUNCATED_OP_ID_PREFIX_LEN)
                + ":"
                + sha256Hex(opId.getBytes(StandardCharsets.UTF_8));
    }

    static String sha256Hex(byte[] bytes) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    static Timestamp timestamp(Instant instant) {
        return Timestamp.newBuilder()
                .setSeconds(instant.getEpochSecond())
                .setNanos(instant.getNano())
                .build();
    }
}
