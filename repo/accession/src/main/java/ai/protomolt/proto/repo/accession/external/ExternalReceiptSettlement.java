package ai.protomolt.proto.repo.accession.external;

import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.attemptStartedAt;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.attemptTrigger;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.findOperation;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.isTerminalOutcome;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.optionalCurrentLink;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.replaceAttempt;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.replaceOperation;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.sanitizeMessage;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.sha256Hex;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.timestamp;

import ai.protomolt.proto.repo.accession.external.ExternalProjectionSettlement.VerifiedSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalAttemptTrigger;
import ai.protomolt.proto.repo.external.v1.ExternalEndpointSummary;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalProviderSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAttempt;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Verifies a provider receipt against recorded operation intent and outbound credentials,
 * commits the settled transition onto the ledger via {@link ExternalProjectionSettlement},
 * and executes the {@code PURGE_WITH_SOURCE} ledger purge once nothing remains outstanding.
 */
final class ExternalReceiptSettlement {

    private static final String PURGE_REASON =
            "PURGE_WITH_SOURCE retention policy after external deletion settled";
    private static final int MAX_PURGE_ID_LEN = 200;

    /** Ledger target, retained access policy, and expected dispatch identity for receipt settlement. */
    record ReceiptContext(
            ExternalLedgerStore.LedgerTarget target,
            LedgerAccess retainedSecurity,
            String operationId,
            String expectedIntentSha256,
            ExternalProviderGateway.OutboundAuthContext outboundAuth) {

        ReceiptContext {
            Objects.requireNonNull(target, "target");
            Objects.requireNonNull(retainedSecurity, "retainedSecurity");
            Objects.requireNonNull(operationId, "operationId");
            Objects.requireNonNull(expectedIntentSha256, "expectedIntentSha256");
            Objects.requireNonNull(outboundAuth, "outboundAuth");
        }
    }

    /** Attempt number, optional explicit trigger (for status reconciliation), and fallback start timestamp. */
    record AttemptTiming(
            int attemptNumber,
            ExternalAttemptTrigger explicitTrigger,
            Timestamp fallbackStartedAt) {

        AttemptTiming {
            Objects.requireNonNull(fallbackStartedAt, "fallbackStartedAt");
        }
    }

    private final DocumentServiceGrpc.DocumentServiceBlockingStub documents;
    private final ExternalLedgerStore ledgers;
    private final ExternalProviderVerifier verifier;
    private final Clock clock;

    ExternalReceiptSettlement(
            DocumentServiceGrpc.DocumentServiceBlockingStub documents,
            ExternalLedgerStore ledgers,
            ExternalProviderVerifier verifier,
            Clock clock) {
        this.documents = documents;
        this.ledgers = ledgers;
        this.verifier = verifier;
        this.clock = clock;
    }

    ExternalPublicationCoordinator.OperationResult applyProviderReceipt(
            ReceiptContext context,
            AttemptTiming timing,
            ExternalProviderEvidence evidence) {
        Timestamp finishedAt = timestamp(clock.instant());
        ExternalPublicationOperationRecord recorded = requireRecordedOperation(
                context.target(), context.operationId(), context.expectedIntentSha256());
        try {
            verifier.verifyRecordedEvidence(evidence, recorded, context.outboundAuth());
        } catch (ExternalProviderVerifier.ProviderVerificationException invalidEvidence) {
            return recordVerificationFailure(context, timing, finishedAt, invalidEvidence);
        }

        ExternalPublicationLedger settledLedger = ledgers.updateLedgerWithCas(
                context.target(),
                context.retainedSecurity(),
                "ext-settle:" + context.operationId() + ":" + timing.attemptNumber() + ":" + UUID.randomUUID(),
                current -> settleVerifiedEvidence(
                        current, context.operationId(), timing, finishedAt, evidence));

        ExternalPublicationOperationRecord finalOp =
                requireOperationInLedger(settledLedger, context.operationId());
        boolean purged = maybePurgeLedgerIfEligible(
                context.target().ledgerAddress(), settledLedger);
        return new ExternalPublicationCoordinator.OperationResult(
                finalOp,
                purged ? Optional.empty() : optionalCurrentLink(settledLedger),
                false,
                purged);
    }

    private ExternalPublicationOperationRecord requireRecordedOperation(
            ExternalLedgerStore.LedgerTarget target,
            String operationId,
            String expectedIntentSha256) {
        ExternalPublicationLedger ledger =
                ledgers.loadOptionalLedger(target.ledgerAddress(), target.sourceAddress())
                        .map(ExternalLedgerStore.LoadedLedger::ledger)
                        .orElseThrow(() -> missingRecordedOperation(operationId));
        ExternalPublicationOperationRecord recorded =
                requireOperationInLedger(ledger, operationId);
        if (!recorded.getIntentSha256().equals(expectedIntentSha256)) {
            throw Status.DATA_LOSS
                    .withDescription("Recorded operation '" + operationId
                            + "' intent digest diverged from in-flight operation")
                    .asRuntimeException();
        }
        return recorded;
    }

    private static ExternalPublicationOperationRecord requireOperationInLedger(
            ExternalPublicationLedger ledger, String operationId) {
        return findOperation(ledger, operationId)
                .orElseThrow(() -> missingRecordedOperation(operationId));
    }

    private static StatusRuntimeException missingRecordedOperation(String operationId) {
        return Status.FAILED_PRECONDITION
                .withDescription("Operation '" + operationId
                        + "' is no longer recorded on the external publication ledger")
                .asRuntimeException();
    }

    private ExternalPublicationCoordinator.OperationResult recordVerificationFailure(
            ReceiptContext context,
            AttemptTiming timing,
            Timestamp finishedAt,
            ExternalProviderVerifier.ProviderVerificationException invalidEvidence) {
        ExternalPublicationLedger failedLedger = ledgers.updateLedgerWithCas(
                context.target(),
                context.retainedSecurity(),
                "ext-verify-fail:" + context.operationId() + ":" + timing.attemptNumber() + ":" + UUID.randomUUID(),
                current -> {
                    ExternalPublicationOperationRecord op =
                            requireOperationInLedger(current, context.operationId());
                    if (isTerminalOutcome(op.getOutcome())) {
                        return current;
                    }
                    ExternalAttemptTrigger trigger = timing.explicitTrigger() != null
                            ? timing.explicitTrigger()
                            : attemptTrigger(op, timing.attemptNumber());
                    Timestamp startedAt = timing.explicitTrigger() != null
                            ? timing.fallbackStartedAt()
                            : attemptStartedAt(op, timing.attemptNumber());
                    ExternalPublicationAttempt failedAttempt = ExternalPublicationAttempt.newBuilder()
                            .setAttemptNumber(timing.attemptNumber())
                            .setTrigger(trigger)
                            .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED)
                            .setStartedAt(startedAt)
                            .setFinishedAt(finishedAt)
                            .setDiagnosticCode(invalidEvidence.diagnosticCode())
                            .setDiagnosticMessage(sanitizeMessage(invalidEvidence.getMessage()))
                            .build();
                    ExternalPublicationOperationRecord.Builder opBuilder =
                            timing.explicitTrigger() != null
                                    ? op.toBuilder().addAttempts(failedAttempt)
                                    : replaceAttempt(op, failedAttempt);
                    ExternalPublicationOperationRecord updatedOp = opBuilder
                            .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED)
                            .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNSPECIFIED)
                            .setProviderMayHoldObject(op.getIntent().getAction()
                                    == ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH)
                            .setFailureCode(invalidEvidence.diagnosticCode())
                            .setFailureMessage(sanitizeMessage(invalidEvidence.getMessage()))
                            .setUpdatedAt(finishedAt)
                            .build();
                    return replaceOperation(current, updatedOp);
                });
        return new ExternalPublicationCoordinator.OperationResult(
                requireOperationInLedger(failedLedger, context.operationId()),
                optionalCurrentLink(failedLedger),
                false,
                false);
    }

    private static ExternalPublicationLedger settleVerifiedEvidence(
            ExternalPublicationLedger current,
            String operationId,
            AttemptTiming timing,
            Timestamp finishedAt,
            ExternalProviderEvidence evidence) {
        ExternalPublicationOperationRecord op = requireOperationInLedger(current, operationId);
        if (isTerminalOutcome(op.getOutcome())) {
            return current;
        }
        ExternalAttemptTrigger trigger = timing.explicitTrigger() != null
                ? timing.explicitTrigger()
                : attemptTrigger(op, timing.attemptNumber());
        Timestamp startedAt = timing.explicitTrigger() != null
                ? timing.fallbackStartedAt()
                : attemptStartedAt(op, timing.attemptNumber());
        ExternalProviderSettlement settlement = evidence.getSettlement();
        boolean settles = settlement == ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED
                || settlement == ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_REJECTED
                || settlement == ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_DELETED;
        if (timing.explicitTrigger() != null && !settles
                && !ExternalLedgerCapacity.hasRoomForUnsettledAttempt(op)) {
            return current;
        }
        VerifiedSettlement verified = new VerifiedSettlement(
                timing.attemptNumber(),
                trigger,
                startedAt,
                finishedAt,
                timing.explicitTrigger() != null);
        return switch (settlement) {
            case EXTERNAL_PROVIDER_SETTLEMENT_ACCEPTED_ONLY ->
                    ExternalProjectionSettlement.settleAcceptedOnly(current, op, verified, evidence);
            case EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED ->
                    ExternalProjectionSettlement.settleConfirmedPublication(current, op, verified, evidence);
            case EXTERNAL_PROVIDER_SETTLEMENT_REJECTED ->
                    ExternalProjectionSettlement.settleRejected(current, op, verified, evidence);
            case EXTERNAL_PROVIDER_SETTLEMENT_DELETION_ACCEPTED ->
                    ExternalProjectionSettlement.settleDeletionAccepted(current, op, verified, evidence);
            case EXTERNAL_PROVIDER_SETTLEMENT_DELETED ->
                    ExternalProjectionSettlement.settleConfirmedDeletion(current, op, verified, evidence);
            case EXTERNAL_PROVIDER_SETTLEMENT_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalStateException("Unexpected settlement: " + settlement);
        };
    }

    /**
     * True when the ledger records nothing still owed: no operation is pending, and every
     * external object any link names has verified deletion evidence.
     */
    static boolean nothingOutstanding(ExternalPublicationLedger ledger) {
        for (int i = 0; i < ledger.getOperationsCount(); i++) {
            if (!isTerminalOutcome(ledger.getOperations(i).getOutcome())
                    || ExternalLedgerCapacity.publicationMayHoldObject(ledger, i)) {
                return false;
            }
        }
        if (ledger.hasCurrentLink()) {
            return false;
        }
        Map<ObjectKey, Long> deletedUpTo = new HashMap<>();
        for (ExternalLink link : ledger.getHistoricalLinksList()) {
            if (link.getProjectionLifecycle()
                    == ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETED) {
                deletedUpTo.merge(objectKey(link), link.getSourceRevision(), Math::max);
            }
        }
        for (ExternalLink link : ledger.getHistoricalLinksList()) {
            switch (link.getProjectionLifecycle()) {
                case EXTERNAL_PROJECTION_LIFECYCLE_DELETED -> {
                    // Settled.
                }
                case EXTERNAL_PROJECTION_LIFECYCLE_SUPERSEDED -> {
                    Long covered = deletedUpTo.get(objectKey(link));
                    if (covered == null || covered < link.getSourceRevision()) {
                        return false;
                    }
                }
                default -> {
                    return false;
                }
            }
        }
        return true;
    }

    private record ObjectKey(
            String provider,
            String dataset,
            String namespace,
            ExternalEndpointSummary endpoint,
            String externalObjectId) {
    }

    private static ObjectKey objectKey(ExternalLink link) {
        ExternalSystemBinding target = link.getBindingSnapshot();
        return new ObjectKey(
                target.getProvider(),
                target.getDataset(),
                target.getNamespace(),
                target.getEndpointSummary(),
                link.getExternalObjectId());
    }

    /**
     * Purges the ledger with its source when the source is purged, every operation on it was
     * recorded under {@code PURGE_WITH_SOURCE}, and nothing is outstanding.
     *
     * @return true when the ledger document is purged
     */
    boolean maybePurgeLedgerIfEligible(
            NodeAddress ledgerAddr, ExternalPublicationLedger ledger) {
        if (!ledger.getSourcePurged()) {
            return false;
        }
        ExternalPublicationLedger marked = ledger;
        if (!ledger.hasPurgeWithSourceStartedAt()) {
            if (!eligibleForPurgeWithSource(ledger)) {
                return false;
            }
            Timestamp startedAt = timestamp(clock.instant());
            ExternalLedgerStore.LedgerTarget targetSlot = new ExternalLedgerStore.LedgerTarget(
                    ledgerAddr, ledger.getSourceAddress(), ledger.getBindingId());
            try {
                marked = ledgers.updateLedgerWithCas(
                        targetSlot,
                        LedgerAccess.keep(),
                        "ext-ledger-purge-mark:" + ledger.getLastPurgeId() + ":" + UUID.randomUUID(),
                        current -> current.hasPurgeWithSourceStartedAt() || !eligibleForPurgeWithSource(current)
                                ? current
                                : current.toBuilder().setPurgeWithSourceStartedAt(startedAt).build());
            } catch (StatusRuntimeException markRefused) {
                if (markRefused.getStatus().getCode() == Status.Code.PERMISSION_DENIED) {
                    return false;
                }
                throw markRefused;
            }
            if (!marked.getSourcePurged()) {
                return true;
            }
            if (!marked.hasPurgeWithSourceStartedAt()) {
                return false;
            }
        }
        String purgeKey = "ext-ledger-purge:" + marked.getBindingId() + ":" + marked.getLastPurgeId();
        if (purgeKey.length() > MAX_PURGE_ID_LEN) {
            purgeKey = "ext-ledger-purge:" + sha256Hex(purgeKey.getBytes(StandardCharsets.UTF_8));
        }
        try {
            documents.purgeDocument(PurgeDocumentRequest.newBuilder()
                    .setPurgeId(purgeKey)
                    .setAddress(ledgerAddr)
                    .setReason(PURGE_REASON)
                    .build());
            return true;
        } catch (StatusRuntimeException purgeFailure) {
            Status.Code code = purgeFailure.getStatus().getCode();
            if (code == Status.Code.NOT_FOUND) {
                return true;
            }
            if (code == Status.Code.PERMISSION_DENIED) {
                return false;
            }
            throw purgeFailure;
        }
    }

    static boolean eligibleForPurgeWithSource(ExternalPublicationLedger ledger) {
        if (!ledger.getSourcePurged() || ledger.getOperationsCount() == 0) {
            return false;
        }
        for (ExternalPublicationOperationRecord operation : ledger.getOperationsList()) {
            if (operation.getBindingSnapshot().getRetentionPolicy()
                    != ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_PURGE_WITH_SOURCE) {
                return false;
            }
        }
        return nothingOutstanding(ledger);
    }
}
