package ai.protomolt.proto.repo.accession.external;

import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.anotherSendIsUnresolved;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.findOperation;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.isTerminalOutcome;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.replaceAttempt;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.replaceOperation;

import ai.protomolt.proto.repo.external.v1.ExternalAttemptTrigger;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAttempt;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationIntent;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import com.google.protobuf.Timestamp;
import java.util.Objects;

/**
 * Pure ledger state transitions applying verified provider settlement evidence onto recorded
 * operations, active links, and retained historical link projections.
 */
final class ExternalProjectionSettlement {

    private static final String DEFAULT_REJECTION_CODE = "PROVIDER_REJECTED";
    private static final String REJECTION_MESSAGE = "Provider rejected external operation";

    private ExternalProjectionSettlement() {
    }

    /** Attempt metadata attached to a verified provider settlement outcome. */
    record VerifiedSettlement(
            int attemptNumber,
            ExternalAttemptTrigger trigger,
            Timestamp startedAt,
            Timestamp finishedAt,
            boolean appendNewAttempt) {

        VerifiedSettlement {
            Objects.requireNonNull(trigger, "trigger");
            Objects.requireNonNull(startedAt, "startedAt");
            Objects.requireNonNull(finishedAt, "finishedAt");
        }
    }

    static ExternalPublicationLedger settleAcceptedOnly(
            ExternalPublicationLedger current,
            ExternalPublicationOperationRecord op,
            VerifiedSettlement settlement,
            ExternalProviderEvidence evidence) {
        ExternalPublicationAttempt attempt = ExternalPublicationAttempt.newBuilder()
                .setAttemptNumber(settlement.attemptNumber())
                .setTrigger(settlement.trigger())
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING)
                .setPendingPhase(
                        ExternalPendingPhase.EXTERNAL_PENDING_PHASE_ACCEPTED_AWAITING_PUBLICATION)
                .setStartedAt(settlement.startedAt())
                .setFinishedAt(settlement.finishedAt())
                .setEvidence(evidence)
                .build();
        ExternalPublicationOperationRecord.Builder opBuilder = settlement.appendNewAttempt()
                ? op.toBuilder().addAttempts(attempt)
                : replaceAttempt(op, attempt);
        ExternalPublicationOperationRecord updatedOp = opBuilder
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING)
                .setPendingPhase(
                        ExternalPendingPhase.EXTERNAL_PENDING_PHASE_ACCEPTED_AWAITING_PUBLICATION)
                .setUpdatedAt(settlement.finishedAt())
                .build();
        return replaceOperation(current, updatedOp);
    }

    static ExternalPublicationLedger settleRejected(
            ExternalPublicationLedger current,
            ExternalPublicationOperationRecord op,
            VerifiedSettlement settlement,
            ExternalProviderEvidence evidence) {
        String code = evidence.hasDiagnosticCode()
                ? evidence.getDiagnosticCode()
                : DEFAULT_REJECTION_CODE;
        ExternalPublicationAttempt attempt = ExternalPublicationAttempt.newBuilder()
                .setAttemptNumber(settlement.attemptNumber())
                .setTrigger(settlement.trigger())
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED)
                .setStartedAt(settlement.startedAt())
                .setFinishedAt(settlement.finishedAt())
                .setDiagnosticCode(code)
                .setDiagnosticMessage(REJECTION_MESSAGE)
                .setEvidence(evidence)
                .build();
        ExternalPublicationOperationRecord.Builder opBuilder = settlement.appendNewAttempt()
                ? op.toBuilder().addAttempts(attempt)
                : replaceAttempt(op, attempt);
        ExternalPublicationOperationRecord updatedOp = opBuilder
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED)
                .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNSPECIFIED)
                // A rejection of a send settles that send. An earlier send whose outcome was
                // never learned may still have committed; a status query answers for the
                // operation as a whole.
                .setProviderMayHoldObject(op.getIntent().getAction()
                                == ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH
                        && settlement.trigger()
                                != ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_RECONCILIATION
                        && anotherSendIsUnresolved(op, settlement.attemptNumber()))
                .setFailureCode(code)
                .setFailureMessage(REJECTION_MESSAGE)
                .setUpdatedAt(settlement.finishedAt())
                .build();
        return replaceOperation(current, updatedOp);
    }

    static ExternalPublicationLedger settleDeletionAccepted(
            ExternalPublicationLedger current,
            ExternalPublicationOperationRecord op,
            VerifiedSettlement settlement,
            ExternalProviderEvidence evidence) {
        ExternalPublicationAttempt attempt = ExternalPublicationAttempt.newBuilder()
                .setAttemptNumber(settlement.attemptNumber())
                .setTrigger(settlement.trigger())
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING)
                .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DELETION_IN_FLIGHT)
                .setStartedAt(settlement.startedAt())
                .setFinishedAt(settlement.finishedAt())
                .setEvidence(evidence)
                .build();
        ExternalPublicationOperationRecord.Builder opBuilder = settlement.appendNewAttempt()
                ? op.toBuilder().addAttempts(attempt)
                : replaceAttempt(op, attempt);
        ExternalPublicationOperationRecord updatedOp = opBuilder
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING)
                .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DELETION_IN_FLIGHT)
                .setUpdatedAt(settlement.finishedAt())
                .build();
        return replaceOperation(current, updatedOp);
    }

    static ExternalPublicationLedger settleConfirmedPublication(
            ExternalPublicationLedger current,
            ExternalPublicationOperationRecord op,
            VerifiedSettlement settlement,
            ExternalProviderEvidence evidence) {
        ExternalPublicationIntent intent = op.getIntent();
        ExternalSystemBinding bindingSnapshot = op.getBindingSnapshot();
        ExternalPublicationAttempt confirmedAttempt = ExternalPublicationAttempt.newBuilder()
                .setAttemptNumber(settlement.attemptNumber())
                .setTrigger(settlement.trigger())
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED)
                .setStartedAt(settlement.startedAt())
                .setFinishedAt(settlement.finishedAt())
                .setEvidence(evidence)
                .build();
        ExternalPublicationOperationRecord.Builder opBuilder = settlement.appendNewAttempt()
                ? op.toBuilder().addAttempts(confirmedAttempt)
                : replaceAttempt(op, confirmedAttempt);
        ExternalPublicationOperationRecord confirmedOp = opBuilder
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED)
                .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNSPECIFIED)
                .setTerminalEvidence(evidence)
                .setUpdatedAt(settlement.finishedAt())
                .build();

        ExternalLink.Builder linkBuilder = buildConfirmedLink(op, settlement.finishedAt(), evidence);
        boolean sourceDeleted = current.getSourcePurged()
                || (current.hasTombstonedAtSourceRevision()
                        && intent.getSourceRevision() <= current.getTombstonedAtSourceRevision());
        // Only a confirmed newer projection supersedes this one. A newer publication that is
        // merely registered raises the fence but may still fail, and then this projection is
        // the one the provider serves.
        boolean superseded = isSupersededByCurrentLink(current, intent);

        ExternalPublicationLedger withOp = replaceOperation(current, confirmedOp);
        ExternalPublicationLedger.Builder ledgerBuilder = withOp.toBuilder();
        if (sourceDeleted) {
            // The provider published after the source was tombstoned or purged. The object is
            // live there and nothing has deleted it, so it is recorded as owed a deletion and
            // never as deleted: only verified deletion evidence for it does that.
            ExternalLink owedDeletion = linkBuilder
                    .setProjectionLifecycle(
                            ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETION_PENDING)
                    .build();
            if (current.hasCurrentLink()) {
                ledgerBuilder.addHistoricalLinks(owedDeletion);
            } else {
                ledgerBuilder.setCurrentLink(owedDeletion);
            }
            return ledgerBuilder.build();
        }
        if (superseded) {
            ledgerBuilder.addHistoricalLinks(linkBuilder
                    .setProjectionLifecycle(
                            ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_SUPERSEDED)
                    .setRetiredByOperationId(current.getCurrentLink().getConfirmedByOperationId())
                    .build());
            return ledgerBuilder.build();
        }

        if (current.hasCurrentLink()) {
            ExternalLink existingCurrent = current.getCurrentLink();
            ExternalProjectionLifecycle displacedLifecycle =
                    remainsPendingDeletionWhenDisplaced(
                            current, existingCurrent, bindingSnapshot, intent.getExternalObjectId())
                            ? ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETION_PENDING
                            : ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_SUPERSEDED;
            ExternalLink displaced = existingCurrent.toBuilder()
                    .setProjectionLifecycle(displacedLifecycle)
                    .setRetiredByOperationId(op.getOperationId())
                    .build();
            ledgerBuilder.addHistoricalLinks(displaced);
        }
        ledgerBuilder.setCurrentLink(linkBuilder
                .setProjectionLifecycle(
                        ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_ACTIVE)
                .build());
        ledgerBuilder.setHighestFencedSourceRevision(
                Math.max(current.getHighestFencedSourceRevision(), intent.getSourceRevision()));
        return ledgerBuilder.build();
    }

    private static ExternalLink.Builder buildConfirmedLink(
            ExternalPublicationOperationRecord op,
            Timestamp finishedAt,
            ExternalProviderEvidence evidence) {
        ExternalPublicationIntent intent = op.getIntent();
        ExternalSystemBinding bindingSnapshot = op.getBindingSnapshot();
        ExternalLink.Builder linkBuilder = ExternalLink.newBuilder()
                .setBindingId(bindingSnapshot.getBindingId())
                .setBindingRevision(bindingSnapshot.getBindingRevision())
                .setBindingSnapshot(bindingSnapshot)
                .setExternalObjectId(intent.getExternalObjectId())
                .setSourceAddress(intent.getSourceAddress())
                .setSourceRevision(intent.getSourceRevision())
                .setConfirmedByOperationId(op.getOperationId())
                .setConfirmationEvidence(evidence)
                .setConfirmedAt(finishedAt);
        if (evidence.hasExternalVersion()) {
            linkBuilder.setExternalVersion(evidence.getExternalVersion());
        }
        if (intent.hasProcessing()) {
            linkBuilder.setProcessing(intent.getProcessing());
        }
        if (evidence.hasManagedSearch()) {
            linkBuilder.setManagedSearch(evidence.getManagedSearch());
        }
        if (intent.hasDisplayUrl()) {
            linkBuilder.setDisplayUrl(intent.getDisplayUrl());
        }
        return linkBuilder;
    }

    private static boolean isSupersededByCurrentLink(
            ExternalPublicationLedger current, ExternalPublicationIntent intent) {
        if (!current.hasCurrentLink()) {
            return false;
        }
        ExternalLink currentLink = current.getCurrentLink();
        return currentLink.getSourceRevision() > intent.getSourceRevision()
                // The same source revision, published since under a newer binding
                // revision: the older binding's projection arrives late and does not
                // take its place.
                || (currentLink.getSourceRevision() == intent.getSourceRevision()
                        && currentLink.getBindingRevision() > intent.getBindingRevision());
    }

    private static boolean remainsPendingDeletionWhenDisplaced(
            ExternalPublicationLedger ledger,
            ExternalLink displacedCandidate,
            ExternalSystemBinding newBinding,
            String newExternalObjectId) {
        if (displacedCandidate.getProjectionLifecycle()
                != ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETION_PENDING) {
            return false;
        }
        boolean replacedInPlace = displacedCandidate.getExternalObjectId().equals(newExternalObjectId)
                && ExternalDeleteTargets.sameExternalTarget(
                        displacedCandidate.getBindingSnapshot(), newBinding);
        if (!replacedInPlace) {
            return true;
        }
        for (String deleteOpId : displacedCandidate.getDeletionClaimedByOperationIdsList()) {
            if (findOperation(ledger, deleteOpId)
                    .filter(claiming -> !isTerminalOutcome(claiming.getOutcome()))
                    .isPresent()) {
                return true;
            }
        }
        return false;
    }

    static ExternalPublicationLedger settleConfirmedDeletion(
            ExternalPublicationLedger current,
            ExternalPublicationOperationRecord op,
            VerifiedSettlement settlement,
            ExternalProviderEvidence evidence) {
        ExternalPublicationAttempt deletedAttempt = ExternalPublicationAttempt.newBuilder()
                .setAttemptNumber(settlement.attemptNumber())
                .setTrigger(settlement.trigger())
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED)
                .setStartedAt(settlement.startedAt())
                .setFinishedAt(settlement.finishedAt())
                .setEvidence(evidence)
                .build();
        ExternalPublicationOperationRecord.Builder opBuilder = settlement.appendNewAttempt()
                ? op.toBuilder().addAttempts(deletedAttempt)
                : replaceAttempt(op, deletedAttempt);
        ExternalPublicationOperationRecord deletedOp = opBuilder
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED)
                .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNSPECIFIED)
                .setTerminalEvidence(evidence)
                .setUpdatedAt(settlement.finishedAt())
                .build();

        ExternalPublicationLedger withOp = replaceOperation(current, deletedOp);
        return retireDeletedProjection(withOp, deletedOp, evidence);
    }

    /**
     * Marks as deleted every projection the deletion claimed and the evidence covers: the
     * current link and any historical link of the deleted object at the same place in the
     * external system. Late publications can leave several such links owed a deletion, and one
     * verified deletion of the object settles them all. Links the deletion did not claim stay
     * as they were, because its evidence says nothing about them.
     */
    private static ExternalPublicationLedger retireDeletedProjection(
            ExternalPublicationLedger ledger,
            ExternalPublicationOperationRecord deletedOp,
            ExternalProviderEvidence evidence) {
        ExternalPublicationLedger.Builder next = ledger.toBuilder();
        for (int i = 0; i < ledger.getHistoricalLinksCount(); i++) {
            ExternalLink historical = ledger.getHistoricalLinks(i);
            if (historical.getProjectionLifecycle()
                            != ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETED
                    && isDeletionTarget(historical, deletedOp)) {
                next.setHistoricalLinks(i, retired(historical, deletedOp, evidence));
            }
        }
        if (ledger.hasCurrentLink() && isDeletionTarget(ledger.getCurrentLink(), deletedOp)) {
            next.clearCurrentLink();
            next.addHistoricalLinks(retired(ledger.getCurrentLink(), deletedOp, evidence));
        }
        return next.build();
    }

    private static boolean isDeletionTarget(
            ExternalLink link, ExternalPublicationOperationRecord deletedOp) {
        ExternalPublicationIntent deletion = deletedOp.getIntent();
        // A tombstone deletion removes what was published up to that tombstone. Anything
        // published for a later revision came after it and is not what it deleted. A purge
        // deletion (source revision 0) is for every revision.
        boolean publishedBeforeDeletion = deletion.getSourceRevision() == 0L
                || link.getSourceRevision() <= deletion.getSourceRevision();
        // Source revisions and clocks do not order what the provider did. The deletion named
        // itself on the links that were on record when it was sent; a link without that name
        // was recorded later and may be a publication the provider ran after the deletion.
        boolean recordedBeforeDeletionWasSent =
                link.getDeletionClaimedByOperationIdsList().contains(deletedOp.getOperationId());
        return publishedBeforeDeletion
                && recordedBeforeDeletionWasSent
                && link.getExternalObjectId().equals(deletion.getExternalObjectId())
                // The same place in the external system, whatever the binding revision number.
                && ExternalDeleteTargets.sameExternalTarget(
                        link.getBindingSnapshot(), deletedOp.getBindingSnapshot());
    }

    private static ExternalLink retired(
            ExternalLink link,
            ExternalPublicationOperationRecord deletedOp,
            ExternalProviderEvidence evidence) {
        return link.toBuilder()
                .setProjectionLifecycle(
                        ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETED)
                .setRetiredByOperationId(deletedOp.getOperationId())
                .setDeletionEvidence(evidence)
                .build();
    }
}
