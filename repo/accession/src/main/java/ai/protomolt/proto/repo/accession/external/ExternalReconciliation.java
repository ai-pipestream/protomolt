package ai.protomolt.proto.repo.accession.external;

import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.findOperation;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.isTerminalOutcome;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.optionalCurrentLink;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.sanitizeMessage;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.timestamp;

import ai.protomolt.proto.repo.external.v1.ExternalAttemptTrigger;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAttempt;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.v1.NodeAddress;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;

/**
 * Reconciles pending or confirmed external-publication operations against the provider's
 * read-only status endpoint without re-executing mutating writes, and delegates serving-visibility
 * refresh when requested on confirmed current projections.
 */
final class ExternalReconciliation {

    /** Shared collaborators required for operation status reconciliation. */
    record Collaborators(
            ExternalLedgerStore ledgers,
            ExternalSourceAccess sources,
            ExternalReceiptSettlement settlement,
            ExternalServingObservation serving,
            ExternalBindingStore bindingStore) {

        Collaborators {
            Objects.requireNonNull(ledgers, "ledgers");
            Objects.requireNonNull(sources, "sources");
            Objects.requireNonNull(settlement, "settlement");
            Objects.requireNonNull(serving, "serving");
            Objects.requireNonNull(bindingStore, "bindingStore");
        }
    }

    private record UnsettledStatusOutcome(
            int attemptNumber,
            Timestamp startedAt,
            Timestamp finishedAt,
            String diagnosticCode,
            String diagnosticMessage) {
    }

    private final ExternalLedgerStore ledgers;
    private final ExternalSourceAccess sources;
    private final ExternalReceiptSettlement settlement;
    private final ExternalServingObservation serving;
    private final ExternalBindingStore bindingStore;
    private final ExternalProviderGateway gateway;
    private final Clock clock;

    ExternalReconciliation(
            Collaborators collaborators,
            ExternalProviderGateway gateway,
            Clock clock) {
        Objects.requireNonNull(collaborators, "collaborators");
        this.ledgers = collaborators.ledgers();
        this.sources = collaborators.sources();
        this.settlement = collaborators.settlement();
        this.serving = collaborators.serving();
        this.bindingStore = collaborators.bindingStore();
        this.gateway = Objects.requireNonNull(gateway, "gateway");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    ExternalPublicationCoordinator.OperationResult reconcileOperation(
            NodeAddress sourceAddress,
            String bindingId,
            String operationId,
            boolean includeServingObservation) {
        ExternalPublicationCoordinates.requireSourceAddress(sourceAddress);
        ExternalPublicationCoordinates.requireBindingId(bindingId);
        ExternalPublicationCoordinates.requireNonBlankCoordinate(operationId, "operationId");

        sources.authorizeReadOrReconcile(sourceAddress, bindingId);
        ExternalLedgerStore.LedgerTarget targetSlot =
                ExternalLedgerStore.LedgerTarget.of(sourceAddress, bindingId);
        ExternalLedgerStore.LoadedLedger loaded =
                ledgers.loadOptionalLedger(targetSlot.ledgerAddress(), sourceAddress)
                        .orElseThrow(() -> Status.NOT_FOUND
                                .withDescription("No external publication ledger for source document")
                                .asRuntimeException());
        ExternalPublicationLedger ledger = loaded.ledger();
        ExternalPublicationOperationRecord op = findOperation(ledger, operationId)
                .orElseThrow(() -> Status.NOT_FOUND
                        .withDescription("External publication operation not found: " + operationId)
                        .asRuntimeException());

        if (isTerminalOutcome(op.getOutcome())) {
            if (includeServingObservation
                    && op.getOutcome() == ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED
                    && ledger.hasCurrentLink()
                    && ledger.getCurrentLink().getConfirmedByOperationId().equals(operationId)) {
                LedgerAccess writeSecurity = sources.requireWriteForReconcile(sourceAddress, loaded);
                return serving.refreshServingObservation(
                        targetSlot.ledgerAddress(), writeSecurity, ledger, op);
            }
            boolean purged = settlement.maybePurgeLedgerIfEligible(
                    targetSlot.ledgerAddress(), ledger);
            return new ExternalPublicationCoordinator.OperationResult(
                    op, purged ? Optional.empty() : optionalCurrentLink(ledger), true, purged);
        }

        LedgerAccess writeSecurity = sources.requireWriteForReconcile(sourceAddress, loaded);
        return reconcilePendingOperation(targetSlot, writeSecurity, op, includeServingObservation);
    }

    private ExternalPublicationCoordinator.OperationResult reconcilePendingOperation(
            ExternalLedgerStore.LedgerTarget targetSlot,
            LedgerAccess writeSecurity,
            ExternalPublicationOperationRecord op,
            boolean includeServingObservation) {
        String operationId = op.getOperationId();
        ExternalProviderGateway.OutboundAuthContext outboundAuth =
                bindingStore.resolveOutboundAuth(op.getBindingSnapshot());
        // A status query carries the operation's intent and credentials; it goes only to the
        // endpoint the operation's binding snapshot recorded.
        ExternalDeletionRegistration.requireEndpointUnmoved(op.getBindingSnapshot(), outboundAuth);

        Timestamp startedAt = timestamp(clock.instant());
        int nextAttemptNumber = op.getAttemptsCount() + 1;
        ExternalProviderGateway.ProviderStatusResult statusResult =
                queryProviderStatus(operationId, op, outboundAuth, includeServingObservation);

        Timestamp finishedAt = timestamp(clock.instant());
        if (statusResult instanceof ExternalProviderGateway.ProviderStatusResult.Unavailable unavailable) {
            return appendUnsettledStatusAttempt(
                    targetSlot,
                    writeSecurity,
                    op,
                    new UnsettledStatusOutcome(
                            nextAttemptNumber,
                            startedAt,
                            finishedAt,
                            unavailable.diagnosticCode(),
                            unavailable.diagnosticMessage()));
        }
        if (statusResult instanceof ExternalProviderGateway.ProviderStatusResult.NoRecordedOutcome none) {
            return appendUnsettledStatusAttempt(
                    targetSlot,
                    writeSecurity,
                    op,
                    new UnsettledStatusOutcome(
                            nextAttemptNumber,
                            startedAt,
                            finishedAt,
                            "NO_PROVIDER_OUTCOME_YET",
                            none.diagnosticMessage()));
        }
        ExternalProviderEvidence evidence =
                ((ExternalProviderGateway.ProviderStatusResult.Receipt) statusResult).evidence();
        ExternalReceiptSettlement.ReceiptContext receiptContext =
                new ExternalReceiptSettlement.ReceiptContext(
                        targetSlot,
                        writeSecurity,
                        operationId,
                        op.getIntentSha256(),
                        outboundAuth);
        ExternalReceiptSettlement.AttemptTiming timing =
                new ExternalReceiptSettlement.AttemptTiming(
                        nextAttemptNumber,
                        ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_RECONCILIATION,
                        startedAt);
        return settlement.applyProviderReceipt(receiptContext, timing, evidence);
    }

    private ExternalProviderGateway.ProviderStatusResult queryProviderStatus(
            String operationId,
            ExternalPublicationOperationRecord op,
            ExternalProviderGateway.OutboundAuthContext outboundAuth,
            boolean includeServingObservation) {
        try {
            return gateway.queryStatus(new ExternalProviderGateway.ProviderStatusQuery(
                    operationId,
                    op.getIntentSha256(),
                    op.getIntent(),
                    outboundAuth,
                    includeServingObservation));
        } catch (StatusRuntimeException statusFailure) {
            Status.Code code = statusFailure.getStatus().getCode();
            if (code != Status.Code.UNAVAILABLE && code != Status.Code.DEADLINE_EXCEEDED) {
                throw statusFailure;
            }
            return new ExternalProviderGateway.ProviderStatusResult.Unavailable(
                    "STATUS_ENDPOINT_" + code.name(),
                    sanitizeMessage(statusFailure.getMessage()));
        }
    }

    private ExternalPublicationCoordinator.OperationResult appendUnsettledStatusAttempt(
            ExternalLedgerStore.LedgerTarget targetSlot,
            LedgerAccess writeSecurity,
            ExternalPublicationOperationRecord op,
            UnsettledStatusOutcome outcome) {
        ExternalPendingPhase phase =
                op.getOutcome() == ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING
                        ? ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DELETION_IN_FLIGHT
                        : ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNRESOLVED_LOST_REPLY;
        ExternalPublicationAttempt attempt = ExternalPublicationAttempt.newBuilder()
                .setAttemptNumber(outcome.attemptNumber())
                .setTrigger(ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_RECONCILIATION)
                .setOutcome(op.getOutcome())
                .setPendingPhase(phase)
                .setStartedAt(outcome.startedAt())
                .setFinishedAt(outcome.finishedAt())
                .setDiagnosticCode(outcome.diagnosticCode())
                .setDiagnosticMessage(sanitizeMessage(outcome.diagnosticMessage()))
                .build();
        ExternalPublicationLedger updated = ledgers.appendReconciliationAttemptOnly(
                targetSlot, writeSecurity, op.getOperationId(), attempt);
        ExternalPublicationOperationRecord updatedOp =
                findOperation(updated, op.getOperationId()).orElseThrow();
        return new ExternalPublicationCoordinator.OperationResult(
                updatedOp, optionalCurrentLink(updated), false, false);
    }
}
