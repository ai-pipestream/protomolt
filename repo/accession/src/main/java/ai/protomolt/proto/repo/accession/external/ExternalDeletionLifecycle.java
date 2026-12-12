package ai.protomolt.proto.repo.accession.external;

import static ai.protomolt.proto.repo.accession.external.ExternalDeleteTargets.ALL_REVISIONS;
import static ai.protomolt.proto.repo.accession.external.ExternalDeleteTargets.replayedTarget;
import static ai.protomolt.proto.repo.accession.external.ExternalDeleteTargets.resolveDeleteTarget;
import static ai.protomolt.proto.repo.accession.external.ExternalDeletionRegistration.latestPurgeDeletion;
import static ai.protomolt.proto.repo.accession.external.ExternalDeletionRegistration.registerDeletionAttempt;
import static ai.protomolt.proto.repo.accession.external.ExternalDeletionRegistration.requireEndpointUnmoved;
import static ai.protomolt.proto.repo.accession.external.ExternalDeletionRegistration.requireNoOtherPreparation;
import static ai.protomolt.proto.repo.accession.external.ExternalDeletionRegistration.requireNotPurgedUnderAnotherId;
import static ai.protomolt.proto.repo.accession.external.ExternalDeletionRegistration.requirePrepared;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.attemptStartedAt;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.attemptTrigger;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.findOperation;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.isTerminalOutcome;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.optionalCurrentLink;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.replaceAttempt;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.replaceOperation;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.sanitizeMessage;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.timestamp;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.withRefusedAttempt;

import ai.protomolt.proto.repo.accession.external.ExternalDeletionRegistration.DeletionAttemptSpec;
import ai.protomolt.proto.repo.accession.external.ExternalDeletionRegistration.DeletionFence;
import ai.protomolt.proto.repo.accession.external.ExternalDeletionRegistration.DeletionRegistration;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAttempt;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationIntent;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalPurgePreparation;
import ai.protomolt.proto.repo.v1.NodeAddress;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Deletes the external projection of a tombstoned or purged source: resolves the delete
 * target, fences delayed publications, records the deletion attempt, calls the provider,
 * and hands the receipt to {@link ExternalReceiptSettlement}.
 */
final class ExternalDeletionLifecycle {

    /** Shared collaborators required by the deletion lifecycle. */
    record Collaborators(
            ExternalLedgerStore ledgers,
            ExternalSourceAccess sources,
            ExternalReceiptSettlement settlement,
            ExternalBindingStore bindingStore,
            ExternalProviderGateway gateway) {

        Collaborators {
            Objects.requireNonNull(ledgers, "ledgers");
            Objects.requireNonNull(sources, "sources");
            Objects.requireNonNull(settlement, "settlement");
            Objects.requireNonNull(bindingStore, "bindingStore");
            Objects.requireNonNull(gateway, "gateway");
        }
    }

    private final ExternalLedgerStore ledgers;
    private final ExternalSourceAccess sources;
    private final ExternalReceiptSettlement settlement;
    private final ExternalBindingStore bindingStore;
    private final ExternalProviderGateway gateway;
    private final Clock clock;

    ExternalDeletionLifecycle(Collaborators collaborators, Clock clock) {
        Objects.requireNonNull(collaborators, "collaborators");
        this.ledgers = collaborators.ledgers();
        this.sources = collaborators.sources();
        this.settlement = collaborators.settlement();
        this.bindingStore = collaborators.bindingStore();
        this.gateway = collaborators.gateway();
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    ExternalPublicationCoordinator.OperationResult deleteForTombstone(
            ExternalPublicationCoordinator.DeleteRequest request) {
        Objects.requireNonNull(request, "request");
        ExternalPublicationCoordinates.requireSourceAddress(request.sourceAddress());
        if (request.tombstoneRevision() <= 0L) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("tombstoneRevision must be > 0")
                    .asRuntimeException();
        }
        String accountId = request.sourceAddress().getAccountId();
        LedgerAccess retainedSecurity = sources.verifyTombstoneRevision(
                request.sourceAddress(), request.tombstoneRevision());

        ExternalLedgerStore.LedgerTarget targetSlot =
                ExternalLedgerStore.LedgerTarget.of(request.sourceAddress(), request.bindingId());
        Optional<ExternalLedgerStore.LoadedLedger> ledgerOpt =
                ledgers.loadOptionalLedger(targetSlot.ledgerAddress(), request.sourceAddress());

        ExternalDeleteTargets.ResolvedDeleteTarget target = replayedTarget(
                        ledgerOpt.map(ExternalLedgerStore.LoadedLedger::ledger),
                        request.operationId(), request.externalObjectId(), request.bindingRevision())
                .orElseGet(() -> resolveDeleteTarget(
                        request.bindingId(),
                        request.bindingRevision(),
                        request.externalObjectId(),
                        request.tombstoneRevision(),
                        ledgerOpt.map(ExternalLedgerStore.LoadedLedger::ledger)));

        ExternalPublicationIntent intent = ExternalPublicationIntent.newBuilder()
                .setEncodingVersion(1)
                .setAccountId(accountId)
                .setSourceAddress(request.sourceAddress())
                .setSourceRevision(request.tombstoneRevision())
                .setBindingId(request.bindingId())
                .setBindingRevision(target.binding().getBindingRevision())
                .setAction(ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_DELETE)
                .setExternalObjectId(target.externalObjectId())
                .build();
        String intentSha256 = intentDigest(intent);
        String operationId = (request.operationId() == null || request.operationId().isEmpty())
                ? ExternalOperationKeys.deriveOperationId(intent)
                : ExternalPublicationCoordinates.requireCallerKey(request.operationId(), "operationId");

        DeletionFence fence = new DeletionFence(
                Optional.of(request.tombstoneRevision()),
                Optional.empty(),
                timestamp(clock.instant()));
        DeletionAttemptSpec attemptSpec = new DeletionAttemptSpec(
                operationId, intentSha256, intent, target.binding(), fence);
        return executeDeleteLifecycle(targetSlot, retainedSecurity, attemptSpec);
    }

    /**
     * First step of a purge, made while the source still exists: copies the source's current
     * access rules onto the ledger and records the purge ID. Without it, a ledger kept after the
     * purge would answer to the rules of the last publication, including grants the source has
     * since revoked. Preparing again for the same purge ID copies the rules again.
     */
    ExternalPurgePreparation preparePurge(ExternalPublicationCoordinator.PreparePurgeRequest request) {
        Objects.requireNonNull(request, "request");
        ExternalPublicationCoordinates.requireSourceAddress(request.sourceAddress());
        ExternalPublicationCoordinates.requireBindingId(request.bindingId());
        ExternalPublicationCoordinates.requireCallerKey(request.purgeId(), "purgeId");

        ExternalLedgerStore.LedgerTarget targetSlot =
                ExternalLedgerStore.LedgerTarget.of(request.sourceAddress(), request.bindingId());
        ExternalSourceAccess.SourceAccessRules rules =
                sources.accessRulesBeforePurge(request.sourceAddress());
        ExternalPublicationLedger existing =
                ledgers.loadOptionalLedger(targetSlot.ledgerAddress(), request.sourceAddress())
                        .orElseThrow(() -> Status.FAILED_PRECONDITION
                                .withDescription("No external publication is recorded for this source under "
                                        + "binding '" + request.bindingId() + "'; there is nothing to prepare")
                                .asRuntimeException())
                        .ledger();
        requireNotPurgedUnderAnotherId(existing, request.purgeId());
        requireNoOtherPreparation(existing, request.purgeId());

        ExternalPurgePreparation preparation = ExternalPurgePreparation.newBuilder()
                .setPurgeId(request.purgeId())
                .setRulesFromSourceRevision(rules.sourceRevision())
                .setPreparedAt(timestamp(clock.instant()))
                .build();
        ExternalPublicationLedger updated = ledgers.updateLedgerWithCas(
                targetSlot,
                LedgerAccess.purgePreparation(rules.security()),
                "ext-purge-prep:" + request.purgeId() + ":" + UUID.randomUUID(),
                current -> {
                    requireNotPurgedUnderAnotherId(current, request.purgeId());
                    requireNoOtherPreparation(current, request.purgeId());
                    return current.toBuilder().setPurgePreparation(preparation).build();
                });
        return updated.getPurgePreparation();
    }

    /** The intent's digest; an intent that fails validation is the caller's error. */
    private static String intentDigest(ExternalPublicationIntent intent) {
        try {
            return ExternalOperationKeys.intentSha256(intent);
        } catch (IllegalArgumentException badIntent) {
            throw Status.INVALID_ARGUMENT
                    .withDescription(badIntent.getMessage())
                    .withCause(badIntent)
                    .asRuntimeException();
        }
    }

    ExternalPublicationCoordinator.OperationResult handlePurge(
            ExternalPublicationCoordinator.PurgeRequest request) {
        Objects.requireNonNull(request, "request");
        ExternalPublicationCoordinates.requireSourceAddress(request.sourceAddress());
        ExternalPublicationCoordinates.requireCallerKey(request.purgeId(), "purgeId");

        String accountId = request.sourceAddress().getAccountId();
        sources.requireSourcePurged(request.sourceAddress());

        ExternalLedgerStore.LedgerTarget targetSlot =
                ExternalLedgerStore.LedgerTarget.of(request.sourceAddress(), request.bindingId());
        Optional<ExternalLedgerStore.LoadedLedger> ledgerOpt =
                ledgers.loadOptionalLedger(targetSlot.ledgerAddress(), request.sourceAddress());
        if (ledgerOpt.isEmpty()) {
            // The source is gone and nothing was ever recorded for it under this binding:
            // there are no access rules to check the caller against and no object the
            // coordinator knows it published. Deleting whatever ID the caller names would be
            // an external deletion on their word alone.
            throw Status.FAILED_PRECONDITION
                    .withDescription("No external publication is recorded for this source under "
                            + "binding '" + request.bindingId() + "'; there is nothing to purge")
                    .asRuntimeException();
        }
        ExternalPublicationLedger existingLedger = ledgerOpt.get().ledger();
        requirePrepared(existingLedger, request.purgeId());
        Optional<ExternalPublicationCoordinator.OperationResult> readyForPurge =
                finishPurgeIfSettled(targetSlot.ledgerAddress(), existingLedger, request);
        if (readyForPurge.isPresent()) {
            return readyForPurge.get();
        }

        ExternalDeleteTargets.ResolvedDeleteTarget target = replayedTarget(
                        Optional.of(existingLedger),
                        request.operationId(), request.externalObjectId(), 0L)
                .orElseGet(() -> resolveDeleteTarget(
                        request.bindingId(),
                        0L,
                        request.externalObjectId(),
                        ALL_REVISIONS,
                        Optional.of(existingLedger)));

        ExternalPublicationIntent intent = ExternalPublicationIntent.newBuilder()
                .setEncodingVersion(1)
                .setAccountId(accountId)
                .setSourceAddress(request.sourceAddress())
                .setSourceRevision(0L)
                .setPurgeId(request.purgeId())
                .setBindingId(request.bindingId())
                .setBindingRevision(target.binding().getBindingRevision())
                .setAction(ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_DELETE)
                .setExternalObjectId(target.externalObjectId())
                .build();
        String intentSha256 = intentDigest(intent);
        String operationId = (request.operationId() == null || request.operationId().isEmpty())
                ? ExternalOperationKeys.deriveOperationId(intent)
                : ExternalPublicationCoordinates.requireCallerKey(request.operationId(), "operationId");

        DeletionFence fence = new DeletionFence(
                Optional.empty(),
                Optional.of(request.purgeId()),
                timestamp(clock.instant()));
        DeletionAttemptSpec attemptSpec = new DeletionAttemptSpec(
                operationId, intentSha256, intent, target.binding(), fence);
        return executeDeleteLifecycle(targetSlot, LedgerAccess.keep(), attemptSpec);
    }

    private Optional<ExternalPublicationCoordinator.OperationResult> finishPurgeIfSettled(
            NodeAddress ledgerAddr,
            ExternalPublicationLedger existingLedger,
            ExternalPublicationCoordinator.PurgeRequest request) {
        if (!existingLedger.hasPurgeWithSourceStartedAt()
                && !(existingLedger.getSourcePurged()
                        && ExternalReceiptSettlement.nothingOutstanding(existingLedger))) {
            return Optional.empty();
        }
        String requestedOpId = request.operationId();
        String requestedObjectId = request.externalObjectId();
        boolean hasOpId = requestedOpId != null && !requestedOpId.isEmpty();
        boolean hasObjectId = requestedObjectId != null && !requestedObjectId.isEmpty();
        Optional<ExternalPublicationOperationRecord> matched;
        if (hasOpId) {
            matched = findOperation(existingLedger, requestedOpId)
                    .filter(op -> op.getIntent().getAction()
                                    == ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_DELETE
                            && request.purgeId().equals(op.getIntent().getPurgeId()));
            if (matched.isPresent() && hasObjectId
                    && !matched.get().getIntent().getExternalObjectId().equals(requestedObjectId)) {
                throw Status.ALREADY_EXISTS
                        .withDescription("Operation '" + requestedOpId
                                + "' deleted another external object")
                        .asRuntimeException();
            }
        } else {
            matched = latestPurgeDeletion(
                    existingLedger, request.purgeId(), hasObjectId ? requestedObjectId : null);
        }
        return matched.filter(op -> isTerminalOutcome(op.getOutcome())).map(op -> {
            boolean purged = settlement.maybePurgeLedgerIfEligible(ledgerAddr, existingLedger);
            return new ExternalPublicationCoordinator.OperationResult(
                    op,
                    purged ? Optional.empty() : optionalCurrentLink(existingLedger),
                    true,
                    purged);
        });
    }

    private ExternalPublicationCoordinator.OperationResult executeDeleteLifecycle(
            ExternalLedgerStore.LedgerTarget targetSlot,
            LedgerAccess retainedSecurity,
            DeletionAttemptSpec spec) {
        Optional<ExternalPublicationCoordinator.OperationResult> replay =
                checkPriorOperationOrAuthorizePurge(targetSlot, retainedSecurity, spec);
        if (replay.isPresent()) {
            return replay.get();
        }

        ExternalProviderGateway.OutboundAuthContext outboundAuth =
                bindingStore.resolveOutboundAuth(spec.bindingSnapshot());
        requireEndpointUnmoved(spec.bindingSnapshot(), outboundAuth);
        Timestamp startedAt = timestamp(clock.instant());
        DeletionAttemptSpec timedSpec = new DeletionAttemptSpec(
                spec.operationId(),
                spec.intentSha256(),
                spec.intent(),
                spec.bindingSnapshot(),
                new DeletionFence(
                        spec.fence().tombstoneRevision(),
                        spec.fence().purgeId(),
                        startedAt));

        final int[] attemptHolder = new int[] {1};
        ExternalPublicationLedger preDeleteLedger = ledgers.updateLedgerWithCas(
                targetSlot,
                retainedSecurity,
                "ext-del-pre:" + timedSpec.operationId() + ":" + UUID.randomUUID(),
                current -> {
                    DeletionRegistration registration = registerDeletionAttempt(current, timedSpec);
                    attemptHolder[0] = registration.attemptNumber();
                    ExternalPublicationOperationRecord registered =
                            findOperation(registration.ledger(), timedSpec.operationId()).orElseThrow();
                    return isTerminalOutcome(registered.getOutcome()) ? registration.ledger()
                            : replaceOperation(registration.ledger(), ExternalLedgerStore.withDispatchIdentity(
                                    registered, outboundAuth.credentialBindingSha256()));
                });

        ExternalPublicationOperationRecord preOp =
                findOperation(preDeleteLedger, timedSpec.operationId()).orElseThrow();
        if (isTerminalOutcome(preOp.getOutcome())) {
            boolean purged = settlement.maybePurgeLedgerIfEligible(
                    targetSlot.ledgerAddress(), preDeleteLedger);
            return new ExternalPublicationCoordinator.OperationResult(
                    preOp,
                    purged ? Optional.empty() : optionalCurrentLink(preDeleteLedger),
                    true,
                    purged);
        }

        return dispatchAndSettleDelete(
                targetSlot, retainedSecurity, timedSpec, attemptHolder[0], outboundAuth);
    }

    private Optional<ExternalPublicationCoordinator.OperationResult> checkPriorOperationOrAuthorizePurge(
            ExternalLedgerStore.LedgerTarget targetSlot,
            LedgerAccess retainedSecurity,
            DeletionAttemptSpec spec) {
        Optional<ExternalLedgerStore.LoadedLedger> existingOpt =
                ledgers.loadOptionalLedger(targetSlot.ledgerAddress(), targetSlot.sourceAddress());
        if (existingOpt.isEmpty()) {
            return Optional.empty();
        }
        ExternalPublicationLedger existingLedger = existingOpt.get().ledger();
        Optional<ExternalPublicationOperationRecord> priorOpOpt =
                findOperation(existingLedger, spec.operationId());
        if (priorOpOpt.isPresent()) {
            ExternalPublicationOperationRecord priorOp = priorOpOpt.get();
            if (!priorOp.getIntentSha256().equals(spec.intentSha256())) {
                throw Status.ALREADY_EXISTS
                        .withDescription("Operation '" + spec.operationId()
                                + "' is already bound to a different intent")
                        .asRuntimeException();
            }
            if (isTerminalOutcome(priorOp.getOutcome())) {
                boolean purged = settlement.maybePurgeLedgerIfEligible(
                        targetSlot.ledgerAddress(), existingLedger);
                return Optional.of(new ExternalPublicationCoordinator.OperationResult(
                        priorOp,
                        purged ? Optional.empty() : optionalCurrentLink(existingLedger),
                        true,
                        purged));
            }
        }
        if (retainedSecurity.kind() == LedgerAccess.Kind.KEEP) {
            sources.requireLedgerWrite(
                    targetSlot.sourceAddress().getAccountId(),
                    existingOpt.get().security(),
                    "Purging external publications requires WRITE access to the source "
                            + "document's retained rules");
        }
        return Optional.empty();
    }

    private ExternalPublicationCoordinator.OperationResult dispatchAndSettleDelete(
            ExternalLedgerStore.LedgerTarget targetSlot,
            LedgerAccess retainedSecurity,
            DeletionAttemptSpec spec,
            int attemptNumber,
            ExternalProviderGateway.OutboundAuthContext outboundAuth) {
        ExternalProviderGateway.ProviderCallResult callResult;
        try {
            callResult = gateway.execute(new ExternalProviderGateway.ProviderCallRequest(
                    spec.operationId(), spec.intentSha256(), spec.intent(), outboundAuth));
        } catch (StatusRuntimeException callFailure) {
            callResult = ExternalProviderGateway.ProviderCallResult.fromCallFailure(callFailure);
        }

        if (callResult instanceof ExternalProviderGateway.ProviderCallResult.Refused refused) {
            // The provider turned the deletion down, so the object is still there: the
            // operation fails and the link stays owed a deletion.
            Timestamp finishedAt = timestamp(clock.instant());
            ExternalPublicationLedger updated = ledgers.updateLedgerWithCas(
                    targetSlot,
                    retainedSecurity,
                    "ext-del-refused:" + spec.operationId() + ":" + attemptNumber + ":" + UUID.randomUUID(),
                    current -> replaceOperation(current, withRefusedAttempt(
                            findOperation(current, spec.operationId()).orElseThrow(),
                            attemptNumber, finishedAt,
                            refused.diagnosticCode(), refused.diagnosticMessage())));
            return new ExternalPublicationCoordinator.OperationResult(
                    findOperation(updated, spec.operationId()).orElseThrow(),
                    optionalCurrentLink(updated),
                    false,
                    false);
        }

        if (callResult instanceof ExternalProviderGateway.ProviderCallResult.Unresolved unresolved) {
            return recordUnresolvedDeleteAttempt(
                    targetSlot, retainedSecurity, spec.operationId(), attemptNumber, unresolved);
        }

        ExternalProviderEvidence evidence =
                ((ExternalProviderGateway.ProviderCallResult.Receipt) callResult).evidence();
        ExternalReceiptSettlement.ReceiptContext receiptContext =
                new ExternalReceiptSettlement.ReceiptContext(
                        targetSlot,
                        retainedSecurity,
                        spec.operationId(),
                        spec.intentSha256(),
                        outboundAuth);
        ExternalReceiptSettlement.AttemptTiming timing =
                new ExternalReceiptSettlement.AttemptTiming(
                        attemptNumber, null, spec.fence().startedAt());
        return settlement.applyProviderReceipt(receiptContext, timing, evidence);
    }

    private ExternalPublicationCoordinator.OperationResult recordUnresolvedDeleteAttempt(
            ExternalLedgerStore.LedgerTarget targetSlot,
            LedgerAccess retainedSecurity,
            String operationId,
            int attemptNumber,
            ExternalProviderGateway.ProviderCallResult.Unresolved unresolved) {
        Timestamp finishedAt = timestamp(clock.instant());
        ExternalPublicationLedger updated = ledgers.updateLedgerWithCas(
                targetSlot,
                retainedSecurity,
                "ext-del-unresolved:" + operationId + ":" + attemptNumber + ":" + UUID.randomUUID(),
                current -> {
                    ExternalPublicationOperationRecord op =
                            findOperation(current, operationId).orElseThrow();
                    if (isTerminalOutcome(op.getOutcome())) {
                        return current;
                    }
                    ExternalPublicationAttempt attempt = ExternalPublicationAttempt.newBuilder()
                            .setAttemptNumber(attemptNumber)
                            .setTrigger(attemptTrigger(op, attemptNumber))
                            .setOutcome(
                                    ExternalPublicationOutcome
                                            .EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING)
                            .setPendingPhase(
                                    ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DELETION_IN_FLIGHT)
                            .setStartedAt(attemptStartedAt(op, attemptNumber))
                            .setFinishedAt(finishedAt)
                            .setDiagnosticCode(unresolved.diagnosticCode())
                            .setDiagnosticMessage(sanitizeMessage(unresolved.diagnosticMessage()))
                            .build();
                    ExternalPublicationOperationRecord updatedOp = replaceAttempt(op, attempt)
                            .setOutcome(
                                    ExternalPublicationOutcome
                                            .EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING)
                            .setPendingPhase(
                                    ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DELETION_IN_FLIGHT)
                            .setUpdatedAt(finishedAt)
                            .build();
                    return replaceOperation(current, updatedOp);
                });
        return new ExternalPublicationCoordinator.OperationResult(
                findOperation(updated, operationId).orElseThrow(),
                optionalCurrentLink(updated),
                false,
                false);
    }
}
