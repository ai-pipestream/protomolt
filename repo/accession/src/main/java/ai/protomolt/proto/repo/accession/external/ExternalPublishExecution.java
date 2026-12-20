package ai.protomolt.proto.repo.accession.external;

import static ai.protomolt.proto.repo.accession.external.ExternalLedgerCapacity.heldByNewerBinding;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerCapacity.isSourceRevisionFenced;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.findOperation;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.isTerminalOutcome;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.optionalCurrentLink;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.timestamp;

import ai.protomolt.proto.repo.accession.external.ExternalPublishAttempts.PublishOperationContext;
import ai.protomolt.proto.repo.external.v1.ExternalAttemptTrigger;
import ai.protomolt.proto.repo.external.v1.ExternalBindingLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAttempt;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationIntent;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Orchestrates initial publication admission, source snapshot and processing verification,
 * altered-intent conflict detection, CAS fencing registration, and pre-dispatch re-verification
 * for {@link ExternalPublicationCoordinator#publish}.
 */
final class ExternalPublishExecution {

    /** Shared collaborators required by the publish execution pipeline. */
    record Collaborators(
            ExternalLedgerStore ledgers,
            ExternalSourceAccess sources,
            ExternalBindingStore bindingStore,
            ExternalPublishAttempts attempts) {

        Collaborators {
            Objects.requireNonNull(ledgers, "ledgers");
            Objects.requireNonNull(sources, "sources");
            Objects.requireNonNull(bindingStore, "bindingStore");
            Objects.requireNonNull(attempts, "attempts");
        }
    }

    private record PreRegistrationOutcome(
            ExternalPublicationLedger ledger,
            ExternalPublicationOperationRecord operation,
            boolean registeredHere) {
    }

    private final ExternalLedgerStore ledgers;
    private final ExternalSourceAccess sources;
    private final ExternalBindingStore bindingStore;
    private final ExternalPublishAttempts attempts;
    private final Clock clock;

    ExternalPublishExecution(Collaborators collaborators, Clock clock) {
        Objects.requireNonNull(collaborators, "collaborators");
        this.ledgers = collaborators.ledgers();
        this.sources = collaborators.sources();
        this.bindingStore = collaborators.bindingStore();
        this.attempts = collaborators.attempts();
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    ExternalPublicationCoordinator.OperationResult publish(
            ExternalPublicationCoordinator.PublishRequest request) {
        validatePublishRequest(request);
        String accountId = request.sourceAddress().getAccountId();
        LedgerAccess retainedSecurity =
                sources.verifyCallerSourceAccessForMutation(request.sourceAddress());
        PublishOperationContext context =
                buildPublishContext(request, accountId, retainedSecurity);

        Optional<ExternalLedgerStore.LoadedLedger> existingLedgerOpt = ledgers.loadOptionalLedger(
                context.target().ledgerAddress(), request.sourceAddress());
        if (existingLedgerOpt.isPresent()) {
            Optional<ExternalPublicationCoordinator.OperationResult> existingOutcome =
                    replayOrRetryExistingOperation(context, existingLedgerOpt.get().ledger());
            if (existingOutcome.isPresent()) {
                return existingOutcome.get();
            }
        }

        ExternalSystemBinding requestedBinding = resolveActiveBindingRevision(
                accountId, request.bindingId(), request.bindingRevision());

        // A source that is deleted now fences every revision of it, whether or not a tombstone
        // deletion has reached this ledger yet to say so.
        if (sources.isCurrentlyTombstoned(request.sourceAddress())
                || (existingLedgerOpt.isPresent()
                        && isSourceRevisionFenced(
                                existingLedgerOpt.get().ledger(), request.sourceRevision()))) {
            return attempts.recordFencedPublishFailure(
                    context, requestedBinding, ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_INITIAL);
        }

        // The ledger keeps the source's access as it is now. The published revision's own
        // security is history: taking it would hand access back to anyone a later revision
        // revoked.
        ExternalPublicationCoordinator.VerifiedSourceSnapshot verifiedSource =
                sources.inspectSourceRevision(request.sourceAddress(), request.sourceRevision());
        ExternalSourceAccess.verifyDeclaredProcessingMatchesSource(
                request.processing(), verifiedSource);

        ExternalProviderGateway.OutboundAuthContext outboundAuth =
                bindingStore.resolveOutboundAuth(requestedBinding);
        // What is recorded as published to endpoint A must have been sent to endpoint A.
        ExternalDeletionRegistration.requireEndpointUnmoved(requestedBinding, outboundAuth);

        PreRegistrationOutcome preOutcome =
                registerInitialPublish(context, requestedBinding, outboundAuth);
        if (isTerminalOutcome(preOutcome.operation().getOutcome())) {
            return new ExternalPublicationCoordinator.OperationResult(
                    preOutcome.operation(),
                    optionalCurrentLink(preOutcome.ledger()),
                    false,
                    false);
        }
        if (!preOutcome.registeredHere()) {
            // Another call registered this operation first and owns its dispatch. Sending it
            // again from here would be a second "attempt 1" whose outcome could overwrite the
            // first's; this call reports the operation as it stands.
            return new ExternalPublicationCoordinator.OperationResult(
                    preOutcome.operation(),
                    optionalCurrentLink(preOutcome.ledger()),
                    true,
                    false);
        }
        return dispatchInitialPublish(context, outboundAuth);
    }

    private static void validatePublishRequest(
            ExternalPublicationCoordinator.PublishRequest request) {
        Objects.requireNonNull(request, "request");
        ExternalPublicationCoordinates.requireSourceAddress(request.sourceAddress());
        if (request.sourceRevision() <= 0L) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("PUBLISH requires sourceRevision > 0")
                    .asRuntimeException();
        }
        if (request.bindingRevision() <= 0L) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("PUBLISH requires bindingRevision > 0")
                    .asRuntimeException();
        }
        if (request.displayUrl() != null) {
            try {
                ExternalPublicationCoordinates.validateDisplayUrl(request.displayUrl());
            } catch (IllegalArgumentException invalidUrl) {
                throw Status.INVALID_ARGUMENT
                        .withDescription(invalidUrl.getMessage())
                        .withCause(invalidUrl)
                        .asRuntimeException();
            }
        }
    }

    private static PublishOperationContext buildPublishContext(
            ExternalPublicationCoordinator.PublishRequest request,
            String accountId,
            LedgerAccess retainedSecurity) {
        ExternalPublicationIntent.Builder intentBuilder = ExternalPublicationIntent.newBuilder()
                .setEncodingVersion(1)
                .setAccountId(accountId)
                .setSourceAddress(request.sourceAddress())
                .setSourceRevision(request.sourceRevision())
                .setBindingId(request.bindingId())
                .setBindingRevision(request.bindingRevision())
                .setAction(ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH)
                .setExternalObjectId(request.externalObjectId());
        if (request.processing() != null) {
            intentBuilder.setProcessing(request.processing());
        }
        if (request.displayUrl() != null) {
            intentBuilder.setDisplayUrl(request.displayUrl());
        }
        ExternalPublicationIntent intent;
        String intentSha256;
        try {
            intent = intentBuilder.build();
            intentSha256 = ExternalOperationKeys.intentSha256(intent);
        } catch (IllegalArgumentException badIntent) {
            throw Status.INVALID_ARGUMENT
                    .withDescription(badIntent.getMessage())
                    .withCause(badIntent)
                    .asRuntimeException();
        }
        String operationId = (request.operationId() == null || request.operationId().isEmpty())
                ? ExternalOperationKeys.deriveOperationId(intent)
                : ExternalPublicationCoordinates.requireCallerKey(
                        request.operationId(), "operationId");
        ExternalLedgerStore.LedgerTarget targetSlot =
                ExternalLedgerStore.LedgerTarget.of(request.sourceAddress(), request.bindingId());
        return new PublishOperationContext(
                targetSlot, retainedSecurity, operationId, intent, intentSha256);
    }

    private Optional<ExternalPublicationCoordinator.OperationResult> replayOrRetryExistingOperation(
            PublishOperationContext context,
            ExternalPublicationLedger existingLedger) {
        Optional<ExternalPublicationOperationRecord> priorOpOpt =
                findOperation(existingLedger, context.operationId());
        if (priorOpOpt.isEmpty()) {
            return Optional.empty();
        }
        ExternalPublicationOperationRecord priorOp = priorOpOpt.get();
        if (!priorOp.getIntentSha256().equals(context.intentSha256())) {
            throw Status.ALREADY_EXISTS
                    .withDescription("Operation '" + context.operationId()
                            + "' is already bound to a different publication intent")
                    .asRuntimeException();
        }
        if (isTerminalOutcome(priorOp.getOutcome())) {
            return Optional.of(new ExternalPublicationCoordinator.OperationResult(
                    priorOp,
                    optionalCurrentLink(existingLedger),
                    true,
                    false));
        }
        // The source has been deleted since this operation was first sent. It
        // is not sent again; what the first attempt did is still for
        // reconciliation to find out, so the operation is left as it is.
        if (sources.isCurrentlyTombstoned(context.target().sourceAddress())) {
            return Optional.of(new ExternalPublicationCoordinator.OperationResult(
                    priorOp, optionalCurrentLink(existingLedger), true, false));
        }
        return Optional.of(attempts.retryPendingPublish(context, priorOp));
    }

    private ExternalSystemBinding resolveActiveBindingRevision(
            String accountId, String bindingId, long bindingRevision) {
        ExternalSystemBinding requestedBinding = bindingStore
                .getBindingRevision(accountId, bindingId, bindingRevision)
                .orElseThrow(() -> Status.NOT_FOUND
                        .withDescription("ExternalSystemBinding '" + bindingId
                                + "' revision " + bindingRevision + " not found")
                        .asRuntimeException());
        ExternalSystemBinding latestBinding = bindingStore
                .getCurrentBinding(accountId, bindingId)
                .orElseThrow(() -> Status.NOT_FOUND
                        .withDescription("ExternalSystemBinding '" + bindingId + "' not found")
                        .asRuntimeException());
        if (requestedBinding.getLifecycle() == ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_RETIRED
                || latestBinding.getLifecycle() == ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_RETIRED) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("ExternalSystemBinding '" + bindingId
                            + "' is RETIRED and refuses new publications")
                    .asRuntimeException();
        }
        return requestedBinding;
    }

    private PreRegistrationOutcome registerInitialPublish(
            PublishOperationContext context,
            ExternalSystemBinding requestedBinding,
            ExternalProviderGateway.OutboundAuthContext outboundAuth) {
        Timestamp startedAt = timestamp(clock.instant());
        ExternalPublicationAttempt dispatchingAttempt = ExternalPublicationAttempt.newBuilder()
                .setAttemptNumber(1)
                .setTrigger(ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_INITIAL)
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING)
                .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DISPATCHING)
                .setStartedAt(startedAt)
                .build();
        ExternalPublicationOperationRecord initialRecord =
                ExternalPublicationOperationRecord.newBuilder()
                        .setOperationId(context.operationId())
                        .setIntentSha256(context.intentSha256())
                        .setIntent(context.intent())
                        .setBindingSnapshot(requestedBinding)
                        .addDispatchCredentialBindingSha256S(
                                outboundAuth.credentialBindingSha256())
                        .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING)
                        .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DISPATCHING)
                        .addAttempts(dispatchingAttempt)
                        .setCreatedAt(startedAt)
                        .setUpdatedAt(startedAt)
                        .build();

        // Set inside the ledger update: true only when this call registered the operation.
        final boolean[] registeredHere = new boolean[] {false};
        ExternalPublicationLedger afterPreSave = ledgers.updateLedgerWithCas(
                context.target(),
                context.retainedSecurity(),
                "ext-pre:" + context.operationId() + ":" + UUID.randomUUID(),
                current -> applyInitialRegistration(
                        current, context, requestedBinding, initialRecord, registeredHere));
        ExternalPublicationOperationRecord savedPreOp =
                findOperation(afterPreSave, context.operationId()).orElseThrow();
        return new PreRegistrationOutcome(afterPreSave, savedPreOp, registeredHere[0]);
    }

    private ExternalPublicationLedger applyInitialRegistration(
            ExternalPublicationLedger current,
            PublishOperationContext context,
            ExternalSystemBinding requestedBinding,
            ExternalPublicationOperationRecord initialRecord,
            boolean[] registeredHere) {
        Optional<ExternalPublicationOperationRecord> raceOp =
                findOperation(current, context.operationId());
        if (raceOp.isPresent()) {
            if (!raceOp.get().getIntentSha256().equals(context.intentSha256())) {
                throw Status.ALREADY_EXISTS
                        .withDescription("Operation '" + context.operationId()
                                + "' concurrently bound to different intent")
                        .asRuntimeException();
            }
            registeredHere[0] = false;
            return current;
        }
        registeredHere[0] = true;
        ExternalPublicationIntent intent = context.intent();
        long sourceRevision = intent.getSourceRevision();
        ExternalLedgerCapacity.requireRoomForPublication(
                current, requestedBinding, intent.getExternalObjectId());
        boolean fencedByState = isSourceRevisionFenced(current, sourceRevision);
        boolean fencedByBinding = !fencedByState && heldByNewerBinding(
                current, requestedBinding, intent.getExternalObjectId(), sourceRevision);
        if (fencedByState || fencedByBinding) {
            return appendInlineFencedOperation(current, initialRecord, intent, fencedByState);
        }
        long nextFence = Math.max(current.getHighestFencedSourceRevision(), sourceRevision);
        return current.toBuilder()
                .setHighestFencedSourceRevision(nextFence)
                .addOperations(initialRecord)
                .build();
    }

    private ExternalPublicationLedger appendInlineFencedOperation(
            ExternalPublicationLedger current,
            ExternalPublicationOperationRecord initialRecord,
            ExternalPublicationIntent intent,
            boolean fencedByState) {
        Timestamp now = timestamp(clock.instant());
        String fenceCode = fencedByState ? "FENCED_BY_NEWER_STATE" : "FENCED_BY_NEWER_BINDING";
        String fenceMessage = fencedByState
                ? "Source revision " + intent.getSourceRevision()
                        + " is fenced by a newer revision, tombstone, or purge"
                : "External object '" + intent.getExternalObjectId()
                        + "' is already held for this source revision or a later one"
                        + " under a newer binding revision at the same place";
        ExternalPublicationAttempt fencedAttempt = initialRecord.getAttempts(0).toBuilder()
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED)
                .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNSPECIFIED)
                .setFinishedAt(now)
                .setDiagnosticCode(fenceCode)
                .setDiagnosticMessage(fenceMessage)
                .build();
        ExternalPublicationOperationRecord fencedOp = initialRecord.toBuilder()
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED)
                .setPendingPhase(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNSPECIFIED)
                .clearAttempts()
                .addAttempts(fencedAttempt)
                .setFailureCode(fenceCode)
                .setFailureMessage(fencedAttempt.getDiagnosticMessage())
                .setUpdatedAt(now)
                .build();
        return current.toBuilder().addOperations(fencedOp).build();
    }

    private ExternalPublicationCoordinator.OperationResult dispatchInitialPublish(
            PublishOperationContext context,
            ExternalProviderGateway.OutboundAuthContext outboundAuth) {
        // The source was read before the operation was registered, and reading it can take a
        // while. If it was deleted, purged, or had caller write access revoked since, nothing is
        // sent to the provider.
        LedgerAccess currentSecurity = context.retainedSecurity();
        String removedCode = null;
        try {
            currentSecurity = sources.verifyCallerSourceAccessForMutation(
                    context.intent().getSourceAddress());
            if (sources.isCurrentlyTombstoned(context.intent().getSourceAddress())) {
                removedCode = "FENCED_BY_NEWER_STATE";
            }
        } catch (StatusRuntimeException failure) {
            Status.Code code = failure.getStatus().getCode();
            if (code == Status.Code.NOT_FOUND) {
                removedCode = "SOURCE_REMOVED_BEFORE_DISPATCH";
            } else if (code == Status.Code.PERMISSION_DENIED) {
                failNeverDispatchedOrAttach(
                        failure,
                        context,
                        "ACCESS_REVOKED_BEFORE_DISPATCH",
                        "Caller write access to the source document was revoked before dispatch");
                throw failure;
            } else {
                throw failure;
            }
        }
        PublishOperationContext refreshedContext = context.withSecurity(currentSecurity);
        if (removedCode != null) {
            return attempts.failBeforeDispatch(
                    refreshedContext,
                    removedCode,
                    "The source document was deleted or purged before the publication was sent");
        }
        return attempts.executeAndSettlePublishAttempt(refreshedContext, 1, outboundAuth);
    }

    /**
     * Records a never-sent operation as failed before the caller's refusal propagates. When that
     * write itself fails, the operation stays registered as unsent, so the write failure travels
     * with the refusal as a suppressed exception instead of being dropped.
     */
    private void failNeverDispatchedOrAttach(
            StatusRuntimeException refusal,
            PublishOperationContext context,
            String code,
            String message) {
        try {
            attempts.failBeforeDispatch(
                    context.withSecurity(LedgerAccess.keep()), code, message);
        } catch (StatusRuntimeException cleanupFailure) {
            refusal.addSuppressed(cleanupFailure);
        }
    }
}
