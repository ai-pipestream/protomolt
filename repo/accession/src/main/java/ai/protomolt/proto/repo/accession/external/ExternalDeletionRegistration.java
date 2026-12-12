package ai.protomolt.proto.repo.accession.external;

import static ai.protomolt.proto.repo.accession.external.ExternalDeleteTargets.ALL_REVISIONS;
import static ai.protomolt.proto.repo.accession.external.ExternalDeleteTargets.covered;
import static ai.protomolt.proto.repo.accession.external.ExternalDeleteTargets.requireNotRepublished;
import static ai.protomolt.proto.repo.accession.external.ExternalDeleteTargets.sameExternalTarget;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.findOperation;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.isTerminalOutcome;
import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.replaceOperation;

import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.repo.external.v1.ExternalAttemptTrigger;
import ai.protomolt.proto.repo.external.v1.ExternalEndpointSummary;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAttempt;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationIntent;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import java.util.Objects;
import java.util.Optional;

/**
 * Pure ledger preconditions, endpoint-stability checks, and link-claiming transitions for
 * external publication deletions and purge preparations.
 */
final class ExternalDeletionRegistration {

    private ExternalDeletionRegistration() {
    }

    /** The ledger with a deletion attempt registered, and that attempt's number. */
    record DeletionRegistration(ExternalPublicationLedger ledger, int attemptNumber) {
    }

    /** Source fence coordinates and start timestamp for a deletion attempt. */
    record DeletionFence(
            Optional<Long> tombstoneRevision,
            Optional<String> purgeId,
            Timestamp startedAt) {

        DeletionFence {
            Objects.requireNonNull(tombstoneRevision, "tombstoneRevision");
            Objects.requireNonNull(purgeId, "purgeId");
            Objects.requireNonNull(startedAt, "startedAt");
        }
    }

    /** Complete specification for registering a deletion attempt on a ledger. */
    record DeletionAttemptSpec(
            String operationId,
            String intentSha256,
            ExternalPublicationIntent intent,
            ExternalSystemBinding bindingSnapshot,
            DeletionFence fence) {

        DeletionAttemptSpec {
            Objects.requireNonNull(operationId, "operationId");
            Objects.requireNonNull(intentSha256, "intentSha256");
            Objects.requireNonNull(intent, "intent");
            Objects.requireNonNull(bindingSnapshot, "bindingSnapshot");
            Objects.requireNonNull(fence, "fence");
        }
    }

    /**
     * A ledger holds one purge preparation. Preparing again under the same purge ID refreshes
     * it; preparing under another ID while one is recorded is refused, since the repository
     * purge already announced under the first ID would then find nothing prepared for it.
     */
    static void requireNoOtherPreparation(ExternalPublicationLedger ledger, String purgeId) {
        if (ledger.hasPurgePreparation() && !ledger.getPurgePreparation().getPurgeId().equals(purgeId)) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("Purge '" + ledger.getPurgePreparation().getPurgeId()
                            + "' is already prepared on this ledger; handle that purge, or prepare "
                            + "again under the same purge ID")
                    .asRuntimeException();
        }
    }

    static void requireNotPurgedUnderAnotherId(ExternalPublicationLedger ledger, String purgeId) {
        if (ledger.getSourcePurged() && !ledger.getLastPurgeId().equals(purgeId)) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("The source was already purged under purge ID '"
                            + ledger.getLastPurgeId() + "'")
                    .asRuntimeException();
        }
    }

    static void requirePrepared(ExternalPublicationLedger ledger, String purgeId) {
        if (!ledger.hasPurgePreparation() || !ledger.getPurgePreparation().getPurgeId().equals(purgeId)) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("Purge '" + purgeId + "' was not prepared on this ledger; "
                            + "call preparePurge while the source still exists, before PurgeDocument")
                    .asRuntimeException();
        }
    }

    static Optional<ExternalPublicationOperationRecord> latestPurgeDeletion(
            ExternalPublicationLedger ledger, String purgeId, String objectIdOrNull) {
        for (int i = ledger.getOperationsCount() - 1; i >= 0; i--) {
            ExternalPublicationOperationRecord op = ledger.getOperations(i);
            ExternalPublicationIntent intent = op.getIntent();
            if (intent.getAction() == ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_DELETE
                    && purgeId.equals(intent.getPurgeId())
                    && (objectIdOrNull == null
                            || objectIdOrNull.equals(intent.getExternalObjectId()))) {
                return Optional.of(op);
            }
        }
        return Optional.empty();
    }

    /**
     * Refuses to send a publication or deletion when the binding revision's service profile
     * no longer resolves to the endpoint that revision recorded. An operation is recorded, and
     * later compared, by what the snapshot says, but it is sent where the live profile points;
     * if the two differ it would act on some other place than the one on record.
     */
    static void requireEndpointUnmoved(
            ExternalSystemBinding bindingSnapshot,
            ExternalProviderGateway.OutboundAuthContext outboundAuth) {
        ExternalEndpointSummary recorded = bindingSnapshot.getEndpointSummary();
        ServiceEndpoint live = outboundAuth.serviceEndpoint();
        boolean liveTls = live.getTransport() == Transport.TRANSPORT_TLS;
        if (!recorded.getHost().equals(live.getHost())
                || recorded.getPort() != live.getPort()
                || recorded.getTlsEnabled() != liveTls) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("Binding '" + bindingSnapshot.getBindingId() + "' revision "
                            + bindingSnapshot.getBindingRevision() + " recorded endpoint "
                            + recorded.getHost() + ":" + recorded.getPort()
                            + ", but its service profile now resolves to " + live.getHost() + ":"
                            + live.getPort() + "; nothing is sent to a different endpoint")
                    .asRuntimeException();
        }
    }

    /**
     * Registers an attempt of deletion {@code spec.operationId()} on the ledger as it stands
     * before the deletion is sent. The first registration names, on each link on record that the
     * deletion covers, this operation as the one retiring it; that coverage is fixed then. A retry
     * adds an attempt and claims nothing new.
     */
    static DeletionRegistration registerDeletionAttempt(
            ExternalPublicationLedger current,
            DeletionAttemptSpec spec) {
        DeletionFence fence = spec.fence();
        boolean settledAlready = findOperation(current, spec.operationId())
                .map(known -> isTerminalOutcome(known.getOutcome()))
                .orElse(false);
        if (!settledAlready && fence.tombstoneRevision().isPresent()) {
            // Checked again here, against the ledger as it is when the deletion
            // is about to be sent: the target may have been republished since it
            // was resolved, or since an earlier attempt of this same operation.
            requireNotRepublished(
                    current,
                    new ExternalDeleteTargets.ResolvedDeleteTarget(
                            spec.bindingSnapshot(), spec.intent().getExternalObjectId()),
                    fence.tombstoneRevision().get());
        }
        ExternalPublicationLedger.Builder next = applyDeletionFences(current, spec);
        Optional<ExternalPublicationOperationRecord> existingOp =
                findOperation(current, spec.operationId());
        if (existingOp.isPresent()) {
            return registerRetryDeletionAttempt(next, existingOp.get(), spec);
        }
        return registerInitialDeletionAttempt(next, current, spec);
    }

    private static ExternalPublicationLedger.Builder applyDeletionFences(
            ExternalPublicationLedger current,
            DeletionAttemptSpec spec) {
        DeletionFence fence = spec.fence();
        ExternalPublicationLedger.Builder next = current.toBuilder();
        if (fence.tombstoneRevision().isPresent()) {
            long tr = fence.tombstoneRevision().get();
            long maxTombstone = current.hasTombstonedAtSourceRevision()
                    ? Math.max(current.getTombstonedAtSourceRevision(), tr)
                    : tr;
            next.setTombstonedAtSourceRevision(maxTombstone);
            next.setHighestFencedSourceRevision(
                    Math.max(current.getHighestFencedSourceRevision(), tr));
        }
        if (fence.purgeId().isPresent()) {
            next.setSourcePurged(true);
            next.setLastPurgeId(fence.purgeId().get());
        }
        // A tombstone covers what was published up to it. A publication made
        // after the source was restored is not owed this deletion.
        long coveredBound = fence.tombstoneRevision().orElse(ALL_REVISIONS);
        boolean coversCurrent = current.hasCurrentLink()
                && claimable(current.getCurrentLink(), spec.bindingSnapshot(),
                        spec.intent().getExternalObjectId(), coveredBound);
        if (coversCurrent
                && current.getCurrentLink().getProjectionLifecycle()
                        == ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_ACTIVE) {
            next.setCurrentLink(current.getCurrentLink().toBuilder()
                    .setProjectionLifecycle(
                            ExternalProjectionLifecycle
                                    .EXTERNAL_PROJECTION_LIFECYCLE_DELETION_PENDING));
        }
        return next;
    }

    private static DeletionRegistration registerRetryDeletionAttempt(
            ExternalPublicationLedger.Builder next,
            ExternalPublicationOperationRecord op,
            DeletionAttemptSpec spec) {
        if (!op.getIntentSha256().equals(spec.intentSha256())) {
            throw Status.ALREADY_EXISTS
                    .withDescription("Operation '" + spec.operationId()
                            + "' bound to different intent")
                    .asRuntimeException();
        }
        if (isTerminalOutcome(op.getOutcome())) {
            return new DeletionRegistration(next.build(), op.getAttemptsCount());
        }
        ExternalLedgerCapacity.requireRoomForRetry(op);
        int retryNum = op.getAttemptsCount() + 1;
        Timestamp startedAt = spec.fence().startedAt();
        ExternalPublicationAttempt retryAttempt = ExternalPublicationAttempt.newBuilder()
                .setAttemptNumber(retryNum)
                .setTrigger(ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_RETRY)
                .setOutcome(
                        ExternalPublicationOutcome
                                .EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING)
                .setPendingPhase(
                        ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DELETION_IN_FLIGHT)
                .setStartedAt(startedAt)
                .build();
        ExternalPublicationOperationRecord updatedOp = op.toBuilder()
                .setOutcome(
                        ExternalPublicationOutcome
                                .EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING)
                .setPendingPhase(
                        ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DELETION_IN_FLIGHT)
                .addAttempts(retryAttempt)
                .setUpdatedAt(startedAt)
                .build();
        // A retry keeps the coverage its first registration fixed. A link recorded since
        // is not this deletion's to retire, even if the provider answers the retry with
        // the original deletion's receipt; it stays owed a deletion of its own.
        return new DeletionRegistration(replaceOperation(next.build(), updatedOp), retryNum);
    }

    private static DeletionRegistration registerInitialDeletionAttempt(
            ExternalPublicationLedger.Builder next,
            ExternalPublicationLedger current,
            DeletionAttemptSpec spec) {
        ExternalLedgerCapacity.requireRoomForDeletion(current);
        claimLinksForDeletion(next, current, spec);
        Timestamp startedAt = spec.fence().startedAt();
        ExternalPublicationAttempt initialAttempt = ExternalPublicationAttempt.newBuilder()
                .setAttemptNumber(1)
                .setTrigger(ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_INITIAL)
                .setOutcome(
                        ExternalPublicationOutcome
                                .EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING)
                .setPendingPhase(
                        ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DELETION_IN_FLIGHT)
                .setStartedAt(startedAt)
                .build();
        ExternalPublicationOperationRecord newOp = ExternalPublicationOperationRecord.newBuilder()
                .setOperationId(spec.operationId())
                .setIntentSha256(spec.intentSha256())
                .setIntent(spec.intent())
                .setBindingSnapshot(spec.bindingSnapshot())
                // Fixed at first registration, like the link claims: publications whose doubt
                // is recorded after this point are not what this deletion was sent for.
                .addAllCoversUncertainPublicationIds(
                        ExternalLedgerCapacity.uncertainPublicationsCoveredBy(
                                current, spec.bindingSnapshot(), spec.intent().getExternalObjectId()))
                .setOutcome(
                        ExternalPublicationOutcome
                                .EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING)
                .setPendingPhase(
                        ExternalPendingPhase.EXTERNAL_PENDING_PHASE_DELETION_IN_FLIGHT)
                .addAttempts(initialAttempt)
                .setCreatedAt(startedAt)
                .setUpdatedAt(startedAt)
                .build();
        return new DeletionRegistration(next.addOperations(newOp).build(), 1);
    }

    /**
     * Names this deletion on every link it is about to delete: the links for its object, in
     * its external target, that are on record now and that it covers. Settlement retires only
     * links carrying that name. A publication recorded after this point does not carry it,
     * however the clocks read, so this deletion's evidence can never be taken to cover it.
     */
    private static void claimLinksForDeletion(
            ExternalPublicationLedger.Builder next,
            ExternalPublicationLedger current,
            DeletionAttemptSpec spec) {
        long coveredBound = spec.fence().tombstoneRevision().orElse(ALL_REVISIONS);
        String objectId = spec.intent().getExternalObjectId();
        if (next.hasCurrentLink()
                && claimable(next.getCurrentLink(), spec.bindingSnapshot(), objectId, coveredBound)) {
            next.setCurrentLink(withDeletionClaim(next.getCurrentLink(), spec.operationId()));
        }
        for (int i = 0; i < current.getHistoricalLinksCount(); i++) {
            ExternalLink historical = current.getHistoricalLinks(i);
            if (historical.getProjectionLifecycle()
                            != ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETED
                    && claimable(historical, spec.bindingSnapshot(), objectId, coveredBound)) {
                next.setHistoricalLinks(i, withDeletionClaim(historical, spec.operationId()));
            }
        }
    }

    /**
     * Adds {@code operationId} to the deletions that claim {@code link}. Claims of other
     * deletions stay: one still in flight may settle later, and its evidence must still find
     * the link it named.
     */
    private static ExternalLink withDeletionClaim(ExternalLink link, String operationId) {
        if (link.getDeletionClaimedByOperationIdsList().contains(operationId)) {
            return link;
        }
        return link.toBuilder().addDeletionClaimedByOperationIds(operationId).build();
    }

    private static boolean claimable(
            ExternalLink link,
            ExternalSystemBinding bindingSnapshot,
            String externalObjectId,
            long coveredUpToSourceRevision) {
        return link.getExternalObjectId().equals(externalObjectId)
                && sameExternalTarget(link.getBindingSnapshot(), bindingSnapshot)
                && covered(link.getSourceRevision(), coveredUpToSourceRevision);
    }
}
