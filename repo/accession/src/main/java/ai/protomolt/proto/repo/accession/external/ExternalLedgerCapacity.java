package ai.protomolt.proto.repo.accession.external;

import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.isTerminalOutcome;

import ai.protomolt.proto.repo.external.v1.ExternalEndpointSummary;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Pure capacity bounds, cleanup-slot reservations, source-revision fencing predicates, and
 * uncertain-publication coverage checks for {@link ExternalPublicationLedger} state transitions.
 */
final class ExternalLedgerCapacity {

    /** The ledger contract's bounds; see {@link ExternalPublicationLedger} and its operation record. */
    static final int MAX_OPERATIONS = 1024;
    static final int MAX_HISTORICAL_LINKS = 512;
    static final int MAX_ATTEMPTS = 256;

    private ExternalLedgerCapacity() {
    }

    /**
     * Whether a newer binding revision already holds {@code externalObjectId} at the same place
     * in the external system for {@code sourceRevision} or a later one: as a current or live
     * historical link, or as a publication that may have left it there. Sending the same object
     * through {@code binding}, an older revision, would replace that projection at the provider
     * while the ledger kept the newer one as current.
     */
    static boolean heldByNewerBinding(
            ExternalPublicationLedger ledger,
            ExternalSystemBinding binding,
            String externalObjectId,
            long sourceRevision) {
        List<ExternalLink> links = new ArrayList<>(ledger.getHistoricalLinksList());
        if (ledger.hasCurrentLink()) {
            links.add(ledger.getCurrentLink());
        }
        for (ExternalLink link : links) {
            if (link.getProjectionLifecycle() != ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETED
                    && link.getBindingRevision() > binding.getBindingRevision()
                    && link.getSourceRevision() >= sourceRevision
                    && link.getExternalObjectId().equals(externalObjectId)
                    && ExternalDeleteTargets.sameExternalTarget(link.getBindingSnapshot(), binding)) {
                return true;
            }
        }
        for (int i = 0; i < ledger.getOperationsCount(); i++) {
            ExternalPublicationOperationRecord publication = ledger.getOperations(i);
            if (publicationMayHoldObject(ledger, i)
                    && publication.getIntent().getBindingRevision() > binding.getBindingRevision()
                    && publication.getIntent().getSourceRevision() >= sourceRevision
                    && publication.getIntent().getExternalObjectId().equals(externalObjectId)
                    && ExternalDeleteTargets.sameExternalTarget(
                            publication.getBindingSnapshot(), binding)) {
                return true;
            }
        }
        return false;
    }

    static boolean isSourceRevisionFenced(
            ExternalPublicationLedger ledger, long candidateRevision) {
        if (ledger.getSourcePurged()) {
            return true;
        }
        if (ledger.hasTombstonedAtSourceRevision()
                && candidateRevision <= ledger.getTombstonedAtSourceRevision()) {
            return true;
        }
        return candidateRevision < ledger.getHighestFencedSourceRevision();
    }

    /**
     * Whether the publication at {@code index} may have left an object at the provider that no
     * link records: it is still pending, or it is marked {@code provider_may_hold_object} and no
     * verified deletion has settled it. A deletion settles such a publication only when it
     * named the publication at its first registration, which it does for publications already
     * marked then; registration order alone does not show what the provider ran first.
     */
    static boolean publicationMayHoldObject(ExternalPublicationLedger ledger, int index) {
        ExternalPublicationOperationRecord publication = ledger.getOperations(index);
        if (publication.getIntent().getAction()
                != ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH) {
            return false;
        }
        if (publication.getOutcome() == ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING) {
            return true;
        }
        if (!publication.getProviderMayHoldObject()) {
            return false;
        }
        for (ExternalPublicationOperationRecord deletion : ledger.getOperationsList()) {
            if (deletion.getIntent().getAction() == ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_DELETE
                    && deletion.getOutcome() == ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED
                    && deletion.getCoversUncertainPublicationIdsList().contains(publication.getOperationId())) {
                return false;
            }
        }
        return true;
    }

    /**
     * The publications a deletion of {@code externalObjectId} at {@code target}, registered now,
     * covers among those marked {@code provider_may_hold_object}.
     */
    static List<String> uncertainPublicationsCoveredBy(
            ExternalPublicationLedger ledger, ExternalSystemBinding target, String externalObjectId) {
        List<String> covered = new ArrayList<>();
        for (ExternalPublicationOperationRecord publication : ledger.getOperationsList()) {
            if (publication.getIntent().getAction() == ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH
                    && publication.getProviderMayHoldObject()
                    && publication.getIntent().getExternalObjectId().equals(externalObjectId)
                    && ExternalDeleteTargets.sameExternalTarget(
                            publication.getBindingSnapshot(), target)) {
                covered.add(publication.getOperationId());
            }
        }
        return covered;
    }

    /**
     * Refuses a new operation the ledger could not record to its end. Registering it takes one
     * operation slot, and settling it can add one historical link. Checked before anything is
     * sent to the provider: an operation that ran externally and then could not be written
     * down would be unrecoverable.
     *
     * @throws io.grpc.StatusRuntimeException RESOURCE_EXHAUSTED when either bound is reached
     */
    static void requireRoomForNewOperation(ExternalPublicationLedger ledger) {
        if (ledger.getOperationsCount() >= MAX_OPERATIONS) {
            throw Status.RESOURCE_EXHAUSTED
                    .withDescription("External publication ledger holds " + MAX_OPERATIONS
                            + " operations and cannot record another")
                    .asRuntimeException();
        }
        // Every operation still outstanding may add a historical link when it settles, so
        // their room is spoken for.
        int outstanding = 0;
        for (ExternalPublicationOperationRecord operation : ledger.getOperationsList()) {
            if (!isTerminalOutcome(operation.getOutcome())) {
                outstanding++;
            }
        }
        if (ledger.getHistoricalLinksCount() + outstanding >= MAX_HISTORICAL_LINKS) {
            throw Status.RESOURCE_EXHAUSTED
                    .withDescription("External publication ledger holds " + MAX_HISTORICAL_LINKS
                            + " historical links and cannot record the outcome of another operation")
                    .asRuntimeException();
        }
    }

    /** Deleting history changes links in place; only a current link needs another history slot. */
    static void requireRoomForDeletion(ExternalPublicationLedger ledger) {
        long pendingPublications = countPendingPublications(ledger);
        if (ledger.getOperationsCount() >= MAX_OPERATIONS
                || ledger.getHistoricalLinksCount() + pendingPublications
                        + (ledger.hasCurrentLink() ? 1 : 0) > MAX_HISTORICAL_LINKS) {
            throw Status.RESOURCE_EXHAUSTED
                    .withDescription("External publication ledger cannot record another deletion outcome")
                    .asRuntimeException();
        }
    }

    /**
     * Publication admission also reserves a historical slot for retiring the current link,
     * and one operation slot per external target still owed cleanup. These reservations are
     * checked inside the same CAS as registration; deletions can consume the reserved room.
     */
    static void requireRoomForPublication(
            ExternalPublicationLedger ledger,
            ExternalSystemBinding binding,
            String externalObjectId) {
        requireRoomForNewOperation(ledger);
        long pendingPublications = countPendingPublications(ledger);
        long eventualHistory = ledger.getHistoricalLinksCount() + pendingPublications
                + (ledger.hasCurrentLink() ? 1 : 0) + 1;
        if (eventualHistory > MAX_HISTORICAL_LINKS) {
            throw Status.RESOURCE_EXHAUSTED
                    .withDescription("External publication ledger reserves its remaining "
                            + "historical link slot for cleanup")
                    .asRuntimeException();
        }
        Set<CleanupTarget> targets = cleanupTargets(ledger);
        targets.add(cleanupTarget(binding, externalObjectId));
        requireCleanupOperationRoom(ledger, targets.size());
    }

    /** A local refusal must not consume the operation slots reserved for external cleanup. */
    static void requireRoomForLocalFailure(ExternalPublicationLedger ledger) {
        requireCleanupOperationRoom(ledger, cleanupTargets(ledger).size());
    }

    /**
     * Refuses to send an operation again when recording that attempt would leave no room for
     * the attempt that finally settles it. The last slot is kept for reconciliation.
     *
     * @throws io.grpc.StatusRuntimeException RESOURCE_EXHAUSTED when only that slot is left
     */
    static void requireRoomForRetry(ExternalPublicationOperationRecord op) {
        if (!hasRoomForUnsettledAttempt(op)) {
            throw Status.RESOURCE_EXHAUSTED
                    .withDescription("Operation '" + op.getOperationId() + "' has "
                            + op.getAttemptsCount() + " attempts; it can only be reconciled now, "
                            + "not sent again")
                    .asRuntimeException();
        }
    }

    /** True while an attempt that settles nothing may still be appended to {@code op}. */
    static boolean hasRoomForUnsettledAttempt(ExternalPublicationOperationRecord op) {
        return op.getAttemptsCount() < MAX_ATTEMPTS - 1;
    }

    private static long countPendingPublications(ExternalPublicationLedger ledger) {
        long count = 0L;
        for (ExternalPublicationOperationRecord op : ledger.getOperationsList()) {
            if (op.getIntent().getAction() == ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH
                    && !isTerminalOutcome(op.getOutcome())) {
                count++;
            }
        }
        return count;
    }

    private static void requireCleanupOperationRoom(ExternalPublicationLedger ledger, int targets) {
        if (ledger.getOperationsCount() + 1L + targets > MAX_OPERATIONS) {
            throw Status.RESOURCE_EXHAUSTED
                    .withDescription("External publication ledger reserves remaining operation "
                            + "slots for cleanup")
                    .asRuntimeException();
        }
    }

    private record CleanupTarget(
            String provider,
            String dataset,
            String namespace,
            ExternalEndpointSummary endpoint,
            String objectId) {
    }

    private static CleanupTarget cleanupTarget(ExternalSystemBinding binding, String objectId) {
        return new CleanupTarget(
                binding.getProvider(),
                binding.getDataset(),
                binding.getNamespace(),
                binding.getEndpointSummary(),
                objectId);
    }

    private static Set<CleanupTarget> cleanupTargets(ExternalPublicationLedger ledger) {
        Set<CleanupTarget> targets = new HashSet<>();
        for (ExternalLink link : ledger.getHistoricalLinksList()) {
            if (link.getProjectionLifecycle() != ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETED) {
                targets.add(cleanupTarget(link.getBindingSnapshot(), link.getExternalObjectId()));
            }
        }
        if (ledger.hasCurrentLink()) {
            ExternalLink link = ledger.getCurrentLink();
            targets.add(cleanupTarget(link.getBindingSnapshot(), link.getExternalObjectId()));
        }
        for (int i = 0; i < ledger.getOperationsCount(); i++) {
            if (publicationMayHoldObject(ledger, i)) {
                var operation = ledger.getOperations(i);
                targets.add(cleanupTarget(
                        operation.getBindingSnapshot(),
                        operation.getIntent().getExternalObjectId()));
            }
        }
        return targets;
    }
}
