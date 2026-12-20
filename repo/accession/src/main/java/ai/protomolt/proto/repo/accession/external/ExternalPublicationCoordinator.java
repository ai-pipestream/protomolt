package ai.protomolt.proto.repo.accession.external;

import static ai.protomolt.proto.repo.accession.external.ExternalLedgerStore.optionalCurrentLink;

import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalPartDigest;
import ai.protomolt.proto.repo.external.v1.ExternalProcessingIdentity;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPurgePreparation;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.SaveOwner;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Stateless coordinator for external-system publication, provider receipt verification,
 * status reconciliation, monotonic replacement fencing, tombstone deletion, and
 * revision-zero purge settlement over the canonical selected-part {@code DocumentService}.
 *
 * <p>This type exposes the public entry points and delegates execution to focused
 * package-private collaborators: ledger storage ({@link ExternalLedgerStore}), source reads and
 * access checks ({@link ExternalSourceAccess}), publish admission and dispatch
 * ({@link ExternalPublishExecution}, {@link ExternalPublishAttempts}), receipt settlement
 * ({@link ExternalReceiptSettlement}), deletion ({@link ExternalDeletionLifecycle}),
 * reconciliation ({@link ExternalReconciliation}), and serving observation
 * ({@link ExternalServingObservation}).
 *
 * <p>All durable state resides in {@code external-publications:<account_id>} and
 * {@code external-bindings:<account_id>} through {@code DocumentService}, so coordinator
 * restarts reload in-flight operations without in-memory caches and source documents
 * are never rewritten by publication activity.
 */
public final class ExternalPublicationCoordinator {

    private final DocumentServiceGrpc.DocumentServiceBlockingStub documents;
    private final javax.crypto.SecretKey cursorKey;
    private final ExternalLedgerStore ledgers;
    private final ExternalSourceAccess sources;
    private final ExternalPublishExecution publishExecution;
    private final ExternalDeletionLifecycle deletion;
    private final ExternalReconciliation reconciliation;

    /**
     * Constructs a coordinator with default intake datasource ownership for ledger saves.
     *
     * @param documents gRPC channel to {@code DocumentService}
     * @param bindingStore versioned external-system binding store
     * @param gateway outbound provider execution and status SPI
     * @param verifier provider receipt verifier
     * @param drive named repository drive for ledger saves
     * @param caller the caller each call acts for, as forwarded to {@code DocumentService}
     * @param clock clock stamping operation and link transitions
     */
    public ExternalPublicationCoordinator(
            Channel documents,
            ExternalBindingStore bindingStore,
            ExternalProviderGateway gateway,
            ExternalProviderVerifier verifier,
            String drive,
            ExternalPublicationCaller caller,
            Clock clock) {
        this(
                documents,
                bindingStore,
                gateway,
                verifier,
                drive,
                caller,
                SaveOwner.newBuilder()
                        .setIntake(
                                IntakeOrigin.newBuilder()
                                        .setDatasourceId(
                                                ExternalPublicationCoordinates
                                                        .DEFAULT_PUBLICATIONS_DATASOURCE_ID))
                        .build(),
                clock);
    }

    /**
     * Constructs a coordinator with an explicit {@link SaveOwner} for ledger saves.
     *
     * @param documents gRPC channel to {@code DocumentService}
     * @param bindingStore versioned external-system binding store
     * @param gateway outbound provider execution and status SPI
     * @param verifier provider receipt verifier
     * @param drive named repository drive for ledger saves
     * @param caller the caller each call acts for, as forwarded to {@code DocumentService}
     * @param saveOwner explicit repository save owner for ledger writes
     * @param clock clock stamping operation and link transitions
     */
    public ExternalPublicationCoordinator(
            Channel documents,
            ExternalBindingStore bindingStore,
            ExternalProviderGateway gateway,
            ExternalProviderVerifier verifier,
            String drive,
            ExternalPublicationCaller caller,
            SaveOwner saveOwner,
            Clock clock) {
        this.documents = DocumentServiceGrpc.newBlockingStub(
                Objects.requireNonNull(documents, "documents"));
        this.cursorKey = Objects.requireNonNull(bindingStore, "bindingStore").cursorKey();
        Objects.requireNonNull(gateway, "gateway");
        Objects.requireNonNull(verifier, "verifier");
        ExternalPublicationCoordinates.requireNonBlankCoordinate(drive, "drive");
        Objects.requireNonNull(saveOwner, "saveOwner");
        Objects.requireNonNull(clock, "clock");
        this.ledgers = new ExternalLedgerStore(this.documents, drive, saveOwner, clock);
        this.sources = new ExternalSourceAccess(
                this.documents, ledgers, Objects.requireNonNull(caller, "caller"));
        ExternalReceiptSettlement settlement =
                new ExternalReceiptSettlement(this.documents, ledgers, verifier, clock);
        ExternalServingObservation serving =
                new ExternalServingObservation(ledgers, bindingStore, gateway, verifier);
        ExternalPublishAttempts attempts =
                new ExternalPublishAttempts(ledgers, settlement, bindingStore, gateway, clock);
        this.publishExecution = new ExternalPublishExecution(
                new ExternalPublishExecution.Collaborators(ledgers, sources, bindingStore, attempts),
                clock);
        this.deletion = new ExternalDeletionLifecycle(
                new ExternalDeletionLifecycle.Collaborators(
                        ledgers, sources, settlement, bindingStore, gateway),
                clock);
        this.reconciliation = new ExternalReconciliation(
                new ExternalReconciliation.Collaborators(
                        ledgers, sources, settlement, serving, bindingStore),
                gateway,
                clock);
    }

    /**
     * Verified snapshot of an exact repository source revision read through
     * {@code ReadDocument} and {@code GetSchemaDescriptor}.
     *
     * @param sourceAddress canonical source document address
     * @param sourceRevision exact positive source revision
     * @param partDigests SHA-256 verified present part digests
     * @param retainedSchemaSha256s SHA-256 verified retained descriptor-set digests
     * @param documentSecurity access rules recorded on {@code sourceRevision} itself
     */
    public record VerifiedSourceSnapshot(
            NodeAddress sourceAddress,
            long sourceRevision,
            List<ExternalPartDigest> partDigests,
            List<String> retainedSchemaSha256s,
            DocumentSecurity documentSecurity) {

        /** Validates non-null verified source snapshot components. */
        public VerifiedSourceSnapshot {
            Objects.requireNonNull(sourceAddress, "sourceAddress");
            partDigests = List.copyOf(partDigests);
            retainedSchemaSha256s = List.copyOf(retainedSchemaSha256s);
            Objects.requireNonNull(documentSecurity, "documentSecurity");
        }
    }

    /**
     * Request to publish an exact positive repository source revision to an external binding.
     *
     * @param operationId optional caller-supplied operation key (derived deterministically if null)
     * @param sourceAddress canonical source document address
     * @param sourceRevision exact positive source revision ({@code > 0})
     * @param bindingId target external-system binding ID
     * @param bindingRevision exact 1-based binding configuration revision ({@code > 0})
     * @param externalObjectId canonical target external object identity
     * @param processing optional processing/mapping/schema/NLP receipt identities
     * @param displayUrl optional guarded {@code http:}/{@code https:} display URL
     */
    public record PublishRequest(
            String operationId,
            NodeAddress sourceAddress,
            long sourceRevision,
            String bindingId,
            long bindingRevision,
            String externalObjectId,
            ExternalProcessingIdentity processing,
            String displayUrl) {

        /** Validates required publish request fields. */
        public PublishRequest {
            Objects.requireNonNull(sourceAddress, "sourceAddress");
            Objects.requireNonNull(bindingId, "bindingId");
            Objects.requireNonNull(externalObjectId, "externalObjectId");
        }
    }

    /**
     * Request to delete/retire an external projection following a source tombstone revision.
     *
     * @param operationId optional caller-supplied operation key (derived deterministically if null)
     * @param sourceAddress canonical source document address
     * @param tombstoneRevision exact positive tombstone revision on the source document
     * @param bindingId target external-system binding ID
     * @param bindingRevision optional binding revision (if {@code <= 0}, uses active/current link's binding revision)
     * @param externalObjectId optional external object ID (if null, uses active/current link's object ID)
     */
    public record DeleteRequest(
            String operationId,
            NodeAddress sourceAddress,
            long tombstoneRevision,
            String bindingId,
            long bindingRevision,
            String externalObjectId) {

        /** Validates required delete request fields. */
        public DeleteRequest {
            Objects.requireNonNull(sourceAddress, "sourceAddress");
            Objects.requireNonNull(bindingId, "bindingId");
        }
    }

    /**
     * Request to process a revision-zero repository purge event ({@code PurgeDocument} /
     * {@code PurgeMarked} / {@code PurgeCompleted}) without fabricating a source revision.
     *
     * @param operationId optional caller-supplied operation key (derived deterministically if null)
     * @param sourceAddress canonical purged source document address
     * @param purgeId repository purge correlation ID
     * @param bindingId target external-system binding ID
     * @param externalObjectId optional external object ID override
     */
    public record PurgeRequest(
            String operationId,
            NodeAddress sourceAddress,
            String purgeId,
            String bindingId,
            String externalObjectId) {

        /** Validates required purge request fields. */
        public PurgeRequest {
            Objects.requireNonNull(sourceAddress, "sourceAddress");
            Objects.requireNonNull(purgeId, "purgeId");
            Objects.requireNonNull(bindingId, "bindingId");
        }
    }

    /**
     * Request to prepare a purge while the source document still exists.
     *
     * @param sourceAddress canonical source document address
     * @param purgeId repository purge correlation ID the purge will carry
     * @param bindingId target external-system binding ID
     */
    public record PreparePurgeRequest(NodeAddress sourceAddress, String purgeId, String bindingId) {

        /** Validates required fields. */
        public PreparePurgeRequest {
            Objects.requireNonNull(sourceAddress, "sourceAddress");
            Objects.requireNonNull(purgeId, "purgeId");
            Objects.requireNonNull(bindingId, "bindingId");
        }
    }

    /**
     * Outcome of a publication, deletion, purge, or reconciliation call.
     *
     * @param operation the durable operation record
     * @param currentLink the active or deletion-pending link on the ledger, if any
     * @param replayed {@code true} when an already-settled operation was replayed idempotently
     * @param ledgerPurged {@code true} when {@code PURGE_WITH_SOURCE} purged the ledger document
     */
    public record OperationResult(
            ExternalPublicationOperationRecord operation,
            Optional<ExternalLink> currentLink,
            boolean replayed,
            boolean ledgerPurged) {

        /** Validates non-null operation result components. */
        public OperationResult {
            Objects.requireNonNull(operation, "operation");
            Objects.requireNonNull(currentLink, "currentLink");
        }
    }

    /**
     * Authorized read view of the external publication ledger for one {@code (sourceAddress, bindingId)}.
     *
     * @param sourceAddress canonical source document address
     * @param bindingId external-system binding ID
     * @param currentLink current {@code ACTIVE} or {@code DELETION_PENDING} link, if present
     * @param historicalLinks retained {@code SUPERSEDED} or {@code DELETED} links
     * @param operations recorded publication and deletion operations
     * @param highestFencedSourceRevision monotonic source revision fence
     * @param tombstonedAtSourceRevision tombstone revision fence, if tombstoned
     * @param sourcePurged {@code true} if the source document was purged
     * @param lastPurgeId correlation ID of the last processed purge, if purged
     */
    public record ExternalLedgerView(
            NodeAddress sourceAddress,
            String bindingId,
            Optional<ExternalLink> currentLink,
            List<ExternalLink> historicalLinks,
            List<ExternalPublicationOperationRecord> operations,
            long highestFencedSourceRevision,
            Optional<Long> tombstonedAtSourceRevision,
            boolean sourcePurged,
            Optional<String> lastPurgeId) {

        /** Validates non-null ledger view collections. */
        public ExternalLedgerView {
            Objects.requireNonNull(sourceAddress, "sourceAddress");
            Objects.requireNonNull(bindingId, "bindingId");
            Objects.requireNonNull(currentLink, "currentLink");
            historicalLinks = List.copyOf(historicalLinks);
            operations = List.copyOf(operations);
            Objects.requireNonNull(tombstonedAtSourceRevision, "tombstonedAtSourceRevision");
            Objects.requireNonNull(lastPurgeId, "lastPurgeId");
        }
    }

    /**
     * Streams and SHA-256 verifies an exact positive source revision through
     * {@code ReadDocument} and {@code GetSchemaDescriptor}, enforcing caller READ access
     * and refusing missing, tombstoned, incomplete, or digest-mismatched revisions.
     *
     * @param sourceAddress canonical source document address
     * @param sourceRevision exact positive source revision
     * @return verified part digests, retained schema digests, and the revision's access rules
     */
    public VerifiedSourceSnapshot inspectSourceRevision(
            NodeAddress sourceAddress, long sourceRevision) {
        return sources.inspectSourceRevision(sourceAddress, sourceRevision);
    }

    /**
     * Publishes or retries publication of an exact positive source revision to an external
     * binding, enforcing altered-intent conflict refusal, binding retirement checks,
     * source revision/deletion fencing, and verified provider evidence confirmation.
     *
     * @param request typed publish request
     * @return durable operation outcome and active link projection
     */
    public OperationResult publish(PublishRequest request) {
        return publishExecution.publish(request);
    }

    /**
     * Dispatches or retries external deletion for a source document tombstoned at
     * {@code tombstoneRevision}, fencing any delayed pre-delete publication attempts.
     *
     * @param request typed tombstone delete request
     * @return durable deletion operation outcome
     */
    public OperationResult deleteForTombstone(DeleteRequest request) {
        return deletion.deleteForTombstone(request);
    }

    /**
     * First step of a purge: while the source still exists, copies its current access rules
     * onto the ledger and records {@code purgeId}. {@link #handlePurge} accepts only a purge ID
     * prepared this way. Call it immediately before {@code PurgeDocument}: rules changed on the
     * source after it are not on the ledger.
     *
     * @param request typed preparation request
     * @return the recorded preparation
     */
    public ExternalPurgePreparation preparePurge(PreparePurgeRequest request) {
        return deletion.preparePurge(request);
    }

    /**
     * Processes a revision-zero source purge event ({@code PurgeDocument}) without
     * fabricating a source revision, settling external deletion and applying the
     * binding's {@link ExternalRetentionPolicy}.
     *
     * <p>The purge must have been prepared with {@link #preparePurge} for the same purge ID.
     *
     * @param request typed purge request
     * @return durable deletion outcome (with {@code ledgerPurged == true} under {@code PURGE_WITH_SOURCE})
     */
    public OperationResult handlePurge(PurgeRequest request) {
        return deletion.handlePurge(request);
    }

    /**
     * Reconciles an operation against the external provider's read-only status endpoint
     * without re-executing a mutating write. Also supports refreshing advisory
     * {@code ManagedSearchIdentity.serving_visibility} when {@code includeServingObservation} is true.
     *
     * @param sourceAddress canonical source document address
     * @param bindingId target external-system binding ID
     * @param operationId operation key to reconcile
     * @param includeServingObservation whether to request serving-layer visibility
     * @return updated or settled operation outcome
     */
    public OperationResult reconcileOperation(
            NodeAddress sourceAddress,
            String bindingId,
            String operationId,
            boolean includeServingObservation) {
        return reconciliation.reconcileOperation(
                sourceAddress, bindingId, operationId, includeServingObservation);
    }

    /**
     * Reads the external publication ledger view for {@code (sourceAddress, bindingId)},
     * enforcing current repository account and document READ access on {@code sourceAddress}.
     *
     * @param sourceAddress canonical source document address
     * @param bindingId external-system binding ID
     * @return authorized ledger view, or empty if no external ledger exists for the document
     */
    public Optional<ExternalLedgerView> getLedgerView(
            NodeAddress sourceAddress, String bindingId) {
        ExternalPublicationCoordinates.requireSourceAddress(sourceAddress);
        ExternalPublicationCoordinates.requireBindingId(bindingId);
        try {
            sources.authorizeReadOrReconcile(sourceAddress, bindingId);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return Optional.empty();
            }
            throw e;
        }

        NodeAddress ledgerAddr = ExternalPublicationCoordinates.ledgerAddress(
                sourceAddress.getAccountId(), bindingId, sourceAddress);
        return ledgers.loadOptionalLedger(ledgerAddr, sourceAddress).map(loaded -> {
            ExternalPublicationLedger l = loaded.ledger();
            return new ExternalLedgerView(
                    l.getSourceAddress(),
                    l.getBindingId(),
                    optionalCurrentLink(l),
                    l.getHistoricalLinksList(),
                    l.getOperationsList(),
                    l.getHighestFencedSourceRevision(),
                    l.hasTombstonedAtSourceRevision()
                            ? Optional.of(l.getTombstonedAtSourceRevision())
                            : Optional.empty(),
                    l.getSourcePurged(),
                    l.hasLastPurgeId() ? Optional.of(l.getLastPurgeId()) : Optional.empty());
        });
    }

    /**
     * Reads one recorded {@link ExternalPublicationOperationRecord} after enforcing
     * current caller READ access on {@code sourceAddress}.
     *
     * @param sourceAddress canonical source document address
     * @param bindingId external-system binding ID
     * @param operationId operation identifier
     * @return the durable operation record, or empty if absent
     */
    public Optional<ExternalPublicationOperationRecord> getOperationRecord(
            NodeAddress sourceAddress, String bindingId, String operationId) {
        ExternalPublicationCoordinates.requireNonBlankCoordinate(operationId, "operationId");
        return getLedgerView(sourceAddress, bindingId)
                .flatMap(view -> view.operations().stream()
                        .filter(op -> op.getOperationId().equals(operationId))
                        .findFirst());
    }

    /**
     * One bounded page of caller-readable active {@link ExternalLink} projections; {@code links}
     * may hold fewer than {@code pageSize} items while {@code nextPageToken} is non-empty when
     * the per-request scan budget is reached across inactive or unreadable ledgers.
     *
     * @param links active external links on this page
     * @param nextPageToken opaque scope-bound continuation token, or empty on the last page
     */
    public record ActiveLinksPage(List<ExternalLink> links, String nextPageToken) {
        /** Copies and validates page fields. */
        public ActiveLinksPage {
            links = List.copyOf(Objects.requireNonNull(links, "links"));
            nextPageToken = Objects.requireNonNull(nextPageToken, "nextPageToken");
        }
    }

    /**
     * Lists one bounded page of active {@link ExternalLink} projections in {@code accountId}
     * for {@code bindingId} whose source documents the current caller may read.
     *
     * @param accountId owning account ID
     * @param bindingId external-system binding ID
     * @param pageSize maximum links to return ({@code 0} selects default {@code 50}, max {@code 200})
     * @param pageToken continuation token from the previous page, or empty for the first page
     * @return the bounded {@link ActiveLinksPage}
     */
    public ActiveLinksPage listActiveExternalLinks(
            String accountId, String bindingId, int pageSize, String pageToken) {
        ExternalPublicationCoordinates.requireNonBlankCoordinate(accountId, "accountId");
        ExternalPublicationCoordinates.requireBindingId(bindingId);
        var scope = new ExternalPageTokens.Scope(
                accountId, ExternalPublicationCoordinates.PUBLICATIONS_GRAPH_PREFIX + accountId, bindingId);
        var page = ExternalPageTokens.scanPage(
                documents, scope, pageSize, pageToken, cursorKey, sources::loadVisibleActiveLink);
        return new ActiveLinksPage(page.items(), page.nextPageToken());
    }

    /**
     * Lists all active {@link ExternalLink} projections in {@code accountId} for {@code bindingId}
     * whose source documents the current caller is authorized to read.
     *
     * @param accountId owning account ID
     * @param bindingId external-system binding ID
     * @return list of caller-readable active external links
     */
    public List<ExternalLink> listActiveExternalLinks(String accountId, String bindingId) {
        ExternalPublicationCoordinates.requireNonBlankCoordinate(accountId, "accountId");
        ExternalPublicationCoordinates.requireBindingId(bindingId);
        var scope = new ExternalPageTokens.Scope(
                accountId, ExternalPublicationCoordinates.PUBLICATIONS_GRAPH_PREFIX + accountId, bindingId);
        return ExternalPageTokens.scanAll(
                documents, scope, cursorKey, sources::loadVisibleActiveLink);
    }
}
