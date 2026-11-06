package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.Commit;
import ai.protomolt.proto.repo.catalog.CatalogRecords.CommitResult;
import ai.protomolt.proto.repo.catalog.CatalogRecords.CredentialCheck;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Credential;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Current;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Grant;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutboxEvent;
import ai.protomolt.proto.repo.catalog.CatalogRecords.RejectionResult;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Outcome;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import ai.protomolt.proto.repo.v2.DocumentLookup;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.StackRecord;
import ai.protomolt.proto.repo.v2.StoredManifest;
import ai.protomolt.proto.repo.v2.WriterGrant;
import com.google.protobuf.ByteString;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Predicate;

/**
 * Where revisions, part references, operation outcomes and the event outbox live
 * (requirements §2, §7). The save and read handlers depend on this interface and
 * {@link CatalogRecords} only, never on a backend. Every operation runs in its own
 * transaction. An unreachable backend throws {@link CatalogException} with
 * {@link CatalogException#unavailable()} set; a stored record that fails its
 * digest or does not decode throws {@link CatalogDataLoss}.
 */
public interface Catalog extends AutoCloseable {
    // ------------------------------------------------------------------ stacks

    /** Returns the stack ID recorded for this namespace, recording it on first use. */
    String registerStack(StackRecord record);

    // ------------------------------------------------------------------ reads

    /** The recorded outcome for an operation ID, read in a fresh transaction. */
    Optional<Outcome> outcome(String accountId, String operationId);

    /** The document's current-revision pointer. */
    Optional<Current> current(NodeAddress address);

    /** One accession's stored manifest; its stored digest is verified. */
    Optional<StoredManifest> manifest(NodeAddress address, long revision);

    /**
     * The document's current-revision manifest, read in a single transaction.
     *
     * @param address the document address
     * @return the current stored manifest, or empty when the document does not exist or is purged
     */
    default Optional<StoredManifest> currentManifest(NodeAddress address) {
        var state = current(address);
        if (state.isEmpty()) return Optional.empty();
        return Optional.of(manifest(address, state.get().revision())
                .orElseThrow(() -> new CatalogDataLoss("Current revision has no manifest")));
    }

    /** Stored manifests below {@code beforeRevision}, newest first. */
    List<StoredManifest> revisions(NodeAddress address, long beforeRevision, int limit);

    /**
     * Retained schema bytes by SHA-256. Empty when the catalog holds no such
     * artifact; bytes that differ from their digest are {@link CatalogDataLoss}.
     */
    Optional<ByteString> artifact(String sha256);

    /**
     * The stored length of a retained schema artifact, read without loading its
     * bytes, so a reader can reserve that length before it buffers them.
     *
     * @param sha256 the artifact's SHA-256
     * @return the length in bytes, or empty when the catalog holds no such artifact
     */
    OptionalLong artifactLength(String sha256);

    /**
     * Current metadata rows matching the listing, in its order, strictly after the
     * cursor. The order is the sort field, then the address in unsigned UTF-8 order.
     *
     * @param listing the scope, filter and sort
     * @param after the last row of the previous page; empty for the first page
     * @param limit the most rows to return
     * @return the rows, with each row's cursor
     */
    List<CatalogRecords.ListedDocument> documents(CatalogRecords.Listing listing, Optional<CatalogRecords.Cursor> after, int limit);

    /**
     * Rewrites a document's catalog entry and its derived lookup columns from the
     * stored manifest of {@code revision} and the given lookup (requirements §7:
     * entries are rebuildable from stored parts). Nothing changes when the current
     * revision is no longer {@code revision}.
     *
     * @param address the document
     * @param revision the current revision the lookup was read for
     * @param lookup the lookup of that revision's CORE part; empty for a tombstone
     * @param links the static links of that CORE part, which replace the document's
     *        link rows; empty for a tombstone
     * @param concepts the concept tags of that CORE part, which replace the document's
     *        concept rows; empty for a tombstone
     * @return whether the entry was rewritten
     */
    boolean rewriteEntry(NodeAddress address, long revision, Optional<DocumentLookup> lookup,
            List<CatalogRecords.Link> links, List<CatalogRecords.ConceptTag> concepts);

    /**
     * The concept rows of a document's current revision (requirements §17), by field
     * path in unsigned UTF-8 order and then ordinal.
     *
     * @param address the tagged document
     * @return the rows; empty for a missing or purged document
     */
    List<CatalogRecords.ConceptTag> concepts(NodeAddress address);

    // ------------------------------------------------------------------ links

    /**
     * Rewrites one revision's admitted structured_data type, derived from its CORE
     * part (requirements §17); the revision's other columns are immutable.
     *
     * @param address the document
     * @param revision the revision
     * @param structuredDataType the type; empty for a tombstone, no structured_data or an opaque one
     * @return whether the revision exists unpurged
     */
    boolean rewriteRevisionType(NodeAddress address, long revision, Optional<String> structuredDataType);

    /**
     * What a static link check reads about its target (requirements §17), in one
     * transaction: the current pointer and entry, and the named revision.
     *
     * @param target the target's call number
     * @param revision the pinned revision, or empty for the current one
     * @return empty when the document does not exist or is purged
     */
    Optional<CatalogRecords.LinkTarget> linkTarget(NodeAddress target, OptionalLong revision);

    /**
     * The static link rows of a document's current revision, by field path in
     * unsigned UTF-8 order and then ordinal.
     *
     * @param address the linking document
     * @return the rows; empty for a missing or purged document
     */
    List<CatalogRecords.Link> links(NodeAddress address);

    /**
     * Edges into a target from unpurged documents, ordered by linking call number
     * (graph, graph address, document, unsigned UTF-8), then field path, then
     * ordinal, strictly after the cursor. Access filtering is the caller's.
     *
     * @param target the linked-to call number
     * @param relation only edges of this relation; empty for every relation
     * @param after the last edge of the previous page; empty for the first page
     * @param limit the most edges to return
     * @return the edges, each with its linking document's current entry
     */
    List<CatalogRecords.Backlink> backlinks(NodeAddress target, Optional<String> relation,
            Optional<CatalogRecords.BacklinkCursor> after, int limit);

    // ------------------------------------------------------------------ commit

    /** Commits one accession, or reports why it did not. Never partial. */
    CommitResult commit(Commit commit);

    /**
     * Records a terminal rejection after rechecking, in the storing transaction, that
     * every named grant and the credential still authorize the write. Returns the
     * stored outcome, which is another request's when the operation ID was already
     * recorded, or the denial when authority was revoked or rotated in between.
     */
    RejectionResult recordRejection(String accountId, String operationId, String intentSha256, RecordedOutcome outcome,
            List<String> grantIds, Optional<CredentialCheck> credential, NodeAddress address, boolean creating);

    /**
     * Records the outcome of a save that changed nothing: {@code outcome.unchanged}
     * names {@code expectedRevision} of {@code address}, and the outcome is stored
     * under the operation ID bound to that revision, with no new revision, event or
     * pointer move. In the storing transaction it rechecks every named grant and the
     * credential and that {@code expectedRevision} is still the live current revision.
     *
     * @return {@code Committed} when stored; the found outcome when the operation ID was
     *         already recorded; {@code Conflict} or {@code TargetPurged} when the document
     *         moved; {@code WriteDenied} when authority was revoked or rotated
     */
    CommitResult recordUnchanged(NodeAddress address, String operationId, String intentSha256, long expectedRevision,
            RecordedOutcome outcome, List<String> grantIds, Optional<CredentialCheck> credential);

    /** Marks all document references and durably records exact deletion targets; empty if the address is absent. */
    Optional<CatalogRecords.PurgeState> markPurged(ai.protomolt.proto.repo.v2.PurgeDocumentRequest request,
            com.google.protobuf.Timestamp markedAt);

    /** Completes a recorded purge once, after its provider deletes have succeeded. */
    void completePurge(String accountId, String purgeId, com.google.protobuf.Timestamp completedAt);

    // ------------------------------------------------------------------ writer authority

    /** Grants for one account and credential, by unsigned UTF-8 grant ID. */
    List<Grant> grants(String accountId, String issuer, UUID credentialId);

    /** Whether any grant in the account covers this owner scope, for any credential. */
    boolean ownerKnown(String accountId, Predicate<WriterGrant> covers);

    /** The credential's authority row. */
    Optional<Credential> credential(String issuer, UUID credentialId);

    /** Maximum rows in one administrative listing; this is not a document size limit. */
    int MAX_ADMIN_PAGE_SIZE = 1000;

    /**
     * Active and revoked grants in one account, strictly after the grant ID in unsigned
     * UTF-8 order. Administrative: callers must enforce authority before exposing results.
     * Each call observes a fresh transaction, not a snapshot spanning all pages.
     *
     * @param accountId nonblank account scope
     * @param afterGrantId last grant ID returned, or empty for the first page
     * @param limit between 1 and {@link #MAX_ADMIN_PAGE_SIZE}
     * @return at most {@code limit} grants, retaining their exact binary snapshots
     */
    List<Grant> listGrants(String accountId, Optional<String> afterGrantId, int limit);

    /**
     * Credential authority rows for one issuer, ordered by unsigned UUID bytes.
     * Contains identity, generation, principal and revocation state, never secret material.
     * Administrative; each page observes a fresh transaction.
     *
     * @param issuer nonblank issuer scope
     * @param afterCredentialId last UUID returned, or empty for the first page
     * @param limit between 1 and {@link #MAX_ADMIN_PAGE_SIZE}
     * @return at most {@code limit} credential rows
     */
    List<CatalogRecords.ListedCredential> listCredentials(String issuer, Optional<UUID> afterCredentialId, int limit);

    /**
     * Recorded outcomes in one account, newest database timestamp first, then operation
     * ID in unsigned UTF-8 order. Reuse the returned cursor without rounding its timestamp.
     * Administrative; pages are live reads, so new rows before a cursor require a refresh.
     * Authorization failures that were never recorded cannot appear in this listing.
     *
     * @param accountId nonblank account scope
     * @param filter all, rejected, or successful (accession and unchanged) outcomes
     * @param after last row returned, or empty for the first page
     * @param limit between 1 and {@link #MAX_ADMIN_PAGE_SIZE}
     * @return at most {@code limit} stored outcomes with continuation positions
     */
    List<CatalogRecords.ListedOutcome> listRecentOutcomes(String accountId, CatalogRecords.OutcomeFilter filter,
            Optional<CatalogRecords.OutcomeCursor> after, int limit);

    /**
     * Pending relay count and oldest pending time for one account, including purge events.
     * Administrative. This measures repository outbox age, not broker consumer lag.
     *
     * @param accountId nonblank account scope
     * @return one database statement's summary, with its observation time
     */
    CatalogRecords.OutboxSummary outboxSummary(String accountId);

    /** Provisions an immutable grant. Administrative; never reachable from DocumentService. */
    Grant installGrant(WriterGrant grant);

    /** Revokes a grant. Final; prior evidence is kept. */
    void revokeGrant(String grantId);

    /** Registers a credential at generation 1. Administrative. */
    void registerCredential(String issuer, UUID credentialId, String principal);

    /** Moves a credential to its next generation. Administrative. */
    long rotateCredential(String issuer, UUID credentialId);

    /** Revokes a credential's current generation. Final. */
    void revokeCredential(String issuer, UUID credentialId);

    // ------------------------------------------------------------------ outbox

    /** Unrelayed events in commit order. */
    List<OutboxEvent> pendingEvents(int limit);

    /** Stamps an event relayed after the broker acknowledged it. */
    boolean markRelayed(String eventId);

    /**
     * Stamps a batch of events relayed after the broker acknowledged them.
     *
     * @param eventIds the event IDs acknowledged by the broker
     * @return the number of unrelayed rows stamped relayed
     */
    default int markRelayed(List<String> eventIds) {
        int count = 0;
        for (var id : eventIds) if (markRelayed(id)) count++;
        return count;
    }

    /** Counts a failed relay attempt; the event stays pending. */
    void markAttempt(String eventId);

    /**
     * Counts a failed relay attempt for each named event; the events stay pending.
     *
     * @param eventIds the event IDs whose publish attempt failed
     */
    default void markAttempts(List<String> eventIds) {
        for (var id : eventIds) markAttempt(id);
    }

    /** Every outbox event of one document, in revision order. */
    List<DocumentEvent> events(NodeAddress address);

    /**
     * The outbox events of the given revisions of one document, in revision order:
     * one bounded query for one history page. A revision without an event is absent.
     */
    List<DocumentEvent> events(NodeAddress address, List<Long> revisions);

    @Override void close();
}
