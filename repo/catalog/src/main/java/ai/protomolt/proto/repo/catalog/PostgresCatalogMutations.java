package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.Commit;
import ai.protomolt.proto.repo.catalog.CatalogRecords.CommitResult;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Committed;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Conflict;
import ai.protomolt.proto.repo.catalog.CatalogRecords.CredentialCheck;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Current;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Recorded;
import ai.protomolt.proto.repo.catalog.CatalogRecords.RejectionResult;
import ai.protomolt.proto.repo.catalog.CatalogRecords.SourcePurged;
import ai.protomolt.proto.repo.catalog.CatalogRecords.TargetPurged;
import ai.protomolt.proto.repo.catalog.PostgresCatalogProjections.CoreProjection;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentLookup;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.StackRef;
import com.google.protobuf.ByteString;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

import static ai.protomolt.proto.repo.catalog.PostgresCatalogProjections.LOOKUP_ASSIGNMENTS;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogProjections.LOOKUP_COLUMNS;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogProjections.bindLookup;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogProjections.entryBytes;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogProjections.writeDerivedRows;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.bindAddress;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.parseEntry;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.selectCurrent;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.selectOutcome;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.sha256Hex;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.toTimestamp;

/**
 * Transactional document accession commits and operation outcome recording
 * for {@link PostgresCatalog}.
 *
 * <p>Each accession commits in a single READ COMMITTED transaction combining idempotency
 * lookup, writer-authority share-lock rechecks, compare-and-set pointer advancement,
 * carried-object purge checks, deduplicated schema-artifact persistence, and atomic
 * revision, reference, outcome, and outbox inserts.
 */
final class PostgresCatalogMutations {
    private static final String OUTCOME_KEY = "catalog_operation_outcomes_pkey";
    /** Bound on the digests remembered as persisted; past it the set starts again from empty. */
    private static final int KNOWN_ARTIFACTS = 4096;

    /** Account, operation ID, and intent SHA-256 identifying an idempotent save outcome. */
    record OperationKey(String accountId, String operationId, String intentSha256) {}

    /** Grant IDs and optional M2M credential generation rechecked under share locks before recording. */
    record AuthorityScope(List<String> grantIds, Optional<CredentialCheck> credential) {}

    /** The moved pointer's row and the lookup the revision now has: written, sourced or carried. */
    private record Applied(long documentId, Optional<DocumentLookup> lookup) {}

    private final PostgresCatalog catalog;
    /**
     * Schema artifact digests this process has seen committed. Rows are immutable by
     * trigger, so a remembered digest stays persisted; the database stays the truth,
     * and a new process starts empty and sends what it has not seen committed.
     */
    private final Set<String> knownArtifacts = ConcurrentHashMap.newKeySet();
    private final LongAdder artifactsSent = new LongAdder();

    PostgresCatalogMutations(PostgresCatalog catalog) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
    }

    /** Schema artifact rows sent to the database by this process; for tests and diagnostics. */
    long artifactsSent() {
        return artifactsSent.sum();
    }

    /** Commits one accession atomically or reports the recorded, denied, purged, or conflicting state. */
    CommitResult commit(Commit commit) {
        long next = commit.expected().hasNone() ? 1 : Math.addExact(commit.expected().getRevision(), 1);
        var manifest = commit.manifest();
        if (manifest.getRevision() != next || manifest.getPreviousRevision() != next - 1
                || !manifest.getAddress().equals(commit.address()) || !manifest.getOperationId().equals(commit.operationId())
                || !manifest.getIntentSha256().equals(commit.intentSha256())) {
            throw new IllegalArgumentException("Commit records do not describe revision " + next + " of this operation");
        }
        if (commit.event().getRevision() != next || !commit.outcome().hasAccession()
                || commit.outcome().getAccession().getRevision() != next) {
            throw new IllegalArgumentException("Commit outcome and event must describe revision " + next);
        }
        if (!commit.outcome().getAccession().getAddress().equals(commit.address())) {
            throw new IllegalArgumentException("Commit outcome must name the committed address");
        }
        var account = commit.address().getAccountId();
        try (var connection = catalog.dataSource().getConnection()) {
            try {
                var recorded = selectOutcome(connection, account, commit.operationId());
                if (recorded.isPresent()) {
                    connection.rollback();
                    return new Recorded(recorded.get());
                }
                var denied = PostgresCatalogAuthorities.recheckAuthority(
                        connection, commit.grantIds(), commit.credential());
                if (denied.isPresent()) {
                    connection.rollback();
                    return denied.get();
                }
                var applied = compareAndSet(connection, commit, next - 1);
                if (applied.isEmpty()) {
                    connection.rollback();
                } else {
                    var purged = checkCarried(connection, commit.carriedObjects());
                    if (purged.isPresent()) {
                        connection.rollback();
                        return new SourcePurged(purged.get());
                    }
                    var sent = writeAccession(
                            connection, applied.get().documentId(), commit, next, applied.get().lookup());
                    connection.commit();
                    remember(sent);
                    return new Committed();
                }
            } catch (SQLException failure) {
                PostgresCatalog.rollbackQuietly(connection, failure);
                var message = failure.getMessage();
                if (!"23505".equals(failure.getSQLState()) || message == null || !message.contains(OUTCOME_KEY)) {
                    throw CatalogException.from("Catalog commit", failure);
                }
                // The same operation ID committed concurrently elsewhere.
            } catch (RuntimeException failure) {
                connection.rollback();
                throw failure;
            }
        } catch (SQLException failure) {
            throw CatalogException.from("Catalog commit", failure);
        }
        return rereadConflict(account, commit);
    }

    private CommitResult rereadConflict(String account, Commit commit) {
        // A failed transaction's snapshot is not proof that no outcome exists: reread in a fresh one.
        return catalog.inTransaction("Conflict outcome reread", connection -> {
            var recorded = selectOutcome(connection, account, commit.operationId());
            if (recorded.isPresent()) return new Recorded(recorded.get());
            // The failed CAS waited for any competing purge transaction. Its durable marker
            // distinguishes a retired address from an absent document or revision conflict.
            try (var select = connection.prepareStatement("""
                    SELECT purged FROM catalog_documents
                    WHERE account_id = ? AND graph_id = ? AND graph_address_id = ? AND doc_id = ?""")) {
                bindAddress(select, 1, commit.address());
                try (var rows = select.executeQuery()) {
                    if (rows.next() && rows.getBoolean(1)) return new TargetPurged();
                }
            }
            var current = selectCurrent(connection, commit.address(), false);
            return new Conflict(
                    current.map(Current::revision).orElse(0L),
                    current.map(Current::tombstone).orElse(false));
        });
    }

    /** Records a terminal rejection after share-locking and rechecking writer authority. */
    RejectionResult recordRejection(
            OperationKey operation,
            RecordedOutcome outcome,
            AuthorityScope authority,
            NodeAddress address,
            boolean creating) {
        if (!outcome.hasRejection()) {
            throw new IllegalArgumentException("Only a rejection is recorded without an accession");
        }
        if (!operation.accountId().equals(address.getAccountId())) {
            throw new IllegalArgumentException("Rejection address must belong to the operation account");
        }
        return catalog.inTransaction("Rejection record", connection -> {
            var existing = selectOutcome(connection, operation.accountId(), operation.operationId());
            if (existing.isPresent()) return new Recorded(existing.get());
            var denied = PostgresCatalogAuthorities.recheckAuthority(
                    connection, authority.grantIds(), authority.credential());
            if (denied.isPresent()) return denied.get();
            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_operation_outcomes (account_id, operation_id, intent_sha256, outcome, recorded_at,
                        rejection_address, rejection_create, rejection_issuer, rejection_credential_id)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING""")) {
                insert.setString(1, operation.accountId());
                insert.setString(2, operation.operationId());
                insert.setString(3, operation.intentSha256());
                insert.setBytes(4, outcome.toByteArray());
                insert.setTimestamp(5, toTimestamp(outcome.getRecordedAt()));
                insert.setBytes(6, address.toByteArray());
                insert.setBoolean(7, creating);
                insert.setString(8, authority.credential().map(CredentialCheck::issuer).orElse(null));
                insert.setObject(9, authority.credential().map(CredentialCheck::credentialId).orElse(null));
                insert.executeUpdate();
            }
            return new Recorded(selectOutcome(connection, operation.accountId(), operation.operationId())
                    .orElseThrow(() -> new IllegalStateException("Recorded rejection is not readable")));
        });
    }

    /** Records an unchanged save outcome under a share lock on the live expected revision. */
    CommitResult recordUnchanged(
            NodeAddress address,
            OperationKey operation,
            long expectedRevision,
            RecordedOutcome outcome,
            AuthorityScope authority) {
        if (!outcome.hasUnchanged() || outcome.getUnchanged().getRevision() != expectedRevision
                || !outcome.getUnchanged().getAddress().equals(address)) {
            throw new IllegalArgumentException("An unchanged outcome names the expected revision of its own address");
        }
        // Unsigned UTF-8 order, as commit locks them.
        var grants = authority.grantIds().stream()
                .map(Objects::requireNonNull)
                .distinct()
                .sorted(CatalogRecords::compareUtf8)
                .toList();
        var account = operation.accountId();
        return catalog.inTransaction("Unchanged outcome record", connection -> {
            var existing = selectOutcome(connection, account, operation.operationId());
            if (existing.isPresent()) return new Recorded(existing.get());
            var denied = PostgresCatalogAuthorities.recheckAuthority(connection, grants, authority.credential());
            if (denied.isPresent()) return denied.get();
            long documentId;
            // A share lock: a concurrent commit moving the pointer waits for this record.
            try (var select = connection.prepareStatement("""
                    SELECT document_id, current_revision, tombstone, purged FROM catalog_documents
                    WHERE account_id = ? AND graph_id = ? AND graph_address_id = ? AND doc_id = ? FOR SHARE""")) {
                bindAddress(select, 1, address);
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) return new Conflict(0, false);
                    if (rows.getBoolean(4)) return new TargetPurged();
                    if (rows.getLong(2) != expectedRevision || rows.getBoolean(3)) {
                        return new Conflict(rows.getLong(2), rows.getBoolean(3));
                    }
                    documentId = rows.getLong(1);
                }
            }
            int inserted;
            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_operation_outcomes (account_id, operation_id, intent_sha256, document_id, revision,
                        outcome, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING""")) {
                insert.setString(1, account);
                insert.setString(2, operation.operationId());
                insert.setString(3, operation.intentSha256());
                insert.setLong(4, documentId);
                insert.setLong(5, expectedRevision);
                insert.setBytes(6, outcome.toByteArray());
                insert.setTimestamp(7, toTimestamp(outcome.getRecordedAt()));
                inserted = insert.executeUpdate();
            }
            if (inserted == 0) {
                return new Recorded(selectOutcome(connection, account, operation.operationId())
                        .orElseThrow(() -> new IllegalStateException("Concurrently recorded outcome is not readable")));
            }
            return new Committed();
        });
    }

    /**
     * Moves the pointer from {@code expectedRevision}; empty when the document is
     * elsewhere. The entry and its lookup columns follow: a create or a CORE write
     * sets them from the commit's lookup, a tombstone clears them, and a commit
     * that carries CORE keeps the row's current lookup.
     */
    private static Optional<Applied> compareAndSet(Connection connection, Commit commit, long expectedRevision)
            throws SQLException {
        var address = commit.address();
        var manifest = commit.manifest();
        boolean create = commit.expected().hasNone();
        boolean tombstone = manifest.getTombstone();
        var now = toTimestamp(manifest.getCommittedAt());
        if (create) {
            var lookup = commit.lookup();
            var entry = entryBytes(manifest, lookup);
            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_documents (account_id, graph_id, graph_address_id, doc_id, current_revision,
                        tombstone, updated_at, catalog_entry, catalog_entry_sha256, committed_nanos, lookup_title, lookup_document_type,
                        lookup_source_uri, lookup_source_mime_type, lookup_language, lookup_author, lookup_category,
                        lookup_datasource_id, lookup_connector_id, owner_datasource_id, owner_module_id)
                    VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING RETURNING document_id""")) {
                bindAddress(insert, 1, address);
                insert.setBoolean(5, tombstone);
                insert.setTimestamp(6, now);
                insert.setBytes(7, entry);
                insert.setString(8, sha256Hex(entry));
                bindLookup(insert, 9, manifest, lookup);
                try (var rows = insert.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    long documentId = rows.getLong(1);
                    writeDerivedRows(
                            connection, documentId, new CoreProjection(lookup, commit.links(), commit.concepts()));
                    return Optional.of(new Applied(documentId, lookup));
                }
            }
        }
        Optional<DocumentLookup> lookup = commit.lookup();
        boolean carried = !tombstone && lookup.isEmpty();
        if (carried) {
            // CORE is unchanged: the current row's lookup stays, under the row lock the update takes next.
            try (var select = connection.prepareStatement("""
                    SELECT catalog_entry, catalog_entry_sha256 FROM catalog_documents
                    WHERE account_id = ? AND graph_id = ? AND graph_address_id = ? AND doc_id = ? AND current_revision = ?
                    AND NOT purged FOR UPDATE""")) {
                bindAddress(select, 1, address);
                select.setLong(5, expectedRevision);
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    var current = parseEntry(rows.getBytes(1), rows.getString(2), address);
                    if (!current.hasLookup()) throw new CatalogDataLoss("Current catalog entry has no lookup to carry");
                    lookup = Optional.of(current.getLookup());
                }
            }
        }
        var entry = entryBytes(manifest, lookup);
        try (var update = connection.prepareStatement(
                "UPDATE catalog_documents SET current_revision = current_revision + 1, tombstone = ?, updated_at = ?, "
                        + "catalog_entry = ?, catalog_entry_sha256 = ?, " + LOOKUP_ASSIGNMENTS
                        + " WHERE account_id = ? AND graph_id = ? AND graph_address_id = ? AND doc_id = ? "
                        + "AND current_revision = ? AND NOT purged AND (NOT ? OR NOT tombstone) RETURNING document_id")) {
            update.setBoolean(1, tombstone);
            update.setTimestamp(2, now);
            update.setBytes(3, entry);
            update.setString(4, sha256Hex(entry));
            bindLookup(update, 5, manifest, lookup);
            int next = 5 + LOOKUP_COLUMNS;
            bindAddress(update, next, address);
            update.setLong(next + 4, expectedRevision);
            update.setBoolean(next + 5, tombstone);
            try (var rows = update.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                long documentId = rows.getLong(1);
                // A carried CORE keeps its metadata, link and concept rows; a write or source
                // replaces them, and a tombstone, which carries none, clears them.
                if (!carried) {
                    writeDerivedRows(
                            connection, documentId, new CoreProjection(lookup, commit.links(), commit.concepts()));
                }
                return Optional.of(new Applied(documentId, lookup));
            }
        }
    }

    /**
     * Share-locks carried objects, part and blob references alike, so a purge cannot
     * mark them while this commit references them. Rows are locked in
     * {@code (stack_id, object_key)} order, the order purge takes them in.
     */
    private static Optional<StackRef> checkCarried(Connection connection, List<StackRef> carried) throws SQLException {
        var ordered = carried.stream()
                .sorted(Comparator.comparing(StackRef::getStackId, CatalogRecords::compareUtf8)
                        .thenComparing(StackRef::getKey, CatalogRecords::compareUtf8))
                .toList();
        try (var select = connection.prepareStatement(
                "SELECT purged, sha256, length FROM catalog_objects WHERE stack_id = ? AND object_key = ? FOR SHARE")) {
            for (var ref : ordered) {
                select.setString(1, ref.getStackId());
                select.setString(2, ref.getKey());
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) {
                        throw new CatalogDataLoss("Carried object is not in the catalog: " + ref.getKey());
                    }
                    if (!rows.getString(2).equals(ref.getSha256()) || rows.getLong(3) != ref.getLength()) {
                        throw new CatalogDataLoss("Carried object differs from its catalog record: " + ref.getKey());
                    }
                    if (rows.getBoolean(1)) return Optional.of(ref);
                }
            }
        }
        return Optional.empty();
    }

    private void remember(List<String> digests) {
        if (knownArtifacts.size() + digests.size() > KNOWN_ARTIFACTS) knownArtifacts.clear();
        knownArtifacts.addAll(digests);
    }

    /** Writes the accession's rows and returns the schema artifact digests sent to PostgreSQL. */
    private List<String> writeAccession(
            Connection connection, long documentId, Commit commit, long revision, Optional<DocumentLookup> lookup)
            throws SQLException {
        var now = Timestamp.from(Instant.now());
        insertNewObjects(connection, commit.newObjects(), now);
        var sent = insertSchemaArtifacts(connection, commit.artifacts());
        insertRevisionAndRefs(connection, documentId, commit, revision, lookup);
        insertOutcomeAndOutbox(connection, documentId, commit, revision, now);
        return sent;
    }

    private static void insertNewObjects(Connection connection, List<StackRef> newObjects, Timestamp now)
            throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO catalog_objects (stack_id, object_key, sha256, length, created_at) VALUES (?, ?, ?, ?, ?)""")) {
            for (var ref : newObjects) {
                insert.setString(1, ref.getStackId());
                insert.setString(2, ref.getKey());
                insert.setString(3, ref.getSha256());
                insert.setLong(4, ref.getLength());
                insert.setTimestamp(5, now);
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    private List<String> insertSchemaArtifacts(Connection connection, Map<String, ByteString> artifacts)
            throws SQLException {
        // Only artifacts this process has not seen committed are sent (#327).
        var sent = new ArrayList<String>();
        try (var insert = connection.prepareStatement(
                "INSERT INTO catalog_schema_artifacts (sha256, content) VALUES (?, ?) ON CONFLICT DO NOTHING")) {
            for (Map.Entry<String, ByteString> artifact : artifacts.entrySet()) {
                if (knownArtifacts.contains(artifact.getKey())) continue;
                var bytes = artifact.getValue().toByteArray();
                if (!sha256Hex(bytes).equals(artifact.getKey())) {
                    throw new IllegalArgumentException("Schema artifact differs from its digest");
                }
                insert.setString(1, artifact.getKey());
                insert.setBytes(2, bytes);
                insert.addBatch();
                sent.add(artifact.getKey());
            }
            if (!sent.isEmpty()) insert.executeBatch();
        }
        artifactsSent.add(sent.size());
        return sent;
    }

    private static void insertRevisionAndRefs(
            Connection connection, long documentId, Commit commit, long revision, Optional<DocumentLookup> lookup)
            throws SQLException {
        var manifest = commit.manifest();
        var manifestBytes = manifest.toByteArray();
        try (var insert = connection.prepareStatement("""
                INSERT INTO catalog_revisions (document_id, revision, previous_revision, operation_id, intent_sha256,
                    tombstone, validation_status, committed_at, manifest, manifest_sha256, structured_data_type)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""")) {
            insert.setLong(1, documentId);
            insert.setLong(2, revision);
            insert.setLong(3, revision - 1);
            insert.setString(4, commit.operationId());
            insert.setString(5, commit.intentSha256());
            insert.setBoolean(6, manifest.getTombstone());
            insert.setShort(7, (short) manifest.getValidation().getStatusValue());
            insert.setTimestamp(8, toTimestamp(manifest.getCommittedAt()));
            insert.setBytes(9, manifestBytes);
            insert.setString(10, sha256Hex(manifestBytes));
            insert.setString(11, lookup.filter(DocumentLookup::hasStructuredDataType)
                    .map(DocumentLookup::getStructuredDataType).orElse(null));
            insert.executeUpdate();
        }
        try (var insert = connection.prepareStatement("""
                INSERT INTO catalog_part_refs (document_id, revision, ordinal, selector, state, stack_id, object_key,
                    written_in_revision) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""")) {
            for (int ordinal = 0; ordinal < manifest.getPartsCount(); ordinal++) {
                var part = manifest.getParts(ordinal);
                var entry = part.getEntry();
                insert.setLong(1, documentId);
                insert.setLong(2, revision);
                insert.setInt(3, ordinal);
                insert.setBytes(4, entry.getSelector().toByteArray());
                insert.setShort(5, (short) entry.getStateValue());
                boolean present = entry.getState() == PartState.PART_STATE_PRESENT;
                insert.setString(6, present ? part.getRef().getStackId() : null);
                insert.setString(7, present ? part.getRef().getKey() : null);
                insert.setLong(8, entry.getWrittenInRevision());
                insert.addBatch();
            }
            insert.executeBatch();
        }
        try (var insert = connection.prepareStatement("""
                INSERT INTO catalog_blob_refs (document_id, revision, blob_id, stack_id, object_key)
                VALUES (?, ?, ?, ?, ?)""")) {
            for (var part : manifest.getPartsList()) {
                for (var blob : part.getBlobRefsList()) {
                    insert.setLong(1, documentId);
                    insert.setLong(2, revision);
                    insert.setString(3, blob.getBlobId());
                    insert.setString(4, blob.getRef().getStackId());
                    insert.setString(5, blob.getRef().getKey());
                    insert.addBatch();
                }
            }
            insert.executeBatch();
        }
    }

    private static void insertOutcomeAndOutbox(
            Connection connection, long documentId, Commit commit, long revision, Timestamp now)
            throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO catalog_operation_outcomes (account_id, operation_id, intent_sha256, document_id, revision,
                    outcome, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?)""")) {
            insert.setString(1, commit.address().getAccountId());
            insert.setString(2, commit.operationId());
            insert.setString(3, commit.intentSha256());
            insert.setLong(4, documentId);
            insert.setLong(5, revision);
            insert.setBytes(6, commit.outcome().toByteArray());
            insert.setTimestamp(7, toTimestamp(commit.outcome().getRecordedAt()));
            insert.executeUpdate();
        }
        try (var insert = connection.prepareStatement("""
                INSERT INTO catalog_outbox (event_id, document_id, revision, event_key, payload, created_at)
                VALUES (?, ?, ?, ?, ?, ?)""")) {
            insert.setString(1, commit.event().getEventId());
            insert.setLong(2, documentId);
            insert.setLong(3, revision);
            insert.setString(4, CatalogRecords.eventKey(commit.address()));
            insert.setBytes(5, commit.event().toByteArray());
            insert.setTimestamp(6, now);
            insert.executeUpdate();
        }
    }
}
