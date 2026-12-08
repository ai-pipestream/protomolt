package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.Commit;
import ai.protomolt.proto.repo.catalog.CatalogRecords.CommitResult;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Credential;
import ai.protomolt.proto.repo.catalog.CatalogRecords.CredentialCheck;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Current;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Grant;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Outcome;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutboxEvent;
import ai.protomolt.proto.repo.catalog.CatalogRecords.RejectionResult;
import ai.protomolt.proto.repo.catalog.PostgresCatalogMutations.AuthorityScope;
import ai.protomolt.proto.repo.catalog.PostgresCatalogMutations.OperationKey;
import ai.protomolt.proto.repo.catalog.PostgresCatalogProjections.CoreProjection;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import ai.protomolt.proto.repo.v2.DocumentLookup;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.StackRecord;
import ai.protomolt.proto.repo.v2.StoredManifest;
import ai.protomolt.proto.repo.v2.WriterGrant;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnsafeByteOperations;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Predicate;
import javax.sql.DataSource;

import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.bindAddress;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.parseManifest;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.selectCurrent;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.selectOutcome;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.sha256Hex;

/**
 * The PostgreSQL catalog (requirements §7). A save commits in one READ COMMITTED
 * transaction: outcome lookup, writer-authority recheck under share locks,
 * compare-and-set of the current-revision pointer, purge check of carried
 * objects, then the revision, part references, outcome and outbox event. The
 * compare-and-set is the only coordination between hosts; there are no leases.
 */
public final class PostgresCatalog implements Catalog, CatalogAdministration {
    private final DataSource dataSource;
    private final HikariDataSource owned;
    private final PostgresCatalogMutations mutations = new PostgresCatalogMutations(this);

    /** Opens a pool and applies the baseline. */
    public PostgresCatalog(CatalogConfig config) {
        this(config, null);
    }

    /**
     * Opens a pool whose connections live in {@code schema} and applies the baseline
     * there. A catalog co-hosted with a repository ledger database needs its own
     * schema: the ledger's Flyway history occupies the default schema, and the
     * baseline refuses any schema that already holds objects it did not create.
     *
     * @param config the pool configuration
     * @param schema the catalog's dedicated schema name ({@code [a-z_][a-z0-9_]*}),
     *        or null or blank for the connection default
     */
    public PostgresCatalog(CatalogConfig config, String schema) {
        var hikari = new HikariConfig();
        hikari.setJdbcUrl(config.jdbcUrl());
        hikari.setUsername(config.username());
        hikari.setPassword(config.password());
        hikari.setMaximumPoolSize(config.maxPoolSize());
        hikari.setAutoCommit(false);
        hikari.setTransactionIsolation("TRANSACTION_READ_COMMITTED");
        hikari.setPoolName("repo-catalog");
        // An unreachable catalog surfaces as UNAVAILABLE quickly rather than as a hang.
        hikari.setConnectionTimeout(10_000);
        String dedicated = schema == null || schema.isBlank() ? null : schema;
        if (dedicated != null) {
            if (!isSchemaName(dedicated)) {
                throw new IllegalArgumentException("Catalog schema must match [a-z_][a-z0-9_]*: " + dedicated);
            }
            hikari.setSchema(dedicated);
        }
        this.owned = new HikariDataSource(hikari);
        this.dataSource = owned;
        try {
            if (dedicated != null) {
                // The name is validated above; DDL takes no bind parameters.
                try (var connection = owned.getConnection(); var statement = connection.createStatement()) {
                    statement.execute("CREATE SCHEMA IF NOT EXISTS " + dedicated);
                    connection.commit();
                } catch (SQLException failure) {
                    throw CatalogException.from("Catalog schema creation", failure);
                }
            }
            CatalogBaseline.apply(dataSource);
        } catch (RuntimeException failure) {
            owned.close();
            throw failure;
        }
    }

    /** A dedicated catalog schema is a plain PostgreSQL identifier ({@code [a-z_][a-z0-9_]*}); nothing else is accepted. */
    private static boolean isSchemaName(String name) {
        if (name == null || name.isEmpty()) return false;
        char first = name.charAt(0);
        if (!((first >= 'a' && first <= 'z') || first == '_')) return false;
        for (int i = 1; i < name.length(); i++) {
            char c = name.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')) return false;
        }
        return true;
    }

    @Override public void close() {
        if (owned != null) owned.close();
    }

    // ------------------------------------------------------------------ stacks

    /** Reads a retained stack by ID without changing its physical identity. */
    public Optional<StackRecord> stack(String stackId) {
        return inTransaction("Stack lookup", connection -> {
            try (var query = connection.prepareStatement(
                    "SELECT record, stack_id, provider, endpoint, namespace FROM catalog_stacks WHERE stack_id = ?")) {
                query.setString(1, stackId);
                try (var rows = query.executeQuery()) {
                    return readStack(rows);
                }
            }
        });
    }

    /** Finds the canonical retained stack for an exact physical namespace. */
    public Optional<StackRecord> stack(String provider, String endpoint, String namespace) {
        return inTransaction("Stack namespace lookup", connection -> {
            try (var query = connection.prepareStatement(
                    "SELECT record, stack_id, provider, endpoint, namespace FROM catalog_stacks WHERE provider = ? AND endpoint = ? AND namespace = ?")) {
                query.setString(1, provider);
                query.setString(2, endpoint);
                query.setString(3, namespace);
                try (var rows = query.executeQuery()) {
                    return readStack(rows);
                }
            }
        });
    }

    private static Optional<StackRecord> readStack(ResultSet rows) throws SQLException {
        if (!rows.next()) return Optional.empty();
        final StackRecord record;
        try {
            record = StackRecord.parseFrom(rows.getBytes(1));
        } catch (InvalidProtocolBufferException invalid) {
            throw new CatalogDataLoss("Invalid retained stack record", invalid);
        }
        if (!record.getStackId().equals(rows.getString(2))
                || !record.getProvider().equals(rows.getString(3))
                || !record.getEndpoint().equals(rows.getString(4))
                || !record.getNamespace().equals(rows.getString(5))) {
            throw new CatalogDataLoss("Retained stack identity differs from catalog columns");
        }
        return Optional.of(record);
    }

    /** Returns the stack ID recorded for this namespace, recording it on first use. */
    @Override public String registerStack(StackRecord record) {
        CatalogEntries.requireStorableStack(record);
        return inTransaction("Stack registration", connection -> {
            if (record.getProvider().equals("redis") || record.getProvider().equals("valkey")) {
                var aliased = findRedisCompatibleStack(connection, record);
                if (aliased.isPresent()) return aliased.get();
            }
            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_stacks (stack_id, provider, endpoint, namespace, record, created_at)
                    VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING""")) {
                insert.setString(1, record.getStackId());
                insert.setString(2, record.getProvider());
                insert.setString(3, record.getEndpoint());
                insert.setString(4, record.getNamespace());
                insert.setBytes(5, record.toByteArray());
                insert.setTimestamp(6, Timestamp.from(Instant.now()));
                insert.executeUpdate();
            }
            try (var existing = connection.prepareStatement(
                    "SELECT provider, endpoint, namespace FROM catalog_stacks WHERE stack_id = ?")) {
                existing.setString(1, record.getStackId());
                try (var rows = existing.executeQuery()) {
                    if (rows.next() && (!record.getProvider().equals(rows.getString(1))
                            || !record.getEndpoint().equals(rows.getString(2))
                            || !record.getNamespace().equals(rows.getString(3)))) {
                        throw new IllegalStateException("Stack ID " + record.getStackId() + " already names another namespace");
                    }
                }
            }
            try (var select = connection.prepareStatement(
                    "SELECT stack_id FROM catalog_stacks WHERE provider = ? AND endpoint = ? AND namespace = ?")) {
                select.setString(1, record.getProvider());
                select.setString(2, record.getEndpoint());
                select.setString(3, record.getNamespace());
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) {
                        throw new IllegalStateException("Stack ID " + record.getStackId() + " already names another namespace");
                    }
                    return rows.getString(1);
                }
            }
        });
    }

    private static Optional<String> findRedisCompatibleStack(Connection connection, StackRecord record)
            throws SQLException {
        // Both installed factories use RedisObjectKeys. Serialize alias
        // registrations across hosts before choosing the canonical row.
        try (var lock = connection.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
            lock.setString(1, "redis-stack:" + record.getEndpoint().length() + ":"
                    + record.getEndpoint() + record.getNamespace());
            lock.execute();
        }
        try (var existing = connection.prepareStatement(
                "SELECT record, stack_id, provider, endpoint, namespace FROM catalog_stacks WHERE stack_id = ?")) {
            existing.setString(1, record.getStackId());
            try (var rows = existing.executeQuery()) {
                var retained = readStack(rows);
                if (retained.isPresent()) {
                    var row = retained.get();
                    if ((row.getProvider().equals("redis") || row.getProvider().equals("valkey"))
                            && row.getEndpoint().equals(record.getEndpoint())
                            && row.getNamespace().equals(record.getNamespace())) {
                        return Optional.of(row.getStackId());
                    }
                    throw new IllegalStateException("Stack ID " + record.getStackId() + " already names another namespace");
                }
            }
        }
        try (var existing = connection.prepareStatement(
                "SELECT record, stack_id, provider, endpoint, namespace FROM catalog_stacks WHERE provider IN ('redis', 'valkey') AND endpoint = ? AND namespace = ?")) {
            existing.setString(1, record.getEndpoint());
            existing.setString(2, record.getNamespace());
            try (var rows = existing.executeQuery()) {
                var retained = readStack(rows);
                if (retained.isPresent()) {
                    if (rows.next()) throw new CatalogDataLoss("Multiple stacks name one Redis-compatible namespace");
                    return Optional.of(retained.get().getStackId());
                }
            }
        }
        return Optional.empty();
    }

    // ------------------------------------------------------------------ reads

    /** The recorded outcome for an operation ID, read in a fresh transaction. */
    @Override public Optional<Outcome> outcome(String accountId, String operationId) {
        return inTransaction("Outcome lookup", connection -> selectOutcome(connection, accountId, operationId));
    }

    /** The document's current-revision pointer. */
    @Override public Optional<Current> current(NodeAddress address) {
        return inTransaction("Current revision lookup", connection -> selectCurrent(connection, address, false));
    }

    /** One accession's stored manifest; its stored digest is verified. */
    @Override public Optional<StoredManifest> manifest(NodeAddress address, long revision) {
        return inTransaction("Manifest lookup", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT r.manifest, r.manifest_sha256 FROM catalog_revisions r
                    JOIN catalog_documents d ON d.document_id = r.document_id
                    WHERE d.account_id = ? AND d.graph_id = ? AND d.graph_address_id = ? AND d.doc_id = ?
                      AND NOT d.purged AND r.revision = ?""")) {
                bindAddress(select, 1, address);
                select.setLong(5, revision);
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    return Optional.of(parseManifest(rows.getBytes(1), rows.getString(2), address, revision));
                }
            }
        });
    }

    /** The document's current-revision manifest, read in a single transaction. */
    @Override public Optional<StoredManifest> currentManifest(NodeAddress address) {
        return inTransaction("Current manifest lookup", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT d.current_revision, r.manifest, r.manifest_sha256
                    FROM catalog_documents d
                    LEFT JOIN catalog_revisions r ON r.document_id = d.document_id AND r.revision = d.current_revision
                    WHERE d.account_id = ? AND d.graph_id = ? AND d.graph_address_id = ? AND d.doc_id = ?
                      AND NOT d.purged""")) {
                bindAddress(select, 1, address);
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    long revision = rows.getLong(1);
                    byte[] bytes = rows.getBytes(2);
                    if (bytes == null) throw new CatalogDataLoss("Current revision has no manifest");
                    return Optional.of(parseManifest(bytes, rows.getString(3), address, revision));
                }
            }
        });
    }

    /** Stored manifests below {@code beforeRevision}, newest first. */
    @Override public List<StoredManifest> revisions(NodeAddress address, long beforeRevision, int limit) {
        return inTransaction("Revision history", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT r.manifest, r.manifest_sha256, r.revision FROM catalog_revisions r
                    JOIN catalog_documents d ON d.document_id = r.document_id
                    WHERE d.account_id = ? AND d.graph_id = ? AND d.graph_address_id = ? AND d.doc_id = ?
                      AND NOT d.purged AND r.revision < ? ORDER BY r.revision DESC LIMIT ?""")) {
                bindAddress(select, 1, address);
                select.setLong(5, beforeRevision);
                select.setInt(6, limit);
                var result = new ArrayList<StoredManifest>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        result.add(parseManifest(rows.getBytes(1), rows.getString(2), address, rows.getLong(3)));
                    }
                }
                return result;
            }
        });
    }

    /** Retained schema bytes by SHA-256. */
    @Override public Optional<ByteString> artifact(String sha256) {
        return inTransaction("Schema artifact lookup", connection -> {
            try (var select = connection.prepareStatement(
                    "SELECT content FROM catalog_schema_artifacts WHERE sha256 = ?")) {
                select.setString(1, sha256);
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    var raw = rows.getBytes(1);
                    if (!sha256Hex(raw).equals(sha256)) {
                        throw new CatalogDataLoss("Retained schema artifact differs from its digest");
                    }
                    return Optional.of(UnsafeByteOperations.unsafeWrap(raw));
                }
            }
        });
    }

    /** Retained schema artifact length by SHA-256, without reading its content. */
    @Override public OptionalLong artifactLength(String sha256) {
        return inTransaction("Schema artifact length lookup", connection -> {
            try (var select = connection.prepareStatement(
                    "SELECT octet_length(content) FROM catalog_schema_artifacts WHERE sha256 = ?")) {
                select.setString(1, sha256);
                try (var rows = select.executeQuery()) {
                    return rows.next() ? OptionalLong.of(rows.getLong(1)) : OptionalLong.empty();
                }
            }
        });
    }

    // ------------------------------------------------------------------ listing & links

    @Override public List<CatalogRecords.ListedDocument> documents(
            CatalogRecords.Listing listing, Optional<CatalogRecords.Cursor> after, int limit) {
        return PostgresCatalogQueries.documents(this, listing, after, limit);
    }

    @Override public boolean rewriteEntry(
            NodeAddress address,
            long revision,
            Optional<DocumentLookup> lookup,
            List<CatalogRecords.Link> links,
            List<CatalogRecords.ConceptTag> concepts) {
        return PostgresCatalogProjections.rewriteEntry(
                this, address, revision, new CoreProjection(lookup, links, concepts));
    }

    @Override public List<CatalogRecords.ConceptTag> concepts(NodeAddress address) {
        return PostgresCatalogQueries.concepts(this, address);
    }

    @Override public Optional<CatalogRecords.LinkTarget> linkTarget(NodeAddress target, OptionalLong revision) {
        return PostgresCatalogQueries.linkTarget(this, target, revision);
    }

    @Override public boolean rewriteRevisionType(
            NodeAddress address, long revision, Optional<String> structuredDataType) {
        return PostgresCatalogProjections.rewriteRevisionType(this, address, revision, structuredDataType);
    }

    @Override public List<CatalogRecords.Link> links(NodeAddress address) {
        return PostgresCatalogQueries.links(this, address);
    }

    @Override public List<CatalogRecords.Backlink> backlinks(
            NodeAddress target,
            Optional<String> relation,
            Optional<CatalogRecords.BacklinkCursor> after,
            int limit) {
        return PostgresCatalogQueries.backlinks(this, target, relation, after, limit);
    }

    // ------------------------------------------------------------------ commits & purges

    @Override public Optional<CatalogRecords.PurgeState> markPurged(
            PurgeDocumentRequest request, com.google.protobuf.Timestamp markedAt) {
        return inTransaction("Purge mark", connection -> PostgresPurges.mark(connection, request, markedAt));
    }

    @Override public void completePurge(String accountId, String purgeId, com.google.protobuf.Timestamp completedAt) {
        inTransaction("Purge completion", connection -> {
            PostgresPurges.complete(connection, accountId, purgeId, completedAt);
            return null;
        });
    }

    /** Commits one accession, or reports why it did not. Never partial. */
    @Override public CommitResult commit(Commit commit) {
        return mutations.commit(commit);
    }

    /**
     * Records a terminal rejection. Returns the stored outcome, which is another
     * request's when the operation ID was already recorded.
     */
    @Override public RejectionResult recordRejection(
            String accountId,
            String operationId,
            String intentSha256,
            RecordedOutcome outcome,
            List<String> grantIds,
            Optional<CredentialCheck> credential,
            NodeAddress address,
            boolean creating) {
        return mutations.recordRejection(
                new OperationKey(accountId, operationId, intentSha256),
                outcome,
                new AuthorityScope(grantIds, credential),
                address,
                creating);
    }

    @Override public CommitResult recordUnchanged(
            NodeAddress address,
            String operationId,
            String intentSha256,
            long expectedRevision,
            RecordedOutcome outcome,
            List<String> grantIds,
            Optional<CredentialCheck> credential) {
        return mutations.recordUnchanged(
                address,
                new OperationKey(address.getAccountId(), operationId, intentSha256),
                expectedRevision,
                outcome,
                new AuthorityScope(grantIds, credential));
    }

    /** Schema artifact rows sent to the database by this process; for tests and diagnostics. */
    public long artifactsSent() {
        return mutations.artifactsSent();
    }

    // ------------------------------------------------------------------ writer authority (administration)

    /** Provisions an immutable grant. Administrative; never reachable from DocumentService. */
    @Override public Grant installGrant(WriterGrant grant) {
        return PostgresCatalogAuthorities.installGrant(this, grant);
    }

    /** Revokes a grant. Final; prior evidence is kept. */
    @Override public void revokeGrant(String grantId) {
        PostgresCatalogAuthorities.revokeGrant(this, grantId);
    }

    /** Grants for one account and credential, by unsigned UTF-8 grant ID. */
    @Override public List<Grant> grants(String accountId, String issuer, UUID credentialId) {
        return PostgresCatalogAuthorities.grants(this, accountId, issuer, credentialId);
    }

    /** Whether any grant in the account covers this owner scope, for any credential. */
    @Override public boolean ownerKnown(String accountId, Predicate<WriterGrant> covers) {
        return PostgresCatalogAuthorities.ownerKnown(this, accountId, covers);
    }

    /** Registers a credential at generation 1. Administrative. */
    @Override public void registerCredential(String issuer, UUID credentialId, String principal) {
        PostgresCatalogAuthorities.registerCredential(this, issuer, credentialId, principal);
    }

    /** Moves a credential to its next generation. Administrative. */
    @Override public long rotateCredential(String issuer, UUID credentialId) {
        return PostgresCatalogAuthorities.rotateCredential(this, issuer, credentialId);
    }

    /** Revokes a credential's current generation. Final. */
    @Override public void revokeCredential(String issuer, UUID credentialId) {
        PostgresCatalogAuthorities.revokeCredential(this, issuer, credentialId);
    }

    /** The credential's authority row. */
    @Override public Optional<Credential> credential(String issuer, UUID credentialId) {
        return PostgresCatalogAuthorities.credential(this, issuer, credentialId);
    }

    @Override public List<Grant> listGrants(String accountId, Optional<String> afterGrantId, int limit) {
        return PostgresCatalogAdminQueries.listGrants(this, accountId, afterGrantId, limit);
    }

    @Override public List<CatalogRecords.ListedCredential> listCredentials(
            String issuer, Optional<UUID> afterCredentialId, int limit) {
        return PostgresCatalogAdminQueries.listCredentials(this, issuer, afterCredentialId, limit);
    }

    @Override public List<CatalogRecords.ListedOutcome> listRecentOutcomes(
            String accountId,
            CatalogRecords.OutcomeFilter filter,
            Optional<CatalogRecords.OutcomeCursor> after,
            int limit) {
        return PostgresCatalogAdminQueries.listRecentOutcomes(this, accountId, filter, after, limit);
    }

    @Override public CatalogRecords.OutboxSummary outboxSummary(String accountId) {
        return PostgresCatalogAdminQueries.outboxSummary(this, accountId);
    }

    // ------------------------------------------------------------------ outbox

    /** Unrelayed events in commit order. */
    @Override public List<OutboxEvent> pendingEvents(int limit) {
        return PostgresCatalogOutbox.pendingEvents(this, limit);
    }

    /** Stamps an event relayed after the broker acknowledged it. */
    @Override public boolean markRelayed(String eventId) {
        return PostgresCatalogOutbox.markRelayed(this, eventId);
    }

    /** Stamps a batch of events relayed after the broker acknowledged them. */
    @Override public int markRelayed(List<String> eventIds) {
        return PostgresCatalogOutbox.markRelayed(this, eventIds);
    }

    /** Counts a failed relay attempt; the event stays pending. */
    @Override public void markAttempt(String eventId) {
        PostgresCatalogOutbox.markAttempt(this, eventId);
    }

    /** Counts a failed relay attempt for each named event; the events stay pending. */
    @Override public void markAttempts(List<String> eventIds) {
        PostgresCatalogOutbox.markAttempts(this, eventIds);
    }

    /** Every outbox event of one document, in revision order. */
    @Override public List<DocumentEvent> events(NodeAddress address) {
        return PostgresCatalogOutbox.events(this, address);
    }

    @Override public List<DocumentEvent> events(NodeAddress address, List<Long> revisions) {
        return PostgresCatalogOutbox.events(this, address, revisions);
    }

    // ------------------------------------------------------------------ helpers

    @FunctionalInterface interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    DataSource dataSource() {
        return dataSource;
    }

    <T> T inTransaction(String operation, Work<T> work) {
        try (var connection = dataSource.getConnection()) {
            try {
                var result = work.run(connection);
                connection.commit();
                return result;
            } catch (SQLException failure) {
                rollbackQuietly(connection, failure);
                throw CatalogException.from(operation, failure);
            } catch (RuntimeException failure) {
                connection.rollback();
                throw failure;
            }
        } catch (SQLException failure) {
            throw CatalogException.from(operation, failure);
        }
    }

    static void rollbackQuietly(Connection connection, SQLException failure) {
        try {
            connection.rollback();
        } catch (SQLException rollback) {
            failure.addSuppressed(rollback);
        }
    }
}
