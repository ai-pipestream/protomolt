package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.Credential;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Grant;
import ai.protomolt.proto.repo.catalog.CatalogRecords.ListedCredential;
import ai.protomolt.proto.repo.catalog.CatalogRecords.ListedOutcome;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Outcome;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeCursor;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeFilter;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutboxSummary;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Bounded administrative catalog queries backed by {@link PostgresCatalog}.
 *
 * <p>All arguments are validated fail-fast before acquiring a database connection.
 * Each query executes in a single READ COMMITTED transaction, applies SQL scope,
 * keyset cursor, and {@code LIMIT} before decoding protobuf payloads, and rejects
 * corrupt or identity-mismatched rows with {@link CatalogDataLoss}.
 */
final class PostgresCatalogAdminQueries {
    /** Earliest instant safely representable in PostgreSQL {@code timestamptz} ({@code 4714-11-24 00:00:00+00 BC}). */
    static final Instant MIN_CURSOR_INSTANT = Instant.parse("-4713-11-24T00:00:00Z");
    /** Latest microsecond instant safely representable in PostgreSQL {@code timestamptz}. */
    static final Instant MAX_CURSOR_INSTANT = Instant.parse("+294276-12-31T23:59:59.999999Z");

    // pgJDBC binds the earliest finite BC dates as -infinity through setObject(OffsetDateTime).
    private static final DateTimeFormatter CURSOR_TIMESTAMP = DateTimeFormatter
            .ofPattern("yyyyyy-MM-dd HH:mm:ss.SSSSSSxxx G", Locale.ENGLISH).withZone(ZoneOffset.UTC);

    private PostgresCatalogAdminQueries() {}

    /**
     * Lists active and revoked grants for {@code accountId} strictly after {@code afterGrantId}
     * in unsigned UTF-8 ({@code COLLATE "C"}) order.
     *
     * @param catalog the catalog executing the read transaction
     * @param accountId non-null, nonblank account scope without NUL characters
     * @param afterGrantId optional nonempty keyset cursor containing well-formed Unicode without NUL characters
     * @param limit page size in {@code 1..CatalogAdministration.MAX_ADMIN_PAGE_SIZE}
     * @return at most {@code limit} verified grants in unsigned UTF-8 {@code grant_id} order
     * @throws NullPointerException if {@code catalog}, {@code accountId}, or {@code afterGrantId} is null
     * @throws IllegalArgumentException if the scope is blank, a present cursor is empty, either text is malformed or
     *         contains NUL, or {@code limit} is out of bounds
     * @throws CatalogDataLoss if a grant snapshot fails digest, protobuf decode, or row identity checks
     * @throws CatalogException on database failure
     */
    static List<Grant> listGrants(
            PostgresCatalog catalog, String accountId, Optional<String> afterGrantId, int limit) {
        Objects.requireNonNull(catalog, "catalog");
        requireAdminPage(accountId, limit);
        Objects.requireNonNull(afterGrantId, "afterGrantId").ifPresent(id -> CatalogRecords.requireAdminKey(id, "Grant cursor"));
        return catalog.inTransaction("Administrative grant listing", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT grant_id, snapshot, snapshot_sha256, revoked, issuer, credential_id FROM catalog_writer_grants
                    WHERE account_id = ?""" + (afterGrantId.isPresent() ? " AND grant_id COLLATE \"C\" > ?" : "")
                    + " ORDER BY grant_id COLLATE \"C\" LIMIT ?")) {
                select.setString(1, accountId);
                int index = 2;
                if (afterGrantId.isPresent()) select.setString(index++, afterGrantId.get());
                select.setInt(index, limit);
                var result = new ArrayList<Grant>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        result.add(decodeVerifiedGrant(rows, rows.getString(1), accountId, 2));
                    }
                }
                return List.copyOf(result);
            }
        });
    }

    /**
     * Permanently revokes {@code grantId} within {@code accountId} in one transaction and returns
     * its verified stored snapshot, or {@link Optional#empty()} when {@code accountId} owns no
     * grant with that ID.
     *
     * @param catalog the catalog executing the update transaction
     * @param accountId non-null, nonblank owning account scope without NUL characters
     * @param grantId non-null, nonblank grant identifier without NUL characters
     * @return the revoked verified grant, or empty when absent in {@code accountId}
     * @throws NullPointerException if {@code catalog}, {@code accountId}, or {@code grantId} is null
     * @throws IllegalArgumentException if {@code accountId} or {@code grantId} is blank, malformed, or contains NUL
     * @throws CatalogDataLoss if the stored snapshot fails digest, protobuf decode, or row identity checks
     * @throws CatalogException on database failure
     */
    static Optional<Grant> revokeGrant(PostgresCatalog catalog, String accountId, String grantId) {
        Objects.requireNonNull(catalog, "catalog");
        requireScope(accountId);
        requireScope(grantId);
        return catalog.inTransaction("Administrative grant revocation", connection -> {
            try (var update = connection.prepareStatement("""
                    UPDATE catalog_writer_grants SET revoked = true
                    WHERE account_id = ? AND grant_id = ?
                    RETURNING snapshot, snapshot_sha256, revoked, issuer, credential_id""")) {
                update.setString(1, accountId);
                update.setString(2, grantId);
                try (var rows = update.executeQuery()) {
                    if (!rows.next()) {
                        return Optional.empty();
                    }
                    return Optional.of(decodeVerifiedGrant(rows, grantId, accountId, 1));
                }
            }
        });
    }

    private static Grant decodeVerifiedGrant(
            ResultSet rows, String expectedGrantId, String expectedAccountId, int snapshotColumn)
            throws SQLException {
        Grant parsed = PostgresCatalogRows.grant(
                rows.getBytes(snapshotColumn),
                rows.getString(snapshotColumn + 1),
                rows.getBoolean(snapshotColumn + 2));
        var credential = parsed.grant().getCredential();
        UUID credentialId;
        try {
            credentialId = UUID.fromString(credential.getCredentialId());
        } catch (IllegalArgumentException invalidId) {
            throw new CatalogDataLoss("Writer grant snapshot has an invalid credential identity", invalidId);
        }
        if (!parsed.grant().getGrantId().equals(expectedGrantId)
                || !parsed.grant().getAccountId().equals(expectedAccountId)
                || !credential.getIssuer().equals(rows.getString(snapshotColumn + 3))
                || !credentialId.equals(rows.getObject(snapshotColumn + 4, UUID.class))) {
            throw new CatalogDataLoss("Writer grant snapshot identity differs from catalog columns");
        }
        return parsed;
    }

    /**
     * Lists credential authority rows for {@code issuer} strictly after {@code afterCredentialId}
     * in unsigned 128-bit UUID byte order.
     *
     * @param catalog the catalog executing the read transaction
     * @param issuer non-null, nonblank issuer scope without NUL characters
     * @param afterCredentialId optional keyset UUID cursor
     * @param limit page size in {@code 1..CatalogAdministration.MAX_ADMIN_PAGE_SIZE}
     * @return at most {@code limit} issuer-scoped credential rows without secret material
     * @throws NullPointerException if {@code catalog}, {@code issuer}, or {@code afterCredentialId} is null
     * @throws IllegalArgumentException if {@code issuer} is blank, has malformed UTF-16 or contains NUL, or {@code limit} is out of bounds
     * @throws CatalogException on database failure
     */
    static List<ListedCredential> listCredentials(
            PostgresCatalog catalog, String issuer, Optional<UUID> afterCredentialId, int limit) {
        Objects.requireNonNull(catalog, "catalog");
        requireAdminPage(issuer, limit);
        Objects.requireNonNull(afterCredentialId, "afterCredentialId");
        return catalog.inTransaction("Administrative credential listing", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT credential_id, generation, principal, revoked FROM catalog_credential_authorities
                    WHERE issuer = ?""" + (afterCredentialId.isPresent() ? " AND credential_id > ?" : "")
                    + " ORDER BY credential_id LIMIT ?")) {
                select.setString(1, issuer);
                int index = 2;
                if (afterCredentialId.isPresent()) select.setObject(index++, afterCredentialId.get());
                select.setInt(index, limit);
                var result = new ArrayList<ListedCredential>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        result.add(new ListedCredential(rows.getObject(1, UUID.class),
                                new Credential(rows.getLong(2), rows.getString(3), rows.getBoolean(4))));
                    }
                }
                return List.copyOf(result);
            }
        });
    }

    /**
     * Lists recorded operation outcomes for {@code accountId} matching {@code filter}, ordered by
     * {@code recorded_at DESC, operation_id COLLATE "C" ASC}, strictly after {@code after}.
     *
     * @param catalog the catalog executing the read transaction
     * @param accountId non-null, nonblank account scope without NUL characters
     * @param filter non-null outcome selection filter
     * @param after optional keyset cursor from a prior page
     * @param limit page size in {@code 1..CatalogAdministration.MAX_ADMIN_PAGE_SIZE}
     * @return at most {@code limit} stored outcomes with continuation cursors
     * @throws NullPointerException if {@code catalog}, {@code accountId}, {@code filter}, or {@code after} is null
     * @throws IllegalArgumentException if {@code accountId} is blank, has malformed UTF-16 or contains NUL, {@code limit} is out of bounds,
     *         or a present cursor timestamp exceeds the range or precision of PostgreSQL {@code timestamptz}
     * @throws CatalogDataLoss if a selected outcome fails protobuf decoding, lacks a result,
     *         has a nonfinite timestamp, or disagrees with its stored address or revision
     * @throws CatalogException on database failure
     */
    static List<ListedOutcome> listRecentOutcomes(PostgresCatalog catalog, String accountId,
            OutcomeFilter filter, Optional<OutcomeCursor> after, int limit) {
        Objects.requireNonNull(catalog, "catalog");
        requireAdminPage(accountId, limit);
        Objects.requireNonNull(filter, "filter");
        Objects.requireNonNull(after, "after");
        String cursorTime = after.isPresent() ? toCursorTimestamp(after.get().recordedAt()) : null;
        return catalog.inTransaction("Administrative outcome listing", connection -> {
            try (var select = connection.prepareStatement(outcomePageSql(filter, after.isPresent()))) {
                select.setString(1, accountId);
                int index = 2;
                if (after.isPresent()) {
                    // outcomePageSql binds the same-time ID range first, then the
                    // earlier-time range. Each has its own limit before the final page limit.
                    select.setString(index++, cursorTime);
                    select.setString(index++, after.get().operationId());
                    select.setInt(index++, limit);
                    select.setString(index++, cursorTime);
                    select.setInt(index++, limit);
                }
                select.setInt(index, limit);
                var result = new ArrayList<ListedOutcome>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        Outcome value = PostgresCatalogRows.readOutcome(rows);
                        verifyOutcomeIdentity(rows, value, accountId);
                        Instant recordedAt = rows.getObject(8, OffsetDateTime.class).toInstant();
                        if (recordedAt.isBefore(MIN_CURSOR_INSTANT) || recordedAt.isAfter(MAX_CURSOR_INSTANT)) {
                            throw new CatalogDataLoss("Recorded outcome timestamp must be finite");
                        }
                        result.add(new ListedOutcome(value, new OutcomeCursor(recordedAt, rows.getString(7))));
                    }
                }
                return List.copyOf(result);
            }
        });
    }

    static String outcomePageSql(OutcomeFilter filter, boolean continuation) {
        String selection = switch (filter) {
            case ALL -> "";
            case REJECTED -> " AND document_id IS NULL";
            case SUCCEEDED -> " AND document_id IS NOT NULL";
        };
        // The cursor splits this mixed-direction order into two disjoint index ranges.
        // Limit each range before combining them, including when many operations share a timestamp.
        String page = continuation ? """
                (SELECT * FROM scoped WHERE recorded_at = ?::timestamptz AND operation_id > ?
                 ORDER BY recorded_at DESC, operation_id LIMIT ?)
                UNION ALL
                (SELECT * FROM scoped WHERE recorded_at < ?::timestamptz
                 ORDER BY recorded_at DESC, operation_id LIMIT ?)
                ORDER BY recorded_at DESC, operation_id LIMIT ?"""
                : "SELECT * FROM scoped ORDER BY recorded_at DESC, operation_id LIMIT ?";
        return """
                WITH scoped AS NOT MATERIALIZED (
                    SELECT intent_sha256, outcome, rejection_address, rejection_create, rejection_issuer,
                        rejection_credential_id, operation_id COLLATE "C" AS operation_id, recorded_at, document_id, revision
                    FROM catalog_operation_outcomes WHERE account_id = ?%s
                ), page AS (%s)
                SELECT p.intent_sha256, p.outcome, p.rejection_address, p.rejection_create, p.rejection_issuer,
                    p.rejection_credential_id, p.operation_id, p.recorded_at, p.document_id, p.revision,
                    d.account_id, d.graph_id, d.graph_address_id, d.doc_id
                FROM page p LEFT JOIN catalog_documents d ON d.document_id = p.document_id
                ORDER BY p.recorded_at DESC, p.operation_id""".formatted(selection, page);
    }

    private static void verifyOutcomeIdentity(ResultSet rows, Outcome value, String accountId) throws SQLException {
        var outcome = value.outcome();
        if (outcome.hasRejection()) {
            var access = value.rejectionAccess();
            if (rows.getObject("document_id") != null
                    || (access.isPresent() && !access.get().address().getAccountId().equals(accountId))) {
                throw new CatalogDataLoss("Recorded rejection disagrees with its catalog identity");
            }
            return;
        }
        if (!outcome.hasAccession() && !outcome.hasUnchanged()) {
            throw new CatalogDataLoss("Recorded outcome disagrees with its accession identity");
        }
        var accession = outcome.hasAccession() ? outcome.getAccession() : outcome.getUnchanged();
        var address = accession.getAddress();
        if (!accountId.equals(rows.getString("account_id")) || !accountId.equals(address.getAccountId())
                || !address.getGraphId().equals(rows.getString("graph_id"))
                || !address.getGraphAddressId().equals(rows.getString("graph_address_id"))
                || !address.getDocId().equals(rows.getString("doc_id"))
                || accession.getRevision() != rows.getLong("revision")) {
            throw new CatalogDataLoss("Recorded outcome disagrees with its accession identity");
        }
    }

    /**
     * Computes a single-statement summary of unrelayed outbox rows for {@code accountId},
     * including revision-zero purge events, without decoding payloads.
     *
     * @param catalog the catalog executing the read transaction
     * @param accountId non-null, nonblank account scope without NUL characters
     * @return pending count, optional oldest pending timestamp, and database observation time
     * @throws NullPointerException if {@code catalog} or {@code accountId} is null
     * @throws IllegalArgumentException if {@code accountId} is blank, has malformed UTF-16 or contains NUL
     * @throws CatalogException on database failure
     */
    static OutboxSummary outboxSummary(PostgresCatalog catalog, String accountId) {
        Objects.requireNonNull(catalog, "catalog");
        requireScope(accountId);
        return catalog.inTransaction("Administrative outbox summary", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT count(*), min(o.created_at), statement_timestamp()
                    FROM catalog_outbox o JOIN catalog_documents d ON d.document_id = o.document_id
                    WHERE d.account_id = ? AND o.relayed_at IS NULL""")) {
                select.setString(1, accountId);
                try (var rows = select.executeQuery()) {
                    rows.next();
                    OffsetDateTime oldest = rows.getObject(2, OffsetDateTime.class);
                    return new OutboxSummary(rows.getLong(1),
                            Optional.ofNullable(oldest).map(OffsetDateTime::toInstant),
                            rows.getObject(3, OffsetDateTime.class).toInstant());
                }
            }
        });
    }

    private static void requireAdminPage(String scope, int limit) {
        requireScope(scope);
        if (limit < 1 || limit > CatalogAdministration.MAX_ADMIN_PAGE_SIZE) {
            throw new IllegalArgumentException(
                    "Administrative page size must be between 1 and " + CatalogAdministration.MAX_ADMIN_PAGE_SIZE);
        }
    }

    private static void requireScope(String scope) {
        CatalogRecords.requireAdminKey(scope, "Administrative scope");
        if (scope.isBlank()) throw new IllegalArgumentException("Administrative scope must not be blank");
    }

    private static String toCursorTimestamp(Instant value) {
        if (value.isBefore(MIN_CURSOR_INSTANT) || value.isAfter(MAX_CURSOR_INSTANT)) {
            throw new IllegalArgumentException("Outcome cursor timestamp is outside PostgreSQL range");
        }
        if (value.getNano() % 1000 != 0) {
            throw new IllegalArgumentException("Outcome cursor timestamp must have microsecond precision");
        }
        return CURSOR_TIMESTAMP.format(value);
    }
}
