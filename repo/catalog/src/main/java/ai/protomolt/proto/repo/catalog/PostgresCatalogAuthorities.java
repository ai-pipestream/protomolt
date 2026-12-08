package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.Credential;
import ai.protomolt.proto.repo.catalog.CatalogRecords.CredentialCheck;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Grant;
import ai.protomolt.proto.repo.catalog.CatalogRecords.WriteDenied;
import ai.protomolt.proto.repo.v2.WriterGrant;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Predicate;

import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.grant;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.sha256Hex;

/**
 * Writer-grant and M2M credential-authority storage and transactional share-lock rechecks
 * for {@link PostgresCatalog}.
 *
 * <p>Saves and outcome records recheck every authorizing grant and credential generation
 * inside the committing transaction under database share locks so concurrent revocations or
 * credential rotations serialize cleanly against in-flight writes.
 */
final class PostgresCatalogAuthorities {
    private PostgresCatalogAuthorities() {}

    /**
     * Share-locks every authorizing grant in unsigned UTF-8 order and, when present,
     * the caller's credential authority row to verify none were removed, revoked, or rotated.
     */
    static Optional<WriteDenied> recheckAuthority(
            Connection connection, List<String> grantIds, Optional<CredentialCheck> credentialCheck)
            throws SQLException {
        // Every grant authorizing this write, in unsigned UTF-8 order so two writes
        // naming the same grants take their share locks in one order.
        var ordered = new ArrayList<>(grantIds);
        ordered.sort(CatalogRecords::compareUtf8);
        try (var lock = connection.prepareStatement("SELECT snapshot_sha256, revoked FROM lock_catalog_writer_grant(?)")) {
            for (var grantId : ordered) {
                lock.setString(1, grantId);
                try (var rows = lock.executeQuery()) {
                    if (!rows.next()) return Optional.of(new WriteDenied("writer grant " + grantId + " no longer exists"));
                    if (rows.getBoolean(2)) return Optional.of(new WriteDenied("writer grant " + grantId + " is revoked"));
                }
            }
        }
        if (credentialCheck.isPresent()) {
            var credential = credentialCheck.get();
            try (var lock = connection.prepareStatement(
                    "SELECT generation, revoked FROM lock_catalog_credential_authority(?, ?)")) {
                lock.setString(1, credential.issuer());
                lock.setObject(2, credential.credentialId());
                try (var rows = lock.executeQuery()) {
                    if (!rows.next()) return Optional.of(new WriteDenied("credential is not registered"));
                    if (rows.getBoolean(2) || rows.getLong(1) != credential.generation()) {
                        return Optional.of(new WriteDenied("credential generation is not current"));
                    }
                }
            }
        }
        return Optional.empty();
    }

    /** Provisions an immutable writer grant snapshot with its SHA-256 digest. */
    static Grant installGrant(PostgresCatalog catalog, WriterGrant writerGrant) {
        var snapshot = writerGrant.toByteString();
        var sha = sha256Hex(snapshot.toByteArray());
        catalog.inTransaction("Grant provisioning", connection -> {
            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_writer_grants (grant_id, account_id, issuer, credential_id, snapshot,
                        snapshot_sha256, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)""")) {
                insert.setString(1, writerGrant.getGrantId());
                insert.setString(2, writerGrant.getAccountId());
                insert.setString(3, writerGrant.getCredential().getIssuer());
                insert.setObject(4, UUID.fromString(writerGrant.getCredential().getCredentialId()));
                insert.setBytes(5, snapshot.toByteArray());
                insert.setString(6, sha);
                insert.setTimestamp(7, Timestamp.from(Instant.now()));
                insert.executeUpdate();
            }
            return null;
        });
        return new Grant(writerGrant, snapshot, sha, false);
    }

    /** Marks a writer grant permanently revoked while retaining its snapshot for prior evidence. */
    static void revokeGrant(PostgresCatalog catalog, String grantId) {
        catalog.inTransaction("Grant revocation", connection -> {
            try (var update = connection.prepareStatement(
                    "UPDATE catalog_writer_grants SET revoked = true WHERE grant_id = ?")) {
                update.setString(1, grantId);
                if (update.executeUpdate() != 1) {
                    throw new IllegalArgumentException("Unknown writer grant " + grantId);
                }
            }
            return null;
        });
    }

    /** Loads all grants for one account and credential ordered by unsigned UTF-8 grant ID. */
    static List<Grant> grants(PostgresCatalog catalog, String accountId, String issuer, UUID credentialId) {
        return catalog.inTransaction("Grant lookup", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT snapshot, snapshot_sha256, revoked FROM catalog_writer_grants
                    WHERE account_id = ? AND issuer = ? AND credential_id = ?""")) {
                select.setString(1, accountId);
                select.setString(2, issuer);
                select.setObject(3, credentialId);
                var result = new ArrayList<Grant>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        result.add(grant(rows.getBytes(1), rows.getString(2), rows.getBoolean(3)));
                    }
                }
                result.sort((left, right) ->
                        CatalogRecords.compareUtf8(left.grant().getGrantId(), right.grant().getGrantId()));
                return result;
            }
        });
    }

    /** Checks whether any stored grant in {@code accountId} satisfies {@code covers}. */
    static boolean ownerKnown(PostgresCatalog catalog, String accountId, Predicate<WriterGrant> covers) {
        return catalog.inTransaction("Owner lookup", connection -> {
            try (var select = connection.prepareStatement(
                    "SELECT snapshot, snapshot_sha256, revoked FROM catalog_writer_grants WHERE account_id = ?")) {
                select.setString(1, accountId);
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        if (covers.test(grant(rows.getBytes(1), rows.getString(2), rows.getBoolean(3)).grant())) {
                            return true;
                        }
                    }
                }
            }
            return false;
        });
    }

    /** Registers a new credential authority row at generation 1. */
    static void registerCredential(PostgresCatalog catalog, String issuer, UUID credentialId, String principal) {
        catalog.inTransaction("Credential registration", connection -> {
            try (var insert = connection.prepareStatement("""
                    INSERT INTO catalog_credential_authorities (issuer, credential_id, generation, principal)
                    VALUES (?, ?, 1, ?)""")) {
                insert.setString(1, issuer);
                insert.setObject(2, credentialId);
                insert.setString(3, principal);
                insert.executeUpdate();
            }
            return null;
        });
    }

    /** Advances a credential authority row to its next generation and returns that generation. */
    static long rotateCredential(PostgresCatalog catalog, String issuer, UUID credentialId) {
        return catalog.inTransaction("Credential rotation", connection -> {
            try (var update = connection.prepareStatement("""
                    UPDATE catalog_credential_authorities SET generation = generation + 1
                    WHERE issuer = ? AND credential_id = ? RETURNING generation""")) {
                update.setString(1, issuer);
                update.setObject(2, credentialId);
                try (var rows = update.executeQuery()) {
                    if (!rows.next()) throw new IllegalArgumentException("Unknown credential");
                    return rows.getLong(1);
                }
            }
        });
    }

    /** Marks a credential authority row permanently revoked. */
    static void revokeCredential(PostgresCatalog catalog, String issuer, UUID credentialId) {
        catalog.inTransaction("Credential revocation", connection -> {
            try (var update = connection.prepareStatement(
                    "UPDATE catalog_credential_authorities SET revoked = true WHERE issuer = ? AND credential_id = ?")) {
                update.setString(1, issuer);
                update.setObject(2, credentialId);
                if (update.executeUpdate() != 1) throw new IllegalArgumentException("Unknown credential");
            }
            return null;
        });
    }

    /** Reads a credential's current generation, principal, and revocation flag. */
    static Optional<Credential> credential(PostgresCatalog catalog, String issuer, UUID credentialId) {
        return catalog.inTransaction("Credential lookup", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT generation, principal, revoked FROM catalog_credential_authorities
                    WHERE issuer = ? AND credential_id = ?""")) {
                select.setString(1, issuer);
                select.setObject(2, credentialId);
                try (var rows = select.executeQuery()) {
                    return rows.next()
                            ? Optional.of(new Credential(rows.getLong(1), rows.getString(2), rows.getBoolean(3)))
                            : Optional.empty();
                }
            }
        });
    }
}
