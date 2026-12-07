package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.CredentialIdentity;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Current;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Grant;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Link;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Outcome;
import ai.protomolt.proto.repo.catalog.CatalogRecords.RejectionAccess;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.CatalogEntry;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.StoredManifest;
import ai.protomolt.proto.repo.v2.WriterGrant;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/**
 * Package-private JDBC binding, digest verification, and binary protobuf row decoders shared across
 * {@link PostgresCatalog}, {@link PostgresCatalogAdminQueries}, and {@link PostgresPurges}.
 */
final class PostgresCatalogRows {
    private PostgresCatalogRows() {}

    static Optional<Outcome> selectOutcome(Connection connection, String accountId, String operationId)
            throws SQLException {
        try (var select = connection.prepareStatement("""
                SELECT intent_sha256, outcome, rejection_address, rejection_create, rejection_issuer, rejection_credential_id
                FROM catalog_operation_outcomes WHERE account_id = ? AND operation_id = ?""")) {
            select.setString(1, accountId);
            select.setString(2, operationId);
            try (var rows = select.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                return Optional.of(readOutcome(rows));
            }
        }
    }

    /** Shared binary decoder for single-outcome reads and bounded administrative pages. */
    static Outcome readOutcome(ResultSet rows) throws SQLException {
        try {
            var addressBytes = rows.getBytes(3);
            Optional<RejectionAccess> access = Optional.empty();
            if (addressBytes != null) {
                var issuer = rows.getString(5);
                var creator = issuer == null ? Optional.<CredentialIdentity>empty()
                        : Optional.of(new CredentialIdentity(issuer, rows.getObject(6, UUID.class)));
                access = Optional.of(new RejectionAccess(NodeAddress.parseFrom(addressBytes), rows.getBoolean(4), creator));
            }
            return new Outcome(rows.getString(1), RecordedOutcome.parseFrom(rows.getBytes(2)), access);
        } catch (InvalidProtocolBufferException corrupt) {
            throw new CatalogDataLoss("Recorded outcome does not decode", corrupt);
        }
    }

    static Optional<Current> selectCurrent(Connection connection, NodeAddress address, boolean lock)
            throws SQLException {
        try (var select = connection.prepareStatement("""
                SELECT current_revision, tombstone FROM catalog_documents
                WHERE NOT purged AND account_id = ? AND graph_id = ? AND graph_address_id = ? AND doc_id = ?"""
                + (lock ? " FOR UPDATE" : ""))) {
            bindAddress(select, 1, address);
            try (var rows = select.executeQuery()) {
                return rows.next() ? Optional.of(new Current(rows.getLong(1), rows.getBoolean(2))) : Optional.empty();
            }
        }
    }

    static void bindAddress(PreparedStatement statement, int first, NodeAddress address) throws SQLException {
        statement.setString(first, address.getAccountId());
        statement.setString(first + 1, address.getGraphId());
        statement.setString(first + 2, address.getGraphAddressId());
        statement.setString(first + 3, address.getDocId());
    }

    static CatalogEntry parseEntry(byte[] bytes, String sha256, NodeAddress address) {
        if (bytes == null || !sha256Hex(bytes).equals(sha256)) {
            throw new CatalogDataLoss("Catalog entry digest mismatch");
        }
        final CatalogEntry entry;
        try {
            entry = CatalogEntry.parseFrom(bytes);
        } catch (InvalidProtocolBufferException bad) {
            throw new CatalogDataLoss("Catalog entry does not decode", bad);
        }
        if (!entry.getDocId().equals(address.getDocId()) || !entry.hasOwnership()
                || !entry.getOwnership().getAccountId().equals(address.getAccountId()) || !entry.hasCommittedAt()) {
            throw new CatalogDataLoss("Catalog entry identity mismatch");
        }
        return entry;
    }

    static StoredManifest parseManifest(byte[] bytes, String sha256, NodeAddress address, long revision) {
        if (bytes == null || !sha256Hex(bytes).equals(sha256)) {
            throw new CatalogDataLoss("Stored manifest differs from its digest");
        }
        try {
            var manifest = StoredManifest.parseFrom(bytes);
            if (!manifest.getAddress().equals(address) || manifest.getRevision() != revision) {
                throw new CatalogDataLoss("Stored manifest describes another revision");
            }
            return manifest;
        } catch (InvalidProtocolBufferException corrupt) {
            throw new CatalogDataLoss("Stored manifest does not decode", corrupt);
        }
    }

    static DocumentEvent parseEvent(byte[] bytes) {
        if (bytes == null) throw new CatalogDataLoss("Outbox event is missing");
        try {
            return DocumentEvent.parseFrom(bytes);
        } catch (InvalidProtocolBufferException corrupt) {
            throw new CatalogDataLoss("Outbox event does not decode", corrupt);
        }
    }

    static Grant grant(byte[] snapshot, String sha256, boolean revoked) {
        if (snapshot == null || !sha256Hex(snapshot).equals(sha256)) {
            throw new CatalogDataLoss("Writer grant snapshot differs from its digest");
        }
        try {
            return new Grant(WriterGrant.parseFrom(snapshot), ByteString.copyFrom(snapshot), sha256, revoked);
        } catch (InvalidProtocolBufferException corrupt) {
            throw new CatalogDataLoss("Writer grant snapshot does not decode", corrupt);
        }
    }

    /** Reads one link row from its first eight selected columns. */
    static Link link(ResultSet rows) throws SQLException {
        var target = NodeAddress.newBuilder().setAccountId(rows.getString(4)).setGraphId(rows.getString(5))
                .setGraphAddressId(rows.getString(6)).setDocId(rows.getString(7)).build();
        long pinned = rows.getLong(8);
        var revision = rows.wasNull() ? OptionalLong.empty() : OptionalLong.of(pinned);
        return new Link(rows.getString(1), rows.getInt(2), rows.getString(3), target, revision);
    }

    static Timestamp toTimestamp(com.google.protobuf.Timestamp value) {
        return Timestamp.from(Instant.ofEpochSecond(value.getSeconds(), value.getNanos()));
    }

    static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }
}
