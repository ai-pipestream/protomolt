package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.ConceptTag;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Link;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentLookup;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.StoredManifest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Optional;

import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.bindAddress;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.parseManifest;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.sha256Hex;

/**
 * Derived CORE-part catalog projections and rebuild transactions for {@link PostgresCatalog}.
 *
 * <p>Maintains the rebuildable lookup columns on {@code catalog_documents}, secondary rows in
 * {@code catalog_document_metadata}, {@code catalog_document_links}, and
 * {@code catalog_document_concepts}, and {@code catalog_revisions.structured_data_type}.
 */
final class PostgresCatalogProjections {
    /** The derived columns of a revision, in the order {@link #bindLookup} binds them. */
    static final String LOOKUP_ASSIGNMENTS =
            "committed_nanos = ?, lookup_title = ?, lookup_document_type = ?, lookup_source_uri = ?, "
            + "lookup_source_mime_type = ?, lookup_language = ?, lookup_author = ?, lookup_category = ?, "
            + "lookup_datasource_id = ?, lookup_connector_id = ?, owner_datasource_id = ?, owner_module_id = ?";
    static final int LOOKUP_COLUMNS = 12;

    /** Derived lookup, static links, and concept tags derived from one revision's CORE part. */
    record CoreProjection(Optional<DocumentLookup> lookup, List<Link> links, List<ConceptTag> concepts) {}

    private PostgresCatalogProjections() {}

    /** Serializes the {@code CatalogEntry} for {@code manifest} paired with its CORE-part {@code lookup}. */
    static byte[] entryBytes(StoredManifest manifest, Optional<DocumentLookup> lookup) {
        return CatalogEntries.entry(manifest, lookup).toByteArray();
    }

    /** Binds the {@link #LOOKUP_COLUMNS} derived lookup and save-owner parameters starting at {@code first}. */
    static void bindLookup(
            PreparedStatement statement, int first, StoredManifest manifest, Optional<DocumentLookup> lookup)
            throws SQLException {
        var l = lookup.orElse(DocumentLookup.getDefaultInstance());
        statement.setLong(first++, CatalogEntries.nanos(manifest.getCommittedAt()));
        statement.setString(first, l.hasTitle() ? l.getTitle() : null);
        statement.setString(first + 1, l.hasDocumentType() ? l.getDocumentType() : null);
        statement.setString(first + 2, l.hasSourceUri() ? l.getSourceUri() : null);
        statement.setString(first + 3, l.hasSourceMimeType() ? l.getSourceMimeType() : null);
        statement.setString(first + 4, l.hasLanguage() ? l.getLanguage() : null);
        statement.setString(first + 5, l.hasAuthor() ? l.getAuthor() : null);
        statement.setString(first + 6, l.hasCategory() ? l.getCategory() : null);
        statement.setString(first + 7, lookup.isPresent() ? manifest.getOwnership().getDatasourceId() : null);
        statement.setString(first + 8, lookup.isPresent() && manifest.getOwnership().hasConnectorId()
                ? manifest.getOwnership().getConnectorId() : null);
        var owner = manifest.getTombstone() ? SaveOwner.getDefaultInstance() : manifest.getOwner();
        statement.setString(first + 9, owner.hasIntake() ? owner.getIntake().getDatasourceId() : null);
        statement.setString(first + 10, owner.hasStep() ? owner.getStep().getModuleId() : null);
    }

    /** Replaces {@code documentId}'s metadata, static link, and concept rows in one transaction step. */
    static void writeDerivedRows(Connection connection, long documentId, CoreProjection projection)
            throws SQLException {
        writeMetadata(connection, documentId, projection.lookup());
        writeLinks(connection, documentId, projection.links());
        writeConcepts(connection, documentId, projection.concepts());
    }

    /** Rebuilds a document's catalog entry and derived lookup, metadata, link, and concept rows at {@code revision}. */
    static boolean rewriteEntry(
            PostgresCatalog catalog, NodeAddress address, long revision, CoreProjection projection) {
        if (projection.lookup().isEmpty() && (!projection.links().isEmpty() || !projection.concepts().isEmpty())) {
            throw new IllegalArgumentException("Link and concept rows go with the lookup of a CORE part");
        }
        CatalogRecords.requireDistinct(projection.links());
        CatalogRecords.requireDistinctTags(projection.concepts());
        return catalog.inTransaction("Catalog entry rebuild", connection -> {
            final long documentId;
            try (var select = connection.prepareStatement("""
                    SELECT document_id FROM catalog_documents
                    WHERE NOT purged AND account_id = ? AND graph_id = ? AND graph_address_id = ? AND doc_id = ?
                    AND current_revision = ? FOR UPDATE""")) {
                bindAddress(select, 1, address);
                select.setLong(5, revision);
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) return false;
                    documentId = rows.getLong(1);
                }
            }
            final StoredManifest manifest;
            try (var select = connection.prepareStatement(
                    "SELECT manifest, manifest_sha256 FROM catalog_revisions WHERE document_id = ? AND revision = ?")) {
                select.setLong(1, documentId);
                select.setLong(2, revision);
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) throw new CatalogDataLoss("Current revision has no manifest");
                    manifest = parseManifest(rows.getBytes(1), rows.getString(2), address, revision);
                }
            }
            var entry = entryBytes(manifest, projection.lookup());
            try (var update = connection.prepareStatement(
                    "UPDATE catalog_documents SET catalog_entry = ?, catalog_entry_sha256 = ?, "
                            + LOOKUP_ASSIGNMENTS + " WHERE document_id = ?")) {
                update.setBytes(1, entry);
                update.setString(2, sha256Hex(entry));
                bindLookup(update, 3, manifest, projection.lookup());
                update.setLong(3 + LOOKUP_COLUMNS, documentId);
                update.executeUpdate();
            }
            writeDerivedRows(connection, documentId, projection);
            return true;
        });
    }

    /** Rewrites one unpurged revision's derived {@code structured_data_type} column. */
    static boolean rewriteRevisionType(
            PostgresCatalog catalog, NodeAddress address, long revision, Optional<String> structuredDataType) {
        return catalog.inTransaction("Revision type rebuild", connection -> {
            try (var update = connection.prepareStatement("""
                    UPDATE catalog_revisions r SET structured_data_type = ? FROM catalog_documents d
                    WHERE d.document_id = r.document_id AND NOT d.purged AND d.account_id = ? AND d.graph_id = ?
                      AND d.graph_address_id = ? AND d.doc_id = ? AND r.revision = ?""")) {
                update.setString(1, structuredDataType.orElse(null));
                bindAddress(update, 2, address);
                update.setLong(6, revision);
                return update.executeUpdate() == 1;
            }
        });
    }

    /** Replaces the document's metadata rows with the lookup's; a tombstone clears them. */
    private static void writeMetadata(Connection connection, long documentId, Optional<DocumentLookup> lookup)
            throws SQLException {
        try (var delete = connection.prepareStatement("DELETE FROM catalog_document_metadata WHERE document_id = ?")) {
            delete.setLong(1, documentId);
            delete.executeUpdate();
        }
        if (lookup.isEmpty() || lookup.get().getMetadataCount() == 0) return;
        try (var insert = connection.prepareStatement(
                "INSERT INTO catalog_document_metadata (document_id, key, value) VALUES (?, ?, ?)")) {
            for (var pair : lookup.get().getMetadataMap().entrySet()) {
                insert.setLong(1, documentId);
                insert.setString(2, pair.getKey());
                insert.setString(3, pair.getValue());
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    /** Replaces the document's static link rows; an empty list clears them. */
    private static void writeLinks(Connection connection, long documentId, List<Link> links) throws SQLException {
        try (var delete = connection.prepareStatement("DELETE FROM catalog_document_links WHERE document_id = ?")) {
            delete.setLong(1, documentId);
            delete.executeUpdate();
        }
        if (links.isEmpty()) return;
        try (var insert = connection.prepareStatement("""
                INSERT INTO catalog_document_links (document_id, field_path, ordinal, relation, target_account_id,
                    target_graph_id, target_graph_address_id, target_doc_id, pinned_revision)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""")) {
            for (var link : links) {
                insert.setLong(1, documentId);
                insert.setString(2, link.fieldPath());
                insert.setInt(3, link.ordinal());
                insert.setString(4, link.relation());
                bindAddress(insert, 5, link.target());
                if (link.pinnedRevision().isPresent()) insert.setLong(9, link.pinnedRevision().getAsLong());
                else insert.setNull(9, Types.BIGINT);
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    /** Replaces the document's concept rows; an empty list clears them. */
    private static void writeConcepts(Connection connection, long documentId, List<ConceptTag> concepts)
            throws SQLException {
        try (var delete = connection.prepareStatement("DELETE FROM catalog_document_concepts WHERE document_id = ?")) {
            delete.setLong(1, documentId);
            delete.executeUpdate();
        }
        if (concepts.isEmpty()) return;
        try (var insert = connection.prepareStatement("""
                INSERT INTO catalog_document_concepts (document_id, field_path, ordinal, scheme_id, concept_id)
                VALUES (?, ?, ?, ?, ?)""")) {
            for (var tag : concepts) {
                insert.setLong(1, documentId);
                insert.setString(2, tag.fieldPath());
                insert.setInt(3, tag.ordinal());
                insert.setString(4, tag.schemeId());
                insert.setString(5, tag.conceptId());
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }
}
