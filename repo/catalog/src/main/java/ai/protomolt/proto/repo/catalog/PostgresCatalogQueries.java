package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.Backlink;
import ai.protomolt.proto.repo.catalog.CatalogRecords.BacklinkCursor;
import ai.protomolt.proto.repo.catalog.CatalogRecords.ConceptTag;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Cursor;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Link;
import ai.protomolt.proto.repo.catalog.CatalogRecords.LinkTarget;
import ai.protomolt.proto.repo.catalog.CatalogRecords.ListedDocument;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Listing;
import ai.protomolt.proto.repo.catalog.CatalogRecords.PinnedRevision;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.CatalogEntry;
import ai.protomolt.proto.repo.v2.DocumentSortField;
import ai.protomolt.proto.types.ConceptRef;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.bindAddress;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.link;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.parseEntry;

/**
 * Read-only document metadata listing, concept tag queries, and static link / backlink lookups
 * for {@link PostgresCatalog}.
 *
 * <p>Queries execute in single READ COMMITTED transactions, push filter predicates, keyset
 * cursors, and {@code COLLATE "C"} ordering down to PostgreSQL indexes, and verify catalog
 * entry SHA-256 digests before returning decoded records.
 */
final class PostgresCatalogQueries {
    private static final String LISTED_COLUMNS = "graph_id, graph_address_id, doc_id, current_revision, tombstone, "
            + "catalog_entry, catalog_entry_sha256, committed_nanos, COALESCE(lookup_title, '')";
    private static final String LINKING_DOCUMENT =
            "(d.graph_id COLLATE \"C\", d.graph_address_id COLLATE \"C\", d.doc_id COLLATE \"C\")";

    private record PreparedListingQuery(String sql, List<Object> binds) {}

    private PostgresCatalogQueries() {}

    /** Lists unpurged documents matching {@code listing} strictly after {@code after}. */
    static List<ListedDocument> documents(
            PostgresCatalog catalog, Listing listing, Optional<Cursor> after, int limit) {
        PreparedListingQuery prepared = buildListingQuery(listing, after, limit);
        return catalog.inTransaction("Document listing", connection -> {
            try (var select = connection.prepareStatement(prepared.sql())) {
                List<Object> binds = prepared.binds();
                for (int i = 0; i < binds.size(); i++) {
                    if (binds.get(i) instanceof String[] values) {
                        select.setArray(i + 1, connection.createArrayOf("text", values));
                    } else {
                        select.setObject(i + 1, binds.get(i));
                    }
                }
                var result = new ArrayList<ListedDocument>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        var found = NodeAddress.newBuilder()
                                .setAccountId(listing.accountId())
                                .setGraphId(rows.getString(1))
                                .setGraphAddressId(rows.getString(2))
                                .setDocId(rows.getString(3))
                                .build();
                        var entry = parseEntry(rows.getBytes(6), rows.getString(7), found);
                        var cursor = new Cursor(found, CatalogEntries.timestamp(rows.getLong(8)), rows.getString(9));
                        result.add(new ListedDocument(
                                found, rows.getLong(4), rows.getBoolean(5), entry.getCommittedAt(), entry, cursor));
                    }
                }
                return List.copyOf(result);
            }
        });
    }

    private static PreparedListingQuery buildListingQuery(Listing listing, Optional<Cursor> after, int limit) {
        if (limit < 1 || limit > 1001) throw new IllegalArgumentException("Invalid catalog page size");
        if (after.isPresent() && !after.get().after().getAccountId().equals(listing.accountId())) {
            throw new IllegalArgumentException("Cursor belongs to another account");
        }
        if (listing.sort().getField() == DocumentSortField.UNRECOGNIZED) {
            throw new IllegalArgumentException("Unknown sort field");
        }
        var filter = listing.filter();
        var where = new StringBuilder("NOT purged AND account_id = ?");
        var binds = new ArrayList<Object>();
        binds.add(listing.accountId());
        if (!listing.graphId().isEmpty()) { where.append(" AND graph_id = ?"); binds.add(listing.graphId()); }
        if (!listing.graphAddressId().isEmpty()) { where.append(" AND graph_address_id = ?"); binds.add(listing.graphAddressId()); }
        if (!listing.includeTombstoned()) where.append(" AND NOT tombstone");
        if (filter.hasDocId()) { where.append(" AND doc_id = ?"); binds.add(filter.getDocId()); }
        if (filter.hasTitle()) { where.append(" AND lookup_title = ?"); binds.add(filter.getTitle()); }
        if (filter.hasDocumentType()) { where.append(" AND lookup_document_type = ?"); binds.add(filter.getDocumentType()); }
        if (filter.hasSourceUri()) { where.append(" AND lookup_source_uri = ?"); binds.add(filter.getSourceUri()); }
        if (filter.hasSourceMimeType()) { where.append(" AND lookup_source_mime_type = ?"); binds.add(filter.getSourceMimeType()); }
        if (filter.hasLanguage()) { where.append(" AND lookup_language = ?"); binds.add(filter.getLanguage()); }
        if (filter.hasAuthor()) { where.append(" AND lookup_author = ?"); binds.add(filter.getAuthor()); }
        if (filter.hasCategory()) { where.append(" AND lookup_category = ?"); binds.add(filter.getCategory()); }
        if (filter.hasDatasourceId()) { where.append(" AND lookup_datasource_id = ?"); binds.add(filter.getDatasourceId()); }
        if (filter.hasConnectorId()) { where.append(" AND lookup_connector_id = ?"); binds.add(filter.getConnectorId()); }
        if (filter.hasCommittedAfter()) { where.append(" AND committed_nanos >= ?"); binds.add(CatalogEntries.nanos(filter.getCommittedAfter())); }
        if (filter.hasCommittedBefore()) { where.append(" AND committed_nanos < ?"); binds.add(CatalogEntries.nanos(filter.getCommittedBefore())); }
        for (var match : filter.getMetadataList()) {
            where.append(" AND EXISTS (SELECT 1 FROM catalog_document_metadata m WHERE m.document_id = d.document_id"
                    + " AND m.key = ? AND m.value = ?)");
            binds.add(match.getKey());
            binds.add(match.getValue());
        }
        if (filter.hasConcept()) {
            // Any pair of the expanded set; the pairs travel as two parallel text arrays.
            where.append(" AND EXISTS (SELECT 1 FROM catalog_document_concepts c"
                    + " JOIN unnest(?::text[], ?::text[]) AS q(scheme_id, concept_id)"
                    + " ON c.scheme_id = q.scheme_id AND c.concept_id = q.concept_id WHERE c.document_id = d.document_id)");
            binds.add(listing.concepts().stream().map(ConceptRef::getSchemeId).toArray(String[]::new));
            binds.add(listing.concepts().stream().map(ConceptRef::getConceptId).toArray(String[]::new));
        }
        switch (filter.getOwnerCase()) {
            case OWNER_DATASOURCE_ID -> { where.append(" AND owner_datasource_id = ?"); binds.add(filter.getOwnerDatasourceId()); }
            case OWNER_MODULE_ID -> { where.append(" AND owner_module_id = ?"); binds.add(filter.getOwnerModuleId()); }
            case OWNER_NOT_SET -> {}
        }
        // The sort key, then the address: the same columns in the same order as the index.
        var address = "(graph_id COLLATE \"C\", graph_address_id COLLATE \"C\", doc_id COLLATE \"C\")";
        var key = switch (listing.sort().getField()) {
            case DOCUMENT_SORT_FIELD_COMMITTED_AT -> "committed_nanos";
            case DOCUMENT_SORT_FIELD_TITLE -> "(COALESCE(lookup_title, '') COLLATE \"C\")";
            default -> null;
        };
        boolean descending = key != null && listing.sort().getDescending();
        if (after.isPresent()) {
            var cursor = after.get();
            if (key == null) {
                where.append(" AND ").append(address).append(" > (?, ?, ?)");
            } else {
                where.append(" AND (").append(key).append(descending ? " < ?" : " > ?").append(" OR (")
                        .append(key).append(" = ? AND ").append(address).append(" > (?, ?, ?)))");
                Object value = key.equals("committed_nanos") ? CatalogEntries.nanos(cursor.committedAt()) : cursor.title();
                binds.add(value);
                binds.add(value);
            }
            binds.add(cursor.after().getGraphId());
            binds.add(cursor.after().getGraphAddressId());
            binds.add(cursor.after().getDocId());
        }
        var order = (key == null ? "" : key + (descending ? " DESC, " : ", "))
                + "graph_id COLLATE \"C\", graph_address_id COLLATE \"C\", doc_id COLLATE \"C\"";
        var sql = "SELECT " + LISTED_COLUMNS + " FROM catalog_documents d WHERE " + where + " ORDER BY " + order + " LIMIT ?";
        binds.add(limit);
        return new PreparedListingQuery(sql, binds);
    }

    /** Reads the concept tags of an unpurged document's current revision in unsigned UTF-8 field path order. */
    static List<ConceptTag> concepts(PostgresCatalog catalog, NodeAddress address) {
        return catalog.inTransaction("Concept rows", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT c.field_path, c.ordinal, c.scheme_id, c.concept_id
                    FROM catalog_document_concepts c JOIN catalog_documents d ON d.document_id = c.document_id
                    WHERE NOT d.purged AND d.account_id = ? AND d.graph_id = ? AND d.graph_address_id = ? AND d.doc_id = ?
                    ORDER BY c.field_path COLLATE "C", c.ordinal""")) {
                bindAddress(select, 1, address);
                var result = new ArrayList<ConceptTag>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        result.add(new ConceptTag(
                                rows.getString(1), rows.getInt(2), rows.getString(3), rows.getString(4)));
                    }
                }
                return List.copyOf(result);
            }
        });
    }

    /** Reads a static link target's current state and optional pinned revision metadata in one transaction. */
    static Optional<LinkTarget> linkTarget(PostgresCatalog catalog, NodeAddress target, OptionalLong revision) {
        return catalog.inTransaction("Link target lookup", connection -> {
            final long documentId;
            final long current;
            final boolean tombstone;
            final CatalogEntry entry;
            try (var select = connection.prepareStatement("""
                    SELECT document_id, current_revision, tombstone, catalog_entry, catalog_entry_sha256 FROM catalog_documents
                    WHERE NOT purged AND account_id = ? AND graph_id = ? AND graph_address_id = ? AND doc_id = ?""")) {
                bindAddress(select, 1, target);
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    documentId = rows.getLong(1);
                    current = rows.getLong(2);
                    tombstone = rows.getBoolean(3);
                    entry = parseEntry(rows.getBytes(4), rows.getString(5), target);
                }
            }
            Optional<PinnedRevision> pinned = Optional.empty();
            if (revision.isPresent()) {
                try (var select = connection.prepareStatement(
                        "SELECT tombstone, structured_data_type FROM catalog_revisions WHERE document_id = ? AND revision = ?")) {
                    select.setLong(1, documentId);
                    select.setLong(2, revision.getAsLong());
                    try (var rows = select.executeQuery()) {
                        if (rows.next()) {
                            pinned = Optional.of(new PinnedRevision(
                                    revision.getAsLong(), rows.getBoolean(1), Optional.ofNullable(rows.getString(2))));
                        }
                    }
                }
            }
            return Optional.of(new LinkTarget(current, tombstone, entry, pinned));
        });
    }

    /** Reads the outgoing static link rows of an unpurged document's current revision. */
    static List<Link> links(PostgresCatalog catalog, NodeAddress address) {
        return catalog.inTransaction("Link rows", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT l.field_path, l.ordinal, l.relation, l.target_account_id, l.target_graph_id,
                        l.target_graph_address_id, l.target_doc_id, l.pinned_revision
                    FROM catalog_document_links l JOIN catalog_documents d ON d.document_id = l.document_id
                    WHERE NOT d.purged AND d.account_id = ? AND d.graph_id = ? AND d.graph_address_id = ? AND d.doc_id = ?
                    ORDER BY l.field_path COLLATE "C", l.ordinal""")) {
                bindAddress(select, 1, address);
                var result = new ArrayList<Link>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) result.add(link(rows));
                }
                return List.copyOf(result);
            }
        });
    }

    /** Lists incoming static links targeting {@code target} from unpurged documents strictly after {@code after}. */
    static List<Backlink> backlinks(
            PostgresCatalog catalog,
            NodeAddress target,
            Optional<String> relation,
            Optional<BacklinkCursor> after,
            int limit) {
        if (limit < 1 || limit > 1001) throw new IllegalArgumentException("Invalid backlink page size");
        var where = new StringBuilder("NOT d.purged AND l.target_account_id = ? AND l.target_graph_id = ?"
                + " AND l.target_graph_address_id = ? AND l.target_doc_id = ?");
        if (relation.isPresent()) where.append(" AND l.relation = ?");
        if (after.isPresent()) {
            where.append(" AND (").append(LINKING_DOCUMENT).append(" > (?, ?, ?) OR (").append(LINKING_DOCUMENT)
                    .append(" = (?, ?, ?) AND (l.field_path COLLATE \"C\" > ? OR (l.field_path = ? AND l.ordinal > ?))))");
        }
        var sql = "SELECT l.field_path, l.ordinal, l.relation, l.target_account_id, l.target_graph_id,"
                + " l.target_graph_address_id, l.target_doc_id, l.pinned_revision, d.account_id, d.graph_id,"
                + " d.graph_address_id, d.doc_id, d.current_revision, d.catalog_entry, d.catalog_entry_sha256"
                + " FROM catalog_document_links l JOIN catalog_documents d ON d.document_id = l.document_id WHERE " + where
                + " ORDER BY d.graph_id COLLATE \"C\", d.graph_address_id COLLATE \"C\", d.doc_id COLLATE \"C\","
                + " l.field_path COLLATE \"C\", l.ordinal LIMIT ?";
        return catalog.inTransaction("Backlink listing", connection -> {
            try (var select = connection.prepareStatement(sql)) {
                int next = 1;
                bindAddress(select, next, target);
                next += 4;
                if (relation.isPresent()) select.setString(next++, relation.get());
                if (after.isPresent()) {
                    var cursor = after.get();
                    for (int twice = 0; twice < 2; twice++) {
                        select.setString(next++, cursor.source().getGraphId());
                        select.setString(next++, cursor.source().getGraphAddressId());
                        select.setString(next++, cursor.source().getDocId());
                    }
                    select.setString(next++, cursor.fieldPath());
                    select.setString(next++, cursor.fieldPath());
                    select.setInt(next++, cursor.ordinal());
                }
                select.setInt(next, limit);
                var result = new ArrayList<Backlink>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        var linking = NodeAddress.newBuilder()
                                .setAccountId(rows.getString(9))
                                .setGraphId(rows.getString(10))
                                .setGraphAddressId(rows.getString(11))
                                .setDocId(rows.getString(12))
                                .build();
                        result.add(new Backlink(
                                linking,
                                rows.getLong(13),
                                parseEntry(rows.getBytes(14), rows.getString(15), linking),
                                link(rows)));
                    }
                }
                return List.copyOf(result);
            }
        });
    }
}
