package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.OutboxEvent;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.bindAddress;
import static ai.protomolt.proto.repo.catalog.PostgresCatalogRows.parseEvent;

/**
 * Transactional outbox polling, relay state transitions, and document event history queries
 * for {@link PostgresCatalog}.
 *
 * <p>Events commit atomically with document accessions and purges, then remain pending in
 * sequence order until a relay worker records broker acknowledgment.
 */
final class PostgresCatalogOutbox {
    private PostgresCatalogOutbox() {}

    /** Reads up to {@code limit} unrelayed outbox events in commit sequence order. */
    static List<OutboxEvent> pendingEvents(PostgresCatalog catalog, int limit) {
        return catalog.inTransaction("Outbox claim", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT event_id, event_key, payload, attempts FROM catalog_outbox WHERE relayed_at IS NULL
                    ORDER BY sequence LIMIT ?""")) {
                select.setInt(1, limit);
                var result = new ArrayList<OutboxEvent>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        result.add(new OutboxEvent(
                                rows.getString(1), rows.getString(2), parseEvent(rows.getBytes(3)), rows.getInt(4)));
                    }
                }
                return result;
            }
        });
    }

    /** Stamps a single unrelayed event as relayed after broker acknowledgment. */
    static boolean markRelayed(PostgresCatalog catalog, String eventId) {
        return catalog.inTransaction("Outbox relay stamp", connection -> {
            try (var update = connection.prepareStatement(
                    "UPDATE catalog_outbox SET relayed_at = ? WHERE event_id = ? AND relayed_at IS NULL")) {
                update.setTimestamp(1, Timestamp.from(Instant.now()));
                update.setString(2, eventId);
                return update.executeUpdate() == 1;
            }
        });
    }

    /** Stamps a batch of unrelayed events as relayed in a single statement. */
    static int markRelayed(PostgresCatalog catalog, List<String> eventIds) {
        if (eventIds.isEmpty()) return 0;
        return catalog.inTransaction("Outbox relay stamp", connection -> {
            try (var update = connection.prepareStatement(
                    "UPDATE catalog_outbox SET relayed_at = ? WHERE event_id = ANY(?) AND relayed_at IS NULL")) {
                update.setTimestamp(1, Timestamp.from(Instant.now()));
                update.setArray(2, connection.createArrayOf("text", eventIds.toArray()));
                return update.executeUpdate();
            }
        });
    }

    /** Increments the failed relay attempt counter for one pending event. */
    static void markAttempt(PostgresCatalog catalog, String eventId) {
        catalog.inTransaction("Outbox attempt", connection -> {
            try (var update = connection.prepareStatement(
                    "UPDATE catalog_outbox SET attempts = attempts + 1 WHERE event_id = ?")) {
                update.setString(1, eventId);
                update.executeUpdate();
            }
            return null;
        });
    }

    /** Increments the failed relay attempt counter for a batch of events. */
    static void markAttempts(PostgresCatalog catalog, List<String> eventIds) {
        if (eventIds.isEmpty()) return;
        catalog.inTransaction("Outbox attempt", connection -> {
            try (var update = connection.prepareStatement(
                    "UPDATE catalog_outbox SET attempts = attempts + 1 WHERE event_id = ANY(?)")) {
                update.setArray(1, connection.createArrayOf("text", eventIds.toArray()));
                update.executeUpdate();
            }
            return null;
        });
    }

    /** Reads every outbox event recorded for {@code address} in commit sequence order. */
    static List<DocumentEvent> events(PostgresCatalog catalog, NodeAddress address) {
        return catalog.inTransaction("Outbox read", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT o.payload FROM catalog_outbox o JOIN catalog_documents d ON d.document_id = o.document_id
                    WHERE d.account_id = ? AND d.graph_id = ? AND d.graph_address_id = ? AND d.doc_id = ?
                    ORDER BY o.sequence""")) {
                bindAddress(select, 1, address);
                var result = new ArrayList<DocumentEvent>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) result.add(parseEvent(rows.getBytes(1)));
                }
                return result;
            }
        });
    }

    /** Reads outbox events matching the requested {@code revisions} of {@code address} in revision order. */
    static List<DocumentEvent> events(PostgresCatalog catalog, NodeAddress address, List<Long> revisions) {
        if (revisions.isEmpty()) return List.of();
        return catalog.inTransaction("Outbox page read", connection -> {
            try (var select = connection.prepareStatement("""
                    SELECT o.payload FROM catalog_outbox o JOIN catalog_documents d ON d.document_id = o.document_id
                    WHERE d.account_id = ? AND d.graph_id = ? AND d.graph_address_id = ? AND d.doc_id = ?
                      AND o.revision = ANY(?) ORDER BY o.revision""")) {
                bindAddress(select, 1, address);
                select.setArray(5, connection.createArrayOf("bigint", revisions.toArray()));
                var result = new ArrayList<DocumentEvent>();
                try (var rows = select.executeQuery()) {
                    while (rows.next()) result.add(parseEvent(rows.getBytes(1)));
                }
                return result;
            }
        });
    }
}
