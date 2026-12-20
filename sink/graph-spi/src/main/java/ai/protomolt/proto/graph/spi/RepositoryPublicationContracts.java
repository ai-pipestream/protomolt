package ai.protomolt.proto.graph.spi;

import ai.protomolt.proto.formats.Rfc3986;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Value contracts for atomic repository-aware graph publication, revision-zero purge fencing,
 * and durable event/partition checkpointing inside the provider's control graph.
 */
public final class RepositoryPublicationContracts {
    private RepositoryPublicationContracts() {}

    /** Full four-part repository document coordinate. */
    public record DocumentCoordinate(
            String accountId,
            String graphId,
            String graphAddressId,
            String docId) {
        public DocumentCoordinate {
            requireNonBlank(accountId, "accountId");
            requireNonBlank(graphId, "graphId");
            requireNonBlank(graphAddressId, "graphAddressId");
            requireNonBlank(docId, "docId");
        }
    }

    /** Optional durable feed checkpoint committed atomically with a graph mutation or fence. */
    public record EventCheckpoint(
            String eventId,
            String topic,
            int partition,
            long nextOffset) {
        public EventCheckpoint {
            requireNonBlank(eventId, "eventId");
            if (topic != null && !topic.isEmpty()) {
                if (topic.isBlank()) {
                    throw new IllegalArgumentException("topic must not be blank");
                }
                if (partition < 0 || nextOffset < 0) {
                    throw new IllegalArgumentException("partition and nextOffset must be non-negative");
                }
            }
        }

        /** Event-only deduplication record without a Kafka partition offset. */
        public static EventCheckpoint forEventOnly(String eventId) {
            return new EventCheckpoint(eventId, "", 0, 0L);
        }

        /** Returns true when this checkpoint carries a partition high-water offset. */
        public boolean hasPartitionOffset() {
            return topic != null && !topic.isEmpty();
        }
    }

    /** Derived RDF statements for one document view ({@code links}, {@code scheme}, or {@code concepts}). */
    public record ViewSnapshot(
            String kind,
            String viewGraphIri,
            String rootIri,
            Set<String> relationPairings,
            List<RdfTriple> triples) {
        public ViewSnapshot {
            requireNonBlank(kind, "kind");
            requireUri(viewGraphIri, "viewGraphIri");
            requireUri(rootIri, "rootIri");
            relationPairings = Set.copyOf(Objects.requireNonNull(relationPairings, "relationPairings"));
            triples = List.copyOf(Objects.requireNonNull(triples, "triples"));
        }
    }

    /** Revision metadata and complete set of known view graph IRIs for a document. */
    public record RevisionSpec(
            long revision,
            String operationId,
            String mappingVersion,
            boolean tombstone,
            List<String> allViewGraphIris) {
        public RevisionSpec {
            if (revision <= 0) {
                throw new IllegalArgumentException("Repository publication requires a positive revision");
            }
            requireNonBlank(operationId, "operationId");
            requireNonBlank(mappingVersion, "mappingVersion");
            allViewGraphIris = List.copyOf(Objects.requireNonNull(allViewGraphIris, "allViewGraphIris"));
            if (allViewGraphIris.isEmpty()) {
                throw new IllegalArgumentException("allViewGraphIris must not be empty");
            }
            for (String iri : allViewGraphIris) {
                requireUri(iri, "viewGraphIri");
            }
        }
    }

    /**
     * Atomic repository-aware publication intent for one exact positive source revision
     * (either one or more live views or a tombstone deletion).
     */
    public record PublicationIntent(
            DocumentCoordinate document,
            String documentGuardIri,
            RevisionSpec revisionSpec,
            List<ViewSnapshot> views,
            EventCheckpoint checkpoint) {
        public PublicationIntent {
            Objects.requireNonNull(document, "document");
            requireUri(documentGuardIri, "documentGuardIri");
            Objects.requireNonNull(revisionSpec, "revisionSpec");
            views = List.copyOf(Objects.requireNonNull(views, "views"));
            if (revisionSpec.tombstone() && !views.isEmpty()) {
                throw new IllegalArgumentException("Tombstone publication cannot supply live view snapshots");
            }
            if (!revisionSpec.tombstone() && views.isEmpty()) {
                throw new IllegalArgumentException("Live revision publication requires at least one view snapshot");
            }
        }
    }

    /**
     * Revision-zero administrative purge fence intent.
     * Atomically deletes all view graphs of the purged document and records a permanent
     * control-graph purge fence so no delayed historical revision can re-project the document.
     */
    public record PurgeFenceIntent(
            DocumentCoordinate document,
            String documentGuardIri,
            String purgeId,
            List<String> allViewGraphIris,
            EventCheckpoint checkpoint) {
        public PurgeFenceIntent {
            Objects.requireNonNull(document, "document");
            requireUri(documentGuardIri, "documentGuardIri");
            requireNonBlank(purgeId, "purgeId");
            allViewGraphIris = List.copyOf(Objects.requireNonNull(allViewGraphIris, "allViewGraphIris"));
            if (allViewGraphIris.isEmpty()) {
                throw new IllegalArgumentException("allViewGraphIris must not be empty");
            }
            for (String iri : allViewGraphIris) {
                requireUri(iri, "viewGraphIri");
            }
        }
    }

    private static void requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }

    private static void requireUri(String value, String field) {
        if (value == null || !Rfc3986.isUri(value)) {
            throw new IllegalArgumentException(field + " must be an absolute URI: " + value);
        }
    }
}
