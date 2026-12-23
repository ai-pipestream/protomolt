package ai.protomolt.proto.search.index.solr;

import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.search.index.spi.ChunkProvenance;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import java.util.Objects;

/**
 * Parameters for indexing one repository {@link Document}'s chunks into Solr while removing
 * stale chunks belonging to the same source coordinate.
 *
 * @param collection target Solr collection or core name (non-blank)
 * @param document source repository document (non-null)
 * @param mapping parent document mapping (non-null)
 * @param provenance optional repository provenance (defaults to {@link ChunkProvenance#NONE}
 *        when {@code null})
 * @param commit when {@code true}, commits the update before returning
 */
public record SolrChunkIndexRequest(
        String collection,
        Document document,
        IndexMapping mapping,
        ChunkProvenance provenance,
        boolean commit) {

    /** Validates required fields and normalizes null provenance to {@link ChunkProvenance#NONE}. */
    public SolrChunkIndexRequest {
        Objects.requireNonNull(collection, "collection");
        if (collection.isBlank()) {
            throw new IllegalArgumentException("collection must not be blank");
        }
        Objects.requireNonNull(document, "document");
        Objects.requireNonNull(mapping, "mapping");
        provenance = provenance == null ? ChunkProvenance.NONE : provenance;
    }

    /**
     * Convenience constructor for unaddressed documents ({@link ChunkProvenance#NONE}).
     *
     * @param collection target Solr collection or core name
     * @param document source repository document
     * @param mapping parent document mapping
     * @param commit whether to commit the update before returning
     */
    public SolrChunkIndexRequest(
            String collection, Document document, IndexMapping mapping, boolean commit) {
        this(collection, document, mapping, ChunkProvenance.NONE, commit);
    }
}
