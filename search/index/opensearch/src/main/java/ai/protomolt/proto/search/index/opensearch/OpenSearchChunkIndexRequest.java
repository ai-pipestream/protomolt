package ai.protomolt.proto.search.index.opensearch;

import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.search.index.spi.ChunkProvenance;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import java.util.Objects;

/**
 * Parameters for indexing one repository {@link Document}'s chunks into OpenSearch while
 * removing stale chunks belonging to the same source coordinate.
 *
 * @param index target OpenSearch chunk index name (non-blank)
 * @param document source repository document (non-null)
 * @param mapping parent document mapping (non-null)
 * @param provenance optional repository provenance (defaults to {@link ChunkProvenance#NONE}
 *        when {@code null})
 * @param refresh when {@code true}, refreshes both the delete and bulk write before returning
 */
public record OpenSearchChunkIndexRequest(
        String index,
        Document document,
        IndexMapping mapping,
        ChunkProvenance provenance,
        boolean refresh) {

    /** Validates required fields and normalizes null provenance to {@link ChunkProvenance#NONE}. */
    public OpenSearchChunkIndexRequest {
        Objects.requireNonNull(index, "index");
        if (index.isBlank()) {
            throw new IllegalArgumentException("index must not be blank");
        }
        Objects.requireNonNull(document, "document");
        Objects.requireNonNull(mapping, "mapping");
        provenance = provenance == null ? ChunkProvenance.NONE : provenance;
    }

    /**
     * Convenience constructor for unaddressed documents ({@link ChunkProvenance#NONE}).
     *
     * @param index target OpenSearch chunk index name
     * @param document source repository document
     * @param mapping parent document mapping
     * @param refresh whether to refresh the index before returning
     */
    public OpenSearchChunkIndexRequest(
            String index, Document document, IndexMapping mapping, boolean refresh) {
        this(index, document, mapping, ChunkProvenance.NONE, refresh);
    }
}
