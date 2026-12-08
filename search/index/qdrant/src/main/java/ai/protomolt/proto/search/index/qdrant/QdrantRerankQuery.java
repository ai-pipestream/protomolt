package ai.protomolt.proto.search.index.qdrant;

import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import java.util.Objects;

/**
 * Query parameters for reranked semantic chunk search over Qdrant.
 *
 * @param collection Qdrant collection name (non-blank)
 * @param vectorName named vector key (sanitized model ID, or {@code null} for default vector)
 * @param textField payload field holding candidate text (non-blank)
 * @param query query text embedded for recall and scored for reranking (non-blank)
 * @param k maximum hits to return ({@code > 0})
 * @param candidates recall depth requested from Qdrant ({@code >= k})
 */
public record QdrantRerankQuery(
        String collection,
        String vectorName,
        String textField,
        String query,
        int k,
        int candidates) {

    /** Validates query parameters fail-fast before contacting providers or Qdrant. */
    public QdrantRerankQuery {
        requireNonBlank(collection, "collection");
        if (vectorName != null && vectorName.isBlank()) {
            throw new IllegalArgumentException("vectorName must not be blank when provided");
        }
        requireNonBlank(textField, "textField");
        requireNonBlank(query, "query");
        if (k <= 0) {
            throw new IllegalArgumentException("k must be > 0, got " + k);
        }
        if (candidates < k) {
            throw new IllegalArgumentException(
                    "candidates (" + candidates + ") must be at least k (" + k + ")");
        }
    }

    /**
     * Convenience constructor scoring {@link ChunkEvidences#CHUNK_TEXT_FIELD}.
     *
     * @param collection Qdrant collection name
     * @param vectorName named vector key (or {@code null} for default vector)
     * @param query query text
     * @param k maximum hits to return
     * @param candidates recall depth
     */
    public QdrantRerankQuery(
            String collection, String vectorName, String query, int k, int candidates) {
        this(collection, vectorName, ChunkEvidences.CHUNK_TEXT_FIELD, query, k, candidates);
    }

    private static void requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
