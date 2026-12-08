package ai.protomolt.proto.search.index.opensearch;

import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import java.util.Objects;

/**
 * Query parameters for reranked semantic search over an OpenSearch chunk index.
 *
 * @param index target OpenSearch index name (non-blank)
 * @param vectorField {@code knn_vector} field name (non-blank)
 * @param textField stored text field scored by the reranker (non-blank)
 * @param query query text embedded for recall and scored for reranking (non-blank)
 * @param k maximum hits to return ({@code > 0})
 * @param candidates recall depth requested from kNN ({@code >= k})
 */
public record OpenSearchChunkQuery(
        String index,
        String vectorField,
        String textField,
        String query,
        int k,
        int candidates) {

    /** Validates query parameters fail-fast before contacting providers or OpenSearch. */
    public OpenSearchChunkQuery {
        requireNonBlank(index, "index");
        requireNonBlank(vectorField, "vectorField");
        requireNonBlank(textField, "textField");
        requireNonBlank(query, "query");
        if (k <= 0) {
            throw new IllegalArgumentException("k must be > 0, got " + k);
        }
        if (candidates < k) {
            throw new IllegalArgumentException("candidates (" + candidates
                    + ") must be at least k (" + k + ")");
        }
    }

    /**
     * Convenience constructor scoring {@link ChunkEvidences#CHUNK_TEXT_FIELD}.
     *
     * @param index target OpenSearch index name
     * @param vectorField {@code knn_vector} field name
     * @param query query text
     * @param k maximum hits to return
     * @param candidates kNN recall candidate depth
     */
    public OpenSearchChunkQuery(
            String index, String vectorField, String query, int k, int candidates) {
        this(index, vectorField, ChunkEvidences.CHUNK_TEXT_FIELD, query, k, candidates);
    }

    private static void requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
