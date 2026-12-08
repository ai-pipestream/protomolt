package ai.protomolt.proto.search.index.solr;

import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import java.util.Objects;

/**
 * Query parameters for reranked semantic chunk search over Solr.
 *
 * @param collection Solr collection or core name (non-blank)
 * @param vectorField {@code DenseVectorField} name (non-blank)
 * @param textField stored text field scored by the reranker (non-blank)
 * @param query query text embedded for recall and scored for reranking (non-blank)
 * @param k maximum hits to return ({@code > 0})
 * @param candidates kNN recall depth ({@code >= k})
 */
public record SolrRerankQuery(
        String collection,
        String vectorField,
        String textField,
        String query,
        int k,
        int candidates) {

    /** Validates query parameters fail-fast before contacting providers or Solr. */
    public SolrRerankQuery {
        requireNonBlank(collection, "collection");
        requireNonBlank(vectorField, "vectorField");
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
     * @param collection Solr collection or core name
     * @param vectorField {@code DenseVectorField} name
     * @param query query text
     * @param k maximum hits to return
     * @param candidates kNN recall depth
     */
    public SolrRerankQuery(
            String collection, String vectorField, String query, int k, int candidates) {
        this(collection, vectorField, ChunkEvidences.CHUNK_TEXT_FIELD, query, k, candidates);
    }

    private static void requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
