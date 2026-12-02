package ai.protomolt.proto.search.index.opensearch;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * One hit of a {@link RerankedSemanticSearch#search} result: the document id, the text the
 * reranker scored, the cross-encoder relevance score that ordered the result, the engine's
 * kNN score the candidate was recalled with, and the recalled {@code _source} map.
 *
 * <p>The {@code source} map is an unmodifiable top-level copy whose nested values retain the
 * engine client's representation. Top-level keys must be non-null and non-blank, while top-level
 * values may be {@code null} to preserve JSON {@code null} fields in engine projections.
 * {@code source} represents an external engine projection rather than validated repository
 * evidence.
 *
 * @param id the {@code _id} the document was indexed under (non-null, non-blank)
 * @param text the candidate text pulled from the document's text field (non-null)
 * @param relevanceScore the rerank provider's finite relevance score, higher meaning more relevant
 * @param knnScore the engine's finite kNN similarity score from the recall pass
 * @param source the recalled engine {@code _source}, including any retrieval metadata;
 *        an unmodifiable top-level copy, with nested values preserved as returned by the engine
 */
public record RankedHit(String id, String text, double relevanceScore, double knnScore,
                        Map<String, Object> source) {

    /**
     * Validates hit invariants and defensively copies {@code source} into an unmodifiable map.
     *
     * @throws NullPointerException when {@code id}, {@code text}, {@code source}, or any key in
     *         {@code source} is {@code null}
     * @throws IllegalArgumentException when {@code id} or any {@code source} key is blank, or
     *         when {@code relevanceScore} or {@code knnScore} is non-finite
     */
    public RankedHit {
        Objects.requireNonNull(id, "id");
        if (id.isBlank()) {
            throw new IllegalArgumentException("id must not be blank");
        }
        Objects.requireNonNull(text, "text");
        if (!Double.isFinite(relevanceScore)) {
            throw new IllegalArgumentException(
                    "relevanceScore must be finite, got " + relevanceScore);
        }
        if (!Double.isFinite(knnScore)) {
            throw new IllegalArgumentException("knnScore must be finite, got " + knnScore);
        }
        Objects.requireNonNull(source, "source");
        Map<String, Object> copy = new LinkedHashMap<>(source);
        for (String key : copy.keySet()) {
            Objects.requireNonNull(key, "source key");
            if (key.isBlank()) {
                throw new IllegalArgumentException("source key must not be blank");
            }
        }
        // Map.copyOf rejects null values, which are valid in OpenSearch _source JSON projections.
        source = copy.isEmpty() ? Map.of() : Collections.unmodifiableMap(copy);
    }

    /**
     * Creates a hit with an empty {@link #source()} map.
     *
     * @param id the {@code _id} the document was indexed under (non-null, non-blank)
     * @param text the candidate text pulled from the document's text field (non-null)
     * @param relevanceScore the rerank provider's finite relevance score, higher meaning more
     *        relevant
     * @param knnScore the engine's finite kNN similarity score from the recall pass
     * @throws NullPointerException when {@code id} or {@code text} is {@code null}
     * @throws IllegalArgumentException when {@code id} is blank or either score is non-finite
     */
    public RankedHit(String id, String text, double relevanceScore, double knnScore) {
        this(id, text, relevanceScore, knnScore, Map.of());
    }
}
