package ai.protomolt.proto.search.index.opensearch;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One hit of a {@link RerankedSemanticSearch#search} result: the document id, the text the
 * reranker scored, the cross-encoder relevance score that ordered the result, and the engine's
 * kNN score the candidate was recalled with.
 *
 * @param id the {@code _id} the document was indexed under
 * @param text the candidate text pulled from the document's text field
 * @param relevanceScore the rerank provider's relevance score, higher meaning more relevant
 * @param knnScore the engine's kNN similarity score from the recall pass
 * @param source the recalled engine {@code _source}, including any retrieval metadata;
 *        a read-only top-level copy, with nested values preserved as returned by the engine
 */
public record RankedHit(String id, String text, double relevanceScore, double knnScore,
                        Map<String, Object> source) {
    public RankedHit {
        // Map.copyOf rejects null values, which are valid in the engine's JSON projection.
        source = Collections.unmodifiableMap(new LinkedHashMap<>(source));
    }

    /** Creates a hit without source metadata, retaining the original constructor. */
    public RankedHit(String id, String text, double relevanceScore, double knnScore) {
        this(id, text, relevanceScore, knnScore, Map.of());
    }
}
