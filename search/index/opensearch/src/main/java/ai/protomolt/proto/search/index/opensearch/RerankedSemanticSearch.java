package ai.protomolt.proto.search.index.opensearch;

import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.v1.SearchResponse;

import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.rerank.RerankProvider;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Semantic search with a rerank head: embeds the query, recalls a deep candidate set with a
 * kNN query, scores the candidates with a cross-encoder rerank provider, and answers the
 * reordered top-k.
 *
 * <p>The two passes divide the work: the kNN list is recall (cheap over the whole index,
 * approximate), the cross-encoder is precision (expensive per candidate, so it only sees the
 * recalled set). {@code candidates} should therefore be comfortably larger than {@code k}: the
 * reranker can only promote documents the kNN pass recalled, so the candidate depth bounds how
 * much the reranker can reorder.
 *
 * <p>Every {@link RankedHit} carries both scores side by side: the kNN similarity and the
 * reranker's relevance score are not commensurable, so neither may stand in for the other.
 * The recalled {@code _source} also travels with its hit through reordering and truncation;
 * this preserves engine metadata without interpreting it as validated repository evidence.
 */
public final class RerankedSemanticSearch {

    private final OpenSearchSearch search;
    private final EmbeddingProvider embedder;
    private final RerankProvider reranker;

    /**
     * Creates a reranked semantic search pipeline.
     *
     * @param search the OpenSearch read side (must be non-null)
     * @param embedder embeds the query into the same vector space the index was built with
     *        (must be non-null)
     * @param reranker scores the recalled candidates against the query (must be non-null)
     * @throws NullPointerException when any dependency is {@code null}
     */
    public RerankedSemanticSearch(OpenSearchSearch search, EmbeddingProvider embedder,
                                  RerankProvider reranker) {
        this.search = Objects.requireNonNull(search, "search");
        this.embedder = Objects.requireNonNull(embedder, "embedder");
        this.reranker = Objects.requireNonNull(reranker, "reranker");
    }

    /**
     * Searches {@code index} for documents semantically matching {@code query}.
     *
     * @param index index name (non-null, non-blank)
     * @param vectorField name of the {@code knn_vector} field the query vector runs against
     *        (non-null, non-blank)
     * @param textField name of the {@code _source} field holding each candidate's text; the
     *        reranker scores these texts (non-null, non-blank)
     * @param query the query text, embedded with {@code embedder} (non-null, non-blank)
     * @param k how many hits to answer (must be positive)
     * @param candidates how deep the kNN recall list runs; must be at least {@code k}
     * @return an unmodifiable list of up to {@code k} hits ordered by descending rerank score
     * @throws NullPointerException when {@code index}, {@code vectorField}, {@code textField}, or
     *         {@code query} is {@code null}
     * @throws IllegalArgumentException when {@code index}, {@code vectorField}, {@code textField},
     *         or {@code query} is blank, when {@code k} is not positive, or when {@code candidates}
     *         is smaller than {@code k}
     * @throws IOException when the engine cannot be reached or refuses the query
     * @throws IllegalStateException when the embedder returns a null, empty, or non-finite query
     *         vector; when the engine returns a null hit list, null hit, missing {@code _source},
     *         or non-String {@code textField}; or when the reranker returns a null score list,
     *         mismatched score count, or null/non-finite score
     */
    public List<RankedHit> search(String index, String vectorField, String textField,
                                  String query, int k, int candidates) throws IOException {
        requireNonBlank(index, "index");
        requireNonBlank(vectorField, "vectorField");
        requireNonBlank(textField, "textField");
        requireNonBlank(query, "query");
        if (k <= 0) {
            throw new IllegalArgumentException("k must be > 0, got " + k);
        }
        if (candidates < k) {
            throw new IllegalArgumentException("candidates (" + candidates
                    + ") must be at least k (" + k
                    + "); the reranker can only reorder what the kNN pass recalled");
        }
        List<Float> vector = embedQueryVector(query);
        List<OpenSearchHit> hits = search.knn(index, vectorField, vector, candidates);
        if (hits == null) {
            throw new IllegalStateException("kNN search on index '" + index + "' returned null hits");
        }
        if (hits.isEmpty()) {
            return List.of();
        }
        List<String> texts = extractCandidateTexts(index, textField, hits);
        List<Double> scores = scoreCandidates(query, hits, texts);
        List<RankedHit> ranked = new ArrayList<>(hits.size());
        for (int i = 0; i < hits.size(); i++) {
            OpenSearchHit hit = hits.get(i);
            ranked.add(new RankedHit(hit.id(), texts.get(i),
                    scores.get(i), hit.score(), hit.source()));
        }
        ranked.sort(Comparator.comparingDouble(RankedHit::relevanceScore).reversed());
        return List.copyOf(k >= ranked.size() ? ranked : ranked.subList(0, k));
    }

    /** Returns reranked document hits using the shared search contract and the index mapping. */
    public SearchResponse search(String index, String vectorField, String textField, String query,
                                 int k, int candidates, IndexMapping mapping) throws IOException {
        Objects.requireNonNull(mapping, "mapping");
        SearchResponse.Builder response = SearchResponse.newBuilder();
        for (RankedHit hit : search(index, vectorField, textField, query, k, candidates)) {
            response.addHits(OpenSearchHitProjection.document(hit.id(), hit.source(), mapping,
                    hit.knnScore(), hit.relevanceScore()));
        }
        return response.build();
    }

    /**
     * Returns reranked chunk hits from an {@link OpenSearchChunkMapper} index,
     * preserving both {@code engine_score} (kNN recall) and {@code rerank_score}
     * alongside validated {@code ChunkEvidence}.
     *
     * @param request chunk query parameters
     * @param mapping parent document mapping
     * @return reranked search response with validated chunk evidence
     * @throws IOException when recall or evidence decoding fails
     */
    public SearchResponse searchChunks(OpenSearchChunkQuery request, IndexMapping mapping)
            throws IOException {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(mapping, "mapping");
        SearchResponse.Builder response = SearchResponse.newBuilder();
        List<RankedHit> ranked = search(
                request.index(),
                request.vectorField(),
                request.textField(),
                request.query(),
                request.k(),
                request.candidates());
        for (RankedHit hit : ranked) {
            response.addHits(OpenSearchHitProjection.chunk(
                    hit.id(), hit.source(), mapping, hit.knnScore(), hit.relevanceScore()));
        }
        return response.build();
    }

    private List<Float> embedQueryVector(String query) {
        float[] embedding = embedder.embedQuery(query);
        if (embedding == null || embedding.length == 0) {
            throw new IllegalStateException("Embedding provider '" + embedder.providerId()
                    + "' returned " + (embedding == null ? "null" : "an empty")
                    + " query vector");
        }
        List<Float> vector = new ArrayList<>(embedding.length);
        for (int i = 0; i < embedding.length; i++) {
            float component = embedding[i];
            if (!Float.isFinite(component)) {
                throw new IllegalStateException("Embedding provider '" + embedder.providerId()
                        + "' returned non-finite vector component " + component
                        + " at index " + i);
            }
            vector.add(component);
        }
        return vector;
    }

    private static List<String> extractCandidateTexts(String index, String textField,
                                                      List<OpenSearchHit> hits) {
        List<String> texts = new ArrayList<>(hits.size());
        for (int i = 0; i < hits.size(); i++) {
            OpenSearchHit hit = hits.get(i);
            if (hit == null) {
                throw new IllegalStateException(
                        "kNN search on index '" + index + "' returned null hit at index " + i);
            }
            Map<String, Object> source = hit.source();
            if (source == null) {
                throw new IllegalStateException("Hit '" + hit.id() + "' has no _source map");
            }
            Object value = source.get(textField);
            // Fail fast so missing or non-String text fields never shift rerank score alignment.
            if (!(value instanceof String text)) {
                throw new IllegalStateException("Hit '" + hit.id() + "' has no String field '"
                        + textField + "' in its _source; found "
                        + (value == null ? "nothing" : value.getClass().getName()));
            }
            texts.add(text);
        }
        return texts;
    }

    private List<Double> scoreCandidates(String query, List<OpenSearchHit> hits,
                                         List<String> texts) {
        List<Double> scores = reranker.score(query, texts);
        if (scores == null) {
            throw new IllegalStateException("Rerank provider '" + reranker.providerId()
                    + "' returned null score list");
        }
        if (scores.size() != hits.size()) {
            throw new IllegalStateException("Rerank provider '" + reranker.providerId()
                    + "' returned " + scores.size() + " scores for " + hits.size()
                    + " candidates");
        }
        for (int i = 0; i < hits.size(); i++) {
            Double score = scores.get(i);
            if (score == null || !Double.isFinite(score)) {
                throw new IllegalStateException("Rerank provider '" + reranker.providerId()
                        + "' returned invalid score " + score + " for hit '" + hits.get(i).id()
                        + "' at index " + i);
            }
        }
        return scores;
    }

    private static String requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
