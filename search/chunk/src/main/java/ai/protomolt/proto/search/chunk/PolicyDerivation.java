package ai.protomolt.proto.search.chunk;

import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.embedding.EmbeddingProviders;
import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.ChunkingPolicy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Executes a whole {@link ChunkingPolicy}: chunk under the policy's
 * chunking spec, embed each chunk under its embedding spec. This is the
 * derivation the policy digest identifies; the provider is validated
 * against the spec by name and dimension before any text is touched, so a
 * corpus can never be silently derived with the wrong model.
 */
public final class PolicyDerivation {

    /** Rounding error allowed in the squared length of a normalized vector. */
    private static final double UNIT_NORM_TOLERANCE = 1e-3;

    private final SentencePackedChunker chunker = new SentencePackedChunker();
    private final EmbeddingProvider provider;
    private final EmbeddingCache cache;

    /**
     * Creates the derivation over a provider, without reusing vectors.
     *
     * @param provider the embedding provider the policy will be checked
     *        against
     */
    public PolicyDerivation(EmbeddingProvider provider) {
        this(provider, EmbeddingCache.none());
    }

    /**
     * Creates the derivation over a provider, reusing vectors from
     * {@code cache} for chunks already derived under the same policy.
     *
     * @param provider the embedding provider the policy will be checked
     *        against
     * @param cache stored chunk vectors, keyed by policy and content digests
     */
    public PolicyDerivation(EmbeddingProvider provider, EmbeddingCache cache) {
        if (provider == null) {
            throw new IllegalArgumentException("provider must not be null");
        }
        if (cache == null) {
            throw new IllegalArgumentException("cache must not be null");
        }
        this.provider = provider;
        this.cache = cache;
    }

    /**
     * Creates the derivation for a policy by discovering the embedding
     * provider the policy names on the classpath
     * ({@link EmbeddingProviders#forSpec}). This is the whole lane wiring: a
     * policy served with a shape resolves to its chunker and its embedding
     * model with no further configuration, and the resolution fails loudly
     * here, before any text, when the provider is absent, misconfigured, or
     * of the wrong dimension.
     *
     * @param policy the policy to derive under
     * @return a derivation whose provider satisfies the policy's embedding
     *         spec
     */
    public static PolicyDerivation discover(ChunkingPolicy policy) {
        if (policy == null) {
            throw new IllegalArgumentException("policy must not be null");
        }
        return new PolicyDerivation(EmbeddingProviders.forSpec(policy.embedding()));
    }

    /**
     * One chunk with its derived vector.
     *
     * @param chunk the chunk
     * @param vector the chunk's vector, {@code dims} components,
     *        L2-normalized when the policy says so
     */
    public record DerivedChunk(Chunk chunk, float[] vector) {
    }

    /**
     * Derives chunks and vectors from the text under the policy.
     *
     * @param text the source text; blank derives nothing
     * @param policy the policy; its embedding model must be this
     *        provider's id and its dims the provider's dimension, refused
     *        loudly otherwise
     * @return the derived chunks, in chunk order
     */
    public List<DerivedChunk> derive(String text, ChunkingPolicy policy) {
        if (policy == null) {
            throw new IllegalArgumentException("policy must not be null");
        }
        ChunkingPolicy.EmbeddingSpec embedding = policy.embedding();
        if (!provider.providerId().equals(embedding.model())) {
            throw new IllegalArgumentException("the policy embeds with model "
                    + embedding.model() + ", this provider is " + provider.providerId());
        }
        if (provider.dimension() != embedding.dims()) {
            throw new IllegalArgumentException("the policy pins " + embedding.dims()
                    + " dims, provider " + provider.providerId()
                    + " produces " + provider.dimension());
        }
        List<Chunk> chunks = chunker.chunk(text, policy.chunking());
        String policyDigest = policy.digest();
        float[][] vectors = new float[chunks.size()][];
        Map<EmbeddingCache.Key, List<Integer>> misses = new LinkedHashMap<>();
        for (int i = 0; i < chunks.size(); i++) {
            var key = new EmbeddingCache.Key(
                    policyDigest,
                    ChunkEvidences.sha256Hex(
                            chunks.get(i).text().getBytes(StandardCharsets.UTF_8)));
            var cached = cache.get(key);
            if (cached.isPresent() && satisfies(cached.get(), embedding)) {
                vectors[i] = cached.get();
            } else {
                misses.computeIfAbsent(key, ignored -> new ArrayList<>()).add(i);
            }
        }
        if (!misses.isEmpty()) {
            List<EmbeddingCache.Key> missKeys = List.copyOf(misses.keySet());
            List<String> texts = new ArrayList<>(missKeys.size());
            for (var key : missKeys) {
                texts.add(chunks.get(misses.get(key).getFirst()).text());
            }
            // One batched document-purpose call; a provider with a batch API sends
            // the whole text's chunks together instead of one request per chunk.
            List<float[]> answer = provider.embedAllDocuments(texts);
            // Read the answer once and check that copy: a list that computes its elements on
            // access could otherwise hand out other vectors, or fewer, than the checked ones.
            List<float[]> embedded = answer == null ? null : new ArrayList<>(answer);
            if (embedded == null || embedded.size() != missKeys.size()) {
                throw new IllegalStateException("provider " + provider.providerId() + " returned "
                        + (embedded == null ? "null" : embedded.size() + " vectors")
                        + " for " + missKeys.size() + " chunks");
            }
            // Accept the whole answer before storing any of it: a vector from a refused
            // answer must not come back later as a cache hit.
            for (float[] vector : embedded) {
                if (vector == null || vector.length != embedding.dims()) {
                    throw new IllegalStateException("provider " + provider.providerId()
                            + " returned " + (vector == null ? "null" : vector.length + " dims")
                            + " for a " + embedding.dims() + "-dim policy");
                }
                if (embedding.normalize()) {
                    normalize(vector);
                }
                requireFinite(vector);
            }
            for (int m = 0; m < missKeys.size(); m++) {
                float[] vector = embedded.get(m);
                cache.put(missKeys.get(m), vector);
                for (int index : misses.get(missKeys.get(m))) {
                    vectors[index] = vector.clone();
                }
            }
        }
        List<DerivedChunk> derived = new ArrayList<>(chunks.size());
        for (int i = 0; i < chunks.size(); i++) {
            derived.add(new DerivedChunk(chunks.get(i), vectors[i]));
        }
        return List.copyOf(derived);
    }

    /**
     * Whether a cached vector is one this class could have stored. Any other is a miss, so an
     * entry written by someone else is embedded again and never reaches an index.
     */
    private static boolean satisfies(float[] vector, ChunkingPolicy.EmbeddingSpec embedding) {
        if (vector.length != embedding.dims()) {
            return false;
        }
        double sum = 0;
        for (float component : vector) {
            sum += (double) component * component;
        }
        // The square of a finite float cannot overflow a double, so this finds NaN and infinity.
        if (!Double.isFinite(sum)) {
            return false;
        }
        return !embedding.normalize() || sum == 0 || Math.abs(sum - 1) <= UNIT_NORM_TOLERANCE;
    }

    private void requireFinite(float[] vector) {
        for (int i = 0; i < vector.length; i++) {
            if (!Float.isFinite(vector[i])) {
                throw new IllegalStateException("provider " + provider.providerId()
                        + " returned a vector whose component " + i + " is " + vector[i]);
            }
        }
    }

    private static void normalize(float[] vector) {
        double sum = 0;
        for (float component : vector) {
            sum += (double) component * component;
        }
        if (sum == 0) {
            return;
        }
        float norm = (float) Math.sqrt(sum);
        for (int i = 0; i < vector.length; i++) {
            vector[i] /= norm;
        }
    }
}
