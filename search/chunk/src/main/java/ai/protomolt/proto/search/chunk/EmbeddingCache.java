package ai.protomolt.proto.search.chunk;

import java.util.LinkedHashMap;
import java.util.Objects;
import java.util.Optional;

/**
 * Stores derived chunk vectors for reuse. A key pairs the chunking policy
 * digest, which identifies the embedding model and derivation settings, with
 * the content digest of the chunk's exact text, so the same text under the
 * same policy reuses one vector wherever it appears.
 *
 * <p>Vectors are copied in and out; a caller mutating a returned vector
 * cannot change what a later lookup returns. Lookups never report a hit or a
 * miss to callers. A hit still skips the provider call, so write latency can
 * differ for text the store has already derived.
 *
 * <p>The policy names its model by provider id. Providers such as {@code tei}
 * leave the served model to the server, so replacing that model behind a
 * running store changes no key: restart the store before re-indexing.
 */
public interface EmbeddingCache {

    /**
     * Cache identity for one derived chunk vector.
     *
     * @param policyDigest digest of the chunking policy that derived the vector
     * @param contentDigest SHA-256 hex digest of the chunk's exact UTF-8 text
     */
    record Key(String policyDigest, String contentDigest) {
        public Key {
            Objects.requireNonNull(policyDigest, "policyDigest");
            Objects.requireNonNull(contentDigest, "contentDigest");
        }
    }

    /** Returns a copy of the vector stored under {@code key}, when present. */
    Optional<float[]> get(Key key);

    /** Stores a copy of {@code vector} under {@code key}. */
    void put(Key key, float[] vector);

    /** A cache that stores nothing. */
    static EmbeddingCache none() {
        return new EmbeddingCache() {
            @Override
            public Optional<float[]> get(Key key) {
                Objects.requireNonNull(key, "key");
                return Optional.empty();
            }

            @Override
            public void put(Key key, float[] vector) {
                Objects.requireNonNull(key, "key");
                Objects.requireNonNull(vector, "vector");
            }
        };
    }

    /**
     * An in-memory cache holding at most {@code maxEntries} vectors, evicting
     * the least recently used entry first. Safe for concurrent lookups.
     *
     * @param maxEntries maximum number of vectors held; must be positive
     */
    static EmbeddingCache inMemory(int maxEntries) {
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive, got " + maxEntries);
        }
        return new EmbeddingCache() {
            private final LinkedHashMap<Key, float[]> entries =
                    new LinkedHashMap<>(16, 0.75f, true) {
                        @Override
                        protected boolean removeEldestEntry(java.util.Map.Entry<Key, float[]> eldest) {
                            return size() > maxEntries;
                        }
                    };

            @Override
            public synchronized Optional<float[]> get(Key key) {
                Objects.requireNonNull(key, "key");
                float[] vector = entries.get(key);
                return vector == null ? Optional.empty() : Optional.of(vector.clone());
            }

            @Override
            public synchronized void put(Key key, float[] vector) {
                Objects.requireNonNull(key, "key");
                Objects.requireNonNull(vector, "vector");
                entries.put(key, vector.clone());
            }
        };
    }
}
