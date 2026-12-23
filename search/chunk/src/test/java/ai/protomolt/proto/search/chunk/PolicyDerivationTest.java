package ai.protomolt.proto.search.chunk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.index.spi.ChunkEvidences;
import ai.protomolt.proto.search.index.spi.ChunkingPolicy;
import ai.protomolt.proto.search.index.spi.VectorSimilarity;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class PolicyDerivationTest {

    /** Deterministic 3-dim provider: components derived from text lengths. */
    private static final class FakeProvider implements EmbeddingProvider {
        @Override
        public String providerId() {
            return "fake";
        }

        @Override
        public int dimension() {
            return 3;
        }

        @Override
        public float[] embed(String text) {
            return new float[] {text.length(), text.length() % 7, 1};
        }
    }

    private static ChunkingPolicy policy(boolean normalize) {
        return new ChunkingPolicy(
                new ChunkingPolicy.ChunkingSpec(
                        SentencePackedChunker.STRATEGY,
                        SentencePackedChunker.STRATEGY_VERSION,
                        8, 0, 0, 0,
                        SentencePackedChunker.BOUNDARY),
                new ChunkingPolicy.EmbeddingSpec("fake", 3, VectorSimilarity.COSINE, normalize),
                "",
                true);
    }

    @Test
    void chunkDerivationUsesDocumentPurpose() {
        EmbeddingProvider asymmetric = new EmbeddingProvider() {
            public String providerId() { return "fake"; }
            public int dimension() { return 3; }
            public float[] embed(String text) { throw new AssertionError("purpose missing"); }
            public float[] embedDocument(String text) { return new float[] {1, 2, 3}; }
        };
        assertThat(new PolicyDerivation(asymmetric).derive("One short sentence.", policy(false)))
                .singleElement().satisfies(chunk -> assertThat(chunk.vector()).containsExactly(1, 2, 3));
    }

    @Test
    void chunksOfOneTextShareOneBatchedDocumentCall() {
        List<List<String>> batches = new java.util.ArrayList<>();
        EmbeddingProvider batched = new EmbeddingProvider() {
            public String providerId() { return "fake"; }
            public int dimension() { return 3; }
            public float[] embed(String text) { throw new AssertionError("purpose missing"); }
            public float[] embedDocument(String text) { throw new AssertionError("batch missing"); }
            public List<float[]> embedAllDocuments(List<String> texts) {
                batches.add(List.copyOf(texts));
                return texts.stream().map(text -> new float[] {text.length(), 0, 1}).toList();
            }
        };
        List<PolicyDerivation.DerivedChunk> derived = new PolicyDerivation(batched)
                .derive("First sentence here now. Second sentence here too. Third one closes it.",
                        policy(false));
        assertThat(derived).hasSize(2);
        assertThat(batches).singleElement().satisfies(batch -> assertThat(batch).hasSize(2));
        for (var chunk : derived) {
            assertThat(chunk.vector()).containsExactly(chunk.chunk().text().length(), 0, 1);
        }
    }

    @Test
    void batchWithTheWrongVectorCountRefuses() {
        EmbeddingProvider undersized = new EmbeddingProvider() {
            public String providerId() { return "fake"; }
            public int dimension() { return 3; }
            public float[] embed(String text) { return new float[] {1, 2, 3}; }
            public List<float[]> embedAllDocuments(List<String> texts) { return List.of(new float[] {1, 2, 3}); }
        };
        assertThatThrownBy(() -> new PolicyDerivation(undersized)
                .derive("First sentence here now. Second sentence here too. Third one closes it.", policy(false)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("1 vectors for 2 chunks");
    }

    @Test
    void derivesOneVectorPerChunkInOrder() {
        List<PolicyDerivation.DerivedChunk> derived = new PolicyDerivation(new FakeProvider())
                .derive("First sentence here now. Second sentence here too. Third one closes it.",
                        policy(false));
        assertThat(derived).hasSize(2);
        assertThat(derived.getFirst().chunk().ordinal()).isZero();
        assertThat(derived.getFirst().vector())
                .containsExactly(derived.getFirst().chunk().text().length(),
                        derived.getFirst().chunk().text().length() % 7, 1);
    }

    @Test
    void normalizesWhenThePolicySaysSo() {
        List<PolicyDerivation.DerivedChunk> derived = new PolicyDerivation(new FakeProvider())
                .derive("One short sentence.", policy(true));
        double norm = 0;
        for (float component : derived.getFirst().vector()) {
            norm += (double) component * component;
        }
        assertThat(Math.sqrt(norm)).isCloseTo(1.0, within(1e-6));
    }

    @Test
    void wrongModelAndWrongDimsAreRefusedByName() {
        PolicyDerivation derivation = new PolicyDerivation(new FakeProvider());
        ChunkingPolicy wrongModel = new ChunkingPolicy(
                policy(false).chunking(),
                new ChunkingPolicy.EmbeddingSpec("model2vec", 3, VectorSimilarity.COSINE, false),
                "", true);
        assertThatThrownBy(() -> derivation.derive("Text.", wrongModel))
                .hasMessageContaining("model2vec").hasMessageContaining("fake");
        ChunkingPolicy wrongDims = new ChunkingPolicy(
                policy(false).chunking(),
                new ChunkingPolicy.EmbeddingSpec("fake", 8, VectorSimilarity.COSINE, false),
                "", true);
        assertThatThrownBy(() -> derivation.derive("Text.", wrongDims))
                .hasMessageContaining("8").hasMessageContaining("3");
    }

    @Test
    void blankTextDerivesNothing() {
        assertThat(new PolicyDerivation(new FakeProvider()).derive("  ", policy(false))).isEmpty();
    }

    /**
     * A provider whose vector is null or not its declared dimension is broken;
     * the derivation refuses it rather than deriving a corrupt corpus.
     */
    @Test
    void aProviderReturningNullOrWrongDimsFailsHard() {
        EmbeddingProvider nullReturning = new StubProvider(null);
        assertThatThrownBy(() -> new PolicyDerivation(nullReturning)
                .derive("One short sentence.", policy(false)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("null");

        EmbeddingProvider wrongDims = new StubProvider(new float[] {1, 2});
        assertThatThrownBy(() -> new PolicyDerivation(wrongDims)
                .derive("One short sentence.", policy(false)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("2 dims");
    }

    @Test
    void aZeroVectorStaysZeroUnderNormalize() {
        // A zero vector has no direction to normalize; dividing by its zero
        // norm would NaN every component, so it passes through unchanged.
        EmbeddingProvider zero = new StubProvider(new float[] {0, 0, 0});
        List<PolicyDerivation.DerivedChunk> derived = new PolicyDerivation(zero)
                .derive("One short sentence.", policy(true));
        assertThat(derived.getFirst().vector()).containsExactly(0f, 0f, 0f);
    }

    /** A 3-dim provider misbehaving exactly as constructed. */
    private static final class StubProvider implements EmbeddingProvider {
        private final float[] vector;

        private StubProvider(float[] vector) {
            this.vector = vector;
        }

        @Override
        public String providerId() {
            return "fake";
        }

        @Override
        public int dimension() {
            return 3;
        }

        @Override
        public float[] embed(String text) {
            return vector;
        }
    }

    /** Counts every text it embeds, across single and batched document calls. */
    private static final class CountingProvider implements EmbeddingProvider {
        private final List<String> embedded = new java.util.ArrayList<>();

        @Override
        public String providerId() {
            return "fake";
        }

        @Override
        public int dimension() {
            return 3;
        }

        @Override
        public float[] embed(String text) {
            embedded.add(text);
            return new float[] {text.length(), text.length() % 7, 1};
        }
    }

    @Test
    void cachedChunksAreNotEmbeddedAgainUnderTheSamePolicy() {
        var provider = new CountingProvider();
        var derivation = new PolicyDerivation(provider, EmbeddingCache.inMemory(16));
        String text = "First sentence here now. Second sentence here too. Third one closes it.";

        var first = derivation.derive(text, policy(false));
        var embeddedOnce = List.copyOf(provider.embedded);
        var second = derivation.derive(text, policy(false));

        assertThat(provider.embedded).isEqualTo(embeddedOnce);
        assertThat(second).hasSameSizeAs(first);
        for (int i = 0; i < first.size(); i++) {
            assertThat(second.get(i).vector()).containsExactly(first.get(i).vector());
            assertThat(second.get(i).vector()).isNotSameAs(first.get(i).vector());
        }
    }

    /** Answers each batched call with the next queued answer. */
    private static final class ScriptedProvider implements EmbeddingProvider {
        private final java.util.ArrayDeque<List<float[]>> answers = new java.util.ArrayDeque<>();

        @Override
        public String providerId() {
            return "fake";
        }

        @Override
        public int dimension() {
            return 3;
        }

        @Override
        public float[] embed(String text) {
            throw new AssertionError("derivation embeds in batches");
        }

        @Override
        public List<float[]> embedAllDocuments(List<String> texts) {
            List<float[]> answer = answers.remove();
            assertThat(texts).as("texts asked for").hasSize(answer.size());
            return answer;
        }
    }

    /**
     * An answer the derivation refuses leaves nothing behind: the next document with the same
     * text asks the provider again instead of hitting a vector from the refused answer.
     */
    @Test
    void aRefusedAnswerLeavesNothingInTheCache() {
        String text = "First sentence here now. Second sentence here too. Third one closes it.";
        List<float[]> bad = java.util.Arrays.asList(null, new float[] {1, 2},
                new float[] {Float.NaN, 0, 0}, new float[] {0, Float.POSITIVE_INFINITY, 0},
                new float[] {0, 0, Float.NEGATIVE_INFINITY});
        for (boolean normalize : new boolean[] {false, true}) {
            for (float[] vector : bad) {
                var provider = new ScriptedProvider();
                provider.answers.add(java.util.Arrays.asList(new float[] {9, 0, 0}, vector));
                provider.answers.add(List.of(new float[] {0, 1, 0}, new float[] {0, 0, 1}));
                var derivation = new PolicyDerivation(provider, EmbeddingCache.inMemory(16));

                assertThatThrownBy(() -> derivation.derive(text, policy(normalize)))
                        .as("normalize %s, vector %s", normalize, java.util.Arrays.toString(vector))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("provider fake returned");

                var retried = derivation.derive(text, policy(normalize));
                assertThat(retried).hasSize(2);
                assertThat(retried.get(0).vector()).containsExactly(0, 1, 0);
                assertThat(retried.get(1).vector()).containsExactly(0, 0, 1);
                assertThat(provider.answers).isEmpty();
            }
        }
    }

    @Test
    void aCachedVectorThePolicyDoesNotAllowIsEmbeddedAgain() {
        String text = "One short sentence.";
        record Entry(boolean normalize, float[] vector, boolean served) {
        }
        for (var entry : List.of(
                new Entry(false, new float[] {Float.NaN, 0, 0}, false),
                new Entry(true, new float[] {0, Float.POSITIVE_INFINITY, 0}, false),
                new Entry(false, new float[] {1, 0}, false),
                new Entry(true, new float[] {3, 4, 0}, false),
                new Entry(false, new float[] {3, 4, 0}, true),
                new Entry(false, new float[] {Float.MAX_VALUE, Float.MAX_VALUE, 0}, true),
                new Entry(true, new float[] {0.6f, 0.8f, 0}, true),
                new Entry(true, new float[] {0, 0, 0}, true))) {
            var policy = policy(entry.normalize());
            var cache = EmbeddingCache.inMemory(16);
            cache.put(new EmbeddingCache.Key(policy.digest(),
                    ChunkEvidences.sha256Hex(text.getBytes(StandardCharsets.UTF_8))), entry.vector());
            var provider = new ScriptedProvider();
            provider.answers.add(List.of(new float[] {0, 0, 1}));

            var derived = new PolicyDerivation(provider, cache).derive(text, policy);

            assertThat(derived).hasSize(1);
            assertThat(derived.getFirst().vector()).as("%s %s", entry.normalize(),
                    java.util.Arrays.toString(entry.vector()))
                    .containsExactly(entry.served() ? entry.vector() : new float[] {0, 0, 1});
        }
    }

    @Test
    void anAnswerThatComputesItsVectorsOnEveryReadIsReadOnce() {
        var provider = new ScriptedProvider();
        provider.answers.add(new java.util.AbstractList<>() {
            @Override
            public float[] get(int index) {
                return new float[] {3, 4, 0};
            }

            @Override
            public int size() {
                return 1;
            }
        });

        var derived = new PolicyDerivation(provider, EmbeddingCache.inMemory(16))
                .derive("One short sentence.", policy(true));

        assertThat(derived.getFirst().vector()).containsExactly(0.6f, 0.8f, 0);
    }

    @Test
    void anAnswerThatYieldsFewerVectorsThanItsSizeIsRefusedWhole() {
        String text = "First sentence here now. Second sentence here too. Third one closes it.";
        var provider = new ScriptedProvider();
        provider.answers.add(new java.util.ArrayList<float[]>(List.of(new float[] {9, 9, 9})) {
            @Override
            public int size() {
                return 2;
            }
        });
        provider.answers.add(List.of(new float[] {0, 1, 0}, new float[] {0, 0, 1}));
        var derivation = new PolicyDerivation(provider, EmbeddingCache.inMemory(16));

        assertThatThrownBy(() -> derivation.derive(text, policy(false)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("provider fake returned 1 vectors for 2 chunks");

        assertThat(derivation.derive(text, policy(false)))
                .extracting(PolicyDerivation.DerivedChunk::vector)
                .containsExactly(new float[] {0, 1, 0}, new float[] {0, 0, 1});
    }

    @Test
    void aDifferentPolicyMissesTheCacheAndAMutatedVectorCannotPoisonIt() {
        var provider = new CountingProvider();
        var derivation = new PolicyDerivation(provider, EmbeddingCache.inMemory(16));

        var plain = derivation.derive("One short sentence.", policy(false));
        plain.getFirst().vector()[0] = -1;
        var again = derivation.derive("One short sentence.", policy(false));
        assertThat(again.getFirst().vector()[0]).isNotEqualTo(-1);
        assertThat(provider.embedded).hasSize(1);

        var normalized = derivation.derive("One short sentence.", policy(true));
        assertThat(provider.embedded).hasSize(2);
        double norm = 0;
        for (float component : normalized.getFirst().vector()) {
            norm += (double) component * component;
        }
        assertThat(Math.sqrt(norm)).isCloseTo(1.0, within(1e-6));
    }

    @Test
    void aBoundedCacheEvictsTheOldestEntry() {
        var provider = new CountingProvider();
        var derivation = new PolicyDerivation(provider, EmbeddingCache.inMemory(1));

        derivation.derive("One short sentence.", policy(false));
        derivation.derive("Another short one.", policy(false));
        derivation.derive("One short sentence.", policy(false));

        assertThat(provider.embedded)
                .containsExactly("One short sentence.", "Another short one.", "One short sentence.");
        assertThatThrownBy(() -> EmbeddingCache.inMemory(0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void discoverResolvesThePolicysProviderThroughTheServiceLoader() {
        ChunkingPolicy discovered = new ChunkingPolicy(
                policy(false).chunking(),
                new ChunkingPolicy.EmbeddingSpec(DiscoverableTestProvider.PROVIDER_ID,
                        DiscoverableTestProvider.DIMENSION, VectorSimilarity.COSINE, false),
                "", true);
        List<PolicyDerivation.DerivedChunk> derived = PolicyDerivation.discover(discovered)
                .derive("One short sentence.", discovered);
        assertThat(derived).hasSize(1);
        assertThat(derived.getFirst().vector()).hasSize(DiscoverableTestProvider.DIMENSION);
    }

    @Test
    void discoverRefusesAPolicyNamingAnAbsentModel() {
        ChunkingPolicy absent = new ChunkingPolicy(
                policy(false).chunking(),
                new ChunkingPolicy.EmbeddingSpec("no-such-model", 2,
                        VectorSimilarity.COSINE, false),
                "", true);
        assertThatThrownBy(() -> PolicyDerivation.discover(absent))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no-such-model")
                .hasMessageContaining(DiscoverableTestProvider.PROVIDER_ID);
    }
}
