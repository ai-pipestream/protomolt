package ai.protomolt.proto.search.index.solr;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * One raw hit returned by a {@link SolrSearch} query: the Solr {@code id},
 * finite engine {@code score}, and unmodifiable top-level field map.
 *
 * @param id Solr document {@code id} (non-blank)
 * @param score finite Solr query score
 * @param fields returned stored fields (non-null, non-blank keys)
 */
public record SolrHit(String id, double score, Map<String, Object> fields) {

    /** Validates invariants and defensively copies {@code fields}. */
    public SolrHit {
        Objects.requireNonNull(id, "id");
        if (id.isBlank()) {
            throw new IllegalArgumentException("id must not be blank");
        }
        if (!Double.isFinite(score)) {
            throw new IllegalArgumentException("score must be finite, got " + score);
        }
        Objects.requireNonNull(fields, "fields");
        Map<String, Object> copy = new LinkedHashMap<>(fields);
        for (String key : copy.keySet()) {
            Objects.requireNonNull(key, "field key");
            if (key.isBlank()) {
                throw new IllegalArgumentException("field key must not be blank");
            }
        }
        fields = copy.isEmpty() ? Map.of() : Collections.unmodifiableMap(copy);
    }
}
