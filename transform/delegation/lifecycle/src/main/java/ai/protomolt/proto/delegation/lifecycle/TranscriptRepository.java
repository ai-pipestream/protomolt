package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.v1.Transcript;

import java.util.Optional;

/**
 * Durable boundary for the delegation transcript. Implementations store the complete validated
 * transcript snapshot atomically without replacing confirmed history. The coordinator keeps
 * its live projection in memory and uses this repository as the restart source of truth.
 */
public interface TranscriptRepository {

    /** Returns the latest durable transcript, or empty before the first accepted frame. */
    Optional<Transcript> load();

    /**
     * Atomically publishes a validated snapshot that preserves every confirmed entry.
     * Implementations must check the current history and publish within one atomic
     * boundary, or use the backing store's revision precondition. Divergent or truncated
     * snapshots are refused; identical snapshots may be saved again. A coordinator whose
     * publication fails must recover from a fresh load before making another mutation.
     * Returning normally means a subsequent {@link #load()} observes this transcript or a newer
     * one.
     */
    void save(Transcript transcript);
}
