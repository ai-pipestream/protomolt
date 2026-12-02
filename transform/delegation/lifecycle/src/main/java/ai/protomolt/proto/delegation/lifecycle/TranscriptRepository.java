package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.v1.Transcript;

import java.util.Optional;

/**
 * Durable persistence boundary for the delegation transcript.
 *
 * <p>Implementations store the complete validated transcript snapshot atomically without
 * rewriting or truncating confirmed history. The coordinator keeps its live projection in memory
 * and uses this repository as the restart source of truth. Implementations must be thread-safe
 * across concurrent callers and coordinators.</p>
 *
 * <p>Every {@link #save(Transcript)} call must validate the candidate transcript, verify it
 * reduces cleanly under {@link DelegationReducer}, and reject divergent or truncated histories
 * before mutating durable state. Saving an identical snapshot is idempotent, while any failed
 * or rejected save must leave previously confirmed state intact.</p>
 */
public interface TranscriptRepository {

    /**
     * Returns the latest confirmed durable transcript, or {@link Optional#empty()} before the
     * first accepted snapshot is saved.
     *
     * @return the latest confirmed {@link Transcript}, or empty if none has been saved
     * @throws IllegalStateException if stored state is corrupt, fails integrity checks, regresses
     *     revision, or this repository instance has been fenced after an earlier failure
     * @throws RuntimeException if the backing store cannot be reached
     */
    Optional<Transcript> load();

    /**
     * Atomically publishes a validated snapshot that preserves every confirmed entry.
     *
     * <p>Implementations must check the current history and publish within one atomic boundary, or
     * enforce the backing store's compare-and-set revision precondition. Divergent or truncated
     * snapshots are refused; identical snapshots may be saved again. Returning normally guarantees
     * that a subsequent {@link #load()} observes this transcript or a newer valid extension. A
     * coordinator whose publication fails must recover from a fresh {@link #load()} before making
     * another mutation.</p>
     *
     * @param transcript the complete candidate transcript snapshot to publish; must not be null
     * @throws NullPointerException if {@code transcript} is null
     * @throws IllegalArgumentException if {@code transcript} fails structural validation, has
     *     lifecycle reducer findings, or fails to preserve confirmed history
     * @throws IllegalStateException if this repository instance is fenced or the backing store
     *     rejects or fails to confirm the write
     * @throws RuntimeException if the backing store reports a conflict or transport failure
     */
    void save(Transcript transcript);
}
