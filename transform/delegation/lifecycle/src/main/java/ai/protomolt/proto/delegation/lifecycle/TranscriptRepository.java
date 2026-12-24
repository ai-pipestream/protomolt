package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.v1.Transcript;

import java.time.Duration;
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
 * before publication. Implementations that accept unknown protobuf fields must preserve them
 * in confirmed history. The in-memory implementation accepts and preserves these fields.
 * The repository-service adapter rejects them. Saving identical content may advance the storage revision.</p>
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
     * that a subsequent successful {@link #load()} observes this transcript or a newer valid
     * extension. Rejection before dispatch leaves storage untouched. Once dispatched, a write
     * can commit even if its acknowledgement fails. Reload the same backing store before retrying
     * a mutation, using a fresh adapter if the failed instance is fenced.</p>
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

    /**
     * Returns an unfenced repository view bound to the same backing store for explicit conflict
     * recovery after a compare-and-set conflict or transient persistence failure.
     *
     * @return a fresh repository instance ready to {@link #load()} authoritative state
     */
    default TranscriptRepository freshForRecovery() {
        return this;
    }

    /**
     * Returns how long a {@link #save(Transcript)} can be under way before it is stored or has
     * failed. A coordinator that loads this long after a deadline finds what another coordinator
     * began to save before the deadline. The value must not be too short. A longer one only makes
     * the coordinator find it later. A repository that hands its saves to another one returns the
     * value of that one.
     *
     * @return the longest duration of a save, from 0 to 24 hours; 30 seconds unless overridden
     */
    default Duration saveTimeout() {
        return Duration.ofSeconds(30);
    }
}
