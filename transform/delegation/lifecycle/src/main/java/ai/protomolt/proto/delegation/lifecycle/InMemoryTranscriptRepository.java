package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.v1.Transcript;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe, process-local {@link TranscriptRepository} for tests and ephemeral deployments.
 *
 * <p>All reads and writes acquire a single {@link ReentrantLock} so validation, lifecycle
 * reduction, confirmed-prefix verification, and snapshot replacement happen inside one atomic
 * critical section. Stored {@link Transcript} snapshots are immutable protobuf messages, so
 * callers cannot mutate confirmed state through returned or passed references.</p>
 *
 * <p>Once a snapshot is confirmed, every subsequent {@link #save(Transcript)} must preserve the
 * entire confirmed entry list as a prefix (including entry-level unknown fields) and keep
 * snapshot-level unknown fields unchanged. Re-saving an identical snapshot is idempotent, while
 * any invalid, divergent, or truncated candidate fails fast with {@link IllegalArgumentException}
 * without altering the confirmed transcript.</p>
 */
public final class InMemoryTranscriptRepository implements TranscriptRepository {

    private final ReentrantLock lock = new ReentrantLock();
    private final DelegationReducer reducer = new DelegationReducer();
    private Transcript transcript;

    /** Creates an empty in-memory transcript repository. */
    public InMemoryTranscriptRepository() {
    }

    /**
     * Returns the latest confirmed transcript snapshot in this repository.
     *
     * @return the confirmed immutable {@link Transcript}, or {@link Optional#empty()} before the
     *     first successful {@link #save(Transcript)}
     */
    @Override
    public Optional<Transcript> load() {
        lock.lock();
        try {
            return Optional.ofNullable(transcript);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Validates, reduces, and atomically publishes {@code candidate} if it preserves every
     * previously confirmed entry and snapshot-level unknown field.
     *
     * @param candidate the complete candidate transcript snapshot to publish; must not be null
     * @throws NullPointerException if {@code candidate} is null
     * @throws IllegalArgumentException if {@code candidate} fails structural validation, produces a
     *     {@link DelegationReducer} finding (reported via the earliest finding), truncates or
     *     diverges from confirmed entries, or changes snapshot-level unknown fields
     */
    @Override
    public void save(Transcript candidate) {
        Objects.requireNonNull(candidate, "transcript");
        lock.lock();
        try {
            DelegationValidation.validate(candidate);
            DelegationReducer.Result result = reducer.reduce(candidate);
            if (!result.clean()) {
                DelegationReducer.Finding finding = result.findings().getFirst();
                throw new IllegalArgumentException(finding.kind() + ": " + finding.error());
            }
            if (!preservesConfirmedHistory(candidate)) {
                throw new IllegalArgumentException("transcript must preserve confirmed history");
            }
            transcript = candidate;
        } finally {
            lock.unlock();
        }
    }

    private boolean preservesConfirmedHistory(Transcript candidate) {
        if (transcript == null) {
            return true;
        }
        int confirmedCount = transcript.getEntriesCount();
        return candidate.getEntriesCount() >= confirmedCount
                && candidate.getEntriesList().subList(0, confirmedCount)
                        .equals(transcript.getEntriesList())
                && candidate.getUnknownFields().equals(transcript.getUnknownFields());
    }
}
