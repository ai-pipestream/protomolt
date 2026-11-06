package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.contract.DelegationValidation;

import ai.protomolt.proto.delegation.v1.Transcript;

import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe, process-local transcript repository for tests and ephemeral deployments.
 * A save must preserve the entire confirmed prefix; the check and replacement share
 * one lock so concurrent coordinators cannot overwrite each other's accepted frames.
 */
public final class InMemoryTranscriptRepository implements TranscriptRepository {

    private final ReentrantLock lock = new ReentrantLock();
    private Transcript transcript;

    /** Creates an empty in-memory transcript repository. */
    public InMemoryTranscriptRepository() {
    }

    @Override
    public Optional<Transcript> load() {
        lock.lock();
        try {
            return Optional.ofNullable(transcript);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void save(Transcript candidate) {
        lock.lock();
        try {
            DelegationValidation.validate(candidate);
            DelegationReducer.Result result = new DelegationReducer().reduce(candidate);
            if (!result.clean()) {
                DelegationReducer.Finding finding = result.findings().getLast();
                throw new IllegalArgumentException(finding.kind() + ": " + finding.error());
            }
            if (transcript != null && (candidate.getEntriesCount() < transcript.getEntriesCount()
                    || !candidate.getEntriesList().subList(0, transcript.getEntriesCount())
                            .equals(transcript.getEntriesList())
                    || !candidate.getUnknownFields().equals(transcript.getUnknownFields()))) {
                throw new IllegalArgumentException("transcript must preserve confirmed history");
            }
            transcript = candidate;
        } finally {
            lock.unlock();
        }
    }
}
