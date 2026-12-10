package ai.protomolt.proto.delegation;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/** Thread-safe in-memory {@link DelegationIdempotencyStore}. */
public final class InMemoryDelegationIdempotencyStore implements DelegationIdempotencyStore {

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<Key, Entry> entries = new HashMap<>();

    @Override
    public Optional<Entry> find(Key key) {
        Objects.requireNonNull(key, "key");
        lock.lock();
        try {
            return Optional.ofNullable(entries.get(key));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void record(Entry entry) {
        Objects.requireNonNull(entry, "entry");
        lock.lock();
        try {
            Entry existing = entries.get(entry.key());
            if (existing != null) {
                if (!existing.requestSha256().equals(entry.requestSha256())) {
                    throw new IllegalStateException(
                            "idempotency key already used with a different request payload");
                }
                return;
            }
            entries.put(entry.key(), entry);
        } finally {
            lock.unlock();
        }
    }
}
