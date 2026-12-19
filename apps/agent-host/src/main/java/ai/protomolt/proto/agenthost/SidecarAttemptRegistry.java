package ai.protomolt.proto.agenthost;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * The attempts a {@link WorkerSidecarServer} has reserved, by task and attempt, with a signal
 * for when the last one is released.
 */
final class SidecarAttemptRegistry {
    private final ConcurrentHashMap<String, SidecarAttempt> byKey = new ConcurrentHashMap<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition released = lock.newCondition();

    boolean reserve(String key, SidecarAttempt execution) {
        return byKey.putIfAbsent(key, execution) == null;
    }

    SidecarAttempt get(String key) {
        return byKey.get(key);
    }

    int size() {
        return byKey.size();
    }

    void forEach(Consumer<SidecarAttempt> action) {
        byKey.values().forEach(action);
    }

    void release(String key, SidecarAttempt execution) {
        byKey.remove(key, execution);
        lock.lock();
        try {
            released.signalAll();
        } finally {
            lock.unlock();
        }
    }

    boolean awaitEmpty(Duration timeout) throws InterruptedException {
        long remaining = timeout.toNanos();
        lock.lock();
        try {
            while (!byKey.isEmpty()) {
                if (remaining <= 0) {
                    return false;
                }
                remaining = released.awaitNanos(remaining);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }
}
