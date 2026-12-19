package ai.protomolt.proto.agenthost;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * One reserved attempt on a {@link WorkerSidecarServer}: its cancellation, timeout and
 * finished flags, the executor thread, and the child processes the executor handed over as
 * the attempt's termination point.
 */
final class SidecarAttempt {
    final AtomicBoolean cancelled = new AtomicBoolean(false);
    final AtomicBoolean timedOut = new AtomicBoolean(false);
    final AtomicBoolean finished = new AtomicBoolean(false);
    final AtomicReference<Thread> workerThread = new AtomicReference<>();
    final ReentrantLock observerLock = new ReentrantLock();
    private final List<Process> ownedProcesses = new ArrayList<>();

    boolean cancelNow() {
        boolean first = cancelled.compareAndSet(false, true);
        Thread thread = workerThread.get();
        if (thread != null) {
            thread.interrupt();
        }
        destroyOwnedProcesses();
        return first;
    }

    void own(Process child) {
        Objects.requireNonNull(child, "child");
        synchronized (ownedProcesses) {
            ownedProcesses.add(child);
        }
        if (cancelled.get()) {
            destroyOwnedProcesses();
        }
    }

    void disconnected() {
        if (finished.compareAndSet(false, true)) {
            cancelNow();
        }
    }

    private void destroyOwnedProcesses() {
        for (Process child : ownedSnapshot()) {
            // Descendants first: once the parent is gone they are reparented and no
            // longer reachable through it.
            child.descendants().forEach(ProcessHandle::destroyForcibly);
            child.destroyForcibly();
        }
    }

    /**
     * Stops every owned process that is still running, descendants included, and waits
     * for each to exit. Called after the executor returned and before cleanup.
     */
    void reapOwnedProcesses() {
        for (Process child : ownedSnapshot()) {
            List<ProcessHandle> descendants = child.descendants().toList();
            descendants.forEach(ProcessHandle::destroyForcibly);
            child.destroyForcibly();
            descendants.forEach(handle -> handle.onExit().join());
            child.onExit().join();
        }
    }

    private List<Process> ownedSnapshot() {
        synchronized (ownedProcesses) {
            return List.copyOf(ownedProcesses);
        }
    }
}
