package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphProviderException;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.jena.query.TxnType;

/**
 * One remote transaction of {@link JenaGrpcServerSessions}: Jena binds a transaction to the
 * thread that began it, so every call, the commit and the abort run on this worker's single
 * thread, and the worker records activity for the idle lease.
 */
final class RemoteTxnWorker {
    private final JenaGraphProvider provider;
    private final ExecutorService executor;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicInteger inFlight = new AtomicInteger();
    private volatile long lastActivityNanos = System.nanoTime();

    RemoteTxnWorker(JenaGraphProvider provider, TxnType txnType) throws Exception {
        this.provider = provider;
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "protomolt-jena-grpc-txn");
            t.setDaemon(true);
            return t;
        });
        try {
            submit(() -> {
                provider.dataset().begin(txnType);
                return null;
            });
        } catch (Exception ex) {
            executor.shutdownNow();
            throw ex;
        }
    }

    /** Runs {@code task} on the transaction thread and counts it as activity for the lease. */
    <T> T call(Callable<T> task) throws Exception {
        if (closed.get()) {
            throw GraphProviderException.failedPrecondition("Remote transaction is closed or expired");
        }
        inFlight.incrementAndGet();
        lastActivityNanos = System.nanoTime();
        try {
            return submit(task);
        } finally {
            lastActivityNanos = System.nanoTime();
            inFlight.decrementAndGet();
        }
    }

    /** Zero while a call runs, otherwise the time since the last one ended. */
    long idleNanos() {
        return inFlight.get() > 0 ? 0L : System.nanoTime() - lastActivityNanos;
    }

    private <T> T submit(Callable<T> task) throws Exception {
        try {
            return resultOf(executor.submit(task));
        } catch (RejectedExecutionException rejected) {
            throw GraphProviderException.failedPrecondition("Remote transaction is closed or expired");
        }
    }

    /** Waits for the end of {@code work} and throws what it has thrown. */
    static <T> T resultOf(Future<T> work) throws Exception {
        try {
            return work.get();
        } catch (ExecutionException ee) {
            Throwable cause = ee.getCause();
            if (cause instanceof Exception e) {
                throw e;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new RuntimeException(cause);
        }
    }

    /**
     * Commits and ends on the transaction thread. A failed commit is aborted and ended there
     * too, as Jena requires, before the thread is shut down, so the writer is never left
     * bound to an abandoned thread.
     */
    void commitAndClose() throws Exception {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            submit(() -> {
                try {
                    provider.dataset().commit();
                } catch (Throwable commitFailure) {
                    abortAndEndAfter(commitFailure);
                    throw commitFailure;
                }
                provider.dataset().end();
                return null;
            });
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Aborts and ends on the transaction thread, throwing when either fails so a caller
     * never reports a released writer it has not established.
     */
    void abortAndClose() throws Exception {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            submit(() -> {
                try {
                    if (provider.dataset().isInTransaction()) {
                        provider.dataset().abort();
                    }
                } catch (Throwable abortFailure) {
                    endAfter(abortFailure);
                    throw abortFailure;
                }
                if (provider.dataset().isInTransaction()) {
                    provider.dataset().end();
                }
                return null;
            });
        } finally {
            executor.shutdownNow();
        }
    }

    private void abortAndEndAfter(Throwable primary) {
        try {
            if (provider.dataset().isInTransaction()) {
                provider.dataset().abort();
            }
        } catch (Throwable abortFailure) {
            primary.addSuppressed(abortFailure);
        }
        endAfter(primary);
    }

    private void endAfter(Throwable primary) {
        try {
            if (provider.dataset().isInTransaction()) {
                provider.dataset().end();
            }
        } catch (Throwable endFailure) {
            primary.addSuppressed(endFailure);
        }
    }
}
