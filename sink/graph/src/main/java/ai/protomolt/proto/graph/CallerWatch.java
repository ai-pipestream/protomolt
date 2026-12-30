package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import java.time.Duration;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Stops work whose caller has gone. A query of Jena and the wait for a server do not ask a
 * {@link Cancellation}, but another thread can stop them.
 *
 * <p>That is no virtual thread. A query that computes does not leave the processor of its virtual
 * thread, and with one on each processor no other virtual thread has a turn.
 */
final class CallerWatch implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(CallerWatch.class.getName());
    private static final Duration INTERVAL = Duration.ofMillis(50);

    /** Most work is done before that, and then it needs no thread. */
    private static final Duration SHORT = Duration.ofMillis(10);
    private static final ScheduledThreadPoolExecutor STARTER = starter();

    private final Cancellation caller;
    private final Runnable stop;
    private final Thread thread;
    private final Future<?> start;
    private volatile boolean stopped;

    /** Runs {@code stop} as soon as {@code caller} has gone, unless this is closed before. */
    CallerWatch(Cancellation caller, Runnable stop) {
        this.caller = caller;
        this.stop = stop;
        this.thread = threads().unstarted(this::watch);
        this.start = STARTER.schedule(this::begin, SHORT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static ScheduledThreadPoolExecutor starter() {
        var starter = new ScheduledThreadPoolExecutor(1, threads().factory());
        starter.setRemoveOnCancelPolicy(true);
        return starter;
    }

    private static Thread.Builder threads() {
        return Thread.ofPlatform().daemon().name("protomolt-caller-watch").inheritInheritableThreadLocals(false);
    }

    private void begin() {
        try {
            thread.start();
        } catch (OutOfMemoryError noThread) {
            LOG.log(System.Logger.Level.WARNING, "No thread is left to stop work whose caller goes", noThread);
        }
    }

    private void watch() {
        try {
            do {
                Thread.sleep(INTERVAL);
            } while (!hasGone());
        } catch (InterruptedException closed) {
            return;
        }
        stopped = true;
        stop.run();
    }

    /** A caller that cannot be asked has gone. {@link #check} asks it again and throws what it throws. */
    private boolean hasGone() {
        try {
            return caller.isCancelled();
        } catch (RuntimeException unknown) {
            return true;
        }
    }

    /** Throws if the work was stopped, so that nobody takes a part of a result for all of it. */
    void check() {
        if (stopped) {
            throw stopped(caller, null);
        }
    }

    /** What to throw instead of {@code cause}, with which the work ended because its caller has gone. */
    static GraphProviderException stopped(Cancellation caller, Throwable cause) {
        caller.check();
        return GraphProviderException.cancelled("Graph provider operation cancelled", cause);
    }

    @Override
    public void close() {
        start.cancel(false);
        thread.interrupt();
    }
}
