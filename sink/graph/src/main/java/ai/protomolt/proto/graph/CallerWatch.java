package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import java.time.Duration;

/**
 * Stops work whose caller has gone. A query of Jena and the wait for a server do not ask a
 * {@link Cancellation}, but another thread can stop them.
 */
final class CallerWatch implements AutoCloseable {
    private static final Duration INTERVAL = Duration.ofMillis(50);

    private final Cancellation caller;
    private final Runnable stop;
    private final Thread thread;
    private volatile boolean stopped;

    /** Runs {@code stop} as soon as {@code caller} has gone, unless this is closed before. */
    CallerWatch(Cancellation caller, Runnable stop) {
        this.caller = caller;
        this.stop = stop;
        this.thread = Thread.ofVirtual().name("protomolt-caller-watch").start(this::watch);
    }

    private void watch() {
        try {
            while (!hasGone()) {
                Thread.sleep(INTERVAL);
            }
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
        thread.interrupt();
    }
}
