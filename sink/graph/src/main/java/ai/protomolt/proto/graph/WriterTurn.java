package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Map;
import java.util.Queue;
import java.util.WeakHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.jena.query.Dataset;
import org.apache.jena.sparql.core.DatasetGraph;

/**
 * The right to begin the one write transaction that a dataset can have at a time. Jena waits for it
 * without asking whether the caller is still there, and only an interrupt could end that. So the wait
 * is here, in the order of arrival, and the transaction begins when the one before it has ended.
 */
final class WriterTurn implements AutoCloseable {
    private static final long INTERVAL_MILLIS = 50;

    /** One for each dataset, because more than one provider or projector can write to it. */
    private static final Map<DatasetGraph, Line> LINES = Collections.synchronizedMap(new WeakHashMap<>());

    private final Line line;
    private boolean closed;

    private WriterTurn(Line line) {
        this.line = line;
    }

    /** Waits until no other writer is left. Throws, and leaves the line, once {@code caller} has gone. */
    static WriterTurn await(Dataset dataset, Cancellation caller) {
        Line line = LINES.computeIfAbsent(dataset.asDatasetGraph(), added -> new Line());
        line.await(caller);
        return new WriterTurn(line);
    }

    /** Lets the next writer in. Call it when the transaction has ended. It may be another thread. */
    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            line.next();
        }
    }

    private static final class Line {
        private final Queue<CountDownLatch> waiting = new ArrayDeque<>();
        private boolean taken;

        void await(Cancellation caller) {
            var turn = new CountDownLatch(1);
            synchronized (this) {
                if (!taken) {
                    taken = true;
                    return;
                }
                waiting.add(turn);
            }
            boolean mine = false;
            try {
                while (!turn.await(INTERVAL_MILLIS, TimeUnit.MILLISECONDS)) {
                    caller.check();
                }
                mine = true;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw CallerWatch.stopped(caller, interrupted);
            } finally {
                if (!mine) {
                    leave(turn);
                }
            }
        }

        /** The turn may have come in the moment in which its caller went. Then it is for the next one. */
        private synchronized void leave(CountDownLatch turn) {
            if (!waiting.remove(turn)) {
                next();
            }
        }

        synchronized void next() {
            CountDownLatch next = waiting.poll();
            if (next == null) {
                taken = false;
            } else {
                next.countDown();
            }
        }
    }
}
