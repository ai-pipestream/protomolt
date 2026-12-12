package ai.protomolt.proto.acquire.connector;

import ai.protomolt.proto.iggy.IggyReceivedRecord;
import ai.protomolt.proto.iggy.IggySubscriptionReader;
import com.google.protobuf.Message;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * An Apache Iggy stream/topic subscription as a {@link StreamSource} over Iggy's native
 * binary TCP protocol.
 *
 * <p>One daemon poll thread consumes binary protobuf records with typed
 * {@code protomolt.schema.v1} schema-identity user headers through
 * {@link IggySubscriptionReader}, pushes each validated {@link Message} to the
 * {@link Listener}, and commits the record's consumer-group checkpoint after delivery
 * when {@code AFTER_DELIVERY} commit mode is active. Pausing suspends server polling
 * until {@link Handle#resume()} is called; closing stops the poll thread and releases
 * the consumer-group session and TCP connection.</p>
 */
public final class IggySource implements StreamSource<IggySourcePlan> {

    private static final Duration POLL_TIMEOUT = Duration.ofMillis(100);
    private static final long PAUSE_PARK_MILLIS = 25L;

    @Override
    public String name() {
        return "iggy";
    }

    @Override
    public Handle open(IggySourcePlan plan, Listener listener) {
        Objects.requireNonNull(plan, "plan");
        Objects.requireNonNull(listener, "listener");
        IggySubscriptionReader reader =
                new IggySubscriptionReader(plan.endpoint(), plan.subscription());
        try {
            IggyHandle handle = new IggyHandle(reader, plan, listener);
            handle.thread.start();
            return handle;
        } catch (RuntimeException | Error failure) {
            try {
                reader.close();
            } catch (RuntimeException suppressed) {
                failure.addSuppressed(suppressed);
            }
            throw failure;
        }
    }

    private static final class IggyHandle implements Handle {
        private final IggySubscriptionReader reader;
        private final String streamAndTopic;
        private final IggyRecordDecoder decoder;
        private final Listener listener;
        private final AtomicBoolean terminated = new AtomicBoolean();
        private final Object pauseMonitor = new Object();
        private final Thread thread;
        private volatile boolean paused;
        private volatile boolean running = true;

        IggyHandle(IggySubscriptionReader reader, IggySourcePlan plan, Listener listener) {
            this.reader = reader;
            this.streamAndTopic =
                    plan.endpoint().stream() + "/" + plan.subscription().topicSpec().topic();
            this.decoder = plan.decoder();
            this.listener = listener;
            this.thread = new Thread(this::pump, "iggy-source");
            this.thread.setDaemon(true);
        }

        private void pump() {
            try {
                while (running) {
                    if (!awaitUnpaused()) {
                        break;
                    }
                    Optional<List<IggyReceivedRecord>> batch = reader.poll(POLL_TIMEOUT);
                    if (batch.isEmpty()) {
                        continue;
                    }
                    if (!deliverBatch(batch.get())) {
                        return;
                    }
                }
            } catch (RuntimeException e) {
                if (running) {
                    fireError(e);
                }
            } finally {
                try {
                    reader.close();
                } catch (RuntimeException ignored) {
                    // Closing a stopped reader during teardown does not alter terminal signaling.
                }
                fireComplete();
            }
        }

        private boolean deliverBatch(List<IggyReceivedRecord> records) {
            for (IggyReceivedRecord record : records) {
                if (!running) {
                    return false;
                }
                final Message decoded;
                try {
                    decoded = decoder.decode(record);
                } catch (RuntimeException failure) {
                    fireError(new SourceException(
                            "could not parse a record from " + streamAndTopic + ":"
                                    + record.partitionId() + "@" + record.offset(),
                            failure));
                    return false;
                }
                listener.onMessage(decoded);
                record.commit();
            }
            return true;
        }

        private boolean awaitUnpaused() {
            synchronized (pauseMonitor) {
                while (paused && running) {
                    try {
                        pauseMonitor.wait(PAUSE_PARK_MILLIS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                }
                return running;
            }
        }

        @Override
        public void pause() {
            synchronized (pauseMonitor) {
                paused = true;
            }
        }

        @Override
        public void resume() {
            synchronized (pauseMonitor) {
                paused = false;
                pauseMonitor.notifyAll();
            }
        }

        @Override
        public void close() {
            synchronized (pauseMonitor) {
                running = false;
                paused = false;
                pauseMonitor.notifyAll();
            }
            try {
                thread.join(TimeUnit.SECONDS.toMillis(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private void fireComplete() {
            if (terminated.compareAndSet(false, true)) {
                listener.onComplete();
            }
        }

        private void fireError(Throwable error) {
            if (terminated.compareAndSet(false, true)) {
                listener.onError(error);
            }
        }
    }
}
