package ai.protomolt.proto.http.client;

import java.net.http.HttpResponse.BodySubscriber;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

/**
 * Ends an answer when nothing more of it arrives for a while, with a {@link HttpTimeoutException}
 * and a closed connection. An answer that keeps arriving may take as long as it needs.
 *
 * <p>Only for a subscriber that takes everything at once. One that waits for its reader, such as
 * {@code BodySubscribers.ofInputStream()}, would be ended for the pauses of that reader.
 */
final class StallLimit<T> implements BodySubscriber<T> {

    private final BodySubscriber<T> answer;
    private final Duration limit;
    private final long limitNanos;

    // Guarded by this: the client delivers parts on one thread while a stall is noticed on another.
    private Flow.Subscription subscription;
    private CompletableFuture<Void> nextLook;
    private long lastPart;
    private boolean ended;

    StallLimit(BodySubscriber<T> answer, Duration limit) {
        this.answer = answer;
        this.limit = limit;
        // The largest value for a limit that is longer, such as 300 years. toNanos() would throw.
        this.limitNanos = TimeUnit.NANOSECONDS.convert(limit);
    }

    @Override
    public CompletionStage<T> getBody() {
        return answer.getBody();
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        synchronized (this) {
            this.subscription = subscription;
            lastPart = System.nanoTime();
            lookAgainIn(limitNanos);
        }
        answer.onSubscribe(subscription);
    }

    @Override
    public synchronized void onNext(List<ByteBuffer> part) {
        if (!ended) {
            lastPart = System.nanoTime();
            answer.onNext(part);
        }
    }

    @Override
    public void onError(Throwable failure) {
        if (end()) {
            answer.onError(failure);
        }
    }

    @Override
    public void onComplete() {
        if (end()) {
            answer.onComplete();
        }
    }

    /** Looks once for each limit that passes, not for each part, which can be thousands. */
    private void lookAgainIn(long nanos) {
        nextLook = new CompletableFuture<Void>().completeOnTimeout(null, nanos, TimeUnit.NANOSECONDS);
        // On a thread of its own, so that a busy common pool cannot delay it.
        nextLook.thenRunAsync(this::look, Thread::startVirtualThread);
    }

    /** Ends the answer when its time is up. It may come at the moment in which the answer ends by itself. */
    void look() {
        synchronized (this) {
            long left = limitNanos - (System.nanoTime() - lastPart);
            if (!ended && left > 0) {
                lookAgainIn(left);
                return;
            }
        }
        if (end()) {
            answer.onError(new HttpTimeoutException("the answer stopped in the middle: nothing more of it arrived for "
                    + seconds(limit)));
            // Closes the connection. Only now, because the client reports a cancelled answer in its own words.
            subscription.cancel();
        }
    }

    /** Whether this call ends the answer. Its result is settled once, by whoever comes first. */
    private synchronized boolean end() {
        if (ended) {
            return false;
        }
        ended = true;
        // Lets go of the answer now. Otherwise the timer would hold it until the limit has passed.
        if (nextLook != null) {
            nextLook.cancel(false);
        }
        return true;
    }

    private static String seconds(Duration limit) {
        return limit.toMillisPart() == 0
                ? limit.toSeconds() + " seconds"
                : limit.toMillis() + " milliseconds";
    }
}
