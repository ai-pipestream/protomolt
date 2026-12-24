package ai.protomolt.proto.http.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.net.http.HttpResponse.BodySubscriber;
import java.net.http.HttpResponse.BodySubscribers;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What the limit does with the signals of the client, in each order that two threads can bring them. */
@Timeout(20)
class StallLimitTest {

    private static final Duration SOON = Duration.ofMillis(50);
    private static final Duration LATER = Duration.ofHours(1);

    private final AtomicInteger cancelled = new AtomicInteger();
    private final CountDownLatch closed = new CountDownLatch(1);
    /** What reaches the answer behind the limit. */
    private final List<String> signals = new CopyOnWriteArrayList<>();
    private final Flow.Subscription connection = new Flow.Subscription() {
        @Override
        public void request(long parts) {
        }

        @Override
        public void cancel() {
            cancelled.incrementAndGet();
            closed.countDown();
        }
    };

    @Test
    void anAnswerThatEndsInTimeIsLeftAlone() throws Exception {
        StallLimit<String> limit = limit(LATER);
        limit.onSubscribe(connection);
        limit.onNext(part("whole"));
        limit.onComplete();
        // The timer may have run already when the end of the answer stops it.
        limit.look();
        assertThat(result(limit).get()).isEqualTo("whole");
        assertThat(signals).containsExactly("whole", "end");
        assertThat(cancelled).hasValue(0);
    }

    /** Otherwise each answer would stay in memory until its limit has passed. */
    @Test
    void anAnswerThatHasEndedIsNotHeldByItsTimer() throws Exception {
        WeakReference<StallLimit<String>> ended = new WeakReference<>(endedAnswer());
        for (int tries = 0; tries < 100 && ended.get() != null; tries++) {
            System.gc();
            Thread.sleep(50);
        }
        assertThat(ended.get()).isNull();
    }

    private StallLimit<String> endedAnswer() {
        StallLimit<String> limit = limit(LATER);
        limit.onSubscribe(connection);
        limit.onComplete();
        limit.look();
        return limit;
    }

    @ParameterizedTest
    @ValueSource(longs = {365L * 300 * 24 * 60 * 60, Long.MAX_VALUE})
    void aLimitOfCenturiesIsNoLimit(long seconds) throws Exception {
        StallLimit<String> limit = limit(Duration.ofSeconds(seconds));
        limit.onSubscribe(connection);
        limit.onNext(part("whole"));
        Thread.sleep(SOON);
        limit.look();
        limit.onComplete();
        assertThat(result(limit).get()).isEqualTo("whole");
        assertThat(cancelled).hasValue(0);
    }

    /** The common pool belongs to the whole process, and whoever blocks it must not switch the limit off. */
    @Test
    void aBusyCommonPoolDoesNotDelayTheEnd() throws Exception {
        CountDownLatch free = new CountDownLatch(1);
        try {
            for (int task = 0; task < 4 * Runtime.getRuntime().availableProcessors(); task++) {
                ForkJoinPool.commonPool().execute(() -> {
                    try {
                        free.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            StallLimit<String> limit = limit(SOON);
            limit.onSubscribe(connection);
            assertStalled(limit);
        } finally {
            free.countDown();
        }
    }

    @Test
    void anAnswerWithoutABodyThatDoesNotEndIsAStallToo() throws Exception {
        StallLimit<String> limit = limit(SOON);
        limit.onSubscribe(connection);
        assertStalled(limit);
    }

    @Test
    void anErrorBeforeTheAnswerBeginsIsPassedOn() {
        StallLimit<String> limit = limit(LATER);
        limit.onError(new IOException("connection reset"));
        assertThatThrownBy(() -> result(limit).get()).hasRootCauseMessage("connection reset");
        assertThat(signals).containsExactly("error");
    }

    @Test
    void whatComesAfterTheStallChangesNothing() throws Exception {
        StallLimit<String> limit = limit(SOON);
        limit.onSubscribe(connection);
        limit.onNext(part("half"));
        assertStalled(limit);
        List<String> before = List.copyOf(signals);
        limit.onNext(part("late"));
        limit.onError(new IOException("closed by the cancellation"));
        limit.onComplete();
        limit.look();
        assertStalled(limit);
        assertThat(signals).isEqualTo(before);
    }

    @Test
    void aFailureOfTheConnectionKeepsItsOwnReason() throws Exception {
        StallLimit<String> limit = limit(LATER);
        limit.onSubscribe(connection);
        limit.onError(new IOException("connection reset"));
        limit.look();
        assertThatThrownBy(() -> result(limit).get()).isInstanceOf(ExecutionException.class)
                .hasRootCauseMessage("connection reset");
        assertThat(cancelled).hasValue(0);
    }

    @Test
    void eachPartStartsTheTimeAgain() throws Exception {
        StallLimit<String> limit = limit(Duration.ofMillis(2000));
        limit.onSubscribe(connection);
        for (int part = 0; part < 5; part++) {
            Thread.sleep(500);
            limit.onNext(part("."));
        }
        assertThat(result(limit)).isNotDone();
        long lastPart = System.nanoTime();
        assertStalled(limit);
        assertThat(Duration.ofNanos(System.nanoTime() - lastPart)).isGreaterThan(Duration.ofMillis(1900));
    }

    /** The caller is let go first and the connection is closed after that, so this waits for both. */
    private void assertStalled(StallLimit<String> limit) throws InterruptedException {
        assertThatThrownBy(() -> result(limit).get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(HttpTimeoutException.class);
        assertThat(closed.await(10, TimeUnit.SECONDS)).as("closes the connection").isTrue();
        assertThat(cancelled).hasValue(1);
    }

    private StallLimit<String> limit(Duration limit) {
        BodySubscriber<String> text = BodySubscribers.ofString(StandardCharsets.UTF_8);
        return new StallLimit<>(new BodySubscriber<>() {
            @Override
            public CompletionStage<String> getBody() {
                return text.getBody();
            }

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                text.onSubscribe(subscription);
            }

            @Override
            public void onNext(List<ByteBuffer> part) {
                part.forEach(bytes -> signals.add(StandardCharsets.UTF_8.decode(bytes.duplicate()).toString()));
                text.onNext(part);
            }

            @Override
            public void onError(Throwable failure) {
                signals.add("error");
                text.onError(failure);
            }

            @Override
            public void onComplete() {
                signals.add("end");
                text.onComplete();
            }
        }, limit);
    }

    private static CompletableFuture<String> result(StallLimit<String> limit) {
        return limit.getBody().toCompletableFuture();
    }

    private static List<ByteBuffer> part(String text) {
        return List.of(StandardCharsets.UTF_8.encode(text));
    }
}
