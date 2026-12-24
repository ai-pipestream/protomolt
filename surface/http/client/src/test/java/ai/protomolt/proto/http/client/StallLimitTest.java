package ai.protomolt.proto.http.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.http.HttpResponse.BodySubscribers;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What the limit does with the signals of the client, in each order that two threads can bring them. */
@Timeout(20)
class StallLimitTest {

    private static final Duration SOON = Duration.ofMillis(50);

    private final AtomicInteger cancelled = new AtomicInteger();
    private final Flow.Subscription connection = new Flow.Subscription() {
        @Override
        public void request(long parts) {
        }

        @Override
        public void cancel() {
            cancelled.incrementAndGet();
        }
    };

    @Test
    void anAnswerThatEndsInTimeIsLeftAlone() throws Exception {
        StallLimit<String> limit = limit(SOON);
        limit.onSubscribe(connection);
        limit.onNext(part("whole"));
        limit.onComplete();
        Thread.sleep(SOON.multipliedBy(4));
        assertThat(result(limit).get()).isEqualTo("whole");
        assertThat(cancelled).hasValue(0);
    }

    @Test
    void anAnswerWithoutABodyThatDoesNotEndIsAStallToo() {
        StallLimit<String> limit = limit(SOON);
        limit.onSubscribe(connection);
        assertStalled(limit);
    }

    @Test
    void whatComesAfterTheStallChangesNothing() {
        StallLimit<String> limit = limit(SOON);
        limit.onSubscribe(connection);
        limit.onNext(part("half"));
        assertStalled(limit);
        limit.onNext(part("late"));
        limit.onError(new IOException("closed by the cancellation"));
        limit.onComplete();
        assertStalled(limit);
    }

    @Test
    void aFailureOfTheConnectionKeepsItsOwnReason() throws Exception {
        StallLimit<String> limit = limit(SOON);
        limit.onSubscribe(connection);
        limit.onError(new IOException("connection reset"));
        Thread.sleep(SOON.multipliedBy(4));
        assertThatThrownBy(() -> result(limit).get()).isInstanceOf(ExecutionException.class)
                .hasRootCauseMessage("connection reset");
        assertThat(cancelled).hasValue(0);
    }

    @Test
    void eachPartStartsTheTimeAgain() throws Exception {
        StallLimit<String> limit = limit(Duration.ofMillis(1000));
        limit.onSubscribe(connection);
        for (int part = 0; part < 6; part++) {
            Thread.sleep(250);
            limit.onNext(part("."));
        }
        assertThat(result(limit)).isNotDone();
        long lastPart = System.nanoTime();
        assertStalled(limit);
        assertThat(Duration.ofNanos(System.nanoTime() - lastPart)).isGreaterThan(Duration.ofMillis(900));
    }

    private void assertStalled(StallLimit<String> limit) {
        assertThatThrownBy(() -> result(limit).get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(HttpTimeoutException.class);
        assertThat(cancelled).hasValue(1);
    }

    private static StallLimit<String> limit(Duration limit) {
        return new StallLimit<>(BodySubscribers.ofString(StandardCharsets.UTF_8), limit);
    }

    private static CompletableFuture<String> result(StallLimit<String> limit) {
        return limit.getBody().toCompletableFuture();
    }

    private static List<ByteBuffer> part(String text) {
        return List.of(StandardCharsets.UTF_8.encode(text));
    }
}
