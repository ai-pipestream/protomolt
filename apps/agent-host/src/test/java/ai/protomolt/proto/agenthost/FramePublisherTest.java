package ai.protomolt.proto.agenthost;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The order, the retries and the limits of one turn's frames, without a coordinator. */
@Timeout(60)
class FramePublisherTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Duration SHORT = Duration.ofMillis(1);
    private static final Duration FAR_AWAY = Duration.ofHours(1);
    private static final long ROOM = 1 << 20;

    private final ScriptedSender sender = new ScriptedSender();

    @Test
    void offeringNeverWaitsForTheCoordinator() {
        FramePublisher publisher = publisher(SHORT, ROOM);
        sender.blocked = new CountDownLatch(1);
        List<String> offered = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            offered.add("c" + i);
            publisher.offerCheckpoint(frame("c" + i));
            offered.add("n" + i);
            publisher.offerNote(frame("n" + i));
        }
        assertThat(sender.recorded).isEmpty();
        sender.blocked.countDown();
        publisher.close();
        assertThat(sender.recorded).isEqualTo(offered);
    }

    @Test
    void everyLaterFrameWaitsBehindALostCheckpoint() {
        sender.lose("c1", 5);
        try (FramePublisher publisher = publisher(SHORT, ROOM)) {
            offer(publisher, "c1", "n1", "c2");
            sender.awaitRecorded("c2");
        }
        assertThat(sender.sent).containsExactly("c1", "c1", "c1", "c1", "c1", "c1", "n1", "c2");
        assertThat(sender.recorded).containsExactly("c1", "n1", "c2");
    }

    @Test
    void aLostNoteHoldsBackLaterNotesOnly() {
        sender.lose("n1", Integer.MAX_VALUE);
        try (FramePublisher publisher = publisher(SHORT, ROOM)) {
            offer(publisher, "n1", "n2", "c1", "c2");
            sender.awaitRecorded("c2");
            assertThat(sender.recorded).containsExactly("c1", "c2");
            sender.lose("n1", 0);
            sender.awaitRecorded("n2");
        }
        assertThat(sender.recorded).containsExactly("c1", "c2", "n1", "n2");
    }

    @Test
    void aLostNoteAndALostCheckpointAreBothSentAgain() {
        sender.lose("n1", 3);
        sender.lose("c1", 3);
        try (FramePublisher publisher = publisher(SHORT, ROOM)) {
            offer(publisher, "n1", "c1", "n2", "c2");
            sender.awaitRecorded("c2");
            sender.awaitRecorded("n2");
        }
        assertThat(sender.recorded).containsExactlyInAnyOrder("n1", "c1", "n2", "c2")
                .containsSubsequence("n1", "n2").containsSubsequence("c1", "c2");
    }

    /** No retry can record it, so the later ones do not have to wait for one. */
    @ParameterizedTest
    @ValueSource(strings = {
            "invalid-input", "delegation-rejected", "idempotency-conflict", "request-too-large", "http-413"})
    void aCheckpointRefusedForItsContentsIsTriedOnceAndTheLaterOnesAreSentInOrder(String code) {
        sender.refuse("c2", code);
        FramePublisher publisher = publisher(SHORT, ROOM);
        offer(publisher, "c1", "c2", "c3", "n1", "c4");
        sender.awaitRecorded("c4");
        offer(publisher, "c5");
        assertThatThrownBy(publisher::close).isExactlyInstanceOf(AgentHostException.class)
                .hasMessageContaining("delegation-checkpoint for task 7 attempt 1 was not recorded: refused c2")
                .hasMessageContaining("1 checkpoint(s) and 0 progress note(s)")
                .hasCauseInstanceOf(ToolRefusedException.class);
        assertThat(sender.sent).containsExactly("c1", "c2", "c3", "n1", "c4", "c5");
    }

    /** Nothing is wrong with the frame, so it can still be recorded, also by a retry of the turn. */
    @ParameterizedTest
    @ValueSource(strings = {"permission-denied", "unknown-action", "unknown-worker", "worker-stream-failed",
            "delegation-unavailable", "internal-error", "invalid-response", "a-code-of-a-later-version", ""})
    void aFrameRefusedForAnyOtherReasonIsSentAgainInItsPlace(String code) {
        sender.refuse("c2", code, 2);
        sender.refuse("n1", code, 2);
        try (FramePublisher publisher = publisher(SHORT, ROOM)) {
            offer(publisher, "c1", "c2", "c3", "n1", "n2");
            sender.awaitRecorded("n2");
        }
        assertThat(sender.sent).containsExactly("c1", "c2", "c2", "c2", "c3", "n1", "n1", "n1", "n2");
    }

    /** The answer to one frame says it for the others too, so none of them is tried a second time. */
    @ParameterizedTest
    @ValueSource(strings = {"task-moved-on", "task-not-assigned"})
    void aFrameThatComesTooLateEndsTheFramesOfBothKinds(String code) {
        sender.refuse("c1", code);
        sender.lose("n1", Integer.MAX_VALUE);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        HostReports.during(reported -> {
            offer(publisher, "c1", "c2", "n1", "n2");
            await(() -> reported.get().contains("no later checkpoint of the turn is sent")
                    && reported.get().contains("no later progress note of the turn is sent"));
        });
        assertThatThrownBy(publisher::close).hasMessageContaining("refused c1")
                .hasMessageContaining("2 checkpoint(s) and 2 progress note(s)");
        assertThat(sender.sent).containsExactly("c1", "n1");
    }

    @Test
    void whenTheRefusalLastsUntilTheTurnEndsNothingOvertakesTheCheckpoint() {
        sender.refuse("c2", "permission-denied", Integer.MAX_VALUE);
        FramePublisher publisher = publisher(SHORT, ROOM);
        offer(publisher, "c1", "c2", "c3", "n1");
        await(() -> sender.tries("c2") >= 5);
        assertThatThrownBy(publisher::close)
                .hasMessageContaining("delegation-checkpoint for task 7 attempt 1 was not recorded: refused c2")
                .hasMessageContaining("2 checkpoint(s) and 0 progress note(s)")
                .hasCauseInstanceOf(ToolRefusedException.class);
        assertThat(sender.recorded).containsExactly("c1", "n1");
    }

    @Test
    void afterARefusalOfTheContentsTheEndOfTheAttemptStillEndsTheCheckpoints() {
        sender.refuse("c1");
        sender.lose("c3", Integer.MAX_VALUE);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offer(publisher, "c1", "c2", "c3", "c4", "n1");
        sender.awaitSent("c3");
        publisher.attemptClosed();
        sender.awaitRecorded("n1");
        assertThatThrownBy(publisher::close).hasMessageContaining("refused c1")
                .hasMessageContaining("3 checkpoint(s) and 0 progress note(s)");
        assertThat(sender.recorded).containsExactly("c2", "n1");
        assertThat(sender.sent).doesNotContain("c4");
    }

    /** The turn may run for long after that, so its end is too late to hear of them. */
    @Test
    void everyCheckpointThatIsNotRecordedIsReportedWhileTheTurnRuns() {
        sender.refuse("c1");
        sender.refuse("c2", "request-too-large");
        sender.lose("c4", Integer.MAX_VALUE);
        FramePublisher publisher = publisher(SHORT, ROOM);
        HostReports.during(reported -> {
            offer(publisher, "c1", "c2", "c3", "c4", "n1");
            sender.awaitSent("c4");
            publisher.attemptClosed();
            sender.awaitRecorded("n1");
            String prefix = "agent-host: delegation-checkpoint for task 7 attempt 1 was not recorded: ";
            assertThat(reported.get().lines())
                    .filteredOn(line -> !line.contains("did not get through"))
                    .containsExactly(prefix + "refused c1", prefix + "refused c2",
                            prefix + "lost c4; no later checkpoint of the turn is sent");
        });
        assertThatThrownBy(publisher::close).hasMessageContaining("3 checkpoint(s)");
    }

    /** One line for the note that was refused does not say that all later ones are dropped. */
    @Test
    void theEndOfTheNotesIsReportedAlsoAfterANoteThatWasRefused() {
        sender.refuse("n1");
        sender.refuse("n2", "worker-stream-failed");
        FramePublisher publisher = publisher(SHORT, ROOM);
        HostReports.during(reported -> {
            offer(publisher, "n1", "n2", "n3");
            await(() -> reported.get().contains("of the turn is sent"));
            offer(publisher, "n4", "c1");
            sender.awaitRecorded("c1");
            String prefix = "agent-host: delegation-progress for task 7 attempt 1 was not recorded: ";
            assertThat(reported.get().lines())
                    .filteredOn(line -> !line.contains("did not get through"))
                    .containsExactly(prefix + "refused n1",
                            prefix + "refused n2; no later progress note of the turn is sent");
        });
        assertThatThrownBy(publisher::close).hasMessageContaining("refused n1")
                .hasMessageContaining("0 checkpoint(s) and 4 progress note(s)");
    }

    @Test
    void aRefusedNoteHoldsBackNothingAndFailsTheTurn() {
        sender.refuse("n1");
        FramePublisher publisher = publisher(SHORT, ROOM);
        offer(publisher, "n1", "n2", "c1");
        assertThatThrownBy(publisher::close)
                .hasMessageContaining("delegation-progress for task 7 attempt 1 was not recorded: refused n1")
                .hasMessageContaining("0 checkpoint(s) and 1 progress note(s)");
        assertThat(sender.recorded).containsExactly("n2", "c1");
    }

    @Test
    void theCheckpointThatWasNotRecordedIsReportedBeforeTheNote() {
        sender.refuse("n1");
        sender.refuse("c1");
        FramePublisher publisher = publisher(SHORT, ROOM);
        offer(publisher, "n1", "c1");
        assertThatThrownBy(publisher::close).hasMessageContaining("refused c1")
                .hasMessageContaining("1 checkpoint(s) and 1 progress note(s)")
                .satisfies(failure -> assertThat(failure.getSuppressed()).singleElement()
                        .satisfies(note -> assertThat(note).hasMessageContaining("refused n1")));
    }

    @Test
    void anyOtherFailureIsALostFrame() {
        sender.failures.put("c1", new IllegalStateException("no token yet"));
        sender.lose("c1", 1);
        try (FramePublisher publisher = publisher(SHORT, ROOM)) {
            offer(publisher, "c1");
        }
        assertThat(sender.recorded).containsExactly("c1");
    }

    @Test
    void thePauseDoublesUpToItsLimit() {
        sender.lose("c1", 4);
        long start = System.nanoTime();
        FramePublisher publisher = publisher(
                new FramePublisher.Pauses(Duration.ofMillis(20), Duration.ofMillis(50), SHORT), ROOM);
        offer(publisher, "c1");
        sender.awaitRecorded("c1");
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(
                Duration.ofMillis(20 + 40 + 50 + 50));
        publisher.close();
    }

    @Test
    void aNewCheckpointCutsALongPauseShort() {
        sender.throttle("c1", 1);
        try (FramePublisher publisher = publisher(new FramePublisher.Pauses(SHORT, FAR_AWAY, FAR_AWAY), ROOM)) {
            offer(publisher, "c1");
            sender.awaitSent("c1");
            offer(publisher, "c2");
            sender.awaitRecorded("c2");
        }
        assertThat(sender.recorded).containsExactly("c1", "c2");
    }

    @Test
    void theReportNamesThePauseThatANewCheckpointHasCutShort() {
        sender.throttle("c1", 1);
        sender.blocked = new CountDownLatch(1);
        try (FramePublisher publisher = publisher(new FramePublisher.Pauses(SHORT, FAR_AWAY, FAR_AWAY), ROOM)) {
            HostReports.during(reported -> {
                offer(publisher, "c1");
                sender.awaitStarted("c1", 1);
                offer(publisher, "c2");
                sender.blocked.countDown();
                sender.awaitRecorded("c2");
                assertThat(reported.get().lines()).singleElement().asString().endsWith("trying again in 1 ms");
            });
        }
    }

    /** The note is due first, but only the pause of the checkpoint is cut short. */
    @Test
    void aNewCheckpointCutsALongPauseShortWhileANoteWaitsToo() {
        // The pause is half a second then.
        int losses = 10;
        // A round in which this thread is held up until the note is due says nothing.
        for (int round = 1; ; round++) {
            String note = "n" + round;
            String first = "c" + round;
            sender.lose(note, Integer.MAX_VALUE);
            sender.lose(first, losses);
            FramePublisher publisher = publisher(new FramePublisher.Pauses(SHORT, FAR_AWAY, FAR_AWAY), ROOM);
            offer(publisher, note, first);
            await(() -> sender.tries(first) >= losses);
            offer(publisher, first + "b");
            sender.awaitRecorded(first + "b");
            int tries = sender.tries(note);
            assertThatThrownBy(publisher::close).hasMessageContaining("0 checkpoint(s) and 1 progress note(s)");
            if (tries == losses) {
                return;
            }
        }
    }

    /**
     * The coordinator writes every stream into its transcript, so a frame does not go on closing
     * them. Later frames of its kind would close as many, and the other kind may still get through.
     */
    @ParameterizedTest
    @CsvSource({
            "n, c, 0 checkpoint(s) and 3 progress note(s)",
            "c, n, 3 checkpoint(s) and 0 progress note(s)"})
    void fiveClosedStreamsEndOneKindOfFrameOnly(String closing, String other, String unrecorded) {
        sender.refuse(closing + "1", "worker-stream-failed");
        FramePublisher publisher = publisher(SHORT, ROOM);
        HostReports.during(reported -> {
            offer(publisher, closing + "1", closing + "2", other + "1");
            await(() -> reported.get().contains("of the turn is sent"));
        });
        // A failure of the other kind is still tried again.
        sender.lose(other + "2", 1);
        offer(publisher, closing + "3", other + "2");
        assertThatThrownBy(publisher::close).isInstanceOf(AgentHostException.class)
                .hasMessageContaining(unrecorded);
        assertThat(sender.tries(closing + "1")).isEqualTo(5);
        assertThat(sender.recorded).containsExactly(other + "1", other + "2");
    }

    /** One frame closes five new streams at most, so a coordinator must have time to recover. */
    @Test
    void newCheckpointsDoNotShortenThePausesBetweenClosedStreams() {
        sender.refuse("c0", "worker-stream-failed", 4);
        long start = System.nanoTime();
        try (FramePublisher publisher = publisher(FramePublisher.Pauses.DEFAULT, ROOM)) {
            for (int i = 0; !sender.recorded.contains("c0"); i++) {
                offer(publisher, "c" + i);
                sleep(10);
            }
            // 200, 400, 800 and 1,600 milliseconds between the five tries.
            assertThat(Duration.ofNanos(System.nanoTime() - start))
                    .isGreaterThanOrEqualTo(Duration.ofSeconds(3));
        }
        assertThat(sender.tries("c0")).isEqualTo(5);
    }

    /** The outage has made the pauses long, but it has not closed a stream. */
    @Test
    void afterAnOutageANewCheckpointStillShortensThePauseOfTheFirstClosedStream() {
        List<RuntimeException> outage = new ArrayList<>(
                Collections.nCopies(25, new AgentHostException("no connection")));
        outage.add(new ToolRefusedException("worker-stream-failed", "stream closed"));
        sender.scripted.put("c0", new ArrayDeque<>(outage));
        try (FramePublisher publisher = publisher(new FramePublisher.Pauses(SHORT, FAR_AWAY, FAR_AWAY), ROOM)) {
            for (int i = 0; !sender.recorded.contains("c0"); i++) {
                offer(publisher, "c" + i);
                sleep(1);
            }
        }
        assertThat(sender.tries("c0")).isEqualTo(27);
    }

    /** The pause after the last closed stream was long, but this failure has closed none. */
    @Test
    void afterClosedStreamsANewCheckpointStillShortensThePauseOfAnotherFailure() {
        List<RuntimeException> failures = new ArrayList<>(Collections.nCopies(
                4, new ToolRefusedException("worker-stream-failed", "stream closed")));
        failures.addAll(Collections.nCopies(20, new AgentHostException("no connection")));
        sender.scripted.put("c0", new ArrayDeque<>(failures));
        Duration first = Duration.ofMillis(50);
        long start = System.nanoTime();
        try (FramePublisher publisher = publisher(new FramePublisher.Pauses(first, FAR_AWAY, FAR_AWAY), ROOM)) {
            for (int i = 0; !sender.recorded.contains("c0"); i++) {
                offer(publisher, "c" + i);
                sleep(1);
            }
        }
        // About 2 seconds, and 9 with the pause of the fourth closed stream after each of the others.
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(6));
    }

    @Test
    void theClosedStreamsOfARecordedCheckpointDoNotCountForTheNextOne() {
        sender.refuse("c0", "worker-stream-failed", 4);
        sender.refuse("c1", "worker-stream-failed", 4);
        try (FramePublisher publisher = publisher(SHORT, ROOM)) {
            offer(publisher, "c0", "c1");
            sender.awaitRecorded("c1");
        }
        assertThat(sender.recorded).containsExactly("c0", "c1");
    }

    @Test
    void aUsedUpBudgetIsNotAskedAgainBeforeTheLongestPause() throws Exception {
        sender.throttle("c1", 1);
        FramePublisher publisher = publisher(new FramePublisher.Pauses(SHORT, FAR_AWAY, FAR_AWAY), ROOM);
        offer(publisher, "n0", "c1", "n1");
        sender.awaitSent("c1");
        // Many times the first pause.
        TimeUnit.MILLISECONDS.sleep(100);
        assertThat(sender.sent).containsExactly("n0", "c1");
        publisher.close();
        assertThat(sender.recorded).containsExactly("n0", "c1", "n1");
    }

    @Test
    void whileTheBudgetIsShortACheckpointGoesAheadOfEveryNote() {
        sender.throttle("n1", 1);
        FramePublisher publisher = publisher(new FramePublisher.Pauses(SHORT, SHORT, FAR_AWAY), ROOM);
        sender.blocked = new CountDownLatch(1);
        offer(publisher, "n1", "n2", "n3");
        sender.blocked.countDown();
        // The budget is there again, and the notes leave some of it.
        sender.awaitRecorded("n1");
        offer(publisher, "c1");
        sender.awaitRecorded("c1");
        offer(publisher, "c2");
        sender.awaitRecorded("c2");
        assertThat(sender.recorded).containsExactly("n1", "c1", "c2");
        publisher.close();
        assertThat(sender.recorded).containsExactly("n1", "c1", "c2", "n2", "n3");
    }

    /** The last note of the shortage is sent while a checkpoint waits, so the shortage is not over yet. */
    @Test
    void aShortageThatIsOverHoldsNoLaterFrameBack() {
        sender.throttle("n1", 1);
        FramePublisher publisher = publisher(new FramePublisher.Pauses(SHORT, SHORT, FAR_AWAY), ROOM);
        CountDownLatch firstTry = new CountDownLatch(1);
        CountDownLatch secondTry = new CountDownLatch(1);
        sender.blocked = firstTry;
        offer(publisher, "n1");
        sender.awaitStarted("n1", 1);
        sender.blocked = secondTry;
        firstTry.countDown();
        sender.awaitStarted("n1", 2);
        offer(publisher, "c1");
        secondTry.countDown();
        sender.awaitRecorded("c1");
        offer(publisher, "n2", "c2", "c3");
        sender.awaitRecorded("c3");
        sender.awaitRecorded("n2");
        publisher.close();
        assertThat(sender.recorded).startsWith("n1", "c1").containsSubsequence("c2", "c3").hasSize(5);
    }

    /** The checkpoints were the last frames that waited for it. */
    @Test
    void aShortageThatEndsWithTheCheckpointsHoldsNoNoteBack() {
        List<RuntimeException> answers = new ArrayList<>(List.of(new ThrottledException("throttled c1")));
        answers.addAll(Collections.nCopies(5, new ToolRefusedException("worker-stream-failed", "stream closed")));
        sender.scripted.put("c1", new ArrayDeque<>(answers));
        FramePublisher publisher = publisher(new FramePublisher.Pauses(SHORT, SHORT, FAR_AWAY), ROOM);
        HostReports.during(reported -> {
            offer(publisher, "c1");
            await(() -> reported.get().contains("no later checkpoint of the turn is sent"));
        });
        sender.blocked = new CountDownLatch(1);
        offer(publisher, "n1");
        sender.awaitStarted("n1", 1);
        offer(publisher, "n2");
        sender.blocked.countDown();
        sender.awaitRecorded("n2");
        assertThatThrownBy(publisher::close).hasMessageContaining("1 checkpoint(s) and 0 progress note(s)");
    }

    @Test
    void atTheEndOfTheTurnTheRestOfTheBudgetGoesToTheCheckpoints() {
        FramePublisher publisher = publisher(new FramePublisher.Pauses(FAR_AWAY, FAR_AWAY, FAR_AWAY), ROOM);
        sender.throttle("c1", 1);
        sender.throttle("n1", Integer.MAX_VALUE);
        offer(publisher, "c1", "n1", "n2", "c2", "c3");
        sender.awaitSent("c1");
        assertThatThrownBy(publisher::close).hasMessageContaining("throttled n1")
                .hasMessageContaining("0 checkpoint(s) and 2 progress note(s)");
        assertThat(sender.sent).containsExactly("c1", "c1", "c2", "c3", "n1", "n1");
    }

    @Test
    void onceNothingWaitsTheFramesKeepTheirOrderAgain() {
        sender.throttle("n", 1);
        try (FramePublisher publisher = publisher(SHORT, ROOM)) {
            offer(publisher, "n");
            sender.awaitRecorded("n");
            // A round that starts before the publisher has put the last frame away still waits for it.
            for (int round = 1; ; round++) {
                sender.blocked = new CountDownLatch(1);
                offer(publisher, "n" + round + "a", "n" + round + "b", "c" + round);
                sender.blocked.countDown();
                sender.awaitRecorded("n" + round + "b");
                sender.awaitRecorded("c" + round);
                if (sender.recorded.indexOf("n" + round + "b") < sender.recorded.indexOf("c" + round)) {
                    return;
                }
            }
        }
    }

    @Test
    void afterTheTurnEachFrameHasTwoTriesOfItsOwn() {
        sender.lose("c1", 1);
        sender.lose("c2", 1);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offer(publisher, "c1", "c2");
        publisher.close();
        assertThat(sender.sent).containsExactly("c1", "c1", "c2", "c2");
    }

    @Test
    void theEndOfTheTurnCutsThePauseShort() {
        sender.lose("c1", 1);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offer(publisher, "c1", "c2");
        sender.awaitSent("c1");
        publisher.close();
        assertThat(sender.sent).containsExactly("c1", "c1", "c2");
    }

    /** The first of them may only find out that the session is gone; the next one opens another. */
    @ParameterizedTest
    @ValueSource(strings = {"c", "n"})
    void theTriesAfterTheTurnDoNotCountTheOnesBefore(String kind) {
        String first = kind + "1";
        String second = kind + "2";
        sender.lose(first, 2);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offerAndAwaitLosses(publisher, 1, first, second);
        publisher.close();
        assertThat(sender.sent).containsExactly(first, first, first, second);
        assertThat(sender.recorded).containsExactly(first, second);
    }

    /** Its answer comes after the end, but it could not know yet what the tries after the end find. */
    @ParameterizedTest
    @ValueSource(strings = {"c", "n"})
    void aTryThatIsUnderWayWhenTheTurnEndsIsNoneOfTheTriesAfterIt(String kind) throws Exception {
        String first = kind + "1";
        String second = kind + "2";
        CountDownLatch blocked = new CountDownLatch(1);
        sender.blocked = blocked;
        sender.lose(first, 2);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offer(publisher, first, second);
        sender.awaitStarted(first, 1);
        Future<?> closed = closeWhileATryIsUnderWay(publisher);
        blocked.countDown();
        closed.get();
        assertThat(sender.sent).containsExactly(first, first, first, second);
        assertThat(sender.recorded).containsExactly(first, second);
    }

    /** The lease can end before a note that does not get through has used up its tries. */
    @Test
    void afterTheTurnACheckpointGoesAheadOfANoteThatHasFailed() throws Exception {
        sender.lose("n1", 1);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offerAndAwaitLosses(publisher, 1, "n1");
        CountDownLatch blocked = new CountDownLatch(1);
        sender.blocked = blocked;
        offer(publisher, "c1", "n2", "c2");
        sender.awaitStarted("c1", 1);
        Future<?> closed = closeWhileATryIsUnderWay(publisher);
        blocked.countDown();
        closed.get();
        assertThat(sender.sent).containsExactly("n1", "c1", "c2", "n1", "n2");
    }

    @Test
    void afterTheTurnACheckpointThatHasFailedTooStillGoesFirst() {
        sender.lose("n1", 2);
        sender.lose("c1", 2);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offerAndAwaitLosses(publisher, 2, "n1", "c1", "n2");
        publisher.close();
        assertThat(sender.sent).containsExactly("n1", "c1", "c1", "c1", "n1", "n1", "n2");
    }

    @Test
    void afterTheTurnAFrameIsGivenUpAtItsSecondLoss() {
        sender.lose("c1", Integer.MAX_VALUE);
        sender.lose("n1", Integer.MAX_VALUE);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offerAndAwaitLosses(publisher, 2, "n1", "c1", "c2", "n2");
        assertThatThrownBy(publisher::close).hasMessageContaining("lost c1")
                .hasMessageContaining("2 checkpoint(s) and 2 progress note(s)");
        // Once while the turn ran, and twice after it.
        assertThat(sender.sent).containsExactlyInAnyOrder("n1", "c1", "n1", "c1", "n1", "c1");
        assertThat(sender.recorded).isEmpty();
    }

    @Test
    void afterTheAttemptIsClosedTheFirstFailureEndsItsKind() {
        sender.lose("c1", Integer.MAX_VALUE);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offer(publisher, "c1", "c2", "n1");
        sender.awaitSent("c1");
        publisher.attemptClosed();
        // The note waited behind the checkpoint, so the checkpoint is given up before the turn ends.
        sender.awaitRecorded("n1");
        assertThatThrownBy(publisher::close).hasMessageContaining("lost c1")
                .hasMessageContaining("2 checkpoint(s) and 0 progress note(s)");
        // Once more at most, when the first try was over before the attempt was closed.
        assertThat(sender.sent).containsOnly("c1", "n1").hasSizeBetween(2, 3);
    }

    @Test
    void afterTheAttemptIsClosedARefusalEndsItsKind() {
        CountDownLatch blocked = new CountDownLatch(1);
        sender.blocked = blocked;
        sender.refuse("n1");
        FramePublisher publisher = publisher(SHORT, ROOM);
        offer(publisher, "n1", "n2", "n3");
        publisher.attemptClosed();
        blocked.countDown();
        assertThatThrownBy(publisher::close).hasMessageContaining("refused n1")
                .hasMessageContaining("0 checkpoint(s) and 3 progress note(s)");
        assertThat(sender.sent).containsExactly("n1");
    }

    @Test
    void aCheckpointThatFindsNoRoomIsNotOvertakenByALaterOne() {
        CountDownLatch blocked = new CountDownLatch(1);
        sender.blocked = blocked;
        FramePublisher publisher = publisher(SHORT, 3 * size("c1"));
        offer(publisher, "c1", "c2", "c3", "c4");
        // The notes have room of their own.
        offer(publisher, "n1");
        blocked.countDown();
        sender.awaitRecorded("n1");
        offer(publisher, "c5");
        assertThatThrownBy(publisher::close).hasMessageContaining("3 checkpoint(s) already wait to be sent")
                .hasMessageContaining("2 checkpoint(s) and 0 progress note(s)");
        assertThat(sender.recorded).containsExactly("c1", "c2", "c3", "n1");
    }

    /** A retry of the turn has no room for it either, so the later ones do not have to wait. */
    @Test
    void aCheckpointThatIsTooLongOnItsOwnHoldsBackNothing() {
        CountDownLatch blocked = new CountDownLatch(1);
        sender.blocked = blocked;
        FramePublisher publisher = publisher(SHORT, 3 * size("c1"));
        offer(publisher, "c1", "c".repeat(3 * size("c1")), "c2");
        blocked.countDown();
        sender.awaitRecorded("c2");
        offer(publisher, "c3");
        assertThatThrownBy(publisher::close).hasMessageContaining("characters that can wait")
                .hasMessageContaining("1 checkpoint(s) and 0 progress note(s)");
        assertThat(sender.recorded).containsExactly("c1", "c2", "c3");
    }

    @Test
    void notesAreTakenAgainOnceThereIsRoom() {
        CountDownLatch blocked = new CountDownLatch(1);
        sender.blocked = blocked;
        FramePublisher publisher = publisher(SHORT, 2 * size("n1"));
        offer(publisher, "n1", "n2", "n3");
        blocked.countDown();
        sender.awaitRecorded("n2");
        offer(publisher, "n4");
        sender.awaitRecorded("n4");
        assertThatThrownBy(publisher::close).hasMessageContaining("0 checkpoint(s) and 1 progress note(s)");
        assertThat(sender.recorded).containsExactly("n1", "n2", "n4");
    }

    @Test
    void anErrorOfThePublisherFailsTheTurn() {
        sender.broken = new AssertionError("broken");
        FramePublisher publisher = publisher(SHORT, ROOM);
        offer(publisher, "c1", "c2");
        assertThatThrownBy(publisher::close).isInstanceOf(AgentHostException.class)
                .hasMessageContaining("2 checkpoint(s)").hasCause(sender.broken);
    }

    @Test
    void aFrameAfterTheEndIsRefused() {
        FramePublisher publisher = publisher(SHORT, ROOM);
        assertThatCode(publisher::close).doesNotThrowAnyException();
        assertThatThrownBy(() -> offer(publisher, "n1")).isInstanceOf(AgentHostException.class)
                .hasMessageContaining("after its turn had ended");
    }

    private FramePublisher publisher(Duration pause, long room) {
        return publisher(new FramePublisher.Pauses(pause, pause, pause), room);
    }

    private FramePublisher publisher(FramePublisher.Pauses pauses, long room) {
        return new FramePublisher("task 7 attempt 1", sender, pauses, room);
    }

    /** Offers the frames, and waits until the publisher has dealt with {@code losses} losses. */
    private static void offerAndAwaitLosses(FramePublisher publisher, int losses, String... names) {
        HostReports.during(reported -> {
            offer(publisher, names);
            await(() -> reported.get().lines().filter(line -> line.contains("did not get through"))
                    .count() == losses);
        });
    }

    /** Returns once the turn has ended for the publisher, which then waits for the try. */
    private static Future<?> closeWhileATryIsUnderWay(FramePublisher publisher) {
        FutureTask<?> closed = new FutureTask<>(publisher::close, null);
        Thread closing = Thread.ofPlatform().daemon().start(closed);
        await(() -> closing.getState() == Thread.State.TIMED_WAITING);
        return closed;
    }

    /** Ends with the test's time limit, which interrupts it. */
    private static void await(BooleanSupplier reached) {
        while (!reached.getAsBoolean()) {
            sleep(1);
        }
    }

    /** Offers the frames in order; a name that starts with {@code c} is a checkpoint. */
    private static void offer(FramePublisher publisher, String... names) {
        for (String name : names) {
            if (name.startsWith("c")) {
                publisher.offerCheckpoint(frame(name));
            } else {
                publisher.offerNote(frame(name));
            }
        }
    }

    private static AgentTurn.Command frame(String name) {
        return new AgentTurn.Command(name.startsWith("c") ? "delegation-checkpoint" : "delegation-progress",
                MAPPER.createObjectNode().put("name", name));
    }

    private static int size(String name) {
        return frame(name).arguments().toString().length();
    }

    private static void sleep(long millis) {
        try {
            TimeUnit.MILLISECONDS.sleep(millis);
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    /** Loses, throttles or refuses frames by name, and remembers what was sent and what was recorded. */
    private static final class ScriptedSender implements FramePublisher.Sender {
        final List<String> started = Collections.synchronizedList(new ArrayList<>());
        final List<String> sent = Collections.synchronizedList(new ArrayList<>());
        final List<String> recorded = Collections.synchronizedList(new ArrayList<>());
        final Map<String, RuntimeException> failures = new ConcurrentHashMap<>();
        /** What the first tries of a frame meet, one after the other. */
        final Map<String, Deque<RuntimeException>> scripted = new ConcurrentHashMap<>();
        private final Map<String, Integer> losses = new ConcurrentHashMap<>();
        volatile CountDownLatch blocked = new CountDownLatch(0);
        volatile Error broken;

        void lose(String name, int times) {
            failures.putIfAbsent(name, new AgentHostException("lost " + name));
            losses.put(name, times);
        }

        void throttle(String name, int times) {
            failures.put(name, new ThrottledException("throttled " + name));
            losses.put(name, times);
        }

        void refuse(String name) {
            refuse(name, "invalid-input");
        }

        void refuse(String name, String code) {
            refuse(name, code, Integer.MAX_VALUE);
        }

        void refuse(String name, String code, int times) {
            failures.put(name, new ToolRefusedException(code, "refused " + name));
            losses.put(name, times);
        }

        @Override
        public void send(AgentTurn.Command frame) {
            CountDownLatch gate = blocked;
            started.add(frame.arguments().path("name").asText());
            try {
                gate.await();
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
            if (broken != null) {
                throw broken;
            }
            String name = frame.arguments().path("name").asText();
            sent.add(name);
            if (scripted.containsKey(name) && !scripted.get(name).isEmpty()) {
                throw scripted.get(name).removeFirst();
            }
            if (losses.getOrDefault(name, 0) > 0) {
                losses.merge(name, -1, Integer::sum);
                throw failures.get(name);
            }
            recorded.add(name);
        }

        int tries(String name) {
            return Collections.frequency(List.copyOf(sent), name);
        }

        void awaitStarted(String name, int times) {
            await(() -> Collections.frequency(List.copyOf(started), name) >= times);
        }

        void awaitRecorded(String name) {
            await(() -> recorded.contains(name));
        }

        void awaitSent(String name) {
            await(() -> sent.contains(name));
        }

    }
}
