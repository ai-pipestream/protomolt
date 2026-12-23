package ai.protomolt.proto.agenthost;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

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

    @Test
    void afterARefusedCheckpointNoLaterOneIsSentButNotesAre() {
        sender.refuse("c2");
        FramePublisher publisher = publisher(SHORT, ROOM);
        offer(publisher, "c1", "c2", "c3", "n1");
        sender.awaitRecorded("n1");
        offer(publisher, "c4", "n2");
        assertThatThrownBy(publisher::close).isExactlyInstanceOf(AgentHostException.class)
                .hasMessageContaining("delegation-checkpoint for task 7 attempt 1 was not recorded: refused c2")
                .hasMessageContaining("3 checkpoint(s) and 0 progress note(s)")
                .hasCauseInstanceOf(ToolRefusedException.class);
        assertThat(sender.sent).containsExactly("c1", "c2", "n1", "n2");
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
        FramePublisher publisher = new FramePublisher("task 7 attempt 1", sender,
                Duration.ofMillis(20), Duration.ofMillis(50), ROOM);
        offer(publisher, "c1");
        sender.awaitRecorded("c1");
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(
                Duration.ofMillis(20 + 40 + 50 + 50));
        publisher.close();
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

    @Test
    void afterTheTurnAFrameIsGivenUpAtItsSecondLoss() {
        sender.lose("c1", Integer.MAX_VALUE);
        sender.lose("n1", Integer.MAX_VALUE);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offer(publisher, "n1", "c1", "c2", "n2");
        sender.awaitSent("c1");
        assertThatThrownBy(publisher::close).hasMessageContaining("lost c1")
                .hasMessageContaining("2 checkpoint(s) and 2 progress note(s)");
        assertThat(sender.sent).containsExactlyInAnyOrder("n1", "c1", "n1", "c1");
        assertThat(sender.recorded).isEmpty();
    }

    @Test
    void afterTheAttemptIsClosedTheFirstFailureEndsItsKind() {
        sender.lose("c1", Integer.MAX_VALUE);
        FramePublisher publisher = publisher(FAR_AWAY, ROOM);
        offer(publisher, "c1", "c2");
        sender.awaitSent("c1");
        publisher.attemptClosed();
        sender.awaitSent("c1", 2);
        sender.refuse("n1");
        offer(publisher, "n1");
        sender.awaitSent("n1");
        assertThatThrownBy(publisher::close).hasMessageContaining("lost c1")
                .hasMessageContaining("2 checkpoint(s) and 1 progress note(s)");
        assertThat(sender.sent).containsExactly("c1", "c1", "n1");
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
        return new FramePublisher("task 7 attempt 1", sender, pause, pause, room);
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

    /** Loses or refuses frames by name, and remembers what was sent and what was recorded. */
    private static final class ScriptedSender implements FramePublisher.Sender {
        final List<String> sent = Collections.synchronizedList(new ArrayList<>());
        final List<String> recorded = Collections.synchronizedList(new ArrayList<>());
        final Map<String, RuntimeException> failures = new ConcurrentHashMap<>();
        private final Map<String, Integer> losses = new ConcurrentHashMap<>();
        volatile CountDownLatch blocked = new CountDownLatch(0);
        volatile Error broken;

        void lose(String name, int times) {
            failures.putIfAbsent(name, new AgentHostException("lost " + name));
            losses.put(name, times);
        }

        void refuse(String name) {
            failures.put(name, new ToolRefusedException("delegation-rejected", "refused " + name));
            losses.put(name, Integer.MAX_VALUE);
        }

        @Override
        public void send(AgentTurn.Command frame) {
            try {
                blocked.await();
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
            if (broken != null) {
                throw broken;
            }
            String name = frame.arguments().path("name").asText();
            sent.add(name);
            if (losses.getOrDefault(name, 0) > 0) {
                losses.merge(name, -1, Integer::sum);
                throw failures.get(name);
            }
            recorded.add(name);
        }

        void awaitRecorded(String name) {
            await(recorded, name, 1);
        }

        void awaitSent(String name) {
            await(sent, name, 1);
        }

        void awaitSent(String name, int times) {
            await(sent, name, times);
        }

        private static void await(List<String> names, String name, int times) {
            while (Collections.frequency(List.copyOf(names), name) < times) {
                try {
                    TimeUnit.MILLISECONDS.sleep(1);
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
        }
    }
}
