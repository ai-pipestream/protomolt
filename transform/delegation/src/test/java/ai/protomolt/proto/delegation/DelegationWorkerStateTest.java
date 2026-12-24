package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.WorkerNetwork.Transport;
import ai.protomolt.proto.delegation.v1.AdmissionDecision;
import ai.protomolt.proto.delegation.v1.Cancellation;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.LeaseExpired;
import ai.protomolt.proto.delegation.v1.LeaseRenewal;
import ai.protomolt.proto.delegation.v1.RevisionRequested;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The worker client as a state machine: what everything that can happen to it does in every state.
 * The coordinator is a script here, so that each step happens exactly when the test wants it.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
class DelegationWorkerStateTest {

    private static final Duration PATIENCE = Duration.ofSeconds(20);

    /** In every state but the first one, the worker was admitted before, and one attempt runs. */
    enum State {
        NO_STREAM, HELLO_SENT, ADMITTED,
        /** The coordinator has refused the hello, and has not ended its side of the stream. */
        REFUSED,
        /** The connection was lost after the worker had been admitted. */
        ENDED,
        CLOSED
    }

    private enum Source { HOST, TASK, COORDINATOR }

    enum Event {
        START(Source.HOST), START_WITHOUT_A_HELLO(Source.HOST), CLOSE(Source.HOST), MESSAGE(Source.HOST),
        PROGRESS(Source.TASK), CHECKPOINT(Source.TASK), HEARTBEAT(Source.TASK),
        RESULT(Source.TASK), FAILURE(Source.TASK),
        ADMISSION(Source.COORDINATOR), REFUSAL(Source.COORDINATOR), CANCELLATION(Source.COORDINATOR),
        EXPIRY(Source.COORDINATOR), NEXT_OFFER(Source.COORDINATOR), SAME_OFFER(Source.COORDINATOR),
        BAD_FRAME(Source.COORDINATOR), LOST(Source.COORDINATOR), END(Source.COORDINATOR),
        /** The error that a used number gets. An older coordinator gives it for a refused frame too. */
        HELLO_NUMBER_USED(Source.COORDINATOR),
        /** The coordinator says that it refuses the acceptance, the last frame of the worker. */
        FRAME_REFUSED(Source.COORDINATOR),
        /** Another stream has taken the worker over, so the coordinator refuses this one, and no frame. */
        SUPERSEDED(Source.COORDINATOR),
        COORDINATOR_FAILED(Source.COORDINATOR);

        private final Source source;

        Event(Source source) {
            this.source = source;
        }

        /** Without a stream there is no task yet, and nothing comes from a stream that has ended. */
        private boolean possibleIn(State state) {
            return state == State.NO_STREAM ? source == Source.HOST
                    : state != State.ENDED || source != Source.COORDINATOR;
        }
    }

    /**
     * One line for each event, and the states in which it does the same.
     *
     * <ul>
     *   <li>At once: what the client sends, or a part of the exception.</li>
     *   <li>Afterwards: "down" is refused or ended, and "failed" says that there is a stream
     *       failure. Empty when nothing changes.</li>
     *   <li>Next hello: whether it takes the next number, or the last one again. Empty when the
     *       worker sends none, because its stream goes on or because it is closed.</li>
     *   <li>Again: what the client sends once more, as it was, when the worker is admitted.</li>
     *   <li>Later: what it sends after that. "Over" says that the attempt has ended. Everywhere else
     *       its result still arrives after that, once.</li>
     * </ul>
     */
    private static final String TABLE = """
            Event                 | States               | At once         | Afterwards     | Next hello | Again  | Later
            START                 | NO_STREAM            | HELLO           | hello sent     | next       |        |
            START                 | REFUSED, ENDED       | HELLO           | hello sent     | next       | ACCEPT |
            START                 | HELLO_SENT           | already started |                |            | ACCEPT |
            START                 | ADMITTED             | already started |                |            |        |
            START                 | CLOSED               | is closed       |                |            |        |
            START_WITHOUT_A_HELLO | NO_STREAM            | no hello        |                | next       |        |
            START_WITHOUT_A_HELLO | HELLO_SENT           | no hello        |                |            | ACCEPT |
            START_WITHOUT_A_HELLO | ADMITTED             | no hello        |                |            |        |
            START_WITHOUT_A_HELLO | REFUSED, ENDED       | no hello        |                | next       | ACCEPT |
            START_WITHOUT_A_HELLO | CLOSED               | no hello        |                |            |        |
            CLOSE                 | NO_STREAM            |                 | closed         |            |        |
            CLOSE                 | REFUSED              |                 | closed         |            |        | over
            CLOSE                 | ENDED                |                 | closed, failed |            |        | over
            CLOSE                 | HELLO_SENT, ADMITTED | END             | closed         |            |        | over
            CLOSE                 | CLOSED               |                 |                |            |        |
            MESSAGE               | NO_STREAM            | not started     |                | next       |        |
            MESSAGE               | HELLO_SENT           | not admitted    |                |            | ACCEPT |
            MESSAGE               | ADMITTED             | TASK_MESSAGE    |                |            |        |
            MESSAGE               | REFUSED, ENDED       | terminated      |                | next       | ACCEPT |
            MESSAGE               | CLOSED               |                 |                |            |        |
            PROGRESS              | HELLO_SENT           |                 |                |            | ACCEPT | PROGRESS
            PROGRESS              | ADMITTED             | PROGRESS        |                |            |        |
            PROGRESS              | REFUSED, ENDED       |                 |                | next       | ACCEPT | PROGRESS
            PROGRESS              | CLOSED               |                 |                |            |        |
            CHECKPOINT            | HELLO_SENT           |                 |                |            | ACCEPT | CHECKPOINT
            CHECKPOINT            | ADMITTED             | CHECKPOINT      |                |            |        |
            CHECKPOINT            | REFUSED, ENDED       |                 |                | next       | ACCEPT | CHECKPOINT
            CHECKPOINT            | CLOSED               |                 |                |            |        |
            HEARTBEAT             | HELLO_SENT           |                 |                |            | ACCEPT | HEARTBEAT
            HEARTBEAT             | ADMITTED             | HEARTBEAT       |                |            |        |
            HEARTBEAT             | REFUSED, ENDED       |                 |                | next       | ACCEPT | HEARTBEAT
            HEARTBEAT             | CLOSED               |                 |                |            |        |
            RESULT                | HELLO_SENT           |                 |                |            | ACCEPT | COMPLETION
            RESULT                | ADMITTED             | COMPLETION      |                |            |        |
            RESULT                | REFUSED, ENDED       |                 |                | next       | ACCEPT | COMPLETION
            RESULT                | CLOSED               |                 |                |            |        |
            FAILURE               | HELLO_SENT           |                 |                |            | ACCEPT | FAILED
            FAILURE               | ADMITTED             | FAILED          |                |            |        |
            FAILURE               | REFUSED, ENDED       |                 |                | next       | ACCEPT | FAILED
            FAILURE               | CLOSED               |                 |                |            |        |
            ADMISSION             | HELLO_SENT, ADMITTED | ACCEPT          | admitted       |            |        |
            ADMISSION             | CLOSED               |                 |                |            |        |
            ADMISSION             | REFUSED              |                 |                | next       | ACCEPT |
            REFUSAL               | HELLO_SENT, ADMITTED | END             | down           | next       | ACCEPT |
            REFUSAL               | REFUSED              |                 |                | next       | ACCEPT |
            REFUSAL               | CLOSED               |                 |                |            |        |
            CANCELLATION          | HELLO_SENT           | ERROR           | down, failed   | same       |        | over
            CANCELLATION          | ADMITTED             | CANCELLED       |                |            |        | over
            CANCELLATION          | REFUSED              |                 |                | next       | ACCEPT |
            CANCELLATION          | CLOSED               |                 |                |            |        |
            EXPIRY                | HELLO_SENT, ADMITTED |                 |                |            |        | over
            EXPIRY                | REFUSED              |                 |                | next       | ACCEPT |
            EXPIRY                | CLOSED               |                 |                |            |        |
            NEXT_OFFER            | HELLO_SENT           | ERROR           | down, failed   | same       | ACCEPT |
            NEXT_OFFER            | ADMITTED             | ACCEPT          |                |            |        | over
            NEXT_OFFER            | REFUSED              |                 |                | next       | ACCEPT |
            NEXT_OFFER            | CLOSED               |                 |                |            |        |
            SAME_OFFER            | HELLO_SENT           | ERROR           | down, failed   | same       | ACCEPT |
            SAME_OFFER            | ADMITTED             | ERROR           | down, failed   | next       | ACCEPT |
            SAME_OFFER            | REFUSED              |                 |                | next       | ACCEPT |
            SAME_OFFER            | CLOSED               |                 |                |            |        |
            BAD_FRAME             | HELLO_SENT           | ERROR           | down, failed   | same       | ACCEPT |
            BAD_FRAME             | ADMITTED             | ERROR           | down, failed   | next       | ACCEPT |
            BAD_FRAME             | REFUSED              |                 |                | next       | ACCEPT |
            BAD_FRAME             | CLOSED               |                 |                |            |        |
            LOST                  | HELLO_SENT           |                 | down, failed   | same       | ACCEPT |
            LOST                  | ADMITTED, REFUSED    |                 | down, failed   | next       | ACCEPT |
            LOST                  | CLOSED               |                 | closed, failed |            |        |
            HELLO_NUMBER_USED     | HELLO_SENT           |                 | down, failed   | next       | ACCEPT |
            HELLO_NUMBER_USED     | REFUSED              |                 | down, failed   | next       | ACCEPT |
            HELLO_NUMBER_USED     | ADMITTED             |                 | down, failed   | next       |        | over
            HELLO_NUMBER_USED     | CLOSED               |                 | closed, failed |            |        |
            END                   | HELLO_SENT           |                 | down           | same       | ACCEPT |
            END                   | ADMITTED, REFUSED    |                 | down           | next       | ACCEPT |
            END                   | CLOSED               |                 |                |            |        |
            FRAME_REFUSED         | ADMITTED             |                 | down, failed   | next       |        | over
            FRAME_REFUSED         | HELLO_SENT, REFUSED  |                 | down, failed   | next       | ACCEPT |
            FRAME_REFUSED         | CLOSED               |                 | closed, failed |            |        |
            SUPERSEDED            | HELLO_SENT           |                 | down, failed   | next       | ACCEPT |
            SUPERSEDED            | ADMITTED, REFUSED    |                 | down, failed   | next       | ACCEPT |
            SUPERSEDED            | CLOSED               |                 | closed, failed |            |        |
            COORDINATOR_FAILED    | HELLO_SENT           |                 | down, failed   | same       | ACCEPT |
            COORDINATOR_FAILED    | ADMITTED, REFUSED    |                 | down, failed   | next       | ACCEPT |
            COORDINATOR_FAILED    | CLOSED               |                 | closed, failed |            |        |
            """;

    @ParameterizedTest
    @CsvSource(delimiter = '|', useHeadersInDisplayName = true, emptyValue = "", textBlock = TABLE)
    void whatAnEventDoesDependsOnTheState(
            Event event, String states, String atOnce, String afterwards, String nextHello, String again,
            String later) throws Exception {
        for (State state : states(states)) {
            for (Transport transport : Transport.values()) {
                try (Script script = new Script(transport)) {
                    script.reach(state);
                    String before = script.state();
                    assertThat(script.outcome(event)).as("%s, %s", state, transport).isEqualTo(new Outcome(
                            text(atOnce), afterwards == null ? before : afterwards, text(nextHello), text(again),
                            text(later)));
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource
    void theTableHasEveryPossibleState(Event event) {
        assertThat(TABLE.lines().skip(1).map(line -> line.split("\\|"))
                .filter(cells -> cells[0].strip().equals(event.name()))
                .flatMap(cells -> states(cells[1]).stream()))
                .containsExactlyInAnyOrderElementsOf(possible(event));
    }

    /** Whoever waits for the answer to the hello learns at once that there will be none. */
    @ParameterizedTest
    @EnumSource(names = {"CLOSE", "REFUSAL", "BAD_FRAME", "LOST", "HELLO_NUMBER_USED", "END"})
    void waitingForTheAdmissionEndsWithTheStream(Event event) throws Exception {
        for (Transport transport : Transport.values()) {
            try (var other = Executors.newSingleThreadExecutor(); Script script = new Script(transport)) {
                script.start();
                Future<Boolean> waiting = other.submit(() -> script.worker.awaitAdmission(Duration.ofHours(1)));
                script.happens(event);
                assertThat(waiting.get(PATIENCE.toSeconds(), TimeUnit.SECONDS)).as("%s", transport).isFalse();
                assertThat(script.worker.streamOpen()).isFalse();
                script.worker.close();
                assertThat(script.worker.awaitAdmission(Duration.ofHours(1))).isFalse();
            }
        }
    }

    /** A runner may still report when all is over. The coordinator would end the stream for that. */
    @ParameterizedTest
    @CsvSource({"RESULT, COMPLETION", "FAILURE, FAILED", "CANCELLATION, CANCELLED", "EXPIRY, ''"})
    void aReportThatComesTooLateIsNotSent(Event end, String last) throws Exception {
        for (Transport transport : Transport.values()) {
            try (Script script = new Script(transport)) {
                script.reach(State.ADMITTED);
                int before = script.network.trace.size();
                for (Event event : List.of(end, Event.PROGRESS, Event.CHECKPOINT, Event.HEARTBEAT)) {
                    script.happens(event);
                }
                assertThat(String.join(", ", script.since(before))).as("%s", transport).isEqualTo(last);
            }
        }
    }

    /** The next start comes before most of these threads run again. Its answer is another one. */
    @Test
    void waitingForTheAdmissionIsAboutOneStream() throws Exception {
        try (var others = Executors.newCachedThreadPool(); Script script = new Script(Transport.DIRECT)) {
            script.start();
            for (int start = 0; start < 5; start++) {
                List<Future<Boolean>> waiting = new ArrayList<>();
                for (int i = 0; i < 50; i++) {
                    waiting.add(others.submit(() -> script.worker.awaitAdmission(Duration.ofHours(1))));
                }
                Thread.sleep(100); // Time enough to begin.
                script.happens(Event.REFUSAL);
                script.start();
                for (Future<Boolean> answer : waiting) {
                    assertThat(answer.get(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isFalse();
                }
            }
        }
    }

    /** Somebody may wait before the worker is started for the first time. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void waitingForTheAdmissionCanBeginBeforeTheStart(boolean closed) throws Exception {
        try (var other = Executors.newSingleThreadExecutor(); Script script = new Script(Transport.DIRECT)) {
            Future<Boolean> waiting = other.submit(() -> script.worker.awaitAdmission(Duration.ofHours(1)));
            Thread.sleep(100); // Time enough to begin.
            if (closed) {
                script.worker.close();
            } else {
                script.start();
                script.happens(Event.ADMISSION);
            }
            assertThat(waiting.get(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isEqualTo(!closed);
        }
    }

    /**
     * The lease lasts an hour, and each heartbeat adds one. The worker is away until some minutes
     * after the offer, by the clock of the coordinator. If the lease has ended by then, the
     * coordinator refuses whatever comes about the attempt, and ends the stream.
     */
    @ParameterizedTest
    @CsvSource({
        "                       ,  59, true", "                               ,  60, false",
        "HEARTBEAT              , 119, true", "HEARTBEAT                      , 120, false",
        "RENEWAL                , 119, true", "RENEWAL                        , 120, false",
        "HEARTBEAT RENEWAL      , 119, true", "HEARTBEAT RENEWAL              , 120, false",
        "HEARTBEAT HEARTBEAT RENEWAL, 179, true", "HEARTBEAT HEARTBEAT RENEWAL, 180, false",
        "RESULT                 , 600, true", "HEARTBEAT RESULT RENEWAL       , 600, true",
        "RESULT REVISION        ,  69, true", "RESULT REVISION                ,  70, false",
        "HEARTBEAT RESULT REVISION, 119, true", "HEARTBEAT RESULT REVISION    , 120, false"
    })
    void anAttemptEndsWithItsLease(String history, int minutes, boolean goesOn) throws Exception {
        for (Transport transport : Transport.values()) {
            try (Script script = new Script(transport)) {
                script.reach(State.ADMITTED);
                for (String step : history == null ? new String[0] : history.split(" ")) {
                    script.later = Durations.fromMinutes(10);
                    switch (step) {
                        case "RENEWAL" -> script.say(script.response(TASK).setRenewal(LeaseRenewal.newBuilder()
                                .setAttempt(1).setExpiresAt(Timestamps.add(script.start, Durations.fromHours(2)))));
                        case "REVISION" -> script.say(script.response(TASK).setRevisionRequested(
                                RevisionRequested.newBuilder().setAttempt(1).setRevision(1).setFeedback("once more")));
                        default -> script.happens(Event.valueOf(step));
                    }
                }
                script.happens(Event.LOST);
                script.start();
                script.later = Durations.fromMinutes(minutes);
                script.happens(Event.ADMISSION);
                int before = script.network.trace.size();

                script.say(script.response(TASK).setRevisionRequested(
                        RevisionRequested.newBuilder().setAttempt(1).setRevision(1).setFeedback("once more")));

                assertThat(script.since(before)).as("%s: only an attempt that goes on can be revised", transport)
                        .isEqualTo(goesOn ? List.of() : List.of("ERROR"));
            }
        }
    }

    /**
     * What the client sends once more on the last of several streams. It has accepted task A and then
     * task B. A2 is the second frame about A, and a1 the first message about it: the messages of a task
     * have numbers of their own. At the end of a stream the coordinator refuses a frame, fails, is
     * lost, or sends something invalid.
     */
    @ParameterizedTest
    @CsvSource(delimiter = '|', useHeadersInDisplayName = true, emptyValue = "", textBlock = """
            What happened                                       | Sent again     | Given up
            is lost                                             | A1 B1          |
            A reports, B reports, A reports, is lost            | A1 A2 A3 B1 B2 |
            A says, A reports, A says, is lost                  | A1 A2 B1 a1 a2 |
            A fails, is lost                                    | A1 A2 B1       | A
            A ends, is lost                                     | A1 A2 B1       |
            B reports, A ends, B reports, reviews A, is lost    | B3             |
            B reports, A ends, B reports, retries A, is lost    | A1 A2 B1 B2 B3 |
            A reports, expires A, is lost                       | B1             | A
            A reports, cancels A, is lost                       | B1             | A
            A reports, is lost, is lost                         | A1 A2 B1       |
            A fails, B ends, is lost for an hour                | B1 B2          | A
            A reports, B reports, A reports, refuses A2         | B2             | A
            is lost, B reports, A reports, refuses B2           | A2             | B
            A says, B reports, A says, refuses a1               | B2             |
            A says, A reports, A reports, refuses A3, A says, is lost | a2       | A
            A reports, refuses nobody                           | A1 A2 B1       |
            A reports, talks nonsense                           | A1 A2 B1       |
            A reports, refuses                                  | B1 A2          |
            A reports, is lost, refuses                         | B1             |
            A reports, is lost, refuses, refuses                |                | B
            A reports, fails                                    | B1 A1 A2       |
            A reports, fails, fails                             | B1 A1 A2       |
            A reports, fails, fails, fails                      | A1 A2          |
            A reports, fails, fails, fails, A reports, fails    | A2 A3          |
            fails, is lost, is lost                             | B1 A1          |
            A ends, fails, fails, fails, fails, fails, is lost  |                |
            A ends, fails, fails, fails, fails, fails, is lost for an hour |     | A B
            A reports, refuses a stranger                       | B1 A2          |
            A ends, conflicts, conflicts, conflicts, conflicts  | A1 A2 B1       |
            B reports, B reports, cancels B, refuses B2         | A1             | B
            """)
    void whatTheCoordinatorMayNotHaveIsSentAgain(String history, String again, String givenUp) throws Exception {
        for (Transport transport : Transport.values()) {
            try (Script script = new Script(transport)) {
                script.start();
                script.say(script.admission(true));
                for (String task : List.of("A", "B")) {
                    script.say(script.offer(1).setTaskId(uuid(task)));
                    script.tasks.running(uuid(task), 1);
                }
                for (String step : history.split(", ")) {
                    script.step(step.split(" "));
                }
                assertThat(script.lastSent()).as("%s", transport).isEqualTo(text(again));
                assertThat(Stream.of("A", "B").filter(script::isOver)).containsExactlyElementsOf(
                        givenUp == null ? List.of() : List.of(givenUp.split(" ")));
            }
        }
    }

    /** The coordinator does not count a message that it refuses, so the next one takes its number. */
    @ParameterizedTest
    @EnumSource
    void theNumberOfARefusedMessageIsUsedAgain(Transport transport) throws Exception {
        try (Script script = new Script(transport)) {
            script.start();
            script.say(script.admission(true));
            for (String step : List.of("A says", "is lost", "A says", "A says", "refuses a2", "A says", "is lost")) {
                script.step(step.split(" "));
            }
            assertThat(script.lastSent()).isEqualTo("a2");
        }
    }

    /** Somebody has to be able to see why a task never got its result, and the next offer has to get in. */
    @ParameterizedTest
    @EnumSource
    void aResultThatIsDroppedIsInTheLog(Transport transport) throws Exception {
        try (var log = new CoordinatorLeaseFixture.CoordinatorWarnings(DelegationWorker.class);
             Script script = new Script(transport)) {
            script.reach(State.ADMITTED);
            script.happens(Event.RESULT);
            script.step("fails");
            script.step("fails");

            assertThat(log.messages).singleElement().asString()
                    .startsWith("2 frame(s) about task " + TASK + " are not sent again")
                    .endsWith(": ACCEPT, COMPLETION");
        }
    }

    /** Progress makes room for the result of another task. Messages do not, so then the log has to say it. */
    @ParameterizedTest
    @CsvSource({"DIRECT, reports, true", "ASYNCHRONOUS, reports, true",
        "DIRECT, says, false", "ASYNCHRONOUS, says, false"})
    void aResultIsKeptLongerThanProgress(Transport transport, String others, boolean kept) throws Exception {
        try (var log = new CoordinatorLeaseFixture.CoordinatorWarnings(DelegationWorker.class);
             Script script = new Script(transport)) {
            script.start();
            script.say(script.admission(true));
            for (String task : List.of("A", "B")) {
                script.say(script.offer(1).setTaskId(uuid(task)));
                script.tasks.running(uuid(task), 1);
            }
            script.step("A", "ends");
            for (int i = 0; i < 1_010; i++) {
                script.step("B", others);
            }
            assertThat(log.messages).filteredOn(line -> line.contains("the COMPLETION frame about task " + uuid("A")))
                    .hasSize(kept ? 0 : 1);
            assertThat(log.messages).as("one line for each stream, and one for each result").hasSize(kept ? 1 : 2);

            script.step("is", "lost");
            assertThat(script.lastSent().contains("A2")).isEqualTo(kept);
            script.step("is", "lost", "for", "an", "hour");
            assertThat(script.isOver("A")).as("the attempt ends with its lease").isEqualTo(!kept);
        }
    }

    /** A connection can last for months, and the text of a task can be long. */
    @Test
    void aStreamForgetsTheTasksThatAreOver() throws Exception {
        List<WeakReference<TaskOffer>> offers = new CopyOnWriteArrayList<>();
        WorkerRunner runner = new WorkerRunner() {
            @Override
            public WorkerHello hello() {
                return new ControlledTasks().hello();
            }

            @Override
            public CompletionCandidate run(WorkerTask task, WorkerEvents events) {
                offers.add(new WeakReference<>(task.offer()));
                return ControlledTasks.candidate(1);
            }
        };
        try (Script script = new Script(Transport.DIRECT, runner)) {
            script.start();
            script.say(script.admission(true));
            for (int i = 1; i <= 5; i++) {
                String task = "task" + i;
                int before = script.network.trace.size();
                script.say(script.offer(1).setTaskId(uuid(task)));
                awaitTrue(() -> script.network.trace.size() == before + 2); // The acceptance and the result.
                script.step("reviews", task);
                script.step("expires", task);
            }
            awaitTrue(() -> {
                System.gc();
                return offers.subList(1, 4).stream().allMatch(offer -> offer.get() == null);
            });
        }
    }

    /** What has been sent long ago has arrived. The client would need more and more memory for it. */
    @ParameterizedTest
    @EnumSource
    void onlyTheLastThousandFramesAreSentAgain(Transport transport) throws Exception {
        try (Script script = new Script(transport)) {
            script.reach(State.ADMITTED);
            for (int i = 0; i < 1_200; i++) {
                script.happens(Event.PROGRESS);
            }
            script.step("is", "lost");
            List<DelegateRequest> again = script.network.connections.getLast().handedOver;
            assertThat(again).hasSize(1_001);
            assertThat(again.get(1).hasAccept()).isTrue();
            assertThat(again.get(2).getSeq()).isEqualTo(203);
            assertThat(again.getLast().getSeq()).isEqualTo(1_201);
        }
    }

    /** The runner of these tasks ignores the interrupt, so only close() can tell the thread. */
    @ParameterizedTest
    @EnumSource(names = {"HELLO_SENT", "REFUSED", "ENDED"})
    void closingEndsTheThreadOfAResultThatWaits(State state) throws Exception {
        for (Transport transport : Transport.values()) {
            try (Script script = new Script(transport)) {
                script.reach(state);
                script.happens(Event.RESULT);
                Thread thread = script.tasks.running(TASK, 1).thread();
                assertThat(thread.isAlive()).isTrue();
                script.worker.close();
                assertThat(thread.join(PATIENCE)).as("%s", transport).isTrue();
                assertThat(script.network.trace).doesNotContain("COMPLETION");
            }
        }
    }

    @ParameterizedTest
    @EnumSource
    void closingAfterABadFrameInterruptsTheTasks(Transport transport) throws Exception {
        try (Script script = new Script(transport)) {
            CountDownLatch interrupted = new CountDownLatch(1);
            script.tasks.end(TASK, 1, events -> {
                try {
                    Thread.sleep(Duration.ofHours(1));
                } finally {
                    interrupted.countDown();
                }
                return ControlledTasks.candidate(1);
            });
            script.reach(State.ADMITTED);
            script.happens(Event.BAD_FRAME);

            script.worker.close();

            assertThat(interrupted.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
        }
    }

    /**
     * The coordinator sends a frame and wants to know of the end of the stream, both with its lock.
     * A client that holds its own lock while it ends the stream never comes back.
     */
    @ParameterizedTest
    @EnumSource
    void closingWhileTheCoordinatorSendsDoesNotDeadlock(Transport transport) throws Exception {
        ReentrantLock coordinator = new ReentrantLock();
        CountDownLatch ending = new CountDownLatch(1);
        try (Script script = new Script(transport); var others = Executors.newVirtualThreadPerTaskExecutor()) {
            script.reach(State.ADMITTED);
            script.onEnd = () -> {
                ending.countDown();
                coordinator.lock();
                coordinator.unlock();
            };
            coordinator.lock();
            Future<?> closed = others.submit(script.worker::close);
            try {
                assertThat(ending.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
                Future<?> sent = others.submit(() -> script.coordinator.onNext(script.offer(2).build()));
                assertThat(sent).succeedsWithin(PATIENCE);
            } finally {
                coordinator.unlock();
            }
            assertThat(closed).succeedsWithin(PATIENCE);
        }
    }

    /** The failure of the connection can arrive before the call that opens the stream returns. */
    @ParameterizedTest
    @EnumSource
    void aConnectionThatFailsAtOnceEndsTheStream(Transport transport) throws Exception {
        try (Script script = new Script(transport)) {
            script.network.unreachable = true;
            for (int start = 0; start < 3; start++) {
                script.worker.start();
                assertThat(script.state()).isEqualTo("down, failed");
            }

            script.network.unreachable = false;
            script.start();
            assertThat(script.state()).isEqualTo("hello sent");
            assertThat(script.network.trace).containsExactly("HELLO");
            assertThat(script.hellos()).containsExactly(1L);
        }
    }

    @ParameterizedTest
    @EnumSource
    void anInvalidHelloChangesNothing(Transport transport) throws Exception {
        try (Script script = new Script(transport)) {
            script.tasks.hello = hello -> hello.toBuilder().clearWorkerId().build();
            assertThatThrownBy(script.worker::start).isInstanceOf(IllegalArgumentException.class);
            assertThat(script.state()).isEqualTo("no stream");

            script.tasks.hello = hello -> hello;
            script.start();
            assertThat(script.state()).isEqualTo("hello sent");
            assertThat(script.hellos()).containsExactly(1L);
        }
    }

    private static Set<State> possible(Event event) {
        Set<State> states = EnumSet.allOf(State.class);
        states.removeIf(state -> !event.possibleIn(state));
        return states;
    }

    private static List<State> states(String names) {
        return Stream.of(names.split(",")).map(name -> State.valueOf(name.strip())).toList();
    }

    private static String text(String cell) {
        return cell == null ? "" : cell;
    }

    private record Outcome(String atOnce, String afterwards, String nextHello, String again, String later) {
    }

    /** A worker, and a coordinator that says what the test tells it to. */
    private static final class Script implements AutoCloseable {
        private final ControlledTasks tasks = new ControlledTasks();
        private final BlockingQueue<StreamObserver<DelegateResponse>> opened = new LinkedBlockingQueue<>();
        private final WorkerNetwork network;
        private final DelegationWorker worker;
        private StreamObserver<DelegateResponse> coordinator;
        /** What the coordinator does when it hears of the end of a stream. */
        private volatile Runnable onEnd = () -> { };
        private final Timestamp start = Timestamps.fromMillis(System.currentTimeMillis());
        /** How much later than {@link #start} it is for the coordinator. */
        private com.google.protobuf.Duration later = Durations.ZERO;
        private boolean closed;
        private long frames;

        Script(Transport transport) throws Exception {
            this(transport, null);
        }

        Script(Transport transport, WorkerRunner runner) throws Exception {
            network = new WorkerNetwork(transport, responses -> {
                opened.add(responses);
                return new Listener(() -> onEnd.run());
            });
            worker = new DelegationWorker(network.stub(), runner == null ? tasks : runner);
        }

        void reach(State state) throws Exception {
            if (state == State.NO_STREAM) {
                return;
            }
            start();
            say(admission(true));
            say(offer(1));
            tasks.running(TASK, 1);
            awaitTrue(() -> network.trace.contains("ACCEPT"));
            if (state == State.CLOSED) {
                happens(Event.CLOSE);
            } else if (state != State.ADMITTED) {
                happens(Event.LOST);
                if (state != State.ENDED) {
                    start();
                }
                if (state == State.REFUSED) {
                    say(admission(false));
                }
            }
        }

        /** One step of a history of several streams, for example "A reports" or "refuses A2". */
        void step(String... words) throws Exception {
            String task = uuid(words[words.length - 1]);
            switch (words[0]) {
                case "A", "B" -> does(uuid(words[0]), words[1]);
                case "reviews", "retries" -> {
                    DelegateResponse.Builder frame = response(task);
                    say(frame.setReviewStarted(DelegationFixtures.reviewStarted(task, frame.getSentAt(),
                            words[0].equals("retries"))));
                }
                case "expires" -> say(response(task).setExpired(
                        LeaseExpired.newBuilder().setAttempt(1).setReason("lease deadline elapsed")));
                case "cancels" -> say(response(task).setCancellation(
                        Cancellation.newBuilder().setAttempt(1).setReason("not needed")));
                case "is" -> {
                    later = words.length > 2 ? Durations.fromHours(1) : later;
                    comesBackAfter(() -> coordinator.onError(Status.UNAVAILABLE.asRuntimeException()));
                }
                case "talks" -> comesBackAfter(() -> coordinator.onNext(DelegateResponse.getDefaultInstance()));
                case "fails" -> comesBackAfter(() -> coordinator.onError(Status.INTERNAL.asRuntimeException()));
                case "conflicts" -> comesBackAfter(() -> coordinator.onError(Status.INTERNAL
                        .asRuntimeException(RefusedFrameException.noFrameToBlame())));
                case "refuses" -> {
                    String id = words.length == 1 || words[1].equals("nobody") ? "" : words[1].equals("a")
                            ? "of somebody else" : handedOver()
                            .filter(frame -> !frame.hasHello() && name(frame).equals(words[1]))
                            .findFirst().orElseThrow().getFrameId();
                    Status refused = Status.INVALID_ARGUMENT;
                    comesBackAfter(() -> coordinator.onError(words.length == 1 ? refused.asRuntimeException()
                            : refused.asRuntimeException(new RefusedFrameException(id, "refused", null).trailers())));
                }
                default -> throw new AssertionError(words[0]);
            }
        }

        private void does(String task, String what) throws Exception {
            int before = network.trace.size();
            switch (what) {
                case "says" -> worker.sendMessage(task, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "note", "", List.of());
                case "reports" -> tasks.running(task, 1).events().progress("halfway");
                default -> tasks.finish(task, 1, what.equals("fails") ? new IllegalStateException("broken") : null);
            }
            awaitTrue(() -> network.trace.size() > before);
        }

        private void comesBackAfter(Runnable end) throws InterruptedException {
            ends(end);
            start();
            say(admission(true));
        }

        /** The frames of the last stream. */
        String lastSent() {
            return network.connections.getLast().handedOver.stream().skip(1).map(this::name)
                    .collect(Collectors.joining(" "));
        }

        private String name(DelegateRequest frame) {
            String task = frame.getTaskId().equals(uuid("A")) ? "A" : "B";
            return (frame.hasTaskMessage() ? task.toLowerCase(Locale.ROOT) : task) + frame.getSeq();
        }

        boolean isOver(String task) {
            try {
                return tasks.running(uuid(task), 1).events().cancelled();
            } catch (Exception neverRan) {
                throw new AssertionError(neverRan);
            }
        }

        /** What an event does, now and after the worker has come back. */
        Outcome outcome(Event event) throws Exception {
            boolean active = tasks.hasRun(TASK, 1) && !closed;
            int before = network.trace.size();
            List<Long> hellos = hellos();
            String thrown = "";
            try {
                happens(event);
            } catch (IllegalStateException failure) {
                thrown = Stream.of("already started", "is closed", "no hello", "not started", "not admitted",
                        "terminated").filter(failure.getMessage()::contains).findFirst().orElseThrow(() -> failure);
            }
            String atOnce = thrown + String.join(", ", since(before));
            String afterwards = state();

            if (!closed && !worker.streamOpen()) {
                start();
            }
            int back = network.trace.size();
            long handedOver = handedOver().count();
            if (!closed && !worker.awaitAdmission(Duration.ZERO)) {
                say(admission(true));
            }
            List<String> again = sentAgain(handedOver);
            assertThat(since(back)).as("comes before anything else").startsWith(again.toArray(String[]::new));
            back += again.size();
            List<String> later = since(back);
            if (tasks.hasRun(TASK, 1)) {
                tasks.finish(TASK, 1, null);
                assertThat(tasks.running(TASK, 1).thread().join(PATIENCE)).as("the task thread ends").isTrue();
                later = new ArrayList<>(since(back));
                if (event != Event.RESULT && event != Event.FAILURE && !later.remove("COMPLETION") && active) {
                    later.add("over");
                }
            }
            return new Outcome(atOnce, afterwards, nextHello(hellos), String.join(", ", again),
                    String.join(", ", later));
        }

        private void happens(Event event) throws Exception {
            switch (event) {
                case START -> start();
                case START_WITHOUT_A_HELLO -> {
                    tasks.hello = hello -> {
                        throw new IllegalStateException("no hello");
                    };
                    try {
                        worker.start();
                    } finally {
                        tasks.hello = hello -> hello;
                    }
                }
                case CLOSE -> {
                    worker.close();
                    closed = true;
                }
                case MESSAGE -> worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "note", "", List.of());
                case PROGRESS -> tasks.running(TASK, 1).events().progress("halfway");
                case CHECKPOINT -> tasks.running(TASK, 1).events().checkpoint(Checkpoint.newBuilder()
                        .setAttempt(1).setCheckpointSeq(1).setResumeToken("resume-here").build());
                case HEARTBEAT -> tasks.running(TASK, 1).events().heartbeat("alive");
                case RESULT -> finishes(null);
                case FAILURE -> finishes(new IllegalStateException("broken"));
                case ADMISSION -> say(admission(true));
                case REFUSAL -> say(admission(false));
                case CANCELLATION -> say(response(TASK).setCancellation(
                        Cancellation.newBuilder().setAttempt(1).setReason("not needed")));
                case EXPIRY -> say(response(TASK).setExpired(
                        LeaseExpired.newBuilder().setAttempt(1).setReason("lease deadline elapsed")));
                case NEXT_OFFER -> say(offer(2));
                case SAME_OFFER -> say(offer(1));
                case BAD_FRAME -> say(DelegateResponse.newBuilder());
                case LOST -> ends(() -> coordinator.onError(Status.UNAVAILABLE.asRuntimeException()));
                case END -> ends(coordinator::onCompleted);
                case HELLO_NUMBER_USED -> ends(() -> coordinator.onError(Status.INVALID_ARGUMENT.asRuntimeException()));
                case FRAME_REFUSED -> refuses(handedOver().filter(DelegateRequest::hasAccept).findFirst().orElseThrow().getFrameId());
                case SUPERSEDED -> refuses("");
                case COORDINATOR_FAILED -> ends(() -> coordinator.onError(Status.INTERNAL.asRuntimeException()));
            }
        }

        private void start() throws InterruptedException {
            int hellos = hellos().size();
            worker.start();
            coordinator = opened.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS);
            awaitTrue(() -> hellos().size() > hellos);
        }

        /** Sends one frame, and waits until the client has dealt with it. */
        private void say(DelegateResponse.Builder frame) throws InterruptedException {
            WorkerNetwork.Connection connection = network.connections.getLast();
            int taken = connection.taken.get();
            coordinator.onNext(frame.build());
            awaitTrue(() -> connection.taken.get() > taken);
        }

        /** Ends the stream because of one frame, or because of none. */
        private void refuses(String frameId) throws InterruptedException {
            ends(() -> coordinator.onError(Status.INVALID_ARGUMENT.asRuntimeException(
                    new RefusedFrameException(frameId, "refused", null).trailers())));
        }

        private void ends(Runnable end) throws InterruptedException {
            end.run();
            awaitTrue(() -> network.connections.getLast().downEnded);
        }

        /** Ends the run of the task, and waits until its thread has ended too, or waits. */
        private void finishes(Exception failure) throws Exception {
            CountDownLatch returns = new CountDownLatch(1);
            tasks.end(TASK, 1, events -> {
                returns.countDown();
                if (failure != null) {
                    throw failure;
                }
                return ControlledTasks.candidate(1);
            });
            assertThat(returns.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
            Thread thread = tasks.running(TASK, 1).thread();
            awaitTrue(() -> EnumSet.of(Thread.State.TERMINATED, Thread.State.WAITING).contains(thread.getState()));
        }

        String state() throws InterruptedException {
            String failed = worker.streamFailure().isPresent() ? ", failed" : "";
            if (closed) {
                return "closed" + failed;
            }
            if (worker.streamOpen()) {
                return (worker.awaitAdmission(Duration.ZERO) ? "admitted" : "hello sent") + failed;
            }
            return (network.connections.isEmpty() ? "no stream" : "down") + failed;
        }

        private List<String> since(int position) {
            return network.trace.stream().skip(position).toList();
        }

        /** Which of the frames after the first {@code earlier} ones the client had handed over before. */
        private List<String> sentAgain(long earlier) {
            Set<DelegateRequest> known = handedOver().limit(earlier).collect(Collectors.toSet());
            return handedOver().skip(earlier).filter(known::contains)
                    .map(frame -> frame.getPayloadCase().name()).toList();
        }

        /** Everything that the client has handed over, on all its connections. */
        private Stream<DelegateRequest> handedOver() {
            return network.connections.stream().flatMap(connection -> connection.handedOver.stream());
        }

        private List<Long> hellos() {
            return handedOver().filter(DelegateRequest::hasHello).map(DelegateRequest::getSeq).toList();
        }

        private String nextHello(List<Long> before) {
            List<Long> now = hellos();
            if (now.size() == before.size()) {
                return "";
            }
            assertThat(now).hasSize(before.size() + 1);
            long last = before.isEmpty() ? 0 : before.getLast();
            assertThat(now.getLast()).isBetween(last, last + 1);
            return now.getLast() == last ? "same" : "next";
        }

        private DelegateResponse.Builder admission(boolean admitted) {
            return response("").setAdmission(AdmissionDecision.newBuilder().setAdmitted(admitted)
                    .setSessionId(admitted ? uuid("session " + frames) : "").setReason(admitted ? "" : "not today"));
        }

        private DelegateResponse.Builder offer(int attempt) {
            return response(TASK).setOffer(TaskOffer.newBuilder().setAttempt(attempt)
                    .setSpec(DelegationFixtures.spec("tests")).setLeaseDuration(Durations.fromHours(1))
                    .setExpiresAt(Timestamps.add(now(), Durations.fromHours(1))));
        }

        private DelegateResponse.Builder response(String task) {
            return DelegateResponse.newBuilder().setFrameId(uuid("frame " + ++frames)).setTaskId(task)
                    .setSeq(frames).setSentAt(now());
        }

        /** The time by the clock of the coordinator. */
        private Timestamp now() {
            return Timestamps.add(start, later);
        }

        @Override
        public void close() {
            worker.close();
            tasks.finish(TASK, 1, null);
            tasks.finish(TASK, 2, null);
            tasks.finish(uuid("A"), 1, null);
            tasks.finish(uuid("B"), 1, null);
            network.close();
        }
    }

    /** The coordinator's side of a stream. The network already knows what the client sends. */
    private record Listener(Runnable onEnd) implements StreamObserver<DelegateRequest> {
        @Override
        public void onNext(DelegateRequest frame) {
        }

        @Override
        public void onError(Throwable failure) {
        }

        @Override
        public void onCompleted() {
            onEnd.run();
        }
    }

    /** The condition can be true for a moment only, so it is not asked again. */
    private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("still not true").isLessThan(deadline);
            Thread.sleep(1);
        }
    }
}
