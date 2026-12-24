package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.WorkerNetwork.Transport;
import ai.protomolt.proto.delegation.v1.AdmissionDecision;
import ai.protomolt.proto.delegation.v1.Cancellation;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.LeaseExpired;
import ai.protomolt.proto.delegation.v1.LeaseRenewal;
import ai.protomolt.proto.delegation.v1.RevisionRequested;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskOffer;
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

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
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
        BAD_FRAME(Source.COORDINATOR), LOST(Source.COORDINATOR), HELLO_NUMBER_USED(Source.COORDINATOR),
        END(Source.COORDINATOR);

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
     *   <li>Later: what the client sends once the worker is admitted. "Over" says that the attempt
     *       has ended. Everywhere else its result still arrives after that, once.</li>
     * </ul>
     */
    private static final String TABLE = """
            Event                 | States               | At once         | Afterwards     | Next hello | Later
            START                 | NO_STREAM            | HELLO           | hello sent     | next       |
            START                 | REFUSED, ENDED       | HELLO           | hello sent     | next       |
            START                 | HELLO_SENT, ADMITTED | already started |                |            |
            START                 | CLOSED               | is closed       |                |            |
            START_WITHOUT_A_HELLO | NO_STREAM            | no hello        |                | next       |
            START_WITHOUT_A_HELLO | HELLO_SENT, ADMITTED | no hello        |                |            |
            START_WITHOUT_A_HELLO | REFUSED, ENDED       | no hello        |                | next       |
            START_WITHOUT_A_HELLO | CLOSED               | no hello        |                |            |
            CLOSE                 | NO_STREAM            |                 | closed         |            |
            CLOSE                 | REFUSED              |                 | closed         |            | over
            CLOSE                 | ENDED                |                 | closed, failed |            | over
            CLOSE                 | HELLO_SENT, ADMITTED | END             | closed         |            | over
            CLOSE                 | CLOSED               |                 |                |            |
            MESSAGE               | NO_STREAM            | not started     |                | next       |
            MESSAGE               | HELLO_SENT           | not admitted    |                |            |
            MESSAGE               | ADMITTED             | TASK_MESSAGE    |                |            |
            MESSAGE               | REFUSED, ENDED       | terminated      |                | next       |
            MESSAGE               | CLOSED               |                 |                |            |
            PROGRESS              | HELLO_SENT           |                 |                |            | PROGRESS
            PROGRESS              | ADMITTED             | PROGRESS        |                |            |
            PROGRESS              | REFUSED, ENDED       |                 |                | next       | PROGRESS
            PROGRESS              | CLOSED               |                 |                |            |
            CHECKPOINT            | HELLO_SENT           |                 |                |            | CHECKPOINT
            CHECKPOINT            | ADMITTED             | CHECKPOINT      |                |            |
            CHECKPOINT            | REFUSED, ENDED       |                 |                | next       | CHECKPOINT
            CHECKPOINT            | CLOSED               |                 |                |            |
            HEARTBEAT             | HELLO_SENT           |                 |                |            | HEARTBEAT
            HEARTBEAT             | ADMITTED             | HEARTBEAT       |                |            |
            HEARTBEAT             | REFUSED, ENDED       |                 |                | next       | HEARTBEAT
            HEARTBEAT             | CLOSED               |                 |                |            |
            RESULT                | HELLO_SENT           |                 |                |            | COMPLETION
            RESULT                | ADMITTED             | COMPLETION      |                |            |
            RESULT                | REFUSED, ENDED       |                 |                | next       | COMPLETION
            RESULT                | CLOSED               |                 |                |            |
            FAILURE               | HELLO_SENT           |                 |                |            | FAILED
            FAILURE               | ADMITTED             | FAILED          |                |            |
            FAILURE               | REFUSED, ENDED       |                 |                | next       | FAILED
            FAILURE               | CLOSED               |                 |                |            |
            ADMISSION             | HELLO_SENT           |                 | admitted       |            |
            ADMISSION             | ADMITTED, CLOSED     |                 |                |            |
            ADMISSION             | REFUSED              |                 |                | next       |
            REFUSAL               | HELLO_SENT, ADMITTED | END             | down           | next       |
            REFUSAL               | REFUSED              |                 |                | next       |
            REFUSAL               | CLOSED               |                 |                |            |
            CANCELLATION          | HELLO_SENT           | ERROR           | down, failed   | same       | over
            CANCELLATION          | ADMITTED             | CANCELLED       |                |            | over
            CANCELLATION          | REFUSED              |                 |                | next       |
            CANCELLATION          | CLOSED               |                 |                |            |
            EXPIRY                | HELLO_SENT, ADMITTED |                 |                |            | over
            EXPIRY                | REFUSED              |                 |                | next       |
            EXPIRY                | CLOSED               |                 |                |            |
            NEXT_OFFER            | HELLO_SENT           | ERROR           | down, failed   | same       |
            NEXT_OFFER            | ADMITTED             | ACCEPT          |                |            | over
            NEXT_OFFER            | REFUSED              |                 |                | next       |
            NEXT_OFFER            | CLOSED               |                 |                |            |
            SAME_OFFER            | HELLO_SENT           | ERROR           | down, failed   | same       |
            SAME_OFFER            | ADMITTED             | ERROR           | down, failed   | next       |
            SAME_OFFER            | REFUSED              |                 |                | next       |
            SAME_OFFER            | CLOSED               |                 |                |            |
            BAD_FRAME             | HELLO_SENT           | ERROR           | down, failed   | same       |
            BAD_FRAME             | ADMITTED             | ERROR           | down, failed   | next       |
            BAD_FRAME             | REFUSED              |                 |                | next       |
            BAD_FRAME             | CLOSED               |                 |                |            |
            LOST                  | HELLO_SENT           |                 | down, failed   | same       |
            LOST                  | ADMITTED, REFUSED    |                 | down, failed   | next       |
            LOST                  | CLOSED               |                 | closed, failed |            |
            HELLO_NUMBER_USED     | HELLO_SENT           |                 | down, failed   | next       |
            HELLO_NUMBER_USED     | ADMITTED, REFUSED    |                 | down, failed   | next       |
            HELLO_NUMBER_USED     | CLOSED               |                 | closed, failed |            |
            END                   | HELLO_SENT           |                 | down           | same       |
            END                   | ADMITTED, REFUSED    |                 | down           | next       |
            END                   | CLOSED               |                 |                |            |
            """;

    @ParameterizedTest
    @CsvSource(delimiter = '|', useHeadersInDisplayName = true, emptyValue = "", textBlock = TABLE)
    void whatAnEventDoesDependsOnTheState(
            Event event, String states, String atOnce, String afterwards, String nextHello, String later)
            throws Exception {
        for (State state : states(states)) {
            for (Transport transport : Transport.values()) {
                try (Script script = new Script(transport)) {
                    script.reach(state);
                    String before = script.state();
                    assertThat(script.outcome(event)).as("%s, %s", state, transport).isEqualTo(new Outcome(
                            text(atOnce), afterwards == null ? before : afterwards, text(nextHello), text(later)));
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

    private record Outcome(String atOnce, String afterwards, String nextHello, String later) {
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
            network = new WorkerNetwork(transport, responses -> {
                opened.add(responses);
                return new Listener(() -> onEnd.run());
            });
            worker = new DelegationWorker(network.stub(), tasks);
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
            if (!closed && !worker.awaitAdmission(Duration.ZERO)) {
                say(admission(true));
            }
            List<String> later = since(back);
            if (tasks.hasRun(TASK, 1)) {
                tasks.finish(TASK, 1, null);
                assertThat(tasks.running(TASK, 1).thread().join(PATIENCE)).as("the task thread ends").isTrue();
                later = new ArrayList<>(since(back));
                if (event != Event.RESULT && event != Event.FAILURE && !later.remove("COMPLETION") && active) {
                    later.add("over");
                }
            }
            return new Outcome(atOnce, afterwards, nextHello(hellos), String.join(", ", later));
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
                case HELLO_NUMBER_USED -> ends(() -> coordinator.onError(Status.INVALID_ARGUMENT.asRuntimeException()));
                case END -> ends(coordinator::onCompleted);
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
            return List.copyOf(network.trace.subList(position, network.trace.size()));
        }

        private List<Long> hellos() {
            return network.connections.stream().flatMap(connection -> connection.handedOver.stream())
                    .filter(DelegateRequest::hasHello).map(DelegateRequest::getSeq).toList();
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
