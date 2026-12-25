package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.WorkerNetwork.Transport;
import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Phase;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.v1.AdmissionDecision;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateRequest.PayloadCase;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.OpenTask;
import ai.protomolt.proto.delegation.v1.TaskMessage;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import com.google.protobuf.util.Timestamps;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The coordinator tells a worker the numbers of its next frames, so nobody has to try them out. */
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
class DelegationWorkerNextNumberTest {

    private static final Duration PATIENCE = Duration.ofSeconds(20);
    private static final Duration LEASE = Duration.ofHours(1);

    private final InMemoryTranscriptRepository stored = new InMemoryTranscriptRepository();
    private final List<AutoCloseable> open = new ArrayList<>();
    private volatile InProcessDelegationCoordinator coordinator = coordinator();
    private WorkerNetwork network;

    private InProcessDelegationCoordinator coordinator() {
        var created = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), Clock.systemUTC(), stored);
        open.addFirst(created);
        return created;
    }

    private void connect(Transport transport) throws Exception {
        network = new WorkerNetwork(transport, responses -> coordinator.delegate(responses));
        open.addFirst(network);
    }

    /** One program: a client, and what it runs. */
    private final class Program implements AutoCloseable {
        private final ControlledTasks tasks = new ControlledTasks();
        private final DelegationWorker worker = new DelegationWorker(network.stub(), tasks);

        Program() {
            open.addFirst(this);
        }

        boolean starts() throws InterruptedException {
            worker.start();
            return worker.awaitAdmission(PATIENCE);
        }

        WorkerNetwork.Connection admitted() throws InterruptedException {
            assertThat(starts()).isTrue();
            return network.connections.getLast();
        }

        void takes(String task) throws Exception {
            coordinator.offer(WORKER, task, DelegationFixtures.spec("tests"), LEASE);
            tasks.running(task, 1);
            awaitTrue(() -> phase(task) == Phase.LEASED);
        }

        void says(String text) {
            worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, text, "", List.of());
        }

        /** Sends one report or message whose text can be found again. */
        void sends(PayloadCase kind, String text) throws Exception {
            switch (kind) {
                case PROGRESS -> tasks.running(TASK, 1).events().progress(text);
                case CHECKPOINT -> tasks.running(TASK, 1).events().checkpoint(Checkpoint.newBuilder()
                        .setAttempt(1).setCheckpointSeq(1).setResumeToken(text).build());
                default -> says(text);
            }
        }

        /** Breaks the connection, as when the program ends without a word, and waits until both sides know. */
        void loses(WorkerNetwork.Connection connection) throws InterruptedException {
            connection.drop(Status.UNAVAILABLE);
            awaitTrue(() -> !worker.streamOpen() && coordinator.workers().stream().noneMatch(
                    InProcessDelegationCoordinator.WorkerView::connected));
        }

        @Override
        public void close() {
            worker.close();
        }
    }

    @AfterEach
    void stop() throws Exception {
        for (AutoCloseable each : open) {
            each.close();
        }
    }

    /** Before, that took one {@code start()} for each hello. */
    @ParameterizedTest
    @EnumSource
    void aNewProgramGetsInAtOnceHoweverManyHellosAreRecorded(Transport transport) throws Exception {
        connect(transport);
        recordHellos(300);
        Program program = new Program();
        long begin = System.nanoTime();

        assertThat(program.starts()).isTrue();

        System.out.println("a new program got in behind 300 hellos after "
                + Duration.ofNanos(System.nanoTime() - begin).toMillis() + " ms, " + transport);
        assertThat(network.connections).as("the refused one and the next one").hasSize(2);
        assertThat(program.worker.streamFailure()).isEmpty();
        assertThat(hellos()).containsExactlyElementsOf(LongStream.rangeClosed(1, 301).boxed().toList());
        program.takes(TASK);
    }

    /** The coordinator may have been restarted too. Its transcript is all that it needs. */
    @ParameterizedTest
    @EnumSource
    void aRestartedCoordinatorLetsANewProgramInAtOnce(Transport transport) throws Exception {
        connect(transport);
        recordHellos(20);
        coordinator = coordinator();
        Program program = new Program();

        assertThat(program.starts()).isTrue();

        assertThat(network.connections).hasSize(2);
        program.takes(TASK);
        program.tasks.finish(TASK, 1, null);
        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);
    }

    /**
     * The result of the earlier program is gone with its memory. The new one learns the number of its
     * next message, and it gets the task as a new attempt when the lease has ended.
     */
    @ParameterizedTest
    @EnumSource
    void aNewProgramGoesOnWhereTheEarlierOneEnded(Transport transport) throws Exception {
        connect(transport);
        Program earlier = new Program();
        var connection = earlier.admitted();
        earlier.takes(TASK);
        earlier.says("one");
        earlier.says("two");
        awaitTrue(() -> messages().size() == 2);
        connection.losesFrames = true;
        earlier.tasks.finish(TASK, 1, null);
        awaitTrue(() -> connection.handedOver.stream().anyMatch(DelegateRequest::hasCompletion));
        earlier.loses(connection);
        earlier.close();

        Program next = new Program();
        var again = next.admitted();
        next.says("three");
        awaitTrue(() -> messages().size() == 3);
        assertThat(messages()).containsExactly("one", "two", "three");
        assertThat(phase(TASK)).as("nobody has seen the result").isEqualTo(Phase.LEASED);

        coordinator.cancel(TASK, "the lease has ended");
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        next.tasks.running(TASK, 2);
        next.tasks.finish(TASK, 2, null);
        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);
        assertThat(network.connections.getLast()).isSameAs(again);
        assertClean();
    }

    /** The review of a result goes on while its program is gone. The next program cannot revise it. */
    @ParameterizedTest
    @EnumSource
    void aRevisionOfAnEarlierProgramsResultLeavesTheNewOneAlone(Transport transport) throws Exception {
        connect(transport);
        Program earlier = new Program();
        var connection = earlier.admitted();
        earlier.takes(TASK);
        earlier.tasks.finish(TASK, 1, null);
        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);
        earlier.loses(connection);
        earlier.close();
        Program next = new Program();
        var again = next.admitted();
        String other = uuid("other");
        next.takes(other);

        coordinator.review(TASK, 1, 1, CandidateReviewer.ReviewDecision.revise("more tests", List.of()));
        next.tasks.finish(other, 1, null);

        awaitTrue(() -> phase(other) == Phase.CANDIDATE);
        assertThat(network.connections.getLast()).isSameAs(again);
        assertThat(next.worker.streamOpen()).isTrue();
    }

    /** Nobody sends the cancellation to the worker later, but its task is not among the open ones. */
    @ParameterizedTest
    @EnumSource
    void aWorkerLearnsThatATaskWasCancelledWhileItWasAway(Transport transport) throws Exception {
        connect(transport);
        Program program = new Program();
        var connection = program.admitted();
        program.takes(TASK);
        String other = uuid("other");
        program.takes(other);
        program.loses(connection);
        coordinator.cancel(TASK, "not needed");
        program.tasks.running(TASK, 1).events().progress("waits");

        program.admitted();

        awaitTrue(() -> program.tasks.running(TASK, 1).events().cancelled());
        assertThat(program.tasks.running(other, 1).events().cancelled()).isFalse();
        program.tasks.finish(TASK, 1, null);
        program.tasks.finish(other, 1, null);
        awaitTrue(() -> phase(other) == Phase.CANDIDATE);
        assertThat(network.connections).as("no frame about the cancelled task ends the new one").hasSize(2);
        assertThat(program.worker.streamOpen()).isTrue();
        assertClean();
    }

    /** More was lost than the client keeps. What came later used to be refused then. */
    @ParameterizedTest
    @CsvSource({"DIRECT, PROGRESS", "DIRECT, CHECKPOINT", "DIRECT, TASK_MESSAGE",
        "ASYNCHRONOUS, PROGRESS", "ASYNCHRONOUS, CHECKPOINT", "ASYNCHRONOUS, TASK_MESSAGE"})
    void framesThatAreGoneLeaveNoGap(Transport transport, PayloadCase kind) throws Exception {
        connect(transport);
        Program program = new Program();
        var connection = program.admitted();
        program.takes(TASK);
        connection.losesFrames = true;
        for (int i = 0; i < 1_010; i++) {
            program.sends(kind, "step " + i);
        }
        program.loses(connection);

        program.admitted();
        program.sends(kind, "the last step");
        awaitTrue(() -> texts(kind).contains("the last step"));
        program.tasks.finish(TASK, 1, null);

        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);
        assertThat(network.connections).hasSize(2);
        assertThat(texts(kind)).endsWith("step 1009", "the last step").hasSizeBetween(990, 1_010);
        assertClean();
    }

    /**
     * The messages of a task are counted over all its attempts. An attempt that ended before the
     * admission is not among the open ones, so the next offer says how many there were.
     */
    @ParameterizedTest
    @CsvSource({"DIRECT, false", "DIRECT, true", "ASYNCHRONOUS, false", "ASYNCHRONOUS, true"})
    void theFirstMessageAboutALaterAttemptArrives(Transport transport, boolean sameProgram) throws Exception {
        connect(transport);
        Program earlier = new Program();
        var connection = earlier.admitted();
        earlier.takes(TASK);
        earlier.says("one");
        earlier.says("two");
        awaitTrue(() -> messages().size() == 2);
        earlier.loses(connection);
        coordinator.cancel(TASK, "the lease has ended");

        Program next = sameProgram ? earlier : new Program();
        var again = next.admitted();
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        next.tasks.running(TASK, 2);
        next.says("three");
        next.says("four");

        awaitTrue(() -> messages().size() == 4);
        assertThat(messages()).containsExactly("one", "two", "three", "four");
        assertThat(network.connections.getLast()).isSameAs(again);
        assertThat(next.worker.streamOpen()).isTrue();
        assertThat(coordinator.transcript().getEntriesList()).as("only the worker gets the numbers")
                .noneMatch(entry -> entry.getCoordinatorFrame().hasOpenTask());
        assertClean();
    }

    /** What is under way does not count for the coordinator yet, but it does for the client. */
    @ParameterizedTest
    @EnumSource
    void anOfferDoesNotTakeNumbersBack(Transport transport) throws Exception {
        connect(transport);
        Program program = new Program();
        var connection = program.admitted();
        program.takes(TASK);
        connection.losesFrames = true;
        program.says("one");
        program.says("two");
        coordinator.cancel(TASK, "once more");
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        program.tasks.running(TASK, 2);
        program.says("three");
        awaitTrue(() -> connection.handedOver.stream().filter(DelegateRequest::hasTaskMessage).count() == 3);
        assertThat(connection.handedOver.stream().filter(DelegateRequest::hasTaskMessage).map(DelegateRequest::getSeq))
                .containsExactly(1L, 2L, 3L);
        program.loses(connection);

        program.admitted();

        awaitTrue(() -> messages().size() == 3);
        assertThat(messages()).containsExactly("one", "two", "three");
        assertClean();
    }

    /** What becomes of a result while the worker is away. */
    private enum Result {
        WAITS, CANNOT_BE_SENT, SENT_AND_LOST
    }

    /**
     * The work of an attempt is lost with it, so somebody has to be able to see which one that was. A
     * result that went out may have arrived, and then nothing is lost.
     */
    @ParameterizedTest
    @CsvSource({"DIRECT, WAITS, false", "DIRECT, WAITS, true", "DIRECT, CANNOT_BE_SENT, false",
        "DIRECT, CANNOT_BE_SENT, true", "DIRECT, SENT_AND_LOST, false", "DIRECT, SENT_AND_LOST, true",
        "ASYNCHRONOUS, WAITS, false", "ASYNCHRONOUS, WAITS, true", "ASYNCHRONOUS, CANNOT_BE_SENT, false",
        "ASYNCHRONOUS, CANNOT_BE_SENT, true", "ASYNCHRONOUS, SENT_AND_LOST, false", "ASYNCHRONOUS, SENT_AND_LOST, true"})
    void aResultThatComesTooLateIsInTheLog(Transport transport, Result result, boolean fails) throws Exception {
        connect(transport);
        Program program = new Program();
        var connection = program.admitted();
        program.takes(TASK);
        String other = uuid("other");
        program.takes(other);
        Exception failure = fails ? new IllegalStateException("broken") : null;
        connection.losesFrames = true;
        if (result == Result.CANNOT_BE_SENT) {
            network.unsendable = frame -> frame.hasCompletion() || frame.hasFailed();
            program.tasks.finish(TASK, 1, failure);
            awaitTrue(() -> !program.worker.streamOpen());
            network.unsendable = frame -> false;
        } else if (result == Result.SENT_AND_LOST) {
            program.tasks.finish(TASK, 1, failure);
            awaitTrue(() -> connection.handedOver.stream().anyMatch(
                    frame -> frame.hasCompletion() || frame.hasFailed()));
        }
        program.loses(connection);
        if (result == Result.WAITS) {
            program.tasks.finish(TASK, 1, failure);
        }
        coordinator.cancel(TASK, "not needed");

        try (var log = new CoordinatorLeaseFixture.CoordinatorWarnings(DelegationWorker.class)) {
            program.admitted();
            program.tasks.finish(other, 1, null);
            awaitTrue(() -> phase(other) == Phase.CANDIDATE);
            if (result == Result.SENT_AND_LOST) {
                assertThat(log.messages).singleElement().asString().startsWith("1 attempt(s) ended")
                        .contains("does not know whether").endsWith("attempt 1 of task " + TASK);
                assertThat(log.levels).containsExactly(Level.INFO);
            } else {
                assertThat(log.messages).singleElement().asString()
                        .startsWith("attempt 1 of task " + TASK + " is given up");
                assertThat(log.levels).containsExactly(Level.WARNING);
            }
        }
        assertThat(network.connections).as("nothing about it ends the new one").hasSize(2);
        assertThat(program.worker.streamOpen()).isTrue();
        assertClean();
    }

    /** The client is not told that a failure was recorded, but it must not call that a loss. */
    @ParameterizedTest
    @EnumSource
    void resultsThatHaveArrivedAreNotCalledLost(Transport transport) throws Exception {
        connect(transport);
        Program program = new Program();
        var connection = program.admitted();
        List<String> failed = IntStream.range(0, 40).mapToObj(i -> uuid("fails " + i)).toList();
        String accepted = uuid("accepted");
        program.takes(accepted);
        program.tasks.finish(accepted, 1, null);
        awaitTrue(() -> phase(accepted) == Phase.CANDIDATE);
        for (String task : failed) {
            program.takes(task);
            program.tasks.finish(task, 1, new IllegalStateException("broken"));
            awaitTrue(() -> phase(task) == Phase.FAILED);
        }
        program.loses(connection);
        coordinator.review(accepted, 1, 1, CandidateReviewer.ReviewDecision.accept("good"));

        try (var log = new CoordinatorLeaseFixture.CoordinatorWarnings(DelegationWorker.class)) {
            program.admitted();
            assertThat(log.levels).as("one line for all").containsExactly(Level.INFO);
            assertThat(log.messages).singleElement().asString().startsWith("41 attempt(s) ended")
                    .contains(accepted).contains(failed).doesNotContain("given up", "lost");
        }
    }

    /** The client refuses a frame of more than 1 MiB, so an offer that is almost as large goes without numbers. */
    @Test
    void anOfferThatTheNumbersWouldMakeTooLargeGoesWithoutThem() {
        Answers answers = new Answers();
        coordinator.delegate(answers).onNext(hello(1));
        TaskSpec.Builder spec = DelegationFixtures.spec("tests").toBuilder().setObjective("x".repeat(1_000))
                .clearConstraints().clearAllowedScope()
                .addAllConstraints(Collections.nCopies(255, "\u00e9".repeat(2_000)))
                .addAllAllowedScope(Collections.nCopies(40, "y".repeat(512)));
        coordinator.offer(WORKER, uuid("smaller"), spec.build(), LEASE);
        DelegateResponse smaller = answers.frames.getLast();
        assertThat(smaller.hasOpenTask()).isTrue();
        // The times in the frame can take some bytes more or less. The numbers take about 50.
        int room = DelegationValidation.MAX_FRAME_BYTES - 20
                - smaller.toBuilder().clearOpenTask().build().getSerializedSize();
        assertThat(room).isBetween(0, 15_000);

        coordinator.offer(WORKER, TASK, spec.setObjective("x".repeat(1_000 + room)).build(), LEASE);

        DelegateResponse offer = answers.frames.getLast();
        assertThat(offer.getTaskId()).isEqualTo(TASK);
        assertThat(offer.getSerializedSize()).isBetween(
                DelegationValidation.MAX_FRAME_BYTES - 40, DelegationValidation.MAX_FRAME_BYTES);
        assertThat(offer.hasOpenTask()).isFalse();
        DelegationValidation.validate(offer);
    }

    /** The task is open, but not this attempt of it. */
    @ParameterizedTest
    @EnumSource
    void anEarlierAttemptOfAnOpenTaskIsOver(Transport transport) throws Exception {
        connect(transport);
        Program first = new Program();
        var connection = first.admitted();
        first.takes(TASK);
        first.loses(connection);
        Program second = new Program();
        connection = second.admitted();
        coordinator.cancel(TASK, "once more");
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        second.tasks.running(TASK, 2);
        awaitTrue(() -> phase(TASK) == Phase.LEASED);
        second.loses(connection);

        first.admitted();

        awaitTrue(() -> first.tasks.running(TASK, 1).events().cancelled());
        assertThat(first.worker.streamOpen()).isTrue();
        assertThat(phase(TASK)).isEqualTo(Phase.LEASED);
    }

    /** A worker hears of its own open tasks, with their current attempts, and of nobody else's. */
    @Test
    void anAdmissionNamesTheOpenTasksOfItsWorkerOnly() {
        Answers other = new Answers();
        coordinator.delegate(other).onNext(hello(1, "agent-other"));
        Answers own = new Answers();
        StreamObserver<DelegateRequest> stream = coordinator.delegate(own);
        stream.onNext(hello(1));
        for (String task : List.of("kept", "ended", "moved", "again")) {
            coordinator.offer(WORKER, uuid(task), DelegationFixtures.spec("tests"), LEASE);
        }
        coordinator.offer("agent-other", uuid("of the other"), DelegationFixtures.spec("tests"), LEASE);
        for (String task : List.of("ended", "moved", "again")) {
            coordinator.cancel(uuid(task), "not needed");
        }
        coordinator.offer("agent-other", uuid("moved"), DelegationFixtures.spec("tests"), LEASE);
        coordinator.offer(WORKER, uuid("again"), DelegationFixtures.spec("tests"), LEASE);
        stream.onCompleted();

        Answers back = new Answers();
        coordinator.delegate(back).onNext(hello(2));

        assertThat(back.frames.getFirst().getAdmission().getResumption().getOpenTasksList()).containsExactlyInAnyOrder(
                OpenTask.newBuilder().setTaskId(uuid("kept")).setAttempt(1).setNextSeq(1).setNextMessageSeq(1)
                        .setNextProgressSeq(1).setNextCheckpointSeq(1).build(),
                OpenTask.newBuilder().setTaskId(uuid("again")).setAttempt(2).setNextSeq(1).setNextMessageSeq(1)
                        .setNextProgressSeq(1).setNextCheckpointSeq(1).build());
    }

    /** A part of them would tell the worker that the others are over. */
    @ParameterizedTest
    @CsvSource({"4096, 4096", "4097, 0"})
    void anAdmissionNamesAllOpenTasksOrNone(int open, int named) {
        recordHellos(1);
        Answers answers = new Answers();
        StreamObserver<DelegateRequest> stream = coordinator.delegate(answers);
        stream.onNext(hello(2));
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        stream.onCompleted();
        Transcript.Builder many = coordinator.transcript().toBuilder();
        TranscriptEntry offer = many.getEntries(many.getEntriesCount() - 1);
        for (int i = 1; i < open; i++) {
            many.addEntries(offer.toBuilder().setCoordinatorFrame(offer.getCoordinatorFrame().toBuilder()
                    .setFrameId(uuid("frame " + i)).setTaskId(uuid("task " + i))));
        }
        stored.save(many.build());
        coordinator = coordinator();

        Answers back = new Answers();
        coordinator.delegate(back).onNext(hello(3));

        AdmissionDecision admission = back.frames.getFirst().getAdmission();
        assertThat(admission.getAdmitted()).isTrue();
        assertThat(admission.hasResumption()).isEqualTo(named > 0);
        assertThat(admission.getResumption().getOpenTasksCount()).isEqualTo(named);
    }

    /** The numbers come with an offer, and they are about nothing else than its attempt. */
    @ParameterizedTest
    @CsvSource({"task-1, 1, 1, ''", "task-2, 1, 1, the attempt that the frame offers",
        "task-1, 2, 1, the attempt that the frame offers", "task-1, 1, 0, the next numbers"})
    void theNumbersOfAnOfferAreAboutItsAttempt(String task, int attempt, long message, String problem) {
        Answers answers = new Answers();
        coordinator.delegate(answers).onNext(hello(1));
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        DelegateResponse.Builder offer = answers.frames.getLast().toBuilder();
        offer.getOpenTaskBuilder().setTaskId(uuid(task)).setAttempt(attempt).setNextMessageSeq(message);

        if (problem.isEmpty()) {
            assertThat(answers.frames.getLast()).isEqualTo(offer.build());
            DelegationValidation.validate(offer.build());
        } else {
            assertThatThrownBy(() -> DelegationValidation.validate(offer.build()))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(problem);
        }
    }

    /** A frame that may be the bad one is still that with another number. */
    @Test
    void aFrameKeepsItsMarksWithANewNumber() {
        KeptFrames kept = new KeptFrames();
        KeptFrames.Sent marked = new KeptFrames.Sent(TASK, DelegateRequest.newBuilder().setTaskId(TASK).setSeq(7)
                .setTaskMessage(TaskMessage.getDefaultInstance()).build());
        marked.suspect = true;
        marked.left = true;
        kept.add(marked);

        OpenTask next = kept.renumber(OpenTask.newBuilder().setTaskId(TASK).setNextMessageSeq(3).build());

        assertThat(next.getNextMessageSeq()).isEqualTo(4);
        assertThat(kept.oldest().frame.getSeq()).isEqualTo(3);
        assertThat(kept.oldest().suspect).isTrue();
        assertThat(kept.oldest().left).isTrue();
        assertThat(kept.oldest().sender).isEqualTo(TASK);
    }

    /**
     * Two programs that both run would take the worker over from each other for ever. So a new one is
     * not told the number while the other one is connected, and both can finish their work.
     */
    @ParameterizedTest
    @EnumSource
    void aConnectedProgramIsNotPushedOutAtOnce(Transport transport) throws Exception {
        connect(transport);
        recordHellos(20);
        Program first = new Program();
        var connection = first.admitted();
        first.takes(TASK);
        Program second = new Program();

        for (int start = 0; start < 5; start++) {
            assertThat(second.starts()).isFalse();
            assertThat(second.worker.streamFailure()).hasValueSatisfying(failure -> assertThat(failure)
                    .hasMessageStartingWith("INVALID_ARGUMENT").hasMessageContaining("still connected"));
        }
        assertThat(first.worker.streamOpen()).isTrue();
        first.tasks.finish(TASK, 1, null);
        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);

        first.loses(connection);
        assertThat(second.starts()).as("as soon as the first one is gone").isTrue();
        assertThat(hellos()).hasSize(22);
        assertClean();
    }

    /** Counting up still gets a program in, as before. The one that is pushed out loses nothing. */
    @ParameterizedTest
    @EnumSource
    void aProgramThatIsPushedOutStillHandsItsResultIn(Transport transport) throws Exception {
        connect(transport);
        Program first = new Program();
        first.admitted();
        first.takes(TASK);
        Program second = new Program();
        assertThat(second.starts()).isFalse();
        second.admitted();
        String other = uuid("other");
        second.takes(other);

        first.tasks.finish(TASK, 1, null);
        awaitTrue(() -> !first.worker.streamOpen());
        while (!first.starts()) {
            assertThat(network.connections).hasSizeLessThan(10);
        }
        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);

        second.tasks.finish(other, 1, null);
        awaitTrue(() -> !second.worker.streamOpen());
        while (!second.starts()) {
            assertThat(network.connections).hasSizeLessThan(10);
        }
        awaitTrue(() -> phase(other) == Phase.CANDIDATE);
        assertClean();
    }

    /** A coordinator of an earlier version says nothing, so the client counts up as before. */
    @ParameterizedTest
    @EnumSource
    void withAnOlderCoordinatorANewProgramCountsUp(Transport transport) throws Exception {
        connect(transport);
        network.olderCoordinator = true;
        recordHellos(3);
        Program program = new Program();

        for (int start = 0; start < 3; start++) {
            assertThat(program.starts()).isFalse();
        }
        assertThat(program.starts()).isTrue();
        assertThat(network.connections).hasSize(4);
        program.takes(TASK);
        program.tasks.finish(TASK, 1, null);
        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);
    }

    /** What a client of an earlier version reads is what it was, and the store holds nothing new. */
    @Test
    void anOlderClientSeesTheSameAnswersAndTheStoreHoldsNothingNew() {
        recordHellos(2);
        Answers refused = new Answers();
        coordinator.delegate(refused).onNext(hello(1));
        assertThat(Status.fromThrowable(refused.failure).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(Status.fromThrowable(refused.failure).getDescription())
                .startsWith("frame seq 1 rewinds the scope's next expected seq 3");
        Answers ahead = new Answers();
        coordinator.delegate(ahead).onNext(hello(7));
        assertThat(Status.fromThrowable(ahead.failure).getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);

        Answers admitted = new Answers();
        coordinator.delegate(admitted).onNext(hello(3));
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);

        DelegateResponse answer = admitted.frames.getFirst();
        DelegateResponse kept = coordinator.transcript().getEntriesList().stream()
                .filter(entry -> entry.getCoordinatorFrame().getFrameId().equals(answer.getFrameId()))
                .map(TranscriptEntry::getCoordinatorFrame).findFirst().orElseThrow();
        assertThat(kept.getAdmission().getAllFields().keySet()).extracting("name")
                .containsExactly("admitted", "session_id");
        assertThat(answer.getAdmission().getSessionId()).isEqualTo(kept.getAdmission().getSessionId());
        assertThat(admitted.frames).hasSize(2);
    }

    /** Somebody else can be faster each time. The host decides how often to try again, not the client. */
    @ParameterizedTest
    @EnumSource
    void theClientCorrectsItsNumberOnceForEachStart(Transport transport) throws Exception {
        List<Long> hellos = new CopyOnWriteArrayList<>();
        network = new WorkerNetwork(transport, responses -> new Hellos(hello -> {
            hellos.add(hello.getSeq());
            responses.onError(Status.INVALID_ARGUMENT.asRuntimeException(
                    HelloNumbers.trailers(HelloNumbers.refusal(hello.getSeq() + 10, false))));
        }));
        open.addFirst(network);
        Program program = new Program();

        assertThat(program.starts()).isFalse();
        assertThat(program.starts()).isFalse();

        assertThat(hellos).containsExactly(1L, 11L, 21L, 31L);
        assertThat(program.worker.streamOpen()).isFalse();
    }

    /** Closed while the refusal is under way, the client sends no hello, and leaves no stream open. */
    @ParameterizedTest
    @EnumSource
    void aClosedClientDoesNotComeBackWithTheRightNumber(Transport transport) throws Exception {
        List<Long> hellos = new CopyOnWriteArrayList<>();
        CompletableFuture<StreamObserver<DelegateResponse>> asked = new CompletableFuture<>();
        network = new WorkerNetwork(transport, responses -> new Hellos(hello -> {
            hellos.add(hello.getSeq());
            asked.complete(responses);
        }));
        open.addFirst(network);
        Program program = new Program();
        program.worker.start();
        var responses = asked.get(PATIENCE.toSeconds(), TimeUnit.SECONDS);

        program.worker.close();
        responses.onError(Status.INVALID_ARGUMENT.asRuntimeException(
                HelloNumbers.trailers(HelloNumbers.refusal(5, false))));

        awaitTrue(() -> network.connections.getFirst().downEnded);
        assertThat(network.connections).hasSize(1);
        assertThat(hellos).containsExactly(1L);
    }

    @Test
    void aRefusalThatCannotBeReadSaysNothing() {
        Metadata trailers = new Metadata();
        trailers.put(Metadata.Key.of("ai.protomolt.proto.delegation.v1.HelloRefusal-bin",
                Metadata.BINARY_BYTE_MARSHALLER), new byte[] {(byte) 0xff});
        assertThat(HelloNumbers.refusal(Status.INVALID_ARGUMENT.asRuntimeException(trailers))).isEmpty();
        assertThat(HelloNumbers.refusal(Status.INVALID_ARGUMENT.asRuntimeException())).isEmpty();
        assertThat(HelloNumbers.refusal(new IllegalStateException("broken"))).isEmpty();
    }

    private void recordHellos(int count) {
        for (int seq = 1; seq <= count; seq++) {
            Answers answers = new Answers();
            StreamObserver<DelegateRequest> requests = coordinator.delegate(answers);
            requests.onNext(hello(seq));
            assertThat(answers.frames).hasSize(1);
            requests.onCompleted();
        }
    }

    private static DelegateRequest hello(long seq) {
        return hello(seq, WORKER);
    }

    private static DelegateRequest hello(long seq, String worker) {
        return DelegateRequest.newBuilder().setFrameId(UUID.randomUUID().toString()).setSeq(seq)
                .setSentAt(Timestamps.fromMillis(System.currentTimeMillis()))
                .setHello(new ControlledTasks().hello().toBuilder().setWorkerId(worker)).build();
    }

    private Phase phase(String task) {
        return coordinator.state().tasks().get(task).phase();
    }

    private Stream<DelegateRequest> recorded() {
        return coordinator.transcript().getEntriesList().stream().filter(TranscriptEntry::hasWorkerFrame)
                .map(TranscriptEntry::getWorkerFrame);
    }

    private List<Long> hellos() {
        return recorded().filter(DelegateRequest::hasHello).map(DelegateRequest::getSeq).toList();
    }

    private List<String> messages() {
        return texts(PayloadCase.TASK_MESSAGE);
    }

    private List<String> texts(PayloadCase kind) {
        return recorded().filter(frame -> frame.getPayloadCase() == kind).map(frame -> switch (kind) {
            case PROGRESS -> frame.getProgress().getMessage();
            case CHECKPOINT -> frame.getCheckpoint().getResumeToken();
            default -> frame.getTaskMessage().getText();
        }).toList();
    }

    private void assertClean() {
        assertThat(recorded().map(DelegateRequest::getFrameId)).doesNotHaveDuplicates();
        assertThat(coordinator.state().clean()).isTrue();
    }

    private interface Condition {
        boolean holds() throws Exception;
    }

    private static void awaitTrue(Condition condition) throws InterruptedException {
        BooleanSupplier holds = () -> {
            try {
                return condition.holds();
            } catch (Exception failure) {
                throw new AssertionError(failure);
            }
        };
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (!holds.getAsBoolean()) {
            assertThat(System.nanoTime()).as("still not true").isLessThan(deadline);
            Thread.sleep(2);
        }
    }

    /** A coordinator that only looks at the hello. */
    private record Hellos(Consumer<DelegateRequest> answer) implements StreamObserver<DelegateRequest> {
        @Override
        public void onNext(DelegateRequest hello) {
            answer.accept(hello);
        }

        @Override
        public void onError(Throwable failure) {
        }

        @Override
        public void onCompleted() {
        }
    }

    private static final class Answers implements StreamObserver<DelegateResponse> {
        private final List<DelegateResponse> frames = new ArrayList<>();
        private Throwable failure;

        @Override
        public void onNext(DelegateResponse frame) {
            frames.add(frame);
        }

        @Override
        public void onError(Throwable error) {
            failure = error;
        }

        @Override
        public void onCompleted() {
        }
    }
}
