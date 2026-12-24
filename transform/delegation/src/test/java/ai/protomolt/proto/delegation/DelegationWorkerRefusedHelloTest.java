package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Phase;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.AgentDelegationServiceGrpc;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The worker client can start again after the coordinator refused its hello. */
class DelegationWorkerRefusedHelloTest {

    private static final Duration PATIENCE = Duration.ofSeconds(20);
    private static final WorkerHello HELLO = WorkerHello.newBuilder().setWorkerId(WORKER).setProtocolVersion(1)
            .setProvider("scripted").setModel("deterministic").build();

    /** What goes wrong before the worker has an answer to its hello. */
    private enum Fault {
        NONE(1), POLICY_FAILS(1), POLICY_CANNOT_READ_A_NUMBER(1), POLICY_GIVES_NO_REASON(1), NOT_SAVED(1),
        CONNECTION_LOST_BEFORE_THE_HELLO(1), ENDED_WITHOUT_AN_ANSWER(1),
        SAVED_BUT_REPORTED_AS_FAILED(2), CONNECTION_LOST_BEFORE_THE_ANSWER(2);

        /** The number of starts until the worker is admitted, once nothing goes wrong any more. */
        private final int starts;

        Fault(int starts) {
            this.starts = starts;
        }
    }

    private volatile Fault fault = Fault.NONE;
    /** Why the policy refuses, or empty when it admits. */
    private volatile String refusal = "";
    /** Whether the coordinator learns only after a while that the worker has ended its stream. */
    private volatile boolean slowEnd;
    /** The end of a stream reaches the coordinator only when this is complete. */
    private volatile CompletableFuture<Void> endArrives = CompletableFuture.completedFuture(null);
    /** Carries what the coordinator sends to the client. */
    private volatile Executor downstream = Runnable::run;
    private final ExecutorService network = Executors.newSingleThreadExecutor();
    private volatile boolean taskFails;
    private volatile WorkerRunner.WorkerEvents events;
    private final InMemoryTranscriptRepository stored = new InMemoryTranscriptRepository();
    private final InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
            hello -> decide(), CandidateReviewer.manual(), Clock.systemUTC(), new TranscriptRepository() {
                @Override
                public Optional<Transcript> load() {
                    return stored.load();
                }

                @Override
                public void save(Transcript transcript) {
                    if (fault != Fault.NOT_SAVED) {
                        stored.save(transcript);
                    }
                    if (fault == Fault.NOT_SAVED || fault == Fault.SAVED_BUT_REPORTED_AS_FAILED) {
                        throw new IllegalStateException("the storage is down");
                    }
                }
            });
    private final CountDownLatch finish = new CountDownLatch(1);
    private final List<DelegationWorker> workers = new ArrayList<>();
    /** The coordinator that new connections reach. */
    private volatile InProcessDelegationCoordinator reached = coordinator;
    private volatile Connection connection;
    private ManagedChannel channel;
    private Server server;

    @BeforeEach
    void startServer() throws Exception {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(new AgentDelegationServiceGrpc.AgentDelegationServiceImplBase() {
                    @Override
                    public StreamObserver<DelegateRequest> delegate(StreamObserver<DelegateResponse> responses) {
                        connection = new Connection(responses);
                        connection.requests = reached.delegate(connection.responses);
                        return connection;
                    }
                }).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterEach
    void stop() {
        finish.countDown();
        workers.forEach(DelegationWorker::close);
        channel.shutdownNow();
        server.shutdownNow();
        coordinator.close();
        network.shutdownNow();
    }

    /**
     * The coordinator does not always notice at once that a connection is gone. While it still
     * counts the worker as connected, it does not store the refusal.
     */
    @ParameterizedTest
    @CsvSource({"true, 1", "true, 3", "false, 1", "false, 3"})
    void aWorkerThatWasRefusedWhenItCameBackGetsInOnceThePolicyAgrees(boolean unnoticed, int refusals)
            throws Exception {
        DelegationWorker worker = worker();
        assertThat(admitted(worker)).isTrue();
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), Duration.ofMinutes(5));
        connection.drop(Status.UNAVAILABLE, unnoticed);
        refusal = "one connection per worker";

        for (int attempt = 0; attempt < refusals; attempt++) {
            assertThat(admitted(worker)).isFalse();
            assertThat(worker.streamOpen()).isFalse();
        }

        refusal = "";
        assertThat(admitted(worker)).isTrue();
        assertThat(hellos()).isEqualTo(unnoticed ? List.of(1L, 2L) : List.of(1L, 2L, 3L));
        finish.countDown();
        awaitCandidate();
    }

    /** A new instance does not know how many hellos of its worker are stored, so it counts up. */
    @Test
    void aNewInstanceGetsInAfterItHasCountedUp() throws Exception {
        for (int stored = 0; stored < 3; stored++) {
            DelegationWorker instance = worker();
            for (int attempt = 0; attempt < stored; attempt++) {
                assertThat(admitted(instance)).isFalse();
                assertThat(instance.streamFailure()).hasValueSatisfying(failure ->
                        assertThat(failure).hasMessageContaining("rewinds"));
            }
            assertThat(admitted(instance)).isTrue();
            instance.close();
        }
        assertThat(hellos()).containsExactly(1L, 2L, 3L);
    }

    /**
     * Without an answer the worker does not know whether its hello is stored. It sends the same
     * number again. When that hello is stored after all, it goes on with the next number.
     */
    @ParameterizedTest
    @EnumSource
    void aHelloWithoutAnAnswerDoesNotLockTheWorkerOut(Fault before) throws Exception {
        DelegationWorker worker = worker();
        assertThat(admitted(worker)).isTrue();
        connection.drop(Status.UNAVAILABLE, false);
        if (before != Fault.NONE) {
            fault = before;
            assertThat(admitted(worker)).isFalse();
            fault = Fault.NONE;
            coordinator.reloadFromTranscript();
        }

        for (int start = 1; start < before.starts; start++) {
            assertThat(admitted(worker)).isFalse();
        }
        assertThat(admitted(worker)).isTrue();
        assertThat(hellos()).isEqualTo(before.starts == 1 ? List.of(1L, 2L) : List.of(1L, 2L, 3L));
    }

    /** The coordinator ends its side too, so nothing is left to close. */
    @Test
    void aRefusedWorkerCanBeClosed() throws Exception {
        refusal = "not today";
        DelegationWorker worker = worker();
        assertThat(admitted(worker)).isFalse();
        assertThat(worker.streamOpen()).isFalse();
        assertThat(worker.streamFailure()).isEmpty();

        worker.close();
        assertThat(coordinator.workers()).singleElement().matches(view -> !view.connected());
    }

    /** With a real network, the end of a refused stream arrives some time after the refusal. */
    @Test
    void aRefusedWorkerCanStartAgainAsSoonAsItKnowsTheAnswer() throws Exception {
        slowEnd = true;
        refusal = "not today";
        DelegationWorker worker = worker();
        assertThat(admitted(worker)).isFalse();
        assertThat(worker.streamOpen()).isFalse();

        refusal = "";
        assertThat(admitted(worker)).isTrue();
    }

    /** The same status later on, for example from a proxy, says nothing about the hello. */
    @Test
    void aHelloThatWasAnsweredKeepsItsNumber() throws Exception {
        DelegationWorker worker = worker();
        assertThat(admitted(worker)).isTrue();
        connection.drop(Status.PERMISSION_DENIED, false);

        assertThat(admitted(worker)).isTrue();
        assertThat(hellos()).containsExactly(1L, 2L);
    }

    /**
     * Two coordinators share the transcript, and one of them has not read the last hello yet. The
     * number that the worker sends is right, so it has to send the same one until it gets in.
     */
    @Test
    void aCoordinatorThatIsBehindDoesNotLockTheWorkerOut() throws Exception {
        try (var behind = new InProcessDelegationCoordinator(
                hello -> decide(), CandidateReviewer.manual(), Clock.systemUTC(), stored)) {
            DelegationWorker worker = worker();
            assertThat(admitted(worker)).isTrue();
            connection.drop(Status.UNAVAILABLE, false);

            reached = behind;
            for (int attempt = 0; attempt < 3; attempt++) {
                assertThat(admitted(worker)).isFalse();
                assertThat(worker.streamFailure()).hasValueSatisfying(failure ->
                        assertThat(failure).hasMessageContaining("frame seq 2 skips expected seq 1"));
            }

            reached = coordinator;
            assertThat(admitted(worker)).isTrue();
            connection.drop(Status.UNAVAILABLE, false);
            reached = behind;
            assertThat(admitted(worker)).isFalse();
            behind.reloadFromTranscript();
            assertThat(admitted(worker)).isTrue();
            coordinator.reloadFromTranscript();
            assertThat(hellos()).containsExactly(1L, 2L, 3L);
        }
    }

    /** The task that still runs may report something between the refusal and the end of the stream. */
    @Test
    void aTaskSendsNothingOnAStreamThatWasRefused() throws Exception {
        DelegationWorker worker = worker();
        assertThat(admitted(worker)).isTrue();
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), Duration.ofMinutes(5));
        awaitTrue(() -> events != null);
        events.progress("one");
        connection.drop(Status.UNAVAILABLE, false);
        refusal = "not today";
        endArrives = new CompletableFuture<>();
        worker.start();
        assertThat(worker.awaitAdmission(PATIENCE)).isFalse();
        assertThat(worker.streamOpen()).as("also before the coordinator knows of the end").isFalse();

        events.progress("two");
        assertThat(progress()).containsExactly("one");

        endArrives.complete(null);
        refusal = "";
        assertThat(admitted(worker)).isTrue();
        events.progress("three");
        finish.countDown();
        awaitCandidate();
        assertThat(progress()).containsExactly("one", "two", "three");
    }

    /** With a real network, the answer arrives some time after the hello has been sent. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nothingIsSentBeforeTheHelloIsAnswered(boolean refused) throws Exception {
        DelegationWorker worker = worker();
        assertThat(admitted(worker)).isTrue();
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), Duration.ofMinutes(5));
        awaitTrue(() -> events != null);
        events.progress("one");
        events.checkpoint(checkpoint());
        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "one", "", List.of());
        connection.drop(Status.UNAVAILABLE, false);
        refusal = refused ? "not today" : "";
        CountDownLatch answerArrives = holdBackTheAnswers();
        worker.start();
        assertThat(hellos()).containsExactly(1L, 2L);

        events.progress("not the last one");
        events.progress("while waiting");
        events.checkpoint(checkpoint());
        events.heartbeat("while waiting");
        assertThatThrownBy(() -> worker.sendMessage(
                TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "lost", "", List.of()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("not admitted");
        assertThat(coordinator.transcript().getEntriesList().getLast().getCoordinatorFrame().hasAdmission())
                .as("nothing after the answer to the hello").isTrue();
        assertThat(progress()).containsExactly("one");

        answerArrives.countDown();
        assertThat(worker.awaitAdmission(PATIENCE)).isEqualTo(!refused);
        if (refused) {
            refusal = "";
            assertThat(admitted(worker)).isTrue();
        }
        events.progress("two");
        events.checkpoint(checkpoint());
        events.heartbeat("two");
        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "two", "", List.of());
        finish.countDown();
        awaitCandidate();
        assertThat(progress()).containsExactly("one", "while waiting", "two");
    }

    /** Nobody could send the result of a task again, so it waits for the answer to the hello. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theResultOfATaskWaitsUntilTheHelloIsAnswered(boolean failed) throws Exception {
        taskFails = failed;
        DelegationWorker worker = worker();
        assertThat(admitted(worker)).isTrue();
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), Duration.ofMinutes(5));
        awaitTrue(() -> events != null);
        connection.drop(Status.UNAVAILABLE, false);
        CountDownLatch answerArrives = holdBackTheAnswers();
        worker.start();

        finish.countDown();
        Thread.sleep(300); // Time enough to send the result too early.
        answerArrives.countDown();

        awaitTrue(() -> coordinator.state().tasks().get(TASK).phase() == (failed ? Phase.FAILED : Phase.CANDIDATE));
    }

    private CountDownLatch holdBackTheAnswers() {
        CountDownLatch arrive = new CountDownLatch(1);
        network.execute(() -> CoordinatorLeaseFixture.await(arrive));
        downstream = network;
        return arrive;
    }

    private static Checkpoint checkpoint() {
        return Checkpoint.newBuilder().setAttempt(1).setCheckpointSeq(1).setResumeToken("resume-here").build();
    }

    private AdmissionPolicy.Decision decide() {
        return switch (fault) {
            case POLICY_FAILS -> throw new IllegalStateException("the directory of the policy is down");
            case POLICY_CANNOT_READ_A_NUMBER -> throw new NumberFormatException("the limit of the policy is empty");
            case POLICY_GIVES_NO_REASON -> AdmissionPolicy.Decision.reject("");
            default -> refusal.isEmpty()
                    ? AdmissionPolicy.Decision.admit() : AdmissionPolicy.Decision.reject(refusal);
        };
    }

    private DelegationWorker worker() {
        workers.add(new DelegationWorker(AgentDelegationServiceGrpc.newStub(channel),
                new ScriptedWorkerRunner(HELLO, List.of((task, sink) -> {
                    events = sink;
                    assertThat(finish.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
                    if (taskFails) {
                        throw new IllegalStateException("broken");
                    }
                    return CompletionCandidate.newBuilder().setAttempt(1).setRevision(1).setSummary("done")
                            .addCommits(DelegationFixtures.commit("done"))
                            .addEvidence(DelegationFixtures.evidence("tests")).build();
                }))));
        return workers.getLast();
    }

    private static boolean admitted(DelegationWorker worker) throws InterruptedException {
        worker.start();
        return worker.awaitAdmission(PATIENCE);
    }

    private List<Long> hellos() {
        return coordinator.transcript().getEntriesList().stream()
                .filter(entry -> entry.getWorkerFrame().hasHello())
                .map(entry -> entry.getWorkerFrame().getSeq()).toList();
    }

    private List<String> progress() {
        return coordinator.transcript().getEntriesList().stream()
                .filter(entry -> entry.getWorkerFrame().hasProgress())
                .map(entry -> entry.getWorkerFrame().getProgress().getMessage()).toList();
    }

    private void awaitCandidate() throws InterruptedException {
        awaitTrue(() -> coordinator.state().tasks().get(TASK).phase() == Phase.CANDIDATE);
    }

    private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    /** One connection between the client and the coordinator that can break on the client's side only. */
    private final class Connection implements StreamObserver<DelegateRequest> {
        private final StreamObserver<DelegateResponse> client;
        private final StreamObserver<DelegateResponse> responses = new StreamObserver<>() {
            @Override
            public void onNext(DelegateResponse frame) {
                toClient(() -> client.onNext(frame));
            }

            @Override
            public void onError(Throwable failure) {
                toClient(() -> client.onError(failure));
            }

            @Override
            public void onCompleted() {
                toClient(client::onCompleted);
            }

            private void toClient(Runnable signal) {
                downstream.execute(() -> {
                    if (!dropped) {
                        signal.run();
                    }
                });
            }
        };
        private volatile StreamObserver<DelegateRequest> requests;
        private volatile boolean dropped;

        Connection(StreamObserver<DelegateResponse> client) {
            this.client = client;
        }

        /** Ends the connection for the client. The coordinator does not hear of it if {@code unnoticed}. */
        void drop(Status status, boolean unnoticed) {
            dropped = true;
            if (!unnoticed) {
                requests.onError(status.asRuntimeException());
            }
            client.onError(status.asRuntimeException());
        }

        @Override
        public void onNext(DelegateRequest frame) {
            if (fault == Fault.ENDED_WITHOUT_AN_ANSWER) {
                dropped = true;
                requests.onCompleted();
                client.onCompleted();
                return;
            }
            boolean lost = fault == Fault.CONNECTION_LOST_BEFORE_THE_ANSWER
                    || fault == Fault.CONNECTION_LOST_BEFORE_THE_HELLO;
            dropped |= lost;
            if (fault != Fault.CONNECTION_LOST_BEFORE_THE_HELLO) {
                requests.onNext(frame);
            }
            if (lost) {
                drop(Status.UNAVAILABLE, false);
            }
        }

        @Override
        public void onError(Throwable failure) {
            if (!dropped) {
                requests.onError(failure);
            }
        }

        @Override
        public void onCompleted() {
            if (dropped) {
                return;
            }
            if (slowEnd) {
                CompletableFuture.delayedExecutor(200, TimeUnit.MILLISECONDS).execute(requests::onCompleted);
            } else {
                endArrives.thenRun(requests::onCompleted);
            }
        }
    }
}
