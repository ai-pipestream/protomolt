package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.WorkerRunner.WorkerEvents;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.v1.AgentDelegationServiceGrpc;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/** A frame that the worker client does not send leaves every sequence where it was. */
class DelegationWorkerRefusedFrameTest {

    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private final InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
    private volatile InProcessDelegationCoordinator coordinator = coordinator();
    private DelegationWorker worker;
    private ManagedChannel channel;
    private Server server;

    @BeforeEach
    void startServer() throws Exception {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(new AgentDelegationServiceGrpc.AgentDelegationServiceImplBase() {
                    @Override
                    public StreamObserver<DelegateRequest> delegate(StreamObserver<DelegateResponse> responses) {
                        return coordinator.delegate(responses);
                    }
                }).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterEach
    void stop() {
        if (worker != null) {
            worker.close();
        }
        channel.shutdownNow();
        server.shutdownNow();
        coordinator.close();
    }

    @Test
    void aMessageThatIsTooLongDoesNotEndTheStream() throws Exception {
        CountDownLatch finish = new CountDownLatch(1);
        start(events -> await(finish));

        assertThatThrownBy(() -> message("x".repeat(20_000)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("task_message.text");
        message("short enough");
        finish.countDown();

        awaitCandidate();
        assertThat(messages()).containsExactly("short enough");
    }

    static Stream<Arguments> refusedAndSentEvents() {
        Checkpoint noToken = Checkpoint.newBuilder().setNote("no token").build();
        Checkpoint good = Checkpoint.newBuilder().setResumeToken("resume-here").build();
        return Stream.of(
                event("progress", events -> events.progress(" "), events -> events.progress("halfway")),
                event("checkpoint", events -> events.checkpoint(noToken), events -> events.checkpoint(good)),
                event("heartbeat", events -> events.heartbeat("x".repeat(2_000)),
                        events -> events.heartbeat("alive")));
    }

    @ParameterizedTest
    @MethodSource("refusedAndSentEvents")
    void anEventThatTheClientRefusesDoesNotStopTheNextOne(
            Consumer<WorkerEvents> refused, Consumer<WorkerEvents> sent) throws Exception {
        start(events -> {
            sent.accept(events);
            assertThatThrownBy(() -> refused.accept(events)).isInstanceOf(IllegalArgumentException.class);
            sent.accept(events);
        });

        awaitCandidate();
    }

    @ParameterizedTest
    @MethodSource("refusedAndSentEvents")
    void anEventWhileTheStreamIsDownIsSentOnceTheWorkerIsBack(
            Consumer<WorkerEvents> refused, Consumer<WorkerEvents> sent) throws Exception {
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch down = new CountDownLatch(1);
        CountDownLatch reported = new CountDownLatch(1);
        CountDownLatch back = new CountDownLatch(1);
        start(events -> {
            sent.accept(events);
            running.countDown();
            await(down);
            assertThatThrownBy(() -> refused.accept(events)).isInstanceOf(IllegalArgumentException.class);
            sent.accept(events);
            reported.countDown();
            await(back);
            sent.accept(events);
        });
        await(running);

        coordinator.close();
        assertThat(worker.streamOpen()).isFalse();
        down.countDown();
        await(reported);
        coordinator = coordinator();
        worker.start();
        assertThat(worker.awaitAdmission(PATIENCE)).isTrue();
        back.countDown();

        awaitCandidate();
        assertThat(coordinator.transcript().getEntriesList().stream().map(TranscriptEntry::getWorkerFrame)
                .filter(frame -> frame.hasProgress() || frame.hasCheckpoint() || frame.hasHeartbeat())).hasSize(3);
    }

    private void start(Consumer<WorkerEvents> work) throws Exception {
        WorkerHello hello = WorkerHello.newBuilder().setWorkerId(WORKER).setProtocolVersion(1)
                .setProvider("scripted").setModel("deterministic").build();
        worker = new DelegationWorker(AgentDelegationServiceGrpc.newStub(channel),
                new ScriptedWorkerRunner(hello, List.of((task, events) -> {
                    work.accept(events);
                    return CompletionCandidate.newBuilder().setAttempt(1).setRevision(1).setSummary("done")
                            .addCommits(DelegationFixtures.commit("done"))
                            .addEvidence(DelegationFixtures.evidence("tests")).build();
                })));
        worker.start();
        assertThat(worker.awaitAdmission(PATIENCE)).isTrue();
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), Duration.ofMinutes(5));
    }

    private void message(String text) {
        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, text, "", List.of());
    }

    private Stream<String> messages() {
        return coordinator.transcript().getEntriesList().stream()
                .filter(entry -> entry.getWorkerFrame().hasTaskMessage())
                .map(entry -> entry.getWorkerFrame().getTaskMessage().getText());
    }

    /** The candidate is the last frame of the worker, so everything before it was accepted too. */
    private void awaitCandidate() throws InterruptedException {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        DelegationReducer.Phase phase = null;
        while (phase != DelegationReducer.Phase.CANDIDATE && System.nanoTime() < deadline) {
            assertThat(worker.streamFailure()).isEmpty();
            phase = coordinator.state().tasks().get(TASK).phase();
            assertThat(phase).isNotEqualTo(DelegationReducer.Phase.FAILED);
            Thread.sleep(10);
        }
        assertThat(phase).isEqualTo(DelegationReducer.Phase.CANDIDATE);
        assertThat(coordinator.state().clean()).isTrue();
    }

    private InProcessDelegationCoordinator coordinator() {
        return new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), Clock.systemUTC(), repository);
    }

    private static Arguments event(String name, Consumer<WorkerEvents> refused, Consumer<WorkerEvents> sent) {
        return arguments(named(name, refused), named("then a good one", sent));
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }
}
