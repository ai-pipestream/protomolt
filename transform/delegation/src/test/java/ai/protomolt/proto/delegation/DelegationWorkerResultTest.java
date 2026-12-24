package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.WorkerNetwork.Transport;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Phase;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;

/** What becomes of the frames of a task when the connection of its worker comes and goes. */
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
class DelegationWorkerResultTest {

    private static final Duration PATIENCE = Duration.ofSeconds(20);
    private static final Duration LONG_LEASE = Duration.ofHours(1);

    /** Whether the policy admits. */
    private volatile BooleanSupplier admits = () -> true;
    private final InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
            hello -> admits.getAsBoolean() ? AdmissionPolicy.Decision.admit()
                    : AdmissionPolicy.Decision.reject("one connection per worker"),
            CandidateReviewer.manual());
    private final ControlledTasks tasks = new ControlledTasks();
    private WorkerNetwork network;
    private DelegationWorker worker;

    private void connect(Transport transport) throws Exception {
        network = new WorkerNetwork(transport, coordinator::delegate);
        worker = new DelegationWorker(network.stub(), tasks);
        comeBack();
    }

    @AfterEach
    void stop() {
        worker.close();
        network.close();
        coordinator.close();
    }

    /** The result is ready while the worker has no connection. */
    @ParameterizedTest
    @CsvSource({
        "DIRECT, false, 0, 0", "DIRECT, false, 1, 0", "DIRECT, true, 1, 0", "DIRECT, true, 3, 100",
        "ASYNCHRONOUS, false, 0, 0", "ASYNCHRONOUS, false, 1, 0", "ASYNCHRONOUS, false, 3, 100",
        "ASYNCHRONOUS, true, 0, 0", "ASYNCHRONOUS, true, 1, 0", "ASYNCHRONOUS, true, 1, 100"
    })
    void aFinishedTaskWaitsUntilItsWorkerIsAdmitted(Transport transport, boolean fails, int refusals, int pause)
            throws Exception {
        connect(transport);
        offer(TASK);
        drop();

        tasks.finish(TASK, 1, fails ? new IllegalStateException("broken") : null);
        admits = () -> false;
        for (int i = 0; i < refusals; i++) {
            Thread.sleep(pause);
            worker.start();
            assertThat(worker.awaitAdmission(PATIENCE)).isFalse();
        }
        Thread.sleep(pause);
        admits = () -> true;
        comeBack();

        awaitTrue(() -> phase(TASK) == (fails ? Phase.FAILED : Phase.CANDIDATE));
        assertThat(results()).singleElement().satisfies(result ->
                assertThat(result.getFailed().getError()).isEqualTo(fails ? "broken" : ""));
        assertThat(worker.streamOpen()).isTrue();
    }

    /** The coordinator refuses nothing, and the result is ready at any moment of the reconnect. */
    @ParameterizedTest
    @EnumSource
    void aFinishedTaskSurvivesAReconnectAtTheSameMoment(Transport transport) throws Exception {
        connect(transport);
        try (var other = Executors.newSingleThreadExecutor()) {
            for (int i = 0; i < 60; i++) {
                String task = uuid("task " + i);
                offer(task);
                drop();
                Future<?> finished = other.submit(() -> tasks.finish(task, 1, null));
                comeBack();
                finished.get();
                awaitTrue(() -> phase(task) == Phase.CANDIDATE);
            }
        }
        assertThat(results()).hasSize(60);
    }

    /**
     * The coordinator would refuse a result that comes after the lease, and end the new connection.
     * The next attempt can be for the same worker.
     */
    @ParameterizedTest
    @CsvSource({"DIRECT, false, true", "DIRECT, true, true", "ASYNCHRONOUS, false, true", "ASYNCHRONOUS, true, true",
        "DIRECT, true, false", "ASYNCHRONOUS, true, false"})
    void aTaskWhoseLeaseEndsWhileItsWorkerIsAwayDoesNotCostTheNewConnection(
            Transport transport, boolean offeredAgain, boolean finished) throws Exception {
        connect(transport);
        coordinator.offer(WORKER, TASK, offeredAgain
                ? CoordinatorLeaseFixture.reoffering() : DelegationFixtures.spec("tests"), Duration.ofMillis(700));
        tasks.running(TASK, 1).events().checkpoint(checkpoint("resume-here"));
        awaitTrue(() -> recordedFrames().anyMatch(DelegateRequest::hasCheckpoint));
        drop();
        if (finished) {
            tasks.finish(TASK, 1, null);
        }
        CoordinatorLeaseFixture.awaitExpiry(coordinator, 1);

        comeBack();
        if (offeredAgain) {
            tasks.running(TASK, 2);
            tasks.finish(TASK, 2, null);
            awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);
        }
        String other = uuid("other");
        offer(other);
        tasks.finish(other, 1, null);
        awaitTrue(() -> phase(other) == Phase.CANDIDATE);
        assertThat(network.connections).as("one before the loss, and one after it").hasSize(2);
        assertThat(worker.streamOpen()).isTrue();
    }

    /** A candidate waits for its review without a deadline, whatever the last lease of it was. */
    @ParameterizedTest
    @EnumSource
    void aCandidateCanBeRevisedAfterItsLeaseHasEnded(Transport transport) throws Exception {
        connect(transport);
        Duration lease = Duration.ofMillis(500);
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), lease);
        tasks.running(TASK, 1).events().heartbeat("alive");
        tasks.finish(TASK, 1, null);
        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);
        drop();
        Thread.sleep(lease.multipliedBy(3));

        comeBack();
        coordinator.review(TASK, 1, 1, CandidateReviewer.ReviewDecision.revise("once more", List.of()));
        tasks.finish(TASK, 1, null);

        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE
                && coordinator.state().tasks().get(TASK).candidateRevision() == 2);
        assertThat(worker.streamOpen()).isTrue();
    }

    /** A runner does not have to know of the connection. Only the last report of each kind waits. */
    @ParameterizedTest
    @CsvSource({"DIRECT, false", "DIRECT, true", "ASYNCHRONOUS, false", "ASYNCHRONOUS, true"})
    void aTaskThatReportsWhileItsWorkerIsAwayArrives(Transport transport, boolean refused) throws Exception {
        connect(transport);
        CountDownLatch away = new CountDownLatch(1);
        CountDownLatch reported = new CountDownLatch(1);
        tasks.end(TASK, 1, events -> {
            CoordinatorLeaseFixture.await(away);
            for (int i = 1; i <= 3; i++) {
                events.progress("step " + i);
                events.checkpoint(checkpoint("resume-" + i));
                events.heartbeat("beat " + i);
            }
            reported.countDown();
            return ControlledTasks.candidate(1);
        });
        offer(TASK);
        drop();
        if (refused) {
            admits = () -> false;
            worker.start();
            assertThat(worker.awaitAdmission(PATIENCE)).isFalse();
            admits = () -> true;
        }
        away.countDown();
        CoordinatorLeaseFixture.await(reported);
        comeBack();

        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);
        assertThat(recordedFrames().map(DelegateRequest::getProgress).filter(event -> event.getAttempt() > 0))
                .singleElement().matches(event -> event.getMessage().equals("step 3") && event.getProgressSeq() == 1);
        assertThat(recordedFrames().map(DelegateRequest::getCheckpoint).filter(event -> event.getAttempt() > 0))
                .singleElement().matches(event -> event.getResumeToken().equals("resume-3") && event.getCheckpointSeq() == 1);
        assertThat(recordedFrames().map(DelegateRequest::getHeartbeat).filter(event -> event.getAttempt() > 0))
                .singleElement().matches(event -> event.getNote().equals("beat 3"));
    }

    /**
     * A message cannot wait, because its caller gets it back as sent. A runner that fails because of
     * that has not failed at its task. A failure would be final. Without one the lease ends, and the
     * coordinator offers the task again.
     */
    @ParameterizedTest
    @CsvSource({"DIRECT, false", "DIRECT, true", "ASYNCHRONOUS, false", "ASYNCHRONOUS, true"})
    void aRunnerThatFailsBecauseItsMessageWasNotSentHasNotFailed(Transport transport, boolean wrapped)
            throws Exception {
        connect(transport);
        CountDownLatch away = new CountDownLatch(1);
        tasks.end(TASK, 1, events -> {
            events.checkpoint(checkpoint("resume-here"));
            CoordinatorLeaseFixture.await(away);
            events.heartbeat("would keep the lease of an attempt that is over");
            try {
                worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "note", "", List.of());
            } catch (IllegalStateException notSent) {
                throw wrapped ? new IOException("cannot talk to the coordinator", notSent) : notSent;
            }
            return ControlledTasks.candidate(1);
        });
        coordinator.offer(WORKER, TASK, CoordinatorLeaseFixture.reoffering(), Duration.ofSeconds(1));
        awaitTrue(() -> recordedFrames().anyMatch(DelegateRequest::hasCheckpoint));
        drop();
        away.countDown();
        assertThat(tasks.running(TASK, 1).thread().join(PATIENCE)).isTrue();
        comeBack();

        tasks.running(TASK, 2);
        tasks.finish(TASK, 2, null);
        awaitTrue(() -> phase(TASK) == Phase.CANDIDATE);
        assertThat(results()).singleElement().matches(DelegateRequest::hasCompletion);
        assertThat(handedOver()).noneMatch(DelegateRequest::hasHeartbeat);
        assertThat(network.connections).hasSize(2);
    }

    /** Nobody learns of the check while the worker is away, so the task must not get lost over it. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aResultThatBreaksTheContractIsAFailure(boolean away) throws Exception {
        connect(Transport.DIRECT);
        offer(TASK);
        if (away) {
            drop();
        }
        tasks.end(TASK, 1, events -> ControlledTasks.candidate(1).toBuilder().clearSummary().build());
        if (away) {
            comeBack();
        }

        awaitTrue(() -> phase(TASK) == Phase.FAILED);
        assertThat(results()).singleElement().matches(result -> result.getFailed().getError().contains("summary"));
        assertThat(worker.streamOpen()).isTrue();
    }

    /** The contract asks for a text, so without one the report could not be sent at all. */
    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", " "})
    void aFailureWithoutATextIsReportedWithItsKind(String text) throws Exception {
        connect(Transport.DIRECT);
        offer(TASK);
        tasks.finish(TASK, 1, new IllegalStateException(text));

        awaitTrue(() -> phase(TASK) == Phase.FAILED);
        assertThat(results()).singleElement()
                .matches(result -> result.getFailed().getError().equals("IllegalStateException"));
    }

    /** The coordinator ends a stream whose frames come out of order. */
    @ParameterizedTest
    @EnumSource
    void severalThreadsMaySendAtOnce(Transport transport) throws Exception {
        connect(transport);
        offer(TASK);
        try (var threads = Executors.newFixedThreadPool(4)) {
            List<Future<?>> done = new ArrayList<>();
            for (int thread = 0; thread < 4; thread++) {
                done.add(threads.submit(() -> {
                    for (int i = 0; i < 100; i++) {
                        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "note", "", List.of());
                    }
                }));
            }
            for (Future<?> thread : done) {
                thread.get();
            }
        }
        awaitTrue(() -> recordedFrames().filter(DelegateRequest::hasTaskMessage).count() == 400);
        assertThat(worker.streamOpen()).isTrue();
    }

    /** With a direct executor, each side calls the other one while it may hold its own lock. */
    @ParameterizedTest
    @EnumSource
    void aWorkerAndItsCoordinatorCanCloseAtTheSameMoment(Transport transport) throws Exception {
        connect(transport);
        try (var other = Executors.newSingleThreadExecutor()) {
            for (int i = 0; i < 50; i++) {
                var closing = new InProcessDelegationCoordinator();
                try (var line = new WorkerNetwork(transport, closing::delegate);
                        var client = new DelegationWorker(line.stub(), tasks)) {
                    client.start();
                    assertThat(client.awaitAdmission(PATIENCE)).isTrue();
                    Future<?> closed = other.submit(closing::close);
                    client.close();
                    closed.get(PATIENCE.toSeconds(), TimeUnit.SECONDS);
                }
            }
        }
    }

    /**
     * Connections end at any moment, the policy refuses at random, and the tasks report and end
     * meanwhile. Each result is handed over once. A frame that is under way when its connection
     * breaks is lost, and no client can know that. The coordinator then refuses the later frames of
     * that task. Every other result arrives.
     */
    @ParameterizedTest
    @EnumSource
    void everyFinishedTaskArrivesOnceOverManyReconnects(Transport transport) throws Exception {
        AtomicBoolean calm = new AtomicBoolean();
        AtomicBoolean done = new AtomicBoolean();
        Random policy = new Random(1);
        connect(transport);
        admits = () -> calm.get() || policy.nextInt(3) > 0;
        List<String> offered = new ArrayList<>();
        var others = Executors.newVirtualThreadPerTaskExecutor();
        try {
            Future<?> host = others.submit(() -> {
                while (!done.get()) {
                    if (!worker.streamOpen()) {
                        worker.start();
                    }
                    worker.awaitAdmission(PATIENCE);
                    Thread.sleep(1);
                }
                return null;
            });
            Future<?> breaks = others.submit(() -> {
                Random pause = new Random(2);
                while (!calm.get()) {
                    Thread.sleep(pause.nextInt(60));
                    if (pause.nextInt(10) == 0) {
                        network.connections.getLast().drop(Status.UNAVAILABLE);
                    } else {
                        network.connections.getLast().finish();
                    }
                }
                return null;
            });
            Random kind = new Random(3);
            while (offered.size() < 300) {
                Thread.sleep(kind.nextInt(5));
                String task = uuid("task " + offered.size());
                try {
                    coordinator.offer(WORKER, task, DelegationFixtures.spec("tests"), LONG_LEASE);
                } catch (IllegalStateException | IllegalArgumentException notConnected) {
                    continue;
                }
                offered.add(task);
                int length = kind.nextInt(6);
                boolean fails = kind.nextInt(4) == 0;
                tasks.end(task, 1, events -> {
                    for (int i = 0; i < length; i++) {
                        events.progress("step " + i);
                        Thread.sleep(1);
                    }
                    if (fails) {
                        throw new IllegalStateException("broken");
                    }
                    return ControlledTasks.candidate(1);
                });
            }
            calm.set(true);
            breaks.get();
            // An offer can be under way as well, so not every task has run.
            for (String task : offered) {
                if (tasks.hasRun(task, 1)) {
                    awaitTrue(() -> results(task).size() == 1);
                }
            }
            // The coordinator ends connections until it has seen the last frame that it cannot take.
            awaitTrue(() -> {
                WorkerNetwork.Connection last = network.connections.getLast();
                return worker.streamOpen() && !last.handedOver.isEmpty() && recorded().containsAll(ids(last.handedOver));
            });
            done.set(true);
            host.get();
        } finally {
            others.shutdownNow();
        }
        assertThat(results()).extracting(DelegateRequest::getTaskId).doesNotHaveDuplicates();
        assertThat(results().stream().filter(DelegateRequest::hasFailed))
                .allMatch(result -> result.getFailed().getError().equals("broken"));
        assertThat(network.connections).hasSizeGreaterThan(20);

        Set<String> recorded = recorded();
        List<String> arrived = new ArrayList<>();
        for (DelegateRequest result : results()) {
            if (recorded.containsAll(ids(handedOver().filter(
                    frame -> frame.getTaskId().equals(result.getTaskId())).toList()))) {
                arrived.add(result.getTaskId());
                assertThat(phase(result.getTaskId())).isEqualTo(result.hasFailed() ? Phase.FAILED : Phase.CANDIDATE);
            }
        }
        assertThat(arrived).as("tasks without a lost frame").hasSizeGreaterThan(20);
        assertThat(coordinator.state().clean()).isTrue();
    }

    private static Set<String> ids(List<DelegateRequest> frames) {
        return frames.stream().map(DelegateRequest::getFrameId).collect(Collectors.toSet());
    }

    private Set<String> recorded() {
        return ids(recordedFrames().toList());
    }

    /** Everything that the client handed to any connection. */
    private Stream<DelegateRequest> handedOver() {
        return network.connections.stream().flatMap(connection -> connection.handedOver.stream());
    }

    private Stream<DelegateRequest> recordedFrames() {
        return coordinator.transcript().getEntriesList().stream().map(TranscriptEntry::getWorkerFrame);
    }

    private static Checkpoint checkpoint(String token) {
        return Checkpoint.newBuilder().setAttempt(1).setCheckpointSeq(1).setResumeToken(token).build();
    }

    private void offer(String task) throws Exception {
        coordinator.offer(WORKER, task, DelegationFixtures.spec("tests"), LONG_LEASE);
        tasks.running(task, 1);
        awaitTrue(() -> phase(task) == Phase.LEASED);
    }

    private void comeBack() throws InterruptedException {
        worker.start();
        assertThat(worker.awaitAdmission(PATIENCE)).isTrue();
    }

    private void drop() throws InterruptedException {
        network.connections.getLast().drop(Status.UNAVAILABLE);
        awaitTrue(() -> !worker.streamOpen());
    }

    private Phase phase(String task) {
        return coordinator.state().tasks().get(task).phase();
    }

    private List<DelegateRequest> results() {
        return handedOver().filter(frame -> frame.hasCompletion() || frame.hasFailed()).toList();
    }

    private List<DelegateRequest> results(String task) {
        return results().stream().filter(frame -> frame.getTaskId().equals(task)).toList();
    }

    /** The condition can be true for a moment only, so it is not asked again. */
    private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("still not true").isLessThan(deadline);
            Thread.sleep(2);
        }
    }
}
