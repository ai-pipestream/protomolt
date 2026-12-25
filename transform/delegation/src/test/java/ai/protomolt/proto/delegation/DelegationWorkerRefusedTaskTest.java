package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.WorkerNetwork.Transport;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Phase;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import com.google.protobuf.util.Timestamps;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The coordinator ends the stream of a worker at the first frame that it refuses, and reads nothing
 * behind it. That must cost the task of that frame alone, and no other one.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
class DelegationWorkerRefusedTaskTest {

    private static final Duration PATIENCE = Duration.ofSeconds(20);
    private static final Duration LEASE = Duration.ofHours(1);
    private static final String OTHER_WORKER = "agent-other";

    private final InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator();
    private final ControlledTasks tasks = new ControlledTasks();
    private final ExecutorService reporters = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean reporting = new AtomicBoolean(true);
    private WorkerNetwork network;
    private DelegationWorker worker;

    private void connect(Transport transport) throws Exception {
        network = new WorkerNetwork(transport, coordinator::delegate);
        worker = new DelegationWorker(network.stub(), tasks);
        comeBack();
    }

    @AfterEach
    void stop() {
        reporting.set(false);
        reporters.shutdownNow();
        worker.close();
        network.close();
        coordinator.close();
    }

    /**
     * A cancellation that is recorded while the worker is away is not sent to it later, so the task
     * goes on, and the coordinator refuses its reports and its result.
     */
    @ParameterizedTest
    @CsvSource({
        "DIRECT, 0, false", "DIRECT, 3, false", "DIRECT, 0, true", "DIRECT, 3, true",
        "ASYNCHRONOUS, 0, false", "ASYNCHRONOUS, 3, false", "ASYNCHRONOUS, 0, true", "ASYNCHRONOUS, 3, true"
    })
    void aTaskThatWasCancelledMeanwhileHoldsNoOtherOneUp(Transport transport, int reportingOthers, boolean finished)
            throws Exception {
        connect(transport);
        List<String> silent = tasks("silent", 8);
        List<String> busy = tasks("busy", reportingOthers);
        offer(TASK);
        busy.forEach(this::keepReporting);
        keepReporting(TASK);
        drop();
        coordinator.cancel(TASK, "not needed");
        if (finished) {
            tasks.finish(TASK, 1, null);
        }
        finish(silent);

        comeBackUntil(() -> arrived(silent) && tasks.running(TASK, 1).events().cancelled());

        assertThat(network.connections).as("the first one, the one that ends at the refused frame, and the next one")
                .hasSizeLessThanOrEqualTo(3);
        WorkerNetwork.Connection last = network.connections.getLast();
        String next = uuid("next");
        offer(next);
        finish(List.of(next));
        finish(busy);
        awaitTrue(() -> arrived(List.of(next)) && arrived(busy));
        assertThat(network.connections.getLast()).isSameAs(last);
        assertThat(worker.streamOpen()).isTrue();
        assertThat(phase(TASK)).isEqualTo(Phase.CANCELLED);
        assertRecordedOnce();
    }

    /** The client cannot know which frames were lost with its connection, so it sends them again. */
    @ParameterizedTest
    @EnumSource
    void whatWasLostWithTheConnectionArrivesLater(Transport transport) throws Exception {
        connect(transport);
        List<String> silent = tasks("silent", 8);
        offer(TASK);
        report(TASK, "arrives");
        awaitTrue(() -> recorded().anyMatch(DelegateRequest::hasProgress));
        network.connections.getLast().losesFrames = true;
        report(TASK, "is lost");
        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "is lost too", "", List.of());
        finish(silent.subList(0, 4));
        awaitTrue(() -> silent.subList(0, 4).stream().allMatch(this::handedOver));
        drop();
        report(TASK, "waits");
        finish(silent.subList(4, 8));

        comeBack();
        awaitTrue(() -> arrived(silent));
        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "comes later", "", List.of());
        finish(List.of(TASK));

        awaitTrue(() -> arrived(List.of(TASK)));
        assertThat(recorded().filter(DelegateRequest::hasProgress).map(frame -> frame.getProgress().getMessage()))
                .containsExactly("arrives", "is lost", "waits");
        assertThat(recorded().filter(DelegateRequest::hasTaskMessage).map(frame -> frame.getTaskMessage().getText()))
                .containsExactly("is lost too", "comes later");
        assertThat(network.connections).hasSize(2);
        assertThat(worker.streamOpen()).isTrue();
        assertRecordedOnce();
    }

    /** An acceptance that got lost would make every later frame of its task one that is refused. */
    @ParameterizedTest
    @EnumSource
    void anAcceptanceThatWasLostArrivesLater(Transport transport) throws Exception {
        connect(transport);
        network.connections.getLast().losesFrames = true;
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        tasks.running(TASK, 1);
        finish(List.of(TASK));
        awaitTrue(() -> handedOver(TASK));
        drop();
        assertThat(phase(TASK)).isEqualTo(Phase.OFFERED);

        comeBack();

        awaitTrue(() -> arrived(List.of(TASK)));
        assertThat(network.connections).hasSize(2);
    }

    /**
     * A message has its own place in the order of its task, so a refused one ends no attempt. The
     * coordinator does not count it, and the next one takes its number.
     */
    @ParameterizedTest
    @EnumSource
    void aRefusedMessageHoldsNobodyUp(Transport transport) throws Exception {
        connect(transport);
        List<String> silent = tasks("silent", 8);
        coordinator.delegate(new Ignored()).onNext(DelegateRequest.newBuilder().setFrameId(uuid("other hello")).setSeq(1)
                .setSentAt(Timestamps.fromMillis(System.currentTimeMillis()))
                .setHello(tasks.hello().toBuilder().setWorkerId(OTHER_WORKER)).build());
        offer(TASK);
        network.connections.getLast().losesFrames = true;
        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "the first", "", List.of());
        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "the second", "", List.of());
        finish(silent);
        awaitTrue(() -> silent.stream().allMatch(this::handedOver));
        drop();
        coordinator.cancel(TASK, "somebody else does it");
        coordinator.offer(OTHER_WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);

        // The results can arrive before the refusal, on the connection that then ends because of it.
        comeBackUntil(() -> arrived(silent) && network.connections.size() > 2 && worker.awaitAdmission(PATIENCE));
        assertThat(network.connections).hasSize(3);
        coordinator.cancel(TASK, "back to the first one");
        coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        tasks.running(TASK, 3);
        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "the third", "", List.of());

        awaitTrue(() -> recorded().anyMatch(DelegateRequest::hasTaskMessage));
        assertThat(recorded().filter(DelegateRequest::hasTaskMessage)).singleElement().satisfies(message -> {
            assertThat(message.getTaskMessage().getText()).isEqualTo("the third");
            assertThat(message.getSeq()).isEqualTo(1);
        });
        assertThat(worker.streamOpen()).isTrue();
    }

    /** Only the bad message is lost. The others arrive, whether they came before it or after it. */
    @ParameterizedTest
    @EnumSource
    void aMessageThatTheClientCannotSendHoldsNoOtherOneUp(Transport transport) throws Exception {
        connect(transport);
        offer(TASK);
        network.connections.getLast().losesFrames = true;
        network.unsendable = frame -> frame.getTaskMessage().getText().equals("bad");
        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "before", "", List.of());
        worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "bad", "", List.of());
        // Another thread can still be busy with an earlier frame, and sends the bad one after it.
        awaitTrue(() -> !worker.streamOpen());
        comeBackUntil(() -> network.connections.size() > 2 && worker.awaitAdmission(PATIENCE));
        for (int i = 0; i < 10; i++) {
            worker.sendMessage(TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "after", "", List.of());
        }
        finish(List.of(TASK));

        awaitTrue(() -> arrived(List.of(TASK)));
        assertThat(recorded().filter(DelegateRequest::hasTaskMessage).map(frame -> frame.getTaskMessage().getText()))
                .hasSize(11).startsWith("before").doesNotContain("bad");
        assertThat(network.connections).hasSize(3);
        assertThat(worker.streamOpen()).isTrue();
        assertRecordedOnce();
    }

    /**
     * An older coordinator says only that it refused something, and a name that the client does not
     * know says no more. The client gives nothing up that may be good, and it still gets everything
     * through. It finds the bad task once that is alone.
     */
    @ParameterizedTest
    @CsvSource({"DIRECT, 0, false", "DIRECT, 3, false", "ASYNCHRONOUS, 0, false", "ASYNCHRONOUS, 3, false",
        "DIRECT, 0, true", "DIRECT, 3, true", "ASYNCHRONOUS, 0, true", "ASYNCHRONOUS, 3, true"})
    void withoutTheNameOfTheRefusedFrameEveryResultArrivesToo(Transport transport, int reportingOthers,
            boolean anotherName) throws Exception {
        connect(transport);
        network.olderCoordinator = !anotherName;
        network.renamesRefusedFrames = anotherName;
        List<String> silent = tasks("silent", 8);
        offer(TASK);
        List<String> late = tasks("late", 8);
        List<String> busy = tasks("busy", reportingOthers);
        busy.forEach(this::keepReporting);
        keepReporting(TASK);
        drop();
        coordinator.cancel(TASK, "not needed");
        finish(silent);
        finish(late);

        comeBackUntil(() -> arrived(silent) && arrived(late));
        assertThat(network.connections).hasSizeLessThan(60);
        finish(busy);
        comeBackUntil(() -> arrived(busy) && tasks.running(TASK, 1).events().cancelled());

        String next = uuid("next");
        offer(next);
        finish(List.of(next));
        awaitTrue(() -> arrived(List.of(next)));
        assertThat(worker.streamOpen()).isTrue();
        assertRecordedOnce();
    }

    /** The connection ends because of it each time. The server does not say which frame that was. */
    @ParameterizedTest
    @CsvSource({"DIRECT, server", "ASYNCHRONOUS, server", "DIRECT, client", "ASYNCHRONOUS, client"})
    void aResultThatOneSideCannotTakeHoldsNobodyUp(Transport transport, String side) throws Exception {
        connect(transport);
        Predicate<DelegateRequest> bad = frame -> frame.getTaskId().equals(TASK) && frame.hasCompletion();
        if (side.equals("server")) {
            network.tooLarge = bad;
        } else {
            network.unsendable = bad;
        }
        List<String> early = tasks("early", 3);
        offer(TASK);
        List<String> late = tasks("late", 3);
        drop();
        finish(List.of(TASK));
        finish(early);
        finish(late);

        comeBackUntil(() -> arrived(early) && arrived(late));
        comeBackUntil(() -> {
            Thread.sleep(50);
            return worker.streamOpen();
        });

        assertThat(network.connections).hasSizeLessThan(20);
        String next = uuid("next");
        offer(next);
        finish(List.of(next));
        awaitTrue(() -> arrived(List.of(next)));
        assertThat(worker.streamOpen()).isTrue();
        assertThat(phase(TASK)).isEqualTo(Phase.LEASED);
        assertRecordedOnce();
    }

    private List<String> tasks(String kind, int count) throws Exception {
        List<String> offered = IntStream.range(0, count).mapToObj(i -> uuid(kind + " " + i)).toList();
        for (String task : offered) {
            offer(task);
        }
        return offered;
    }

    private void offer(String task) throws Exception {
        coordinator.offer(WORKER, task, DelegationFixtures.spec("tests"), LEASE);
        tasks.running(task, 1);
        awaitTrue(() -> phase(task) == Phase.LEASED);
    }

    /** Every other task fails, because the client hears nothing about a failure. */
    private void finish(List<String> all) {
        for (int i = 0; i < all.size(); i++) {
            tasks.finish(all.get(i), 1, i % 2 == 0 ? null : new IllegalStateException("broken"));
        }
    }

    private boolean arrived(List<String> all) {
        return IntStream.range(0, all.size())
                .allMatch(i -> phase(all.get(i)) == (i % 2 == 0 ? Phase.CANDIDATE : Phase.FAILED));
    }

    private void report(String task, String progress) throws Exception {
        tasks.running(task, 1).events().progress(progress);
    }

    /**
     * Ever more slowly. On a direct transport one thread sends what all of them report, and on a busy
     * machine it could never finish.
     */
    private void keepReporting(String task) {
        reporters.submit(() -> {
            for (int i = 1; reporting.get(); i++) {
                report(task, "step " + i);
                Thread.sleep(2 + i / 10);
            }
            return null;
        });
    }

    private void comeBack() throws InterruptedException {
        worker.start();
        assertThat(worker.awaitAdmission(PATIENCE)).isTrue();
    }

    /** What a host does: it connects again whenever the stream has ended. */
    private void comeBackUntil(Condition condition) throws Exception {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (!condition.holds()) {
            assertThat(System.nanoTime()).as("still not true after " + network.connections.size() + " connections")
                    .isLessThan(deadline);
            if (!worker.streamOpen()) {
                worker.start();
            }
            Thread.sleep(5);
        }
        if (!worker.streamOpen()) {
            comeBack();
        }
    }

    private interface Condition {
        boolean holds() throws Exception;
    }

    private void drop() throws InterruptedException {
        network.connections.getLast().drop(Status.UNAVAILABLE);
        awaitTrue(() -> !worker.streamOpen());
    }

    private Phase phase(String task) {
        return coordinator.state().tasks().get(task).phase();
    }

    /** Whether the client has handed the result of a task over. */
    private boolean handedOver(String task) {
        return network.connections.getLast().handedOver.stream()
                .anyMatch(frame -> frame.getTaskId().equals(task) && (frame.hasCompletion() || frame.hasFailed()));
    }

    private Stream<DelegateRequest> recorded() {
        return coordinator.transcript().getEntriesList().stream().filter(TranscriptEntry::hasWorkerFrame)
                .map(TranscriptEntry::getWorkerFrame);
    }

    private void assertRecordedOnce() {
        assertThat(recorded().map(DelegateRequest::getFrameId)).doesNotHaveDuplicates();
        assertThat(coordinator.state().clean()).isTrue();
    }

    /** The condition can be true for a moment only, so it is not asked again. */
    private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("still not true").isLessThan(deadline);
            Thread.sleep(2);
        }
    }

    /** The other worker only has to be there. */
    private static final class Ignored implements StreamObserver<DelegateResponse> {
        @Override
        public void onNext(DelegateResponse frame) {
        }

        @Override
        public void onError(Throwable failure) {
        }

        @Override
        public void onCompleted() {
        }
    }
}
