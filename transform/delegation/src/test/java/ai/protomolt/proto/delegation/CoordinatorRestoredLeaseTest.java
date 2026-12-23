package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.AutoReofferPolicy;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import ai.protomolt.proto.delegation.v1.SendTaskMessageRequest;
import ai.protomolt.proto.delegation.v1.SendTaskMessageResponse;
import ai.protomolt.proto.delegation.v1.TaskAccept;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskReject;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerCapability;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every lease has a timer after the coordinator restarts or reloads its transcript, and that
 * timer respects what another coordinator wrote to the same transcript.
 */
class CoordinatorRestoredLeaseTest {
    private static final Instant START = Instant.parse("2026-12-10T06:00:00Z");
    /** A timer sleeps this long in real time, and again until the test moves the clock. */
    private static final Duration LEASE = Duration.ofSeconds(1);
    private static final Duration LONG_LEASE = Duration.ofHours(1);
    private static final Duration PATIENCE = Duration.ofSeconds(20);
    private static final String REVIEWED_TASK = uuid("reviewed-task");
    private static final String HEALTHY_WORKER = "healthy-worker";

    private final MutableClock clock = new MutableClock();
    private final SharedStore store = new SharedStore();

    @Test
    void anOfferAcceptedAfterARestartExpiresWhenItsWorkerDisappears() throws Exception {
        try (var first = coordinator(CandidateReviewer.manual())) {
            new Worker(first, WORKER, 1);
            first.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
        }
        try (var restarted = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(restarted, WORKER, 2);
            worker.accept(TASK, 1);
            worker.disconnect();
            clock.advance(LEASE);

            awaitExpiry(restarted, 1);
        }
    }

    @Test
    void anOfferAcceptedAfterAReloadExpiresAlsoWhenAnEarlierAttemptWasRejected() throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.send(TASK, 1, DelegateRequest.newBuilder()
                    .setReject(TaskReject.newBuilder().setAttempt(1).setReason("busy")));
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);

            coordinator.reloadFromTranscript();
            worker.accept(TASK, 2);
            worker.disconnect();
            clock.advance(LEASE);

            awaitExpiry(coordinator, 2);
        }
    }

    @Test
    void anIdleCoordinatorSeesTheRenewalOfAnotherOneInsteadOfExpiringTheLease() throws Exception {
        CountDownLatch reviewing = new CountDownLatch(1);
        CountDownLatch verdict = new CountDownLatch(1);
        CandidateReviewer slow = context -> {
            reviewing.countDown();
            verdict.await();
            return CandidateReviewer.ReviewDecision.accept("good");
        };
        try (var busy = coordinator(slow); var idle = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            busy.offer(WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            worker.accept(TASK, 1);
            worker.accept(REVIEWED_TASK, 1);
            idle.reloadFromTranscript();
            long seen = idle.transcript().getEntriesCount();

            worker.send(TASK, 1, DelegateRequest.newBuilder()
                    .setHeartbeat(Heartbeat.newBuilder().setAttempt(1)));
            worker.send(REVIEWED_TASK, 1, DelegateRequest.newBuilder().setCompletion(candidate()));
            reviewing.await();
            clock.advance(LEASE);

            // The timer of the lease as it was before the renewal wakes the idle coordinator.
            assertThat(idle.waitForEvent(TASK, seen, PATIENCE)).isPresent();
            assertThat(idle.isPublicationFenced()).isFalse();
            assertThat(idle.transcript()).isEqualTo(busy.transcript());
            assertThat(idle.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.LEASED);

            long beforeVerdict = busy.transcript().getEntriesCount();
            verdict.countDown();
            assertThat(busy.waitForEvent(REVIEWED_TASK, beforeVerdict, PATIENCE))
                    .hasValueSatisfying(event ->
                            assertThat(event.entry().getCoordinatorFrame().hasAccepted()).isTrue());
        } finally {
            verdict.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"busy", "idle"})
    void twoCoordinatorsThatExpireTheSameLeaseTogetherBothStayUsable(String loser) throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var idle = coordinator("idle", CandidateReviewer.manual())) {
            Worker lost = new Worker(busy, WORKER, 1);
            Worker healthy = new Worker(busy, HEALTHY_WORKER, 1);
            busy.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            busy.offer(HEALTHY_WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            lost.accept(TASK, 1);
            healthy.accept(REVIEWED_TASK, 1);
            lost.disconnect();
            idle.reloadFromTranscript();
            CountDownLatch bothSave = new CountDownLatch(2);
            CountDownLatch won = new CountDownLatch(1);
            store.beforeSave = (view, last) -> {
                if (last.getCoordinatorFrame().hasExpired() && bothSave.getCount() > 0) {
                    bothSave.countDown();
                    await(view.equals(loser) ? won : bothSave);
                }
            };
            store.afterSave = last -> {
                if (last.getCoordinatorFrame().hasExpired()) {
                    won.countDown();
                }
            };
            clock.advance(LEASE);

            awaitExpiry(busy, 1);
            awaitExpiry(idle, 1);
            assertThat(busy.isPublicationFenced()).isFalse();
            assertThat(idle.isPublicationFenced()).isFalse();
            assertThat(idle.transcript()).isEqualTo(busy.transcript());
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasExpired())).hasSize(1);
            healthy.send(REVIEWED_TASK, 1, DelegateRequest.newBuilder()
                    .setHeartbeat(Heartbeat.newBuilder().setAttempt(1)));
            assertThat(store.entries().reduce((first, last) -> last).orElseThrow()
                    .getCoordinatorFrame().hasRenewal()).isTrue();
        }
    }

    @Test
    void anExpiredTaskIsStillReofferedWhenAnotherCoordinatorWritesInBetween() throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinator("other", CandidateReviewer.manual())) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, reoffering(), LEASE);
            worker.accept(TASK, 1);
            worker.checkpoint(TASK);
            store.beforeSave = (view, last) -> {
                if (view.equals("busy") && last.getCoordinatorFrame().hasOffer()) {
                    store.beforeSave = (anyView, anyEntry) -> { };
                    other.reloadFromTranscript();
                    other.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE,
                            "in between", "", List.of());
                }
            };
            clock.advance(LEASE);

            awaitExpiry(busy, 1);
            awaitSecondOffer(busy);
            assertThat(busy.isPublicationFenced()).isFalse();
            assertThat(busy.state().tasks().get(TASK).attempt()).isEqualTo(2);
            assertThat(busy.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(store.entries().map(entry -> entry.getCoordinatorFrame().getTaskMessage().getText()))
                    .contains("in between");
        }
    }

    /**
     * The idle coordinator has no worker to offer the task to. It saves the expiry just before
     * the busy one does, or already before the timer of the busy one looks at the task.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aTaskWhoseExpiryAnotherCoordinatorSavedIsStillReoffered(boolean duringTheSave) throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var idle = coordinatorWithoutTimers("idle")) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, reoffering(), LEASE);
            worker.accept(TASK, 1);
            worker.checkpoint(TASK);
            idle.reloadFromTranscript();
            if (duringTheSave) {
                store.beforeSave = (view, last) -> {
                    if (view.equals("busy") && last.getCoordinatorFrame().hasExpired()) {
                        store.beforeSave = (anyView, anyEntry) -> { };
                        idle.expireLeases(clock.instant());
                    }
                };
            } else {
                idle.expireLeases(clock.instant().plus(LEASE));
                busy.reloadFromTranscript();
            }
            clock.advance(LEASE);

            awaitSecondOffer(busy);
            assertThat(busy.isPublicationFenced()).isFalse();
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasExpired())).hasSize(1);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasOffer())).hasSize(2);
        }
    }

    /**
     * The repository refuses the save for good, although every load works. That is no conflict to
     * recover from: one attempt, the cause in the log, and a fence, as for any failed save. The
     * same holds when it reports a conflict but nobody has written, and when somebody else, who
     * may write, does so all the time.
     */
    @ParameterizedTest
    @CsvSource({
            "expiry, FAILED_PRECONDITION, false", "re-offer, FAILED_PRECONDITION, false",
            "expiry, ABORTED, false", "re-offer, ABORTED, false",
            "expiry, FAILED_PRECONDITION, true", "re-offer, FAILED_PRECONDITION, true"})
    void aRefusalThatAReloadCannotCureFencesWithItsCause(String refused, Status.Code code, boolean peerWrites)
            throws Exception {
        StatusRuntimeException refusal = Status.fromCode(code)
                .withDescription("No writer grant covers this owner in the account").asRuntimeException();
        try (var log = new CoordinatorWarnings();
             var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other");
             var threads = Executors.newVirtualThreadPerTaskExecutor();
             var hook = store.hookUntilTheEnd()) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, reoffering(), LEASE);
            worker.accept(TASK, 1);
            worker.checkpoint(TASK);
            AtomicInteger attempts = new AtomicInteger();
            store.beforeSave = (view, last) -> {
                DelegateResponse frame = last.getCoordinatorFrame();
                if (view.equals("busy") && (refused.equals("expiry") ? frame.hasExpired() : frame.hasOffer())) {
                    attempts.incrementAndGet();
                    if (peerWrites) {
                        other.reloadFromTranscript();
                        other.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE,
                                "write " + attempts.get(), "", List.of());
                    }
                    throw refusal;
                }
            };
            clock.advance(LEASE);

            assertThat(log.failure.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS))
                    .as("the logged failure").isNotNull().hasRootCause(refusal);
            assertThat(threads.submit(busy::isPublicationFenced).get(5, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(500);
            assertThat(attempts).hasValue(1);
            assertThat(log.failure).isEmpty();
        }
    }

    /**
     * The other coordinator writes before every save of the timer, first of the expiry and then
     * of the re-offer. This one has to stay usable, and to get both done once the other stops.
     */
    @ParameterizedTest
    @ValueSource(strings = {"expiry", "re-offer"})
    void aCoordinatorThatWritesAllTheTimeDoesNotBlockTheOneWhoseLeaseEnds(String refused) throws Exception {
        try (var log = new CoordinatorWarnings();
             var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other");
             var threads = Executors.newVirtualThreadPerTaskExecutor();
             var hook = store.hookUntilTheEnd()) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, reoffering(), LEASE);
            worker.accept(TASK, 1);
            worker.checkpoint(TASK);
            CountDownLatch thirdRefusal = new CountDownLatch(3);
            AtomicInteger writes = new AtomicInteger();
            store.beforeSave = (view, last) -> {
                DelegateResponse frame = last.getCoordinatorFrame();
                if (view.equals("busy") && (refused.equals("expiry") ? frame.hasExpired() : frame.hasOffer())) {
                    other.reloadFromTranscript();
                    other.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE,
                            "write " + writes.incrementAndGet(), "", List.of());
                    thirdRefusal.countDown();
                }
            };
            clock.advance(LEASE);
            await(thirdRefusal);

            int before = writes.get();
            Thread.sleep(1000);
            assertThat(writes.get() - before).as("attempts in one second").isLessThan(6);
            assertThat(threads.submit(busy::isPublicationFenced).get(5, TimeUnit.SECONDS)).isFalse();
            assertThat(log.messages).anySatisfy(message -> assertThat(message).contains(TASK, refused, "again"));

            store.beforeSave = (view, last) -> { };
            awaitExpiry(busy, 1);
            awaitSecondOffer(busy);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasExpired())).hasSize(1);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasOffer())).hasSize(2);
        }
    }

    /**
     * The retry of a keyed request reaches the idle coordinator, which does not know yet that the
     * busy one has committed it. The lease timer of the idle one fires after the retry has looked
     * for an earlier commit and before it executes.
     */
    @Test
    void aTimerBetweenTheKeyLookupAndTheCommitDoesNotLetAKeyedRequestRunTwice() throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var idle = coordinator("idle", CandidateReviewer.manual());
             var busyBridge = new DelegationBridge(busy);
             var idleBridge = new DelegationBridge(idle)) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.accept(TASK, 1);
            idle.reloadFromTranscript();
            int seen = idle.transcript().getEntriesCount();
            SendTaskMessageRequest request = SendTaskMessageRequest.newBuilder()
                    .setTaskId(TASK).setSender("coordinator").setRecipient(WORKER)
                    .setKind(TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE)
                    .setText("exactly once").setIdempotencyKey("message-1").build();
            Message first = new KeyedMessage(busyBridge, () -> { }).send(request);
            worker.send(TASK, 1, DelegateRequest.newBuilder()
                    .setHeartbeat(Heartbeat.newBuilder().setAttempt(1)));

            Message retried = new KeyedMessage(idleBridge, () -> {
                clock.advance(LEASE);
                long deadline = System.nanoTime() + PATIENCE.toNanos();
                while (!idle.publicationLock().hasQueuedThreads()
                        && idle.transcript().getEntriesCount() == seen) {
                    assertThat(System.nanoTime()).as("the timer fires").isLessThan(deadline);
                    Thread.onSpinWait();
                }
            }).send(request);

            assertThat(retried).isEqualTo(first);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasTaskMessage()))
                    .hasSize(1);
            assertThat(idle.isPublicationFenced()).isFalse();
        }
    }

    /** The keyed request holds the publication lock when it sends on the worker's stream. */
    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aKeyedRequestDoesNotDeadlockWithAnUnkeyedOneOfTheSameWorker() throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual());
             var bridge = new DelegationBridge(coordinator);
             var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            bridge.registerWorker(hello(WORKER));
            bridge.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LONG_LEASE, null);
            bridge.accept(WORKER, TASK, 1);
            Future<Integer> unkeyed;
            coordinator.publicationLock().lock();
            try {
                unkeyed = threads.submit(() -> bridge.progress(WORKER, TASK, 1, "unkeyed"));
                while (!coordinator.publicationLock().hasQueuedThreads()) {
                    Thread.onSpinWait();
                }
                new KeyedMessage(bridge, () -> { }).send(SendTaskMessageRequest.newBuilder()
                        .setTaskId(TASK).setSender(WORKER).setRecipient("coordinator")
                        .setKind(TaskMessageKind.TASK_MESSAGE_KIND_QUESTION)
                        .setText("keyed").setIdempotencyKey("message-1").build());
            } finally {
                coordinator.publicationLock().unlock();
            }
            assertThat(unkeyed.get(20, TimeUnit.SECONDS)).isEqualTo(1);
        }
    }

    @Test
    void aTimerThatWakesBeforeTheClockReachesTheExpiryWaitsAgain() throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.accept(TASK, 1);
            Thread.sleep(LEASE.plusMillis(500));
            assertThat(coordinator.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.LEASED);
            clock.advance(LEASE);

            awaitExpiry(coordinator, 1);
        }
    }

    @Test
    void aReloadAddsNoSecondTimerForTheSameLease() throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.accept(TASK, 1);
            worker.disconnect();
            for (int i = 0; i < 20; i++) {
                coordinator.reloadFromTranscript();
            }
            clock.advance(LEASE);

            awaitExpiry(coordinator, 1);
            assertThat(clock.timers).hasSize(1);
        }
    }

    private InProcessDelegationCoordinator coordinator(CandidateReviewer reviewer) {
        return coordinator("coordinator", reviewer);
    }

    private InProcessDelegationCoordinator coordinator(String name, CandidateReviewer reviewer) {
        return new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), reviewer, clock, store.view(name));
    }

    private InProcessDelegationCoordinator coordinatorWithoutTimers(String name) {
        return new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store.view(name), false);
    }

    private static void awaitSecondOffer(InProcessDelegationCoordinator coordinator) throws InterruptedException {
        long cursor = 0;
        int attempt = 0;
        while (attempt < 2) {
            var event = coordinator.waitForEvent(TASK, cursor, PATIENCE);
            assertThat(event).as("the offer of attempt 2").isPresent();
            cursor = event.get().cursor();
            attempt = event.get().entry().getCoordinatorFrame().getOffer().getAttempt();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }

    private static WorkerHello hello(String workerId) {
        return WorkerHello.newBuilder()
                .setWorkerId(workerId).setProtocolVersion(1).setProvider("fixture").setModel("fixture-1")
                .addCapabilities(WorkerCapability.newBuilder().setName("structured-delegation")).build();
    }

    private static void awaitExpiry(InProcessDelegationCoordinator coordinator, int attempt)
            throws InterruptedException {
        long cursor = coordinator.transcript().getEntriesList().stream()
                .takeWhile(entry -> !entry.getCoordinatorFrame().hasExpired()).count();
        assertThat(coordinator.waitForEvent(TASK, cursor, PATIENCE)).hasValueSatisfying(event ->
                assertThat(event.entry().getCoordinatorFrame().getExpired().getAttempt()).isEqualTo(attempt));
        assertThat(coordinator.state().clean()).isTrue();
    }

    private static TaskSpec reoffering() {
        return DelegationFixtures.spec("tests").toBuilder()
                .setAutoReoffer(AutoReofferPolicy.newBuilder().setMaxAttempt(2)
                        .setResumeWindow(com.google.protobuf.Duration.newBuilder().setSeconds(60)))
                .build();
    }

    private static CompletionCandidate candidate() {
        return CompletionCandidate.newBuilder().setAttempt(1).setRevision(1).setSummary("done")
                .addCommits(DelegationFixtures.commit("done"))
                .addArtifacts(DelegationFixtures.artifact("done"))
                .addEvidence(DelegationFixtures.evidence("tests")).build();
    }

    /** A worker stream that sends exactly the frames a test asks for. */
    private final class Worker {
        private final Map<String, Long> sequences = new HashMap<>();
        private final StreamObserver<DelegateRequest> requests;
        private Throwable failure;

        Worker(InProcessDelegationCoordinator coordinator, String workerId, long helloSequence) {
            requests = coordinator.delegate(new StreamObserver<>() {
                @Override
                public void onNext(DelegateResponse value) {
                }

                @Override
                public void onError(Throwable error) {
                    failure = error;
                }

                @Override
                public void onCompleted() {
                }
            });
            sequences.put(" 0", helloSequence - 1);
            send("", 0, DelegateRequest.newBuilder().setHello(hello(workerId)));
        }

        void accept(String taskId, int attempt) {
            send(taskId, attempt, DelegateRequest.newBuilder()
                    .setAccept(TaskAccept.newBuilder().setAttempt(attempt)));
        }

        void send(String taskId, int attempt, DelegateRequest.Builder payload) {
            requests.onNext(payload.setFrameId(UUID.randomUUID().toString()).setTaskId(taskId)
                    .setSeq(sequences.merge(taskId + " " + attempt, 1L, Long::sum))
                    .setSentAt(Timestamp.newBuilder().setSeconds(clock.instant().getEpochSecond()))
                    .build());
            assertThat(failure).isNull();
        }

        void checkpoint(String taskId) {
            send(taskId, 1, DelegateRequest.newBuilder().setCheckpoint(Checkpoint.newBuilder()
                    .setAttempt(1).setCheckpointSeq(1).setResumeToken("resume-here")));
        }

        void disconnect() {
            requests.onCompleted();
        }
    }

    /** Sends a task message through the keyed path and runs {@code gap} before it executes. */
    private static final class KeyedMessage extends DelegationAction {
        private static final Caller CALLER = Caller.scoped("poster", Set.of(Scopes.WORKER_COORDINATE));
        private final DelegationMessageAction real;
        private final Runnable gap;

        KeyedMessage(DelegationBridge bridge, Runnable gap) {
            super(bridge);
            this.real = new DelegationMessageAction(bridge);
            this.gap = gap;
        }

        @Override
        public String name() {
            return real.name();
        }

        @Override
        public String description() {
            return real.description();
        }

        @Override
        public Descriptor requestType() {
            return real.requestType();
        }

        @Override
        public Descriptor responseType() {
            return real.responseType();
        }

        Message send(SendTaskMessageRequest request) throws ActionException {
            return executeIdempotent(request.getTaskId(), request.getIdempotencyKey(), request, CALLER,
                    committed -> committed.getFirst().getCoordinatorFrame().getTaskMessage(),
                    binding -> {
                        gap.run();
                        return ((SendTaskMessageResponse) real.execute(
                                request.toBuilder().clearIdempotencyKey().build(),
                                ActionContext.create(), CALLER)).getMessage();
                    });
        }
    }

    /** What the coordinators log while a test runs. */
    private static final class CoordinatorWarnings extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(InProcessDelegationCoordinator.class.getName());
        private final List<String> messages = new CopyOnWriteArrayList<>();
        private final BlockingQueue<Throwable> failure = new LinkedBlockingQueue<>();

        CoordinatorWarnings() {
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            messages.add(record.getMessage());
            if (record.getThrown() != null) {
                failure.add(record.getThrown());
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }

    /** One stored transcript behind named views that refuse a save from an outdated revision. */
    private static final class SharedStore {
        private Transcript stored;
        private long revision;
        private volatile BiConsumer<String, TranscriptEntry> beforeSave = (view, last) -> { };
        private volatile Consumer<TranscriptEntry> afterSave = last -> { };

        synchronized Stream<TranscriptEntry> entries() {
            return stored.getEntriesList().stream();
        }

        /** Removes the hook before the coordinators close, so that no timer still runs into it. */
        AutoCloseable hookUntilTheEnd() {
            return () -> beforeSave = (view, last) -> { };
        }

        TranscriptRepository view(String name) {
            return new TranscriptRepository() {
                private long expected;

                @Override
                public Optional<Transcript> load() {
                    synchronized (SharedStore.this) {
                        expected = revision;
                        return Optional.ofNullable(stored);
                    }
                }

                @Override
                public void save(Transcript transcript) {
                    TranscriptEntry last = transcript.getEntries(transcript.getEntriesCount() - 1);
                    beforeSave.accept(name, last);
                    synchronized (SharedStore.this) {
                        if (revision != expected) {
                            throw new TranscriptConflictException("another revision is stored");
                        }
                        stored = transcript;
                        expected = ++revision;
                    }
                    afterSave.accept(last);
                }

                @Override
                public TranscriptRepository freshForRecovery() {
                    return view(name);
                }
            };
        }
    }

    private static final class MutableClock extends Clock {
        private volatile Instant instant = START;
        private final Set<Thread> timers = ConcurrentHashMap.newKeySet();

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            if (Thread.currentThread().isVirtual()) {
                timers.add(Thread.currentThread());
            }
            return instant;
        }

        private void advance(Duration duration) {
            instant = instant.plus(duration);
        }
    }
}
