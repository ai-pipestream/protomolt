package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.AutoReofferPolicy;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.TaskAccept;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerCapability;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Timestamp;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Timeout;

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
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Coordinators on one shared transcript, their workers, and a clock that the test moves. A timer
 * that goes wrong can keep the coordinator lock for good, and waiting for a lock cannot be
 * interrupted. So each test runs on its own thread, which is left behind when the time is up.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
abstract class CoordinatorLeaseFixture {
    /** As precise as a real clock, and so more precise than the milliseconds of the transcript. */
    static final Instant START = Instant.parse("2026-12-10T06:00:00.123456789Z");
    /** A timer sleeps this long in real time, and again until the test moves the clock. */
    static final Duration LEASE = Duration.ofSeconds(1);
    static final Duration LONG_LEASE = Duration.ofHours(1);
    static final Duration PATIENCE = Duration.ofSeconds(20);
    static final String REVIEWED_TASK = uuid("reviewed-task");
    static final String HEALTHY_WORKER = "healthy-worker";

    final MutableClock clock = new MutableClock();
    final SharedStore store = new SharedStore();

    InProcessDelegationCoordinator coordinator(CandidateReviewer reviewer) {
        return coordinator("coordinator", reviewer);
    }

    InProcessDelegationCoordinator coordinator(String name, CandidateReviewer reviewer) {
        return new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), reviewer, clock, store.view(name));
    }

    /** A coordinator whose clock is {@code ahead} of the one of the others. */
    InProcessDelegationCoordinator coordinatorAhead(String name, Duration ahead) {
        return new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                Clock.offset(clock, ahead), store.view(name));
    }

    InProcessDelegationCoordinator coordinatorWithoutTimers(String name) {
        return new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, store.view(name), false);
    }

    InProcessDelegationCoordinator coordinator(String name, CandidateReviewer reviewer, Duration reviewWindow) {
        return new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), reviewer, clock, store.view(name), reviewWindow);
    }

    /** Waits until the task is offered for the second time, and returns the worker that got it. */
    static String awaitSecondOffer(InProcessDelegationCoordinator coordinator) throws InterruptedException {
        long cursor = 0;
        while (true) {
            var event = coordinator.waitForEvent(TASK, cursor, PATIENCE);
            assertThat(event).as("the offer of attempt 2").isPresent();
            cursor = event.get().cursor();
            if (event.get().entry().getCoordinatorFrame().getOffer().getAttempt() == 2) {
                return event.get().entry().getWorkerId();
            }
        }
    }

    static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }

    static WorkerHello hello(String workerId) {
        return WorkerHello.newBuilder()
                .setWorkerId(workerId).setProtocolVersion(1).setProvider("fixture").setModel("fixture-1")
                .addCapabilities(WorkerCapability.newBuilder().setName("structured-delegation")).build();
    }

    /** Waits for the first expiry in the transcript, which has to be the one of {@code attempt}. */
    static void awaitExpiry(InProcessDelegationCoordinator coordinator, int attempt)
            throws InterruptedException {
        long cursor = 0;
        InProcessDelegationCoordinator.Event event;
        do {
            var next = coordinator.waitForEvent(TASK, cursor, PATIENCE);
            assertThat(next).as("the expiry").isPresent();
            event = next.get();
            cursor = event.cursor();
        } while (!event.entry().getCoordinatorFrame().hasExpired());
        assertThat(event.entry().getCoordinatorFrame().getExpired().getAttempt()).isEqualTo(attempt);
        assertThat(coordinator.state().clean()).isTrue();
    }

    /** Waits until exactly {@code expected} timers are left, and still are after a moment. */
    Set<Thread> theWaitingTimers(int expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (alive().size() != expected && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        Thread.sleep(200);
        assertThat(alive()).as("the timers that wait").hasSize(expected);
        return alive();
    }

    private Set<Thread> alive() {
        return clock.timers.stream().filter(Thread::isAlive).collect(Collectors.toSet());
    }

    static TaskSpec reoffering() {
        return DelegationFixtures.spec("tests").toBuilder()
                .setAutoReoffer(AutoReofferPolicy.newBuilder().setMaxAttempt(2)
                        .setResumeWindow(com.google.protobuf.Duration.newBuilder().setSeconds(60)))
                .build();
    }

    static TaskSpec reofferingToOthers() {
        TaskSpec.Builder spec = reoffering().toBuilder();
        spec.getAutoReofferBuilder().setAllowOtherWorkers(true);
        return spec.build();
    }

    /** Writes something to the task that changes no lease. */
    static void writeInBetween(InProcessDelegationCoordinator coordinator, String text) {
        coordinator.reloadFromTranscript();
        coordinator.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE, text, "", List.of());
    }

    /** Fences {@code coordinator}: {@code other} writes first, so its own write is refused. */
    static void fence(InProcessDelegationCoordinator coordinator, InProcessDelegationCoordinator other) {
        writeInBetween(other, "first");
        assertThatThrownBy(() -> coordinator.sendMessage(WORKER, TASK,
                TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE, "second", "", List.of()))
                .isInstanceOf(TranscriptConflictException.class);
        assertThat(coordinator.isPublicationFenced()).isTrue();
    }

    /** A worker stream that sends exactly the frames a test asks for. */
    final class Worker {
        final Map<String, Long> sequences = new HashMap<>();
        final StreamObserver<DelegateRequest> requests;
        Throwable failure;

        Worker(InProcessDelegationCoordinator coordinator, String workerId, long helloSequence) {
            this(coordinator, hello(workerId), helloSequence);
        }

        Worker(InProcessDelegationCoordinator coordinator, WorkerHello hello, long helloSequence) {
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
            send("", 0, DelegateRequest.newBuilder().setHello(hello));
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

    /** What the coordinators log while a test runs. */
    static final class CoordinatorWarnings extends Handler implements AutoCloseable {
        final Logger logger;
        final List<String> messages = new CopyOnWriteArrayList<>();
        /** The level of each message. */
        final List<Level> levels = new CopyOnWriteArrayList<>();
        final BlockingQueue<Throwable> failure = new LinkedBlockingQueue<>();
        volatile Consumer<String> onMessage = message -> { };

        CoordinatorWarnings() {
            this(InProcessDelegationCoordinator.class);
        }

        CoordinatorWarnings(Class<?> source) {
            logger = Logger.getLogger(source.getName());
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            levels.add(record.getLevel());
            messages.add(record.getMessage());
            onMessage.accept(record.getMessage());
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
    static final class SharedStore {
        private Transcript stored;
        private long revision;
        volatile BiConsumer<String, TranscriptEntry> beforeSave = (view, last) -> { };
        volatile Consumer<TranscriptEntry> afterSave = last -> { };
        volatile Consumer<String> beforeLoad = view -> { };
        volatile Consumer<String> afterLoad = view -> { };
        /** None by default, so that the tests of other things see one load for each deadline. */
        volatile Duration saveTimeout = Duration.ZERO;

        synchronized Stream<TranscriptEntry> entries() {
            return stored.getEntriesList().stream();
        }

        synchronized Transcript stored() {
            return stored;
        }

        /** Replaces what is stored, as a restored backup or a deletion does. */
        synchronized void replace(Transcript transcript) {
            stored = transcript;
            revision++;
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
                    beforeLoad.accept(name);
                    Transcript loaded;
                    synchronized (SharedStore.this) {
                        expected = revision;
                        loaded = stored;
                    }
                    afterLoad.accept(name);
                    return Optional.ofNullable(loaded);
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
                public Duration saveTimeout() {
                    return saveTimeout;
                }

                @Override
                public TranscriptRepository freshForRecovery() {
                    return view(name);
                }
            };
        }
    }

    static final class MutableClock extends Clock {
        volatile Instant instant = START;
        final Set<Thread> timers = ConcurrentHashMap.newKeySet();
        /** How often the timers asked for the time. */
        final AtomicLong reads = new AtomicLong();
        volatile Runnable beforeRead = () -> { };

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
            beforeRead.run();
            if (Thread.currentThread().isVirtual()) {
                timers.add(Thread.currentThread());
                reads.incrementAndGet();
            }
            return instant;
        }

        /** Goes past a time that was rounded up to a millisecond {@code duration} ago. */
        void advance(Duration duration) {
            instant = instant.plus(duration).plusMillis(1);
        }
    }

    static void awaitCount(AtomicInteger count, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (count.get() < expected) {
            assertThat(System.nanoTime()).as("load " + expected).isLessThan(deadline);
            Thread.sleep(10);
        }
    }
}
