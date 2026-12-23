package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Phase;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.ReviewStatus;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.AutoReofferPolicy;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RetryCandidateReviewRequest;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.TaskAccept;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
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
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Stream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * A refused hello leaves the worker that is connected under the same id alone, and a worker that
 * is refused when it comes back does not keep its task.
 */
class DelegationRefusedHelloTest {

    private static final String OTHER = DelegationFixtures.SECOND_WORKER;
    private static final TaskSpec SPEC = DelegationFixtures.spec("tests");
    private static final Duration LEASE = Duration.ofSeconds(1);
    private static final Duration PATIENCE = Duration.ofSeconds(20);
    private static final String ALLOWED = "allowed";
    private static final String REFUSED = "refused";
    private static final String TOO_LONG = "too-long";

    private final TestClock clock = new TestClock();
    private final InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();

    /** Admits by provider. The last kind of decision is one that no transcript can hold. */
    private static final AdmissionPolicy POLICY = hello -> switch (hello.getProvider()) {
        case REFUSED -> AdmissionPolicy.Decision.reject("the provider is not allowed");
        case TOO_LONG -> new AdmissionPolicy.Decision(true, "x".repeat(3_000));
        default -> AdmissionPolicy.Decision.admit();
    };

    static Stream<Arguments> refusedHellos() {
        return Stream.of(
                refused("a second process that starts at sequence 1", "rewinds", worker -> hello(1, ALLOWED)),
                refused("a sequence that skips one", "skips expected seq", worker -> hello(3, ALLOWED)),
                refused("a frame id that is in use", "different payload", worker -> hello(2, ALLOWED)
                        .toBuilder().setFrameId(worker.sent.getLast().getFrameId()).build()),
                refused("the hello of the connected worker again", "already recorded",
                        worker -> worker.sent.getFirst()),
                refused("a provider that the policy refuses", "the provider is not allowed",
                        worker -> hello(2, REFUSED)),
                refused("a decision that cannot be stored", "admission.reason", worker -> hello(2, TOO_LONG)));
    }

    @ParameterizedTest
    @MethodSource("refusedHellos")
    void aRefusedHelloLeavesTheConnectedWorkerAlone(
            Function<WorkerStream, DelegateRequest> secondHello, String reason) {
        try (var coordinator = coordinator(CandidateReviewer.manual(), repository)) {
            WorkerStream worker = new WorkerStream(coordinator).hello(WORKER, 1, ALLOWED);
            coordinator.offer(WORKER, TASK, SPEC, LEASE);
            worker.accept(1);
            Transcript before = coordinator.transcript();
            var profiles = coordinator.profiles();

            WorkerStream second = new WorkerStream(coordinator);
            second.requests.onNext(secondHello.apply(worker));

            assertThat(second.error).isNotNull().hasMessageContaining(reason);
            assertThat(Status.fromThrowable(second.error).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(second.received).isEmpty();
            assertThat(coordinator.transcript()).isEqualTo(before);
            assertThat(repository.load()).contains(before);
            assertThat(coordinator.workers()).singleElement().satisfies(view -> {
                assertThat(view.connected()).isTrue();
                assertThat(view.admitted()).isTrue();
                assertThat(view.hello()).isEqualTo(worker.sent.getFirst().getHello());
            });

            second.requests.onCompleted();
            worker.heartbeat(1);
            assertThat(worker.error).isNull();
            assertThat(worker.received.getLast().hasRenewal()).isTrue();
            assertThat(coordinator.state().clean()).isTrue();
            assertThat(coordinator.profiles()).isEqualTo(profiles);
        }
    }

    /** Another coordinator wrote first, so the hello is not stored and publication is fenced. */
    @Test
    void aHelloThatCannotBeSavedLeavesTheConnectedWorkerAloneAfterTheReload() {
        boolean[] conflict = {false};
        TranscriptRepository conflicting = new TranscriptRepository() {
            @Override
            public Optional<Transcript> load() {
                return repository.load();
            }

            @Override
            public void save(Transcript transcript) {
                if (conflict[0]) {
                    throw new TranscriptConflictException("another revision is stored");
                }
                repository.save(transcript);
            }
        };
        try (var coordinator = coordinator(CandidateReviewer.manual(), conflicting)) {
            WorkerStream worker = new WorkerStream(coordinator).hello(WORKER, 1, ALLOWED);
            coordinator.offer(WORKER, TASK, SPEC, LEASE);
            worker.accept(1);

            conflict[0] = true;
            WorkerStream second = new WorkerStream(coordinator);
            second.requests.onNext(hello(2, ALLOWED));
            assertThat(second.error).isNotNull().hasMessageContaining("another revision is stored");
            conflict[0] = false;
            coordinator.reloadFromTranscript();

            worker.heartbeat(1);
            assertThat(worker.error).isNull();
            assertThat(worker.received.getLast().hasRenewal()).isTrue();
        }
    }

    @Test
    void theLeaseOfAWorkerThatIsRefusedWhenItComesBackMovesToAnotherWorker() throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual(), repository)) {
            WorkerStream worker = leasedWithCheckpoint(coordinator);
            WorkerStream other = new WorkerStream(coordinator).hello(OTHER, 1, ALLOWED);
            worker.requests.onCompleted();
            WorkerStream returned = new WorkerStream(coordinator).hello(WORKER, 2, REFUSED);
            assertThat(returned.received).singleElement()
                    .matches(frame -> frame.hasAdmission() && !frame.getAdmission().getAdmitted());
            assertThatThrownBy(() -> message(coordinator)).hasMessageContaining("not admitted");

            clock.advance(LEASE);

            awaitOffer(coordinator, 2);
            assertThat(other.received.getLast().getOffer().getAttempt()).isEqualTo(2);
            assertThat(coordinator.state().tasks().get(TASK).phase()).isEqualTo(Phase.OFFERED);
            assertThat(coordinator.state().clean()).isTrue();
            assertThat(returned.error).isNull();
            assertThat(returned.received).as("frames about the task").hasSize(1);
            // The task is gone for good, so a sender must not wait for the worker to come back.
            assertThatThrownBy(() -> message(coordinator)).isInstanceOf(TaskNotAssignedException.class);
            assertLoads(coordinator.transcript());
        }
    }

    @Test
    void aLeaseThatEndedDuringARestartMovesOnWhenItsWorkerIsRefused() {
        try (var first = coordinator(CandidateReviewer.manual(), repository)) {
            leasedWithCheckpoint(first);
        }
        clock.advance(LEASE);
        try (var restarted = coordinator(CandidateReviewer.manual(), repository)) {
            WorkerStream other = new WorkerStream(restarted).hello(OTHER, 1, ALLOWED);
            WorkerStream returned = new WorkerStream(restarted).hello(WORKER, 2, REFUSED);

            assertThat(returned.error).isNull();
            assertThat(returned.received).hasSize(1);
            assertThat(other.received.getLast().getOffer().getAttempt()).isEqualTo(2);
            assertThat(restarted.state().clean()).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aTaskOfARefusedWorkerCanBeCancelledAndOfferedToAnotherOne(boolean accepted) {
        try (var coordinator = coordinator(CandidateReviewer.manual(), repository)) {
            WorkerStream worker = new WorkerStream(coordinator).hello(WORKER, 1, ALLOWED);
            WorkerStream other = new WorkerStream(coordinator).hello(OTHER, 1, ALLOWED);
            coordinator.offer(WORKER, TASK, SPEC, Duration.ofHours(1));
            if (accepted) {
                worker.accept(1);
            }
            worker.requests.onCompleted();
            new WorkerStream(coordinator).hello(WORKER, 2, REFUSED);

            coordinator.cancel(TASK, "the worker is gone");
            coordinator.offer(OTHER, TASK, SPEC, Duration.ofHours(1));

            assertThat(other.received.getLast().getOffer().getAttempt()).isEqualTo(2);
            assertLoads(coordinator.transcript());
        }
    }

    @Test
    void theCandidateOfARefusedWorkerCanStillBeReviewed() throws Exception {
        CountDownLatch refused = new CountDownLatch(1);
        try (var coordinator = coordinator(context -> {
            refused.await();
            return CandidateReviewer.ReviewDecision.pending();
        }, repository)) {
            WorkerStream worker = new WorkerStream(coordinator).hello(WORKER, 1, ALLOWED);
            coordinator.offer(WORKER, TASK, SPEC, LEASE);
            worker.accept(1);
            worker.complete(1, 1);
            worker.requests.onCompleted();
            new WorkerStream(coordinator).hello(WORKER, 2, REFUSED);
            long seen = coordinator.transcript().getEntriesCount();
            refused.countDown();
            assertThat(coordinator.waitForEvent(TASK, seen, PATIENCE)).hasValueSatisfying(event ->
                    assertThat(event.entry().getCoordinatorFrame().hasReviewDeferred()).isTrue());

            coordinator.review(TASK, 1, 1, CandidateReviewer.ReviewDecision.revise("again", List.of()));
            assertThat(coordinator.state().tasks().get(TASK).phase()).isEqualTo(Phase.LEASED);
            seen = coordinator.transcript().getEntriesCount();
            clock.advance(LEASE);
            assertThat(coordinator.waitForEvent(TASK, seen, PATIENCE)).hasValueSatisfying(event ->
                    assertThat(event.entry().getCoordinatorFrame().hasExpired()).isTrue());
            assertLoads(coordinator.transcript());
        }
    }

    /**
     * The worker of a running review said hello again just before the coordinator stopped, and
     * was refused, or its admission was not stored any more.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aCoordinatorStartsWithTheRunningReviewOfAWorkerThatIsNotAdmitted(boolean refusalStored)
            throws Exception {
        CountDownLatch reviewing = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        Transcript stopped;
        try (var first = coordinator(context -> {
            reviewing.countDown();
            never.await();
            return CandidateReviewer.ReviewDecision.pending();
        }, repository)) {
            WorkerStream worker = new WorkerStream(first).hello(WORKER, 1, ALLOWED);
            first.offer(WORKER, TASK, SPEC, LEASE);
            worker.accept(1);
            worker.complete(1, 1);
            assertThat(reviewing.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
            worker.requests.onCompleted();
            new WorkerStream(first).hello(WORKER, 2, REFUSED);
            stopped = first.transcript();
        }
        var stored = new InMemoryTranscriptRepository();
        stored.save(refusalStored ? stopped
                : stopped.toBuilder().removeEntries(stopped.getEntriesCount() - 1).build());

        try (var restarted = coordinator(
                context -> CandidateReviewer.ReviewDecision.accept("good"), stored)) {
            DelegationReducer.TaskState task = restarted.state().tasks().get(TASK);
            assertThat(task.review().status()).isEqualTo(ReviewStatus.FAILED);
            long seen = restarted.transcript().getEntriesCount();

            restarted.retryCandidateReview(RetryCandidateReviewRequest.newBuilder()
                    .setTaskId(TASK).setAttempt(1).setRevision(1).setRetryId(UUID.randomUUID().toString())
                    .setExpectedInvocationId(task.review().started().getIdentity().getInvocationId())
                    .build());

            assertThat(restarted.waitForEvent(TASK, seen + 1, PATIENCE)).hasValueSatisfying(event ->
                    assertThat(event.entry().getCoordinatorFrame().hasAccepted()).isTrue());
            assertLoads(restarted.transcript());
        }
    }

    private WorkerStream leasedWithCheckpoint(InProcessDelegationCoordinator coordinator) {
        WorkerStream worker = new WorkerStream(coordinator).hello(WORKER, 1, ALLOWED);
        coordinator.offer(WORKER, TASK, SPEC.toBuilder()
                .setAutoReoffer(AutoReofferPolicy.newBuilder().setMaxAttempt(2).setAllowOtherWorkers(true)
                        .setResumeWindow(com.google.protobuf.Duration.newBuilder().setSeconds(60)))
                .build(), LEASE);
        worker.accept(1);
        worker.send(1, DelegateRequest.newBuilder().setCheckpoint(Checkpoint.newBuilder()
                .setAttempt(1).setCheckpointSeq(1).setResumeToken("resume-here")));
        return worker;
    }

    private static void message(InProcessDelegationCoordinator coordinator) {
        coordinator.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "hello?", "", List.of());
    }

    private void assertLoads(Transcript transcript) {
        var stored = new InMemoryTranscriptRepository();
        stored.save(transcript);
        try (var loaded = coordinator(CandidateReviewer.manual(), stored)) {
            assertThat(loaded.transcript()).isEqualTo(transcript);
        }
    }

    private static void awaitOffer(InProcessDelegationCoordinator coordinator, int attempt)
            throws InterruptedException {
        long cursor = 0;
        int offered = 0;
        while (offered < attempt) {
            var event = coordinator.waitForEvent(TASK, cursor, PATIENCE);
            assertThat(event).as("the offer of attempt " + attempt).isPresent();
            cursor = event.get().cursor();
            offered = event.get().entry().getCoordinatorFrame().getOffer().getAttempt();
        }
    }

    private InProcessDelegationCoordinator coordinator(CandidateReviewer reviewer,
                                                       TranscriptRepository transcripts) {
        return new InProcessDelegationCoordinator(POLICY, reviewer, clock, transcripts);
    }

    private static Arguments refused(String name, String reason, Function<WorkerStream, DelegateRequest> hello) {
        return arguments(named(name, hello), reason);
    }

    /** A hello of another process, which also brings a profile that nobody else has. */
    private static DelegateRequest hello(long sequence, String provider) {
        return frame(sequence).setHello(helloOf(WORKER, provider).toBuilder()
                .addProfiles(ModelProfile.newBuilder().setProfileId("stray-profile")
                        .setProvider(provider).setModelId("stray-1").addTierTags("tier-1").setContextWindow(8_000)
                        .setStructuredOutput(StructuredOutput.STRUCTURED_OUTPUT_PROMPTED)
                        .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD).setCurrency("USD")
                        .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(60)))).build();
    }

    private static WorkerHello helloOf(String workerId, String provider) {
        return WorkerHello.newBuilder().setWorkerId(workerId).setProtocolVersion(1)
                .setProvider(provider).setModel("fixture-1").build();
    }

    private static DelegateRequest.Builder frame(long sequence) {
        return DelegateRequest.newBuilder().setFrameId(UUID.randomUUID().toString()).setSeq(sequence)
                .setSentAt(Timestamp.newBuilder().setSeconds(TestClock.START.getEpochSecond()));
    }

    /** One worker stream that keeps what it sent and received. */
    private static final class WorkerStream implements StreamObserver<DelegateResponse> {
        private final List<DelegateRequest> sent = new CopyOnWriteArrayList<>();
        private final List<DelegateResponse> received = new CopyOnWriteArrayList<>();
        private final Map<Integer, Long> sequences = new HashMap<>();
        private final StreamObserver<DelegateRequest> requests;
        private volatile Throwable error;

        WorkerStream(InProcessDelegationCoordinator coordinator) {
            requests = coordinator.delegate(this);
        }

        WorkerStream hello(String workerId, long sequence, String provider) {
            return send(frame(sequence).setHello(helloOf(workerId, provider)));
        }

        void accept(int attempt) {
            send(attempt, DelegateRequest.newBuilder().setAccept(TaskAccept.newBuilder().setAttempt(attempt)));
        }

        void heartbeat(int attempt) {
            send(attempt, DelegateRequest.newBuilder().setHeartbeat(Heartbeat.newBuilder().setAttempt(attempt)));
        }

        void complete(int attempt, int revision) {
            send(attempt, DelegateRequest.newBuilder().setCompletion(CompletionCandidate.newBuilder()
                    .setAttempt(attempt).setRevision(revision).setSummary("done")
                    .addCommits(DelegationFixtures.commit("done"))
                    .addEvidence(DelegationFixtures.evidence("tests"))));
        }

        void send(int attempt, DelegateRequest.Builder payload) {
            send(frame(sequences.merge(attempt, 1L, Long::sum)).setTaskId(TASK).mergeFrom(payload.build()));
        }

        private WorkerStream send(DelegateRequest.Builder frame) {
            sent.add(frame.build());
            requests.onNext(sent.getLast());
            return this;
        }

        @Override
        public void onNext(DelegateResponse value) {
            received.add(value);
        }

        @Override
        public void onError(Throwable throwable) {
            error = throwable;
        }

        @Override
        public void onCompleted() {
        }
    }

    private static final class TestClock extends Clock {
        private static final Instant START = Instant.parse("2026-12-10T06:00:00Z");
        private volatile Instant instant = START;

        void advance(Duration duration) {
            instant = instant.plus(duration);
        }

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
            return instant;
        }
    }
}
