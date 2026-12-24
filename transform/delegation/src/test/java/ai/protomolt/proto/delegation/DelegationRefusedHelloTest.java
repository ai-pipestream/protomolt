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
import ai.protomolt.proto.delegation.v1.RequestBinding;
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
import org.junit.jupiter.params.provider.EnumSource;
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
                arguments(named("a sequence that skips one", (Function<WorkerStream, DelegateRequest>)
                        worker -> hello(3, ALLOWED)), "skips expected seq", Status.Code.FAILED_PRECONDITION),
                refused("a frame id that is in use", "different payload", worker -> hello(2, ALLOWED)
                        .toBuilder().setFrameId(worker.sent.getLast().getFrameId()).build()),
                refused("the hello of the connected worker again", "already recorded",
                        worker -> worker.sent.getFirst()),
                notAdmitted("a provider that the policy refuses", "the provider is not allowed",
                        worker -> hello(2, REFUSED)),
                notAdmitted("a decision that cannot be stored", "admission.reason", worker -> hello(2, TOO_LONG)));
    }

    @ParameterizedTest
    @MethodSource("refusedHellos")
    void aRefusedHelloLeavesTheConnectedWorkerAlone(
            Function<WorkerStream, DelegateRequest> secondHello, String reason, Status.Code code) {
        try (var coordinator = coordinator(CandidateReviewer.manual(), repository)) {
            WorkerStream worker = new WorkerStream(coordinator).hello(WORKER, 1, ALLOWED);
            coordinator.offer(WORKER, TASK, SPEC, LEASE);
            worker.accept(1);
            Transcript before = coordinator.transcript();
            var profiles = coordinator.profiles();

            WorkerStream second = new WorkerStream(coordinator);
            second.requests.onNext(secondHello.apply(worker));

            assertThat(second.error).isNotNull().hasMessageContaining(reason);
            assertThat(Status.fromThrowable(second.error).getCode()).isEqualTo(code);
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

    enum FailedSave { ANY_OF_THE_HELLO, THE_ONE_WITH_THE_ANSWER, REPORTED_AS_FAILED_BUT_STORED }

    /** The hello or the answer to it is not stored, or nobody knows, and publication is fenced. */
    @ParameterizedTest
    @EnumSource
    void aHelloThatCannotBeSavedLeavesTheConnectedWorkerAloneAfterTheReload(FailedSave failedSave) {
        boolean[] failing = {false};
        TranscriptRepository unreliable = new TranscriptRepository() {
            @Override
            public Optional<Transcript> load() {
                return repository.load();
            }

            @Override
            public void save(Transcript transcript) {
                boolean answered = transcript.getEntries(transcript.getEntriesCount() - 1)
                        .getCoordinatorFrame().hasAdmission();
                boolean fails = failing[0] && (answered || failedSave == FailedSave.ANY_OF_THE_HELLO);
                if (!fails || failedSave == FailedSave.REPORTED_AS_FAILED_BUT_STORED) {
                    repository.save(transcript);
                }
                if (fails) {
                    throw new TranscriptConflictException("another revision is stored");
                }
            }
        };
        try (var coordinator = coordinator(CandidateReviewer.manual(), unreliable)) {
            WorkerStream worker = new WorkerStream(coordinator).hello(WORKER, 1, ALLOWED);
            coordinator.offer(WORKER, TASK, SPEC, LEASE);
            worker.accept(1);

            failing[0] = true;
            WorkerStream second = new WorkerStream(coordinator);
            second.requests.onNext(hello(2, ALLOWED));
            assertThat(second.error).isNotNull().hasMessageContaining("another revision is stored");
            failing[0] = false;
            coordinator.reloadFromTranscript();

            worker.heartbeat(1);
            assertThat(worker.error).isNull();
            assertThat(worker.received.getLast().hasRenewal()).isTrue();
        }
    }

    /** The refused stream stays open, but its worker id is free. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRefusedStreamDoesNotKeepTheWorkerOut(boolean ensured) {
        try (var coordinator = coordinator(CandidateReviewer.manual(), repository);
             var bridge = new DelegationBridge(coordinator)) {
            WorkerStream stray = new WorkerStream(coordinator).hello(WORKER, 1, REFUSED);
            assertThat(stray.received).singleElement().matches(DelegateResponse::hasAdmission);

            assertThat(register(bridge, ALLOWED, ensured).admitted()).isTrue();

            coordinator.offer(WORKER, TASK, SPEC, LEASE);
            bridge.accept(WORKER, TASK, 1);
            assertThat(coordinator.state().tasks().get(TASK).phase()).isEqualTo(Phase.LEASED);
            assertThat(stray.received).as("frames about the task").hasSize(1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aWorkerThatWasRefusedCanRegisterAgain(boolean ensured) {
        try (var coordinator = coordinator(CandidateReviewer.manual(), repository);
             var bridge = new DelegationBridge(coordinator)) {
            for (int attempt = 0; attempt < 2; attempt++) {
                assertThat(register(bridge, REFUSED, ensured).reason()).isEqualTo("the provider is not allowed");
            }

            assertThat(register(bridge, ALLOWED, ensured).admitted()).isTrue();

            assertThat(coordinator.workers()).singleElement().matches(view -> view.admitted() && view.connected());
            coordinator.offer(WORKER, TASK, SPEC, LEASE);
            bridge.accept(WORKER, TASK, 1);
            assertThatThrownBy(() -> bridge.registerWorker(helloOf(WORKER, ALLOWED)))
                    .hasMessageContaining("already registered");
        }
    }

    /** The directory shows it as disconnected, also after the first refusal, which is stored. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aWorkerThatWasRefusedIsNotShownAsConnected(boolean ensured) {
        try (var coordinator = coordinator(CandidateReviewer.manual(), repository);
             var bridge = new DelegationBridge(coordinator)) {
            for (int attempt = 0; attempt < 2; attempt++) {
                assertThat(register(bridge, REFUSED, ensured).admitted()).isFalse();
                assertThat(coordinator.workers()).singleElement()
                        .matches(view -> !view.admitted() && !view.connected());
                assertThatThrownBy(() -> bridge.accept(WORKER, TASK, 1))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("not registered");
            }
        }
    }

    /** The first refusal after an admission is stored. Later ones are answered only. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRefusedWorkerThatKeepsRegisteringDoesNotFillTheTranscript(boolean ensured) {
        int[] refusals = {0};
        AdmissionPolicy policy = hello -> hello.getProvider().equals(REFUSED)
                ? AdmissionPolicy.Decision.reject("refused " + ++refusals[0]) : AdmissionPolicy.Decision.admit();
        try (var coordinator = new InProcessDelegationCoordinator(
                     policy, CandidateReviewer.manual(), clock, repository);
             var bridge = new DelegationBridge(coordinator)) {
            for (int attempt = 1; attempt <= 5; attempt++) {
                var answer = register(bridge, REFUSED, ensured);
                assertThat(answer.admitted()).isFalse();
                assertThat(answer.reason()).isEqualTo("refused " + attempt);
                assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(2);
            }

            assertThat(register(bridge, ALLOWED, ensured).admitted()).isTrue();
            bridge.close();
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(4);
        }
        try (var restarted = new InProcessDelegationCoordinator(
                     policy, CandidateReviewer.manual(), clock, repository);
             var bridge = new DelegationBridge(restarted)) {
            register(bridge, REFUSED, ensured);
            assertThat(restarted.transcript().getEntriesCount()).as("refused after an admission").isEqualTo(6);
            register(bridge, REFUSED, ensured);
            assertThat(restarted.transcript().getEntriesCount()).isEqualTo(6);
            assertThat(answers(restarted)).containsExactly("refused 1", "", "refused 6");
        }
        try (var restarted = coordinator(CandidateReviewer.manual(), repository);
             var bridge = new DelegationBridge(restarted)) {
            assertThat(restarted.workers()).singleElement().matches(view -> !view.admitted());
            assertThat(register(bridge, REFUSED, ensured).admitted()).isFalse();
            assertThat(restarted.transcript().getEntriesCount()).as("refused before the restart").isEqualTo(6);
            assertThat(register(bridge, ALLOWED, ensured).admitted()).isTrue();
            assertLoads(restarted.transcript());
        }
    }

    /** A refusal that is not stored does not use the number of its hello. */
    @Test
    void aRepeatedRefusalOfAStreamEndsItAndLeavesItsNumberFree() {
        try (var coordinator = coordinator(CandidateReviewer.manual(), repository)) {
            new WorkerStream(coordinator).hello(WORKER, 1, REFUSED);

            for (int attempt = 0; attempt < 2; attempt++) {
                WorkerStream again = new WorkerStream(coordinator).hello(WORKER, 2, REFUSED);
                assertThat(again.received).isEmpty();
                assertThat(Status.fromThrowable(again.error)).satisfies(status -> {
                    assertThat(status.getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
                    assertThat(status.getDescription()).isEqualTo("the provider is not allowed");
                });
            }

            assertThat(new WorkerStream(coordinator).hello(WORKER, 2, ALLOWED).received).singleElement()
                    .matches(frame -> frame.getAdmission().getAdmitted());
        }
    }

    /** An earlier version could stop after it had stored a hello and before the answer. */
    @Test
    void aRefusalIsStoredWhenTheHelloBeforeItHasNoAnswer() {
        try (var first = coordinator(CandidateReviewer.manual(), repository)) {
            new WorkerStream(first).hello(WORKER, 1, REFUSED);
        }
        Transcript answered = repository.load().orElseThrow();
        var stored = new InMemoryTranscriptRepository();
        stored.save(answered.toBuilder().removeEntries(1).build());
        try (var restarted = coordinator(CandidateReviewer.manual(), stored)) {
            assertThat(new WorkerStream(restarted).hello(WORKER, 2, REFUSED).received).hasSize(1);
            assertThat(answers(restarted)).containsExactly("the provider is not allowed");
        }
    }

    /** The answer is the decision, also for a worker that is connected on a stream of its own. */
    @Test
    void theBridgeAnswersWithTheRefusalOfAWorkerThatIsConnectedElsewhere() {
        try (var coordinator = coordinator(CandidateReviewer.manual(), repository);
             var bridge = new DelegationBridge(coordinator)) {
            WorkerStream worker = new WorkerStream(coordinator).hello(WORKER, 1, ALLOWED);
            RequestBinding key = RequestBinding.newBuilder().setIdempotencyKey("one").build();

            var answer = bridge.registerWorker(helloOf(WORKER, REFUSED), key);

            assertThat(answer).isEqualTo(new DelegationBridge.WorkerRegistration(
                    WORKER, false, "", "the provider is not allowed"));
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(2);
            assertThat(bridge.liveKeyedRegistration(WORKER)).isEmpty();
            coordinator.offer(WORKER, TASK, SPEC, LEASE);
            worker.accept(1);
            assertThat(worker.error).isNull();
        }
    }

    /** This coordinator does not know that the worker is connected to another one. */
    @Test
    void aWorkerThatAnotherCoordinatorRefusedConnectsAgainAndKeepsItsTask() {
        try (var here = coordinator(CandidateReviewer.manual(), repository)) {
            WorkerStream worker = new WorkerStream(here).hello(WORKER, 1, ALLOWED);
            here.offer(WORKER, TASK, SPEC, LEASE);
            worker.accept(1);
            try (var elsewhere = coordinator(CandidateReviewer.manual(), repository)) {
                assertThat(new WorkerStream(elsewhere).hello(WORKER, 2, REFUSED).received).hasSize(1);
            }

            here.reloadFromTranscript();

            assertThat(Status.fromThrowable(worker.error).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
            WorkerStream again = new WorkerStream(here).hello(WORKER, 3, ALLOWED);
            again.sequences.putAll(worker.sequences);
            again.heartbeat(1);
            assertThat(again.error).isNull();
            assertThat(again.received.getLast().hasRenewal()).isTrue();
            assertLoads(here.transcript());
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
    void aLeaseThatEndedDuringARestartMovesOnWhenItsWorkerIsRefused() throws Exception {
        try (var first = coordinator(CandidateReviewer.manual(), repository)) {
            leasedWithCheckpoint(first);
        }
        clock.advance(LEASE);
        try (var restarted = coordinator(CandidateReviewer.manual(), repository)) {
            WorkerStream other = new WorkerStream(restarted).hello(OTHER, 1, ALLOWED);
            WorkerStream returned = new WorkerStream(restarted).hello(WORKER, 2, REFUSED);

            assertThat(returned.error).isNull();
            assertThat(returned.received).hasSize(1);
            awaitOffer(restarted, 2);
            assertThat(other.received.getLast().getOffer().getAttempt()).isEqualTo(2);
            assertThat(restarted.state().clean()).isTrue();
        }
    }

    /**
     * A restart gives a lease its timer back when its worker says hello, also when the refusal of
     * that hello is not stored, because the worker was refused before the restart too.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRestoredLeaseEndsWhenItsWorkerIsRefusedAgain(boolean endedDuringTheRestart) throws Exception {
        try (var first = coordinator(CandidateReviewer.manual(), repository)) {
            leasedWithCheckpoint(first).requests.onCompleted();
            new WorkerStream(first).hello(WORKER, 2, REFUSED);
        }
        if (endedDuringTheRestart) {
            clock.advance(LEASE);
        }
        try (var restarted = coordinator(CandidateReviewer.manual(), repository)) {
            WorkerStream other = new WorkerStream(restarted).hello(OTHER, 1, ALLOWED);
            long entries = restarted.transcript().getEntriesCount();
            new WorkerStream(restarted).hello(WORKER, 3, REFUSED);
            if (!endedDuringTheRestart) {
                assertThat(restarted.transcript().getEntriesCount()).isEqualTo(entries);
                clock.advance(LEASE);
            }

            awaitOffer(restarted, 2);
            assertThat(other.received.getLast().getOffer().getAttempt()).isEqualTo(2);
            assertLoads(restarted.transcript());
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

    private static DelegationBridge.WorkerRegistration register(DelegationBridge bridge, String provider,
                                                                boolean ensured) {
        WorkerHello hello = helloOf(WORKER, provider);
        return ensured ? bridge.ensureWorker(hello) : bridge.registerWorker(hello);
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

    /** The reasons of the stored answers to a hello, empty for an admission. */
    private static List<String> answers(InProcessDelegationCoordinator coordinator) {
        return coordinator.transcript().getEntriesList().stream()
                .filter(entry -> entry.getCoordinatorFrame().hasAdmission())
                .map(entry -> entry.getCoordinatorFrame().getAdmission().getReason()).toList();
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
        return arguments(named(name, hello), reason, Status.Code.INVALID_ARGUMENT);
    }

    private static Arguments notAdmitted(String name, String reason,
                                         Function<WorkerStream, DelegateRequest> hello) {
        return arguments(named(name, hello), reason, Status.Code.PERMISSION_DENIED);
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
