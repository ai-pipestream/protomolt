package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;

import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;

import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.TaskMessage;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.WorkerCapability;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Timestamp;
import com.google.protobuf.UnknownFieldSet;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.spec;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TranscriptRepositoryCoordinatorTest {

    private static final Instant NOW = Instant.parse("2026-08-11T12:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    @Test
    void concurrentCoordinatorsCannotReplaceEachOthersConfirmedMessages() throws Exception {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        Transcript initial = candidateAwaitingReview();
        repository.save(initial);
        try (var first = new InProcessDelegationCoordinator(
                    AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository);
                var second = new InProcessDelegationCoordinator(
                    AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository);
                var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            var results = List.of(first, second).stream().map(coordinator -> workers.submit(() -> {
                ready.countDown();
                // The test thread always releases start, so this wait needs no time bound.
                start.await();
                try {
                    coordinator.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE,
                            coordinator == first ? "first writer" : "second writer", "", List.of());
                    return true;
                } catch (IllegalStateException conflict) {
                    assertThat(conflict).hasMessage("transcript publication is unavailable")
                            .hasRootCauseMessage("transcript must preserve confirmed history");
                    return false;
                }
            })).toList();
            try {
                assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                start.countDown();
            }
            boolean firstWon = results.get(0).get(5, TimeUnit.SECONDS);
            boolean secondWon = results.get(1).get(5, TimeUnit.SECONDS);
            assertThat(firstWon).isNotEqualTo(secondWon);
            var winner = firstWon ? first : second;
            var loser = firstWon ? second : first;
            Transcript confirmed = repository.load().orElseThrow();
            assertThat(confirmed).isEqualTo(winner.transcript());
            assertThat(confirmed.getEntriesCount()).isEqualTo(initial.getEntriesCount() + 1);
            assertThat(confirmed.getEntriesList().subList(0, initial.getEntriesCount()))
                    .containsExactlyElementsOf(initial.getEntriesList());
            assertThatThrownBy(loser::state).hasMessage("transcript publication is unavailable");
            assertThatThrownBy(loser::transcript).hasMessage("transcript publication is unavailable");
            assertThatThrownBy(() -> loser.eventsAfter(TASK, 0))
                    .hasMessage("transcript publication is unavailable");
            assertThatThrownBy(() -> loser.sendMessage(WORKER, TASK,
                    TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "stale retry", "", List.of()))
                    .hasMessage("transcript publication is unavailable");
            assertThat(repository.load()).contains(confirmed);

            try (var recovered = new InProcessDelegationCoordinator(
                    AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
                recovered.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE,
                        "after recovery", "", List.of());
                Transcript continued = repository.load().orElseThrow();
                assertThat(continued.getEntriesList().subList(0, confirmed.getEntriesCount()))
                        .containsExactlyElementsOf(confirmed.getEntriesList());
                assertThat(continued.getEntriesCount()).isEqualTo(confirmed.getEntriesCount() + 1);
                assertThat(recovered.state().clean()).isTrue();
            }
        }
    }

    @Test
    void staleCoordinatorDoesNotAdmitWorkerOrEraseTheOtherCoordinatorsHandshake() {
        var repository = new InMemoryTranscriptRepository();
        try (var first = new InProcessDelegationCoordinator(
                    AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository);
                var stale = new InProcessDelegationCoordinator(
                    AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            var admitted = new CapturingResponses();
            first.delegate(admitted).onNext(helloFrame(1, "winning-hello"));
            assertThat(admitted.values).hasSize(1);
            Transcript confirmed = repository.load().orElseThrow();
            var refused = new CapturingResponses();
            stale.delegate(refused).onNext(helloFrame(1, "stale-hello"));
            assertThat(refused.values).isEmpty();
            assertThat(refused.error).isInstanceOf(StatusRuntimeException.class);
            assertThat(Status.fromThrowable(refused.error).getCode()).isEqualTo(Status.Code.INTERNAL);
            assertThat(repository.load()).contains(confirmed);
            assertThatThrownBy(() -> stale.eventsAfter("", 0))
                    .hasMessage("transcript publication is unavailable");
        }
    }

    @Test
    void pendingWatchesWakeWhenAnotherCoordinatorWinsPublication() throws Exception {
        var repository = new InMemoryTranscriptRepository();
        var initial = candidateAwaitingReview();
        repository.save(initial);
        try (var winner = new InProcessDelegationCoordinator(
                    AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository);
                var stale = new InProcessDelegationCoordinator(
                    AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            winner.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "committed", "", List.of());
            var confirmed = winner.transcript();
            assertWatchersWakeOnFence(stale, initial.getEntriesCount(), () ->
                    assertThatThrownBy(() -> stale.sendMessage(WORKER, TASK,
                            TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "divergent", "", List.of()))
                            .hasRootCauseMessage("transcript must preserve confirmed history"));
            assertThat(repository.load()).contains(confirmed);
            assertThat(winner.eventsAfter(TASK, initial.getEntriesCount())).singleElement()
                    .satisfies(event -> assertThat(event.entry()).isEqualTo(confirmed.getEntriesList().getLast()));
        }
    }

    @Test
    void pendingWatchesWakeWhenPublicationCommitsBeforeAnError() throws Exception {
        var repository = new InMemoryTranscriptRepository();
        var initial = candidateAwaitingReview();
        repository.save(initial);
        var lostAcknowledgement = new AssertionError("acknowledgement lost");
        TranscriptRepository uncertain = new TranscriptRepository() {
            @Override public Optional<Transcript> load() { return repository.load(); }
            @Override public void save(Transcript candidate) {
                repository.save(candidate);
                throw lostAcknowledgement;
            }
        };
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, uncertain)) {
            assertWatchersWakeOnFence(coordinator, initial.getEntriesCount(), () ->
                    assertThatThrownBy(() -> coordinator.sendMessage(WORKER, TASK,
                            TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "committed", "", List.of()))
                            .isSameAs(lostAcknowledgement));
        }
        try (var recovered = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            var persisted = repository.load().orElseThrow();
            assertThat(persisted.getEntriesCount()).isEqualTo(initial.getEntriesCount() + 1);
            assertThat(recovered.eventsAfter(TASK, initial.getEntriesCount())).singleElement()
                    .satisfies(event -> assertThat(event.entry()).isEqualTo(persisted.getEntriesList().getLast()));
        }
    }

    private static void assertWatchersWakeOnFence(InProcessDelegationCoordinator coordinator,
            long cursor, Runnable publish) throws Exception {
        var watchers = new ArrayList<FutureTask<Void>>();
        try {
            for (String filter : List.of("", TASK)) {
                var watch = new FutureTask<Void>(() -> {
                    assertThatThrownBy(() -> coordinator.waitForEvent(filter, cursor, Duration.ofHours(1)))
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessage("transcript publication is unavailable");
                    return null;
                });
                watchers.add(watch);
                Thread thread = Thread.ofPlatform().daemon().start(watch);
                // The watch's only timed wait is the event condition. Publish after both watches have parked.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (thread.getState() != Thread.State.TIMED_WAITING && !watch.isDone()
                        && System.nanoTime() < deadline) {
                    Thread.yield();
                }
                assertThat(thread.getState()).isEqualTo(Thread.State.TIMED_WAITING);
            }
            publish.run();
            for (var watch : watchers) watch.get(5, TimeUnit.SECONDS);
        } finally {
            watchers.forEach(watch -> watch.cancel(true));
        }
    }

    @Test
    void inMemoryRepositoryRefusesTruncationButAcceptsAnIdenticalSnapshot() {
        var repository = new InMemoryTranscriptRepository();
        Transcript confirmed = candidateAwaitingReview();
        repository.save(confirmed);
        repository.save(confirmed);
        assertThatThrownBy(() -> repository.save(Transcript.getDefaultInstance()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("transcript must preserve confirmed history");
        assertThat(repository.load()).contains(confirmed);
    }

    @Test
    void prefixFenceIncludesUnknownFieldsInTheSnapshotAndItsEntries() {
        var unknown = UnknownFieldSet.newBuilder().addField(999,
                UnknownFieldSet.Field.newBuilder().addVarint(123).build()).build();
        Transcript base = candidateAwaitingReview();
        Transcript confirmed = base.toBuilder().setUnknownFields(unknown)
                .setEntries(0, base.getEntries(0).toBuilder().setUnknownFields(unknown)).build();
        var repository = new InMemoryTranscriptRepository();
        repository.save(confirmed);
        repository.save(confirmed);
        assertThatThrownBy(() -> repository.save(confirmed.toBuilder()
                .setUnknownFields(UnknownFieldSet.getDefaultInstance()).build()))
                .hasMessage("transcript must preserve confirmed history");
        assertThatThrownBy(() -> repository.save(confirmed.toBuilder()
                .setEntries(0, base.getEntries(0)).build()))
                .hasMessage("transcript must preserve confirmed history");
        assertThat(repository.load()).contains(confirmed);

        try (var recovered = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            Transcript replayed = recovered.transcript();
            recovered.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_NOTE,
                    "after recovery", "", List.of());
            Transcript continued = repository.load().orElseThrow();
            assertThat(replayed).isEqualTo(confirmed);
            assertThat(continued.getEntriesCount()).isEqualTo(confirmed.getEntriesCount() + 1);
            assertThat(continued.toBuilder().removeEntries(confirmed.getEntriesCount()).build())
                    .isEqualTo(confirmed);
            assertThat(recovered.transcript()).isEqualTo(continued);
        }
    }

    @Test
    void constructorRestoresTranscriptEventsAndReducedTaskState() {
        TaskSpec taskSpec = spec("build");
        Transcript stored = new DelegationFixtures.TranscriptBuilder()
                .hello(WORKER)
                .admit(WORKER)
                .offer(TASK, WORKER, 1, taskSpec)
                .accept(TASK, WORKER, 1)
                .candidate(TASK, WORKER, 1, taskSpec)
                .accepted(TASK, WORKER, 1, "verified")
                .build();
        TranscriptRepository repository = repositoryContaining(stored);

        try (InProcessDelegationCoordinator restored = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            assertThat(restored.transcript()).isEqualTo(stored);
            assertThat(restored.eventsAfter("", 0)).hasSize(stored.getEntriesCount());
            assertThat(restored.eventsAfter(TASK, 0)).hasSize(4);
            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.ACCEPTED);
        }
    }

    @Test
    void reconnectExpiresLeaseThatElapsedWhileCoordinatorWasOffline() {
        TaskSpec taskSpec = spec("build");
        Transcript stored = new DelegationFixtures.TranscriptBuilder()
                .hello(WORKER)
                .admit(WORKER)
                .offer(TASK, WORKER, 1, taskSpec)
                .accept(TASK, WORKER, 1)
                .build();
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        repository.save(stored);
        CapturingResponses responses = new CapturingResponses();

        try (InProcessDelegationCoordinator restored = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            restored.delegate(responses).onNext(helloFrame(2, "restart-hello"));

            assertThat(responses.error).isNull();
            assertThat(responses.values).hasSize(2);
            assertThat(responses.values.get(0).hasAdmission()).isTrue();
            assertThat(responses.values.get(0).getSeq()).isEqualTo(2);
            assertThat(responses.values.get(1).hasExpired()).isTrue();
            assertThat(responses.values.get(1).getSeq()).isEqualTo(2);
            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(repository.load()).contains(restored.transcript());
        }
    }

    @Test
    void aCandidateAwaitingReviewDoesNotExpireWithItsLease() {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        repository.save(candidateAwaitingReview());
        CapturingResponses responses = new CapturingResponses();

        try (InProcessDelegationCoordinator restored = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            // The lease elapsed long before the restart, but the candidate is the
            // reviewer's to settle: neither the sweep nor the reconnect expires it.
            assertThat(restored.expireLeases(NOW)).isZero();
            restored.delegate(responses).onNext(helloFrame(2, "restart-hello"));
            assertThat(responses.error).isNull();
            assertThat(responses.values).hasSize(1);
            assertThat(responses.values.get(0).hasAdmission()).isTrue();
            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.CANDIDATE);

            restored.review(TASK, 1, 1, CandidateReviewer.ReviewDecision.accept(
                    "verified after the restart"));
            assertThat(responses.values).hasSize(2);
            assertThat(responses.values.get(1).hasAccepted()).isTrue();
            assertThat(responses.values.get(1).getSeq()).isEqualTo(2);
            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.ACCEPTED);
            assertThat(restored.state().clean()).isTrue();
        }
    }

    @Test
    void afterRestartAReviewForAnEarlierAttemptCannotMutateTheOpenCandidate() {
        TaskSpec taskSpec = spec("build");
        Transcript stored = new DelegationFixtures.TranscriptBuilder()
                .hello(WORKER)
                .admit(WORKER)
                .offer(TASK, WORKER, 1, taskSpec)
                .accept(TASK, WORKER, 1)
                .candidateForAttempt(TASK, WORKER, 1, 1, taskSpec)
                .cancel(TASK, WORKER, 1, "superseded before review completed")
                .offer(TASK, WORKER, 2, taskSpec)
                .accept(TASK, WORKER, 2)
                .candidateForAttempt(TASK, WORKER, 2, 1, taskSpec)
                .build();
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        repository.save(stored);

        try (InProcessDelegationCoordinator restored = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.CANDIDATE);
            assertThat(restored.state().tasks().get(TASK).attempt()).isEqualTo(2);
            assertThat(restored.state().tasks().get(TASK).candidateRevision()).isEqualTo(1);

            assertThatThrownBy(() -> restored.review(TASK, 1, 1,
                    CandidateReviewer.ReviewDecision.accept("stale verdict from attempt 1")))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("does not match the open candidate");

            assertThat(restored.transcript()).isEqualTo(stored);
            assertThat(repository.load()).contains(stored);
            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.CANDIDATE);

            restored.review(TASK, 2, 1,
                    CandidateReviewer.ReviewDecision.accept("verified attempt 2"));
            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.ACCEPTED);
            assertThat(repository.load()).contains(restored.transcript());
        }
    }

    @Test
    void aVerdictForADisconnectedWorkerLandsOnTheTranscript() {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        repository.save(candidateAwaitingReview());

        try (InProcessDelegationCoordinator restored = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            assertThat(restored.workers().getFirst().connected()).isFalse();

            TaskMessage note = restored.sendMessage(WORKER, TASK,
                    TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "reviewing the candidate now",
                    "", List.of());
            restored.review(TASK, 1, 1, CandidateReviewer.ReviewDecision.accept(
                    "verified while the worker was away"));

            List<InProcessDelegationCoordinator.Event> events = restored.eventsAfter(TASK, 0);
            assertThat(events).hasSize(5);
            assertThat(events.get(3).entry().getCoordinatorFrame().getTaskMessage())
                    .isEqualTo(note);
            DelegateResponse accepted = events.get(4).entry().getCoordinatorFrame();
            assertThat(accepted.hasAccepted()).isTrue();
            assertThat(accepted.getSeq()).isEqualTo(2);
            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.ACCEPTED);
            assertThat(repository.load()).contains(restored.transcript());

            // The worker's replacement stream continues the scopes past the recorded
            // verdict; it reads the verdict itself from the event feed.
            CapturingResponses responses = new CapturingResponses();
            restored.delegate(responses).onNext(helloFrame(2, "late-hello"));
            assertThat(responses.error).isNull();
            assertThat(responses.values).hasSize(1);
            assertThat(responses.values.get(0).hasAdmission()).isTrue();
            assertThat(restored.workers().getFirst().connected()).isTrue();
            assertThat(restored.state().clean()).isTrue();
        }
    }

    @Test
    void aRevisionRequestReArmsTheLease() {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        repository.save(candidateAwaitingReview());

        try (InProcessDelegationCoordinator restored = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            restored.review(TASK, 1, 1, CandidateReviewer.ReviewDecision.revise(
                    "the build check did not run", List.of("build")));

            List<InProcessDelegationCoordinator.Event> events = restored.eventsAfter(TASK, 0);
            assertThat(events).hasSize(5);
            assertThat(events.get(3).entry().getCoordinatorFrame().hasRevisionRequested())
                    .isTrue();
            DelegateResponse renewal = events.get(4).entry().getCoordinatorFrame();
            assertThat(renewal.hasRenewal()).isTrue();
            assertThat(renewal.getRenewal().getExpiresAt().getSeconds())
                    .isEqualTo(NOW.plusSeconds(300).getEpochSecond());
            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
            assertThat(restored.state().clean()).isTrue();

            // The worker has the whole lease again from the moment of the request.
            assertThat(restored.expireLeases(NOW.plusSeconds(299))).isZero();
            assertThat(restored.expireLeases(NOW.plusSeconds(300))).isEqualTo(1);
            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
        }
    }

    @Test
    void persistenceFailureDoesNotEmitOfferMutateTaskOrConsumeSequence() {
        FailingRepository repository = new FailingRepository();
        CapturingResponses responses = new CapturingResponses();
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            StreamObserver<DelegateRequest> worker = coordinator.delegate(responses);
            worker.onNext(helloFrame(1));
            assertThat(responses.values).hasSize(1);
            assertThat(repository.current.getEntriesCount()).isEqualTo(2);
            repository.failWrites = true;
            int writesBeforeFailure = repository.writes;

            assertThatThrownBy(() -> coordinator.offer(WORKER, TASK, spec("build"),
                    Duration.ofMinutes(5)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("transcript publication is unavailable");
            assertThat(repository.current.getEntriesCount()).isEqualTo(2);
            assertThatThrownBy(coordinator::transcript).isInstanceOf(IllegalStateException.class)
                    .hasMessage("transcript publication is unavailable");
            assertThatThrownBy(() -> coordinator.eventsAfter(TASK, 0))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("transcript publication is unavailable");
            assertThatThrownBy(coordinator::state).isInstanceOf(IllegalStateException.class)
                    .hasMessage("transcript publication is unavailable");
            assertThat(responses.values).hasSize(1);
            assertThat(repository.writes).isEqualTo(writesBeforeFailure + 1);

            assertThatThrownBy(() -> coordinator.offer(WORKER, TASK, spec("build"), Duration.ofMinutes(5)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("transcript publication is unavailable");
            assertThat(repository.writes).isEqualTo(writesBeforeFailure + 1);

            repository.failWrites = false;
            coordinator.close();
            try (InProcessDelegationCoordinator restored = new InProcessDelegationCoordinator(
                    AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
                CapturingResponses resumed = new CapturingResponses();
                restored.delegate(resumed).onNext(helloFrame(2, "replacement-hello"));
                restored.offer(WORKER, TASK, spec("build"), Duration.ofMinutes(5));
                DelegateResponse offer = resumed.values.getLast();
                assertThat(offer.hasOffer()).isTrue();
                assertThat(offer.getSeq()).isEqualTo(1);
            }
        }
    }

    @Test
    void persistenceFailureDoesNotDeduplicateWorkerFrameThatWasNeverStored() {
        FailingRepository repository = new FailingRepository();
        repository.failWrites = true;
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            CapturingResponses firstResponses = new CapturingResponses();
            coordinator.delegate(firstResponses).onNext(helloFrame(1));
            assertThat(firstResponses.error).isNotNull();
            assertThat(repository.current.getEntriesCount()).isZero();
            assertThatThrownBy(coordinator::transcript).isInstanceOf(IllegalStateException.class)
                    .hasMessage("transcript publication is unavailable");
            int writesAfterFailure = repository.writes;
            CapturingResponses blocked = new CapturingResponses();
            coordinator.delegate(blocked).onNext(helloFrame(1, "blocked-old-coordinator"));
            assertThat(blocked.error).isNotNull();
            assertThat(repository.writes).isEqualTo(writesAfterFailure);

            repository.failWrites = false;
            coordinator.close();
            try (InProcessDelegationCoordinator restored = new InProcessDelegationCoordinator(
                    AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
                CapturingResponses retryResponses = new CapturingResponses();
                restored.delegate(retryResponses).onNext(helloFrame(1, "fresh-coordinator-hello"));
                assertThat(retryResponses.error).isNull();
                assertThat(retryResponses.values).hasSize(1);
                assertThat(retryResponses.values.getFirst().getSeq()).isEqualTo(1);
                assertThat(restored.transcript().getEntriesCount()).isEqualTo(2);
            }
        }
    }

    @Test
    void repositoryOutageReportsFailureReasonOnTheStream() {
        FailingRepository repository = new FailingRepository();
        repository.failWrites = true;
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK, repository)) {
            CapturingResponses responses = new CapturingResponses();
            coordinator.delegate(responses).onNext(helloFrame(1));
            assertThat(responses.error).isInstanceOf(StatusRuntimeException.class);
            StatusRuntimeException failure = (StatusRuntimeException) responses.error;
            assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL);
            assertThat(failure.getStatus().getDescription())
                    .contains("transcript publication is unavailable")
                    .doesNotContain("repository unavailable");
        }
    }

    @Test
    void invalidStoredTranscriptFailsBeforeCoordinatorStarts() {
        Transcript invalid = new DelegationFixtures.TranscriptBuilder()
                .admit(WORKER)
                .build();

        assertThatThrownBy(() -> new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), CLOCK,
                repositoryContaining(invalid)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stored transcript is invalid");
    }

    /** A worker whose 300-second lease elapsed in 2023 with its candidate still unreviewed. */
    private static Transcript candidateAwaitingReview() {
        TaskSpec taskSpec = spec("build");
        return new DelegationFixtures.TranscriptBuilder()
                .hello(WORKER)
                .admit(WORKER)
                .offer(TASK, WORKER, 1, taskSpec)
                .accept(TASK, WORKER, 1)
                .candidate(TASK, WORKER, 1, taskSpec)
                .build();
    }

    private static TranscriptRepository repositoryContaining(Transcript transcript) {
        return new TranscriptRepository() {
            @Override
            public Optional<Transcript> load() {
                return Optional.of(transcript);
            }

            @Override
            public void save(Transcript candidate) {
                throw new AssertionError("save was not expected");
            }
        };
    }

    private static DelegateRequest helloFrame(long sequence) {
        return helloFrame(sequence, "durability-hello");
    }

    private static DelegateRequest helloFrame(long sequence, String frameSeed) {
        return DelegateRequest.newBuilder()
                .setFrameId(UUID.nameUUIDFromBytes(frameSeed
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString())
                .setSeq(sequence)
                .setSentAt(Timestamp.newBuilder().setSeconds(NOW.getEpochSecond()))
                .setHello(WorkerHello.newBuilder()
                        .setWorkerId(WORKER)
                        .setProtocolVersion(1)
                        .setProvider("scripted")
                        .setModel("deterministic")
                        .addCapabilities(WorkerCapability.newBuilder()
                                .setName("java-build")))
                .build();
    }

    private static final class FailingRepository implements TranscriptRepository {
        private Transcript current = Transcript.getDefaultInstance();
        private boolean failWrites;
        private int writes;

        @Override
        public Optional<Transcript> load() {
            return current.getEntriesCount() == 0 ? Optional.empty() : Optional.of(current);
        }

        @Override
        public void save(Transcript transcript) {
            writes++;
            if (failWrites) {
                throw new IllegalStateException("repository unavailable");
            }
            current = transcript;
        }
    }

    private static final class CapturingResponses implements StreamObserver<DelegateResponse> {
        private final List<DelegateResponse> values = new ArrayList<>();
        private Throwable error;

        @Override
        public void onNext(DelegateResponse value) {
            values.add(value);
        }

        @Override
        public void onError(Throwable throwable) {
            error = throwable;
        }

        @Override
        public void onCompleted() {
        }
    }
}
