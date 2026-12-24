package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import ai.protomolt.proto.delegation.v1.SendTaskMessageRequest;
import ai.protomolt.proto.delegation.v1.SendTaskMessageResponse;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskReject;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every lease has a timer after the coordinator restarts or reloads its transcript, and that
 * timer respects what another coordinator wrote to the same transcript.
 */
class CoordinatorRestoredLeaseTest extends CoordinatorLeaseFixture {

    /** The clock has nanoseconds, and rounding down would end the lease before its time. */
    @Test
    void theExpiryIsRoundedUpToAMillisecond() {
        try (var coordinator = coordinator(CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);

            assertThat(DelegationTimes.toInstant(store.stored().getEntriesList().getLast()
                    .getCoordinatorFrame().getOffer().getExpiresAt()))
                    .isEqualTo("2026-12-10T06:00:01.124Z");
        }
    }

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

    /** The lease that a revision request starts is made in another place than that of an offer. */
    @Test
    void aReloadAddsNoSecondTimerForALeaseThatARevisionStarted() throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            worker.accept(TASK, 1);
            worker.send(TASK, 1, DelegateRequest.newBuilder().setCompletion(candidate()));
            clock.advance(LEASE);
            coordinator.review(TASK, 1, 1, CandidateReviewer.ReviewDecision.revise("once more", List.of()));
            Thread.sleep(500);
            int timers = clock.timers.size();
            for (int i = 0; i < 20; i++) {
                coordinator.reloadFromTranscript();
            }
            Thread.sleep(500);

            assertThat(clock.timers).hasSize(timers);
        }
    }

    private static CompletionCandidate candidate() {
        return CompletionCandidate.newBuilder().setAttempt(1).setRevision(1).setSummary("done")
                .addCommits(DelegationFixtures.commit("done"))
                .addArtifacts(DelegationFixtures.artifact("done"))
                .addEvidence(DelegationFixtures.evidence("tests")).build();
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
}
