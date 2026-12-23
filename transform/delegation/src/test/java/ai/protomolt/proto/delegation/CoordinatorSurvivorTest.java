package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a coordinator finds out by itself about work that another one did on the same transcript
 * before it went away, and how often it loads the transcript for that.
 */
class CoordinatorSurvivorTest extends CoordinatorLeaseFixture {

    /** The survivor knows only the open offer, so nothing it saves tells it of the lease. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aLeaseThatWasAnOfferWhenTheSurvivorLookedLastExpiresAndIsReoffered(boolean renewed) throws Exception {
        try (var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            new Worker(survivor, HEALTHY_WORKER, 1);
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, TASK, reofferingToOthers(), LEASE);
                survivor.reloadFromTranscript();
                lost.accept(TASK, 1);
                lost.checkpoint(TASK);
                if (renewed) {
                    lost.send(TASK, 1, DelegateRequest.newBuilder()
                            .setHeartbeat(Heartbeat.newBuilder().setAttempt(1)));
                }
                lost.disconnect();
            }
            assertThat(survivor.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
            clock.advance(renewed ? LEASE.multipliedBy(2) : LEASE);

            assertThat(awaitSecondOffer(survivor)).isEqualTo(HEALTHY_WORKER);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasExpired())).hasSize(1);
        }
    }

    /** The other coordinator handed the candidate back with a new lease before it went away. */
    @Test
    void aLeaseThatWasACandidateWhenTheSurvivorLookedLastExpires() throws Exception {
        CountDownLatch verdict = new CountDownLatch(1);
        CandidateReviewer slow = context -> {
            verdict.await();
            return CandidateReviewer.ReviewDecision.revise("once more", List.of());
        };
        try (var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            try (var leaving = coordinator("leaving", slow, Duration.ofSeconds(3))) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
                lost.accept(TASK, 1);
                survivor.reloadFromTranscript();
                int seen = survivor.transcript().getEntriesCount();
                lost.send(TASK, 1, DelegateRequest.newBuilder().setCompletion(CompletionCandidate.newBuilder()
                        .setAttempt(1).setRevision(1).setSummary("done")
                        .addCommits(DelegationFixtures.commit("done"))
                        .addArtifacts(DelegationFixtures.artifact("done"))
                        .addEvidence(DelegationFixtures.evidence("tests"))));
                clock.advance(LEASE);
                assertThat(survivor.waitForEvent(TASK, seen, PATIENCE)).as("the candidate").isPresent();
                assertThat(survivor.state().tasks().get(TASK).phase())
                        .isEqualTo(DelegationReducer.Phase.CANDIDATE);

                int candidate = leaving.transcript().getEntriesCount();
                verdict.countDown();
                assertThat(leaving.waitForEvent(TASK, candidate, PATIENCE)).as("the revision").isPresent();
                lost.disconnect();
            } finally {
                verdict.countDown();
            }
            clock.advance(Duration.ofSeconds(2)); // The deadline of the review, and later than the lease.

            awaitExpiry(survivor, 1);
        }
    }

    /** The survivor has no worker for the expired task, but the other coordinator had one. */
    @Test
    void anAttemptThatAnotherCoordinatorOfferedAgainExpiresToo() throws Exception {
        TaskSpec.Builder spec = reofferingToOthers().toBuilder();
        spec.getAutoReofferBuilder().getResumeWindowBuilder().setSeconds(2);
        try (var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, TASK, spec.build(), LEASE);
                lost.accept(TASK, 1);
                lost.checkpoint(TASK);
                lost.disconnect();
                survivor.reloadFromTranscript();
                clock.advance(LEASE);
                awaitExpiry(survivor, 1);

                leaving.reloadFromTranscript();
                Worker second = new Worker(leaving, HEALTHY_WORKER, 1);
                assertThat(leaving.state().tasks().get(TASK).attempt()).isEqualTo(2);
                second.accept(TASK, 2);
                second.disconnect();
            }
            int seen = survivor.transcript().getEntriesCount();
            clock.advance(Duration.ofSeconds(2)); // The end of the resume window.

            assertThat(survivor.waitForEvent(TASK, seen, PATIENCE)).as("the second offer").isPresent();
            long deadline = System.nanoTime() + PATIENCE.toNanos();
            while (survivor.state().tasks().get(TASK).phase() != DelegationReducer.Phase.EXPIRED) {
                assertThat(System.nanoTime()).as("attempt 2 expires").isLessThan(deadline);
                Thread.sleep(20);
            }
            assertThat(survivor.state().tasks().get(TASK).attempt()).isEqualTo(2);
        }
    }

    /** One look finds everything that is stored, also a task that the survivor never heard of. */
    @Test
    void aTaskThatTheSurvivorHasNeverSeenIsFoundAtTheDeadlineOfAnotherOne() throws Exception {
        try (var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LEASE);
                survivor.reloadFromTranscript();
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
                lost.accept(TASK, 1);
                lost.disconnect();
            }
            clock.advance(LEASE);

            awaitExpiry(survivor, 1);
        }
    }

    /** Offers that end together share one load, and a coordinator without deadlines loads nothing. */
    @Test
    void theOpenOffersThatEndTogetherCostOneLoad() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            for (int i = 0; i < 20; i++) {
                coordinator.offer(WORKER, uuid("offer " + i), DelegationFixtures.spec("tests"), LEASE);
            }
            store.beforeLoad = view -> loads.incrementAndGet();
            clock.advance(LEASE);
            Thread.sleep(LEASE.plusMillis(1500));

            assertThat(loads).hasValue(1);
            assertThat(coordinator.isPublicationFenced()).isFalse();
        }
    }

    /** A save after the deadline proves as much as a load does. */
    @Test
    void anOpenOfferCostsNoLoadWhenTheCoordinatorSavedAfterItsDeadline() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            store.beforeLoad = view -> loads.incrementAndGet();
            clock.advance(LEASE);
            new Worker(coordinator, HEALTHY_WORKER, 1);
            Thread.sleep(LEASE.plusMillis(500));

            assertThat(loads).hasValue(0);
        }
    }

    /** Nothing was refused, so a load that fails must not take a healthy coordinator down. */
    @Test
    void aLookThatFailsIsTriedAgainWithoutAFence() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        try (var log = new CoordinatorWarnings();
             var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
                survivor.reloadFromTranscript();
                lost.accept(TASK, 1);
                lost.disconnect();
            }
            store.beforeLoad = view -> {
                assertThat(survivor.isPublicationFenced()).isFalse();
                if (loads.incrementAndGet() < 4) {
                    throw new IllegalStateException("storage went away");
                }
            };
            clock.advance(LEASE);

            awaitExpiry(survivor, 1);
            assertThat(log.messages).as("one warning for three failures").singleElement()
                    .satisfies(message -> assertThat(message).contains("could not look"));
        }
    }

    /** Also with many open offers, one timer tries again for all of them. */
    @Test
    void aLookThatKeepsFailingEndsWithAnErrorAndWithoutAFence() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        IllegalStateException unavailable = new IllegalStateException("storage went away");
        try (var log = new CoordinatorWarnings();
             var coordinator = coordinator("only", CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            for (int i = 0; i < 20; i++) {
                coordinator.offer(WORKER, uuid("offer " + i), DelegationFixtures.spec("tests"), LEASE);
            }
            store.beforeLoad = view -> {
                loads.incrementAndGet();
                throw unavailable;
            };
            clock.advance(LEASE);

            assertThat(log.failure.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS))
                    .as("the warning").isSameAs(unavailable);
            assertThat(log.failure.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS))
                    .as("the error").isSameAs(unavailable);
            assertThat(loads).hasValue(8);
            assertThat(log.messages).hasSize(2);
            assertThat(coordinator.isPublicationFenced()).isFalse();
            new Worker(coordinator, HEALTHY_WORKER, 1);
        }
    }

    /** The next save would be refused anyway, and what is stored is not what was saved. */
    @Test
    void aLookThatFindsAnotherTranscriptFencesAndLogsIt() throws Exception {
        try (var log = new CoordinatorWarnings();
             var coordinator = coordinator("only", CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            Transcript older = store.stored();
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            store.replace(older);
            clock.advance(LEASE);

            assertThat(log.failure.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS))
                    .as("the logged failure").isInstanceOf(TranscriptConflictException.class);
            assertThat(coordinator.isPublicationFenced()).isTrue();
            assertThat(worker.failure).as("the stream of the worker goes on").isNull();
        }
    }
}
