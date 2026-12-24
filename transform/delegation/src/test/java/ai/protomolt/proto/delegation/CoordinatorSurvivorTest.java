package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
            clock.advance(Duration.ofSeconds(2)); // The end of the resume window.

            awaitExpiryOfAttemptTwo(survivor);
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

    /** The clock stands still at the deadline, so the load begins exactly then. */
    @Test
    void aLoadAtTheVeryDeadlineIsEnough() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            store.beforeLoad = view -> loads.incrementAndGet();
            clock.instant = DelegationTimes.recordable(START.plus(LEASE));
            awaitCount(loads, 1);
            Thread.sleep(500);

            assertThat(loads).hasValue(1);
        }
    }

    /** A save after the deadline proves as much as a load does. */
    @Test
    void anOpenOfferCostsNoLoadWhenTheCoordinatorSavedAfterItsDeadline() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        Duration lease = Duration.ofSeconds(4); // Real time enough for the save on a slow machine.
        try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), lease);
            store.beforeLoad = view -> loads.incrementAndGet();
            Thread.sleep(500); // The timer has to sleep before the clock moves.
            clock.advance(lease);
            new Worker(coordinator, HEALTHY_WORKER, 1);
            Thread.sleep(lease.plusMillis(500));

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
            Thread.sleep(500);
            assertThat(loads).as("no try after the error").hasValue(8);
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
            assertThat(log.messages).as("an error at once, without a promise to try again").singleElement()
                    .satisfies(message -> assertThat(message).contains("looking for the work").contains("failed"));
            assertThat(worker.failure).as("the stream of the worker goes on").isNull();
        }
    }

    /** The load at the deadline is too early for an accept whose save is still under way. */
    @Test
    void anAcceptWhoseSaveWasUnderWayAtTheDeadlineIsFoundWhenTheSaveMustHaveEnded() throws Exception {
        store.saveTimeout = LEASE;
        CountDownLatch saving = new CountDownLatch(1);
        CountDownLatch looked = new CountDownLatch(1);
        AtomicInteger loads = new AtomicInteger();
        try (var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
                survivor.reloadFromTranscript();
                store.beforeSave = (view, last) -> {
                    if (last.getWorkerFrame().hasAccept()) {
                        saving.countDown();
                        await(looked);
                    }
                };
                store.beforeLoad = view -> loads.incrementAndGet();
                Thread accept = Thread.ofPlatform().start(() -> lost.accept(TASK, 1));
                await(saving);
                clock.advance(LEASE);
                awaitCount(loads, 1);
                Thread.sleep(200);
                looked.countDown();
                accept.join();
                assertThat(lost.failure).as("the slow writer is not harmed").isNull();
                assertThat(leaving.isPublicationFenced()).isFalse();
                lost.disconnect();
            }
            assertThat(survivor.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
            clock.advance(LEASE);

            awaitExpiry(survivor, 1);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasExpired())).hasSize(1);
        }
    }

    /** One load at the deadline and one when a save under way must have ended, for all of them. */
    @Test
    void theOpenOffersThatEndTogetherCostTwoLoadsWhenASaveCanTakeTime() throws Exception {
        store.saveTimeout = LEASE;
        AtomicInteger loads = new AtomicInteger();
        try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            for (int i = 0; i < 20; i++) {
                coordinator.offer(WORKER, uuid("offer " + i), DelegationFixtures.spec("tests"), LEASE);
            }
            store.beforeLoad = view -> loads.incrementAndGet();
            clock.advance(LEASE);
            awaitCount(loads, 1);
            Thread.sleep(LEASE.plusMillis(500));
            assertThat(loads).as("before the second time").hasValue(1);
            clock.advance(LEASE);
            awaitCount(loads, 2);
            Thread.sleep(LEASE.plusMillis(500));

            assertThat(loads).hasValue(2);
        }
    }

    /** What counts is when this coordinator last knew the store, by a save as well as by a load. */
    @Test
    void aSaveAfterTheSecondTimeMakesItsLoadNeedless() throws Exception {
        store.saveTimeout = Duration.ofSeconds(4); // Real time enough for the save on a slow machine.
        AtomicInteger loads = new AtomicInteger();
        try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            store.beforeLoad = view -> loads.incrementAndGet();
            clock.advance(LEASE);
            awaitCount(loads, 1);
            Thread.sleep(500); // The timer has to sleep before the clock moves.
            clock.advance(store.saveTimeout);
            new Worker(coordinator, HEALTHY_WORKER, 1);
            Thread.sleep(store.saveTimeout.plusMillis(500));

            assertThat(loads).hasValue(1);
        }
    }

    /** The other clock is behind, so a worker can still accept there after this save. */
    @Test
    void aSaveBetweenTheTwoLooksDoesNotReplaceTheSecondOne() throws Exception {
        store.saveTimeout = LEASE.multipliedBy(2);
        AtomicInteger loads = new AtomicInteger();
        try (var survivor = coordinatorAhead("survivor", LEASE)) {
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE.multipliedBy(2));
                survivor.reloadFromTranscript();
                store.beforeLoad = view -> loads.incrementAndGet();
                clock.advance(LEASE.plusMillis(500));
                awaitCount(loads, 1);
                Thread.sleep(200);
                new Worker(survivor, HEALTHY_WORKER, 1);
                leaving.reloadFromTranscript();
                lost.accept(TASK, 1);
                lost.disconnect();
            }
            clock.advance(store.saveTimeout);

            awaitExpiry(survivor, 1);
        }
    }

    /** The survivor saved after the deadline of an offer that it did not know yet. */
    @Test
    void aSaveFromBeforeAReloadDoesNotReplaceALook() throws Exception {
        store.saveTimeout = LEASE.multipliedBy(2);
        try (var survivor = coordinatorAhead("survivor", LEASE.multipliedBy(2))) {
            new Worker(survivor, HEALTHY_WORKER, 1);
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
                survivor.reloadFromTranscript();
                lost.accept(TASK, 1);
                lost.disconnect();
            }
            clock.advance(store.saveTimeout);

            awaitExpiry(survivor, 1);
        }
    }

    /** An automatic re-offer is still possible in the last instant of the resume window. */
    @Test
    void aReofferInTheLastInstantOfTheResumeWindowIsFoundAfterASaveInTheSameInstant() throws Exception {
        try (var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Instant windowEnd = expireWithAResumeWindow(leaving, survivor);
                clock.instant = windowEnd;
                new Worker(survivor, HEALTHY_WORKER, 1);
                leaving.reloadFromTranscript();
                Worker again = new Worker(leaving, WORKER, 2);
                assertThat(leaving.state().tasks().get(TASK).attempt()).isEqualTo(2);
                again.accept(TASK, 2);
                again.disconnect();
            }
            clock.advance(LEASE.multipliedBy(2));

            awaitExpiryOfAttemptTwo(survivor);
        }
    }

    /** The reload comes after the end of the window, but before a save under way must have ended. */
    @Test
    void aReofferThatIsSavedAfterAReloadIsFound() throws Exception {
        store.saveTimeout = LEASE.multipliedBy(2);
        CountDownLatch saving = new CountDownLatch(1);
        CountDownLatch reloaded = new CountDownLatch(1);
        try (var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Instant windowEnd = expireWithAResumeWindow(leaving, leaving);
                store.beforeSave = (view, last) -> {
                    if (last.getCoordinatorFrame().getOffer().getAttempt() == 2) {
                        saving.countDown();
                        await(reloaded);
                    }
                };
                clock.instant = windowEnd;
                Thread reoffer = Thread.ofPlatform().start(() -> new Worker(leaving, WORKER, 2));
                await(saving);
                clock.advance(Duration.ZERO);
                survivor.reloadFromTranscript();
                reloaded.countDown();
                reoffer.join();
                assertThat(leaving.state().tasks().get(TASK).attempt()).isEqualTo(2);
            }
            clock.advance(store.saveTimeout);

            long deadline = System.nanoTime() + PATIENCE.toNanos();
            while (survivor.state().tasks().get(TASK).attempt() != 2) {
                assertThat(System.nanoTime()).as("attempt 2 is found").isLessThan(deadline);
                Thread.sleep(20);
            }
        }
    }

    /**
     * A second deadline passes while the look for the first one waits for its next try. Its lease
     * is accepted after the store was last known, by a load that worked or by a save.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aDeadlineThatPassesWhileALookIsTriedAgainIsLookedAtToo(boolean saved) throws Exception {
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch goesOn = new CountDownLatch(1);
        try (var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LEASE);
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE.multipliedBy(2));
                survivor.reloadFromTranscript();
                store.beforeLoad = view -> {
                    if (view.equals("survivor") && loads.incrementAndGet() <= 5) {
                        throw new IllegalStateException("storage went away");
                    }
                };
                clock.advance(LEASE);
                awaitCount(loads, saved ? 5 : 6); // The fifth pause takes 1.6 seconds.
                if (saved) {
                    new Worker(survivor, HEALTHY_WORKER, 1);
                    leaving.reloadFromTranscript();
                } else {
                    Thread.sleep(100);
                }
                lost.accept(TASK, 1);
                lost.disconnect();
            }
            clock.advance(LEASE);

            awaitExpiry(survivor, 1);
        }
    }

    /** The first deadline still waits an hour for its second look when the other one passes. */
    @Test
    void anEarlierLookIsNotHeldUpByALaterOne() throws Exception {
        store.saveTimeout = LONG_LEASE;
        AtomicInteger loads = new AtomicInteger();
        try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LEASE);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE.multipliedBy(3));
            store.beforeLoad = view -> loads.incrementAndGet();
            clock.advance(LEASE);
            awaitCount(loads, 1);
            Thread.sleep(200);
            clock.advance(LEASE.multipliedBy(2));

            awaitCount(loads, 2);
        }
    }

    /** Eight tries in a row are the limit, not eight in the life of the coordinator. */
    @Test
    void aLoadThatWorksGivesTheNextLookAllItsTriesAgain() throws Exception {
        store.saveTimeout = LEASE;
        AtomicInteger loads = new AtomicInteger();
        try (var log = new CoordinatorWarnings();
             var coordinator = coordinator("only", CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            store.beforeLoad = view -> {
                if (loads.incrementAndGet() % 5 != 0) {
                    throw new IllegalStateException("storage went away");
                }
            };
            clock.advance(LEASE);
            awaitCount(loads, 5);
            clock.advance(LEASE);

            awaitCount(loads, 10);
            assertThat(log.messages).as("one warning for each look").hasSize(2)
                    .allSatisfy(message -> assertThat(message).contains("trying again"));
        }
    }

    /** The failures before a save say nothing about the storage after it. */
    @Test
    void aSaveGivesTheNextLookAllItsTriesAgain() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        try (var log = new CoordinatorWarnings();
             var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LEASE);
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE.multipliedBy(2));
                survivor.reloadFromTranscript();
                store.beforeLoad = view -> {
                    if (view.equals("survivor") && loads.incrementAndGet() <= 10) {
                        throw new IllegalStateException("storage went away");
                    }
                };
                clock.advance(LEASE);
                awaitCount(loads, 5); // The fifth pause takes 1.6 seconds.
                new Worker(survivor, HEALTHY_WORKER, 1);
                leaving.reloadFromTranscript();
                lost.accept(TASK, 1);
                lost.disconnect();
            }
            clock.advance(LEASE);

            awaitExpiry(survivor, 1);
            assertThat(loads).hasValueGreaterThanOrEqualTo(11);
            assertThat(log.messages).as("two rows of failures, none of eight").hasSize(2)
                    .allSatisfy(message -> assertThat(message).contains("trying again"));
        }
    }

    /** The eighth failure ends the look that began the row, not one that has just become due. */
    @Test
    void aLookThatBecomesDueBeforeTheLastTryOfAnotherOneGetsItsOwnTries() throws Exception {
        AtomicInteger loads = new AtomicInteger();
        try (var log = new CoordinatorWarnings();
             var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LEASE);
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE.multipliedBy(2));
                survivor.reloadFromTranscript();
                lost.accept(TASK, 1);
                lost.disconnect();
            }
            store.beforeLoad = view -> {
                if (loads.incrementAndGet() <= 9) {
                    throw new IllegalStateException("storage went away");
                }
            };
            clock.advance(LEASE);
            awaitCount(loads, 6); // Two pauses of 3.2 and 6.4 seconds follow.
            clock.advance(LEASE);

            awaitExpiry(survivor, 1);
            assertThat(log.messages).filteredOn(message -> message.contains("8 tries")).hasSize(1);
        }
    }

    /** Closing breaks off a load that hangs, and that is no failure to report. */
    @Test
    void aLoadThatIsBrokenOffByTheCloseIsNotLogged() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        try (var log = new CoordinatorWarnings()) {
            try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
                new Worker(coordinator, WORKER, 1);
                coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
                store.beforeLoad = view -> {
                    loading.countDown();
                    await(never);
                };
                clock.advance(LEASE);
                await(loading);
            }
            Thread.sleep(500);

            assertThat(log.messages).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"PT-0.000000001S", "PT24H0.000000001S"})
    void aSaveTimeoutThatMakesNoSenseIsRefused(String timeout) {
        store.saveTimeout = Duration.parse(timeout);
        assertThatThrownBy(() -> coordinator("only", CandidateReviewer.manual()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("save timeout");
    }

    /** A long history must not start a thread for each old task whenever the transcript is reloaded. */
    @Test
    void aReloadStartsNoTimerForTasksWhoseTimesAreLongOver() throws Exception {
        try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            for (int i = 0; i < 10; i++) {
                String expiring = uuid("expiring " + i);
                coordinator.offer(WORKER, expiring, reoffering(), LEASE);
                worker.accept(expiring, 1);
                worker.checkpoint(expiring);
                coordinator.offer(WORKER, uuid("without a checkpoint " + i), reoffering(), LEASE);
                worker.accept(uuid("without a checkpoint " + i), 1);
                coordinator.offer(WORKER, uuid("never accepted " + i), DelegationFixtures.spec("tests"), LEASE);
            }
            worker.disconnect();
            clock.advance(LEASE);
            long deadline = System.nanoTime() + PATIENCE.toNanos();
            while (coordinator.state().tasks().values().stream()
                    .filter(task -> task.phase() == DelegationReducer.Phase.EXPIRED).count() < 20) {
                assertThat(System.nanoTime()).as("all leases expire").isLessThan(deadline);
                Thread.sleep(20);
            }
            clock.advance(LONG_LEASE);
            coordinator.reloadFromTranscript();
            Thread.sleep(500);
            clock.timers.clear();

            coordinator.reloadFromTranscript();
            Thread.sleep(500);

            assertThat(clock.timers).isEmpty();
        }
    }

    /** Whoever only reads must not wait for a storage that does not answer. */
    @Test
    void aLookThatHangsDoesNotHoldTheLock() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch answers = new CountDownLatch(1);
        try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            coordinator.offer(WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            store.afterLoad = view -> {
                loading.countDown();
                await(answers);
            };
            clock.advance(LEASE);
            await(loading);
            try {
                Thread writer = Thread.ofPlatform().start(() -> worker.accept(REVIEWED_TASK, 1));
                assertThat(writer.join(Duration.ofSeconds(10))).as("the save during the load").isTrue();
            } finally {
                answers.countDown();
            }
            Thread.sleep(200);

            // What was loaded is older than what was saved in the meantime, and is not taken over.
            assertThat(coordinator.isPublicationFenced()).isFalse();
            assertThat(coordinator.state().tasks().get(REVIEWED_TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
            coordinator.sendMessage(WORKER, REVIEWED_TASK, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE,
                    "still here", "", List.of());
        }
    }

    /** What was saved or reloaded during the load is newer, so its failure counts for nothing. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aLoadThatFailsAfterASaveOrAReloadDoesNotCountForTheNextLook(boolean reload) throws Exception {
        store.saveTimeout = LEASE.multipliedBy(2);
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch superseded = new CountDownLatch(1);
        IllegalStateException unavailable = new IllegalStateException("storage went away");
        try (var log = new CoordinatorWarnings();
             var coordinator = coordinator("only", CandidateReviewer.manual())) {
            new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            store.beforeLoad = view -> {
                loading.countDown();
                await(superseded);
                throw unavailable;
            };
            clock.advance(LEASE);
            await(loading);
            store.beforeLoad = view -> { };
            if (reload) {
                coordinator.reloadFromTranscript();
            } else {
                new Worker(coordinator, HEALTHY_WORKER, 1);
            }
            superseded.countDown();
            Thread.sleep(300);
            assertThat(log.messages).as("the first look is done").isEmpty();
            store.beforeLoad = view -> {
                loads.incrementAndGet();
                throw unavailable;
            };
            clock.advance(store.saveTimeout);

            assertThat(log.failure.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS)).as("the warning").isNotNull();
            assertThat(log.failure.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS)).as("the error").isNotNull();
            Thread.sleep(500);
            assertThat(loads).hasValue(8);
            assertThat(log.messages).hasSize(2);
        }
    }

    /** The timer of the offer is over when the clock is set back, and then the worker accepts. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aLeaseThatIsAcceptedAfterTheClockWasSetBackExpires(boolean reload) throws Exception {
        AtomicInteger loads = new AtomicInteger();
        try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            store.beforeLoad = view -> loads.incrementAndGet();
            clock.advance(LEASE);
            awaitCount(loads, 1);
            if (reload) {
                coordinator.reloadFromTranscript();
            }
            Thread.sleep(200);
            clock.instant = START;
            worker.accept(TASK, 1);
            worker.disconnect();
            clock.advance(LEASE);

            awaitExpiry(coordinator, 1);
        }
    }

    /** The load runs without the lock, so a save can fence before the close breaks it off. */
    @Test
    void aLoadThatTheCloseOfAFencedCoordinatorBreaksOffIsNotLogged() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        try (var log = new CoordinatorWarnings();
             var other = coordinatorWithoutTimers("other")) {
            try (var coordinator = coordinator("only", CandidateReviewer.manual())) {
                new Worker(coordinator, WORKER, 1);
                coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
                store.beforeLoad = view -> {
                    if (view.equals("only")) {
                        loading.countDown();
                        await(never);
                    }
                };
                clock.advance(LEASE);
                await(loading);
                fence(coordinator, other);
            }
            Thread.sleep(500);

            assertThat(log.messages).isEmpty();
        }
    }

    /**
     * The other clock is 40 seconds ahead, so the expiry is stored long before its time here. A
     * survivor that already {@code knew} the lease has a timer that still sleeps until then.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aTaskThatACoordinatorWithAFastClockExpiredIsReofferedAtOnce(boolean knew) throws Exception {
        try (var survivor = coordinator("survivor", CandidateReviewer.manual())) {
            new Worker(survivor, HEALTHY_WORKER, 1);
            try (var leaving = coordinatorAhead("leaving", Duration.ofSeconds(40))) {
                leaving.reloadFromTranscript();
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, TASK, reofferingToOthers(), LEASE);
                lost.accept(TASK, 1);
                lost.checkpoint(TASK);
                lost.disconnect();
                if (knew) {
                    survivor.reloadFromTranscript();
                    Thread.sleep(200);
                }
                clock.advance(LEASE);
                awaitExpiry(leaving, 1);
            }
            survivor.reloadFromTranscript();

            assertThat(awaitSecondOffer(survivor)).isEqualTo(HEALTHY_WORKER);
        }
    }

    /**
     * A load or a save reads the store before the second look is due and returns after that. What
     * the other coordinator stores in between is unknown, so the second look is still needed.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aSlowLoadOrSaveShowsOnlyWhatWasStoredWhenItBegan(boolean save) throws Exception {
        store.saveTimeout = LEASE.multipliedBy(2);
        CountDownLatch done = new CountDownLatch(1);
        CountDownLatch returns = new CountDownLatch(1);
        AtomicInteger loads = new AtomicInteger();
        try (var survivor = coordinatorAhead("survivor", LEASE)) {
            Thread saving = null;
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker lost = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE.multipliedBy(2));
                survivor.reloadFromTranscript();
                store.afterLoad = view -> {
                    if (view.equals("survivor") && loads.incrementAndGet() == 1 && !save) {
                        done.countDown();
                        await(returns);
                    }
                };
                clock.advance(LEASE.plusMillis(500)); // Past the deadline only for the survivor.
                if (save) {
                    awaitCount(loads, 1);
                    Thread.sleep(200);
                    store.afterSave = last -> {
                        if (last.getWorkerId().equals(HEALTHY_WORKER)
                                && last.getCoordinatorFrame().hasAdmission()) {
                            done.countDown();
                            await(returns);
                        }
                    };
                    saving = Thread.ofPlatform().start(() -> new Worker(survivor, HEALTHY_WORKER, 1));
                }
                await(done);
                leaving.reloadFromTranscript();
                lost.accept(TASK, 1);
                lost.disconnect();
            }
            clock.advance(store.saveTimeout);
            returns.countDown();
            if (saving != null) {
                saving.join();
            }

            awaitExpiry(survivor, 1);
        }
    }

    /** A save that failed during the load is in doubt, and only a reload may settle that. */
    @Test
    void aLookThatReturnsWithNewsAfterAFenceDoesNotLiftIt() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch fenced = new CountDownLatch(1);
        CountDownLatch loaded = new CountDownLatch(1);
        try (var survivor = coordinator("survivor", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            new Worker(other, WORKER, 1);
            other.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            survivor.reloadFromTranscript();
            int known = survivor.transcript().getEntriesCount();
            store.beforeLoad = view -> {
                if (view.equals("survivor")) {
                    loading.countDown();
                    await(fenced);
                }
            };
            store.afterLoad = view -> {
                if (view.equals("survivor")) {
                    loaded.countDown();
                }
            };
            clock.advance(LEASE);
            await(loading);
            fence(survivor, other);
            fenced.countDown();
            await(loaded);
            Thread.sleep(500);

            assertThat(store.stored().getEntriesCount()).as("there was news").isGreaterThan(known);
            assertThat(survivor.isPublicationFenced()).isTrue();
        }
    }

    /**
     * The other clock is two seconds ahead. The clock here passes the expiry while the re-offer is
     * refused again and again, and a survivor that {@code knew} the lease has a timer for it.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void oneTimerOffersATaskAgainAlsoWhenItsExpiryPassesInTheMeantime(boolean knew) throws Exception {
        AtomicInteger refusals = new AtomicInteger();
        try (var log = new CoordinatorWarnings();
             var survivor = coordinator("survivor", CandidateReviewer.manual());
             var other = coordinatorAhead("other", LEASE.multipliedBy(2))) {
            new Worker(survivor, HEALTHY_WORKER, 1);
            other.reloadFromTranscript();
            Worker lost = new Worker(other, WORKER, 1);
            other.offer(WORKER, TASK, reofferingToOthers(), LEASE);
            lost.accept(TASK, 1);
            lost.checkpoint(TASK);
            lost.disconnect();
            if (knew) {
                survivor.reloadFromTranscript();
                Thread.sleep(200);
            }
            clock.advance(LEASE);
            awaitExpiry(other, 1);
            refuseReoffers(other, refusals);
            survivor.reloadFromTranscript();
            awaitCount(refusals, 2);
            clock.advance(LEASE.multipliedBy(2));
            Thread.sleep(5000); // The timer that knew the lease wakes up in this time.

            assertThat(log.messages).filteredOn(message -> message.contains("refused 2 time(s)")).hasSize(1);
            store.beforeSave = (view, last) -> { };
            assertThat(awaitSecondOffer(survivor)).isEqualTo(HEALTHY_WORKER);
        }
    }

    /** The expiry is stored, so the time until which the lease would have run does not matter. */
    @Test
    void aReofferIsTriedAgainAfterItsPauseWhenTheClockIsSetBack() throws Exception {
        AtomicInteger refusals = new AtomicInteger();
        try (var log = new CoordinatorWarnings();
             var coordinator = coordinator("only", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            // The warning comes after the takeover and before the timer works out its wait.
            log.onMessage = message -> clock.instant = START.minus(LONG_LEASE);
            Worker lost = new Worker(coordinator, WORKER, 1);
            new Worker(coordinator, HEALTHY_WORKER, 1);
            coordinator.offer(WORKER, TASK, reofferingToOthers(), LEASE);
            lost.accept(TASK, 1);
            lost.checkpoint(TASK);
            lost.disconnect();
            store.beforeSave = (view, last) -> {
                if (view.equals("only") && last.getCoordinatorFrame().hasOffer()
                        && refusals.incrementAndGet() <= 2) {
                    writeInBetween(other, "write " + refusals.get());
                }
            };
            clock.advance(LEASE);

            assertThat(awaitSecondOffer(coordinator)).isEqualTo(HEALTHY_WORKER);
            assertThat(refusals).hasValue(3);
        }
    }

    /** A reload wakes the timer, which must not make it bother the busy coordinator more often. */
    @Test
    void aReloadDoesNotShortenThePauseAfterAConflict() throws Exception {
        AtomicInteger refusals = new AtomicInteger();
        try (var coordinator = coordinator("survivor", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            Worker lost = new Worker(coordinator, WORKER, 1);
            new Worker(coordinator, HEALTHY_WORKER, 1);
            coordinator.offer(WORKER, TASK, reofferingToOthers(), LEASE);
            lost.accept(TASK, 1);
            lost.checkpoint(TASK);
            lost.disconnect();
            refuseReoffers(other, refusals);
            clock.advance(LEASE);
            awaitCount(refusals, 4); // The pause is 800 milliseconds now, and then 1.6 seconds.
            for (int i = 0; i < 20; i++) {
                coordinator.reloadFromTranscript();
                Thread.sleep(50);
            }

            assertThat(refusals).hasValueLessThanOrEqualTo(5);
            store.beforeSave = (view, last) -> { };
            assertThat(awaitSecondOffer(coordinator)).isEqualTo(HEALTHY_WORKER);
        }
    }

    /** A clock can tick coarsely, or stand still just before the time that a timer waits for. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aTimerDoesNotSpinWhileTheClockStandsStill(boolean lease) throws Exception {
        try (var coordinator = coordinator("only", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            if (lease) {
                Worker worker = new Worker(coordinator, WORKER, 1);
                coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
                worker.accept(TASK, 1);
                clock.instant = DelegationTimes.recordable(START.plus(LEASE)).minusNanos(1);
            } else {
                clock.instant = expireWithAResumeWindow(other, coordinator);
            }
            Thread.sleep(2500); // Until the timer has slept as long as it had to at first.
            long before = clock.reads.get();
            Thread.sleep(500);

            assertThat(clock.reads.get() - before).as("wake-ups in half a second").isBetween(1L, 1000L);
        }
    }

    /** One timer waits for a lease, one for its next try, and one to look. */
    @Test
    void theCloseEndsEveryWaitingTimerAtOnceAndLogsNothing() throws Exception {
        AtomicInteger refusals = new AtomicInteger();
        try (var log = new CoordinatorWarnings();
             var other = coordinatorWithoutTimers("other")) {
            store.saveTimeout = LONG_LEASE;
            try (var coordinator = coordinator("survivor", CandidateReviewer.manual())) {
                Worker lost = new Worker(coordinator, WORKER, 1);
                Worker healthy = new Worker(coordinator, HEALTHY_WORKER, 1);
                coordinator.offer(WORKER, TASK, reofferingToOthers(), LEASE);
                lost.accept(TASK, 1);
                lost.checkpoint(TASK);
                lost.disconnect();
                coordinator.offer(HEALTHY_WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
                healthy.accept(REVIEWED_TASK, 1);
                coordinator.offer(HEALTHY_WORKER, uuid("open"), DelegationFixtures.spec("tests"), LEASE);
                refuseReoffers(other, refusals);
                clock.advance(LEASE);
                awaitCount(refusals, 5); // A pause of 1.6 seconds follows.
                Thread.sleep(100);
                log.messages.clear();
            }

            for (Thread timer : clock.timers) {
                assertThat(timer.join(Duration.ofMillis(1000))).as("the timer ends").isTrue();
            }
            assertThat(log.messages).isEmpty();
        }
    }

    private void refuseReoffers(InProcessDelegationCoordinator other, AtomicInteger refusals) {
        store.beforeSave = (view, last) -> {
            if (view.equals("survivor") && last.getCoordinatorFrame().hasOffer()) {
                writeInBetween(other, "write " + refusals.get());
                refusals.incrementAndGet();
            }
        };
    }

    /** The coordinator {@code survivor} saves the expiry. Returns the last instant of the resume window. */
    private Instant expireWithAResumeWindow(InProcessDelegationCoordinator leaving,
            InProcessDelegationCoordinator survivor) throws InterruptedException {
        TaskSpec.Builder spec = reoffering().toBuilder();
        spec.getAutoReofferBuilder().getResumeWindowBuilder().setSeconds(2);
        Worker lost = new Worker(leaving, WORKER, 1);
        Instant expiry = DelegationTimes.recordable(clock.instant.plus(LEASE));
        leaving.offer(WORKER, TASK, spec.build(), LEASE);
        lost.accept(TASK, 1);
        lost.checkpoint(TASK);
        lost.disconnect();
        survivor.reloadFromTranscript();
        clock.advance(LEASE);
        survivor.expireLeases(clock.instant());
        awaitExpiry(survivor, 1);
        return expiry.plusSeconds(2);
    }

    private static void awaitExpiryOfAttemptTwo(InProcessDelegationCoordinator survivor)
            throws InterruptedException {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (survivor.state().tasks().get(TASK).attempt() != 2
                || survivor.state().tasks().get(TASK).phase() != DelegationReducer.Phase.EXPIRED) {
            assertThat(System.nanoTime()).as("attempt 2 expires").isLessThan(deadline);
            Thread.sleep(20);
        }
    }

    private static void awaitCount(AtomicInteger count, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (count.get() < expected) {
            assertThat(System.nanoTime()).as("load " + expected).isLessThan(deadline);
            Thread.sleep(10);
        }
    }
}
