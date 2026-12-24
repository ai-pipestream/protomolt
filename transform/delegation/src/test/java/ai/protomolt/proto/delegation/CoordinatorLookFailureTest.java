package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the look for the work of other coordinators does when its load fails, hangs, is broken
 * off or comes too late: when it tries again, what it logs, and that nothing waits for it.
 */
class CoordinatorLookFailureTest extends CoordinatorLeaseFixture {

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
}
