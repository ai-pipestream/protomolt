package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.CandidateReviewer.ReviewDecision;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.ReviewStatus;
import ai.protomolt.proto.delegation.v1.RetryCandidateReviewRequest;
import ai.protomolt.proto.delegation.v1.ReviewFailed;
import ai.protomolt.proto.delegation.v1.ReviewFailureCode;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static ai.protomolt.proto.delegation.v1.ReviewFailureCode.REVIEW_FAILURE_CODE_DEADLINE;
import static ai.protomolt.proto.delegation.v1.ReviewFailureCode.REVIEW_FAILURE_CODE_INTERRUPTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The deadline of a review that two coordinators on one transcript know. */
class CoordinatorReviewDeadlineTest extends CoordinatorReviewFixture {

    @Test
    void theReviewOfACoordinatorThatIsGoneEndsAtItsDeadline() throws Exception {
        store.saveTimeout = SAVE_TIMEOUT;
        try (var survivor = new Coordinator("survivor")) {
            try (var leaving = new Coordinator("leaving")) {
                adoptReview(leaving, survivor);
            }
            survivor.clock.instant = START.plus(REVIEW_WINDOW).plus(SAVE_TIMEOUT).plusMillis(1);

            awaitFailures(REVIEW_FAILURE_CODE_DEADLINE);
            assertThat(review(survivor)).isEqualTo(ReviewStatus.FAILED);

            // The review of the retry belongs to the survivor, which ends it without an extra wait.
            retry(survivor);
            awaitCount(survivor.reviews, 1); // From here on only the timer can end it.
            survivor.clock.advance(REVIEW_WINDOW);
            awaitFailures(REVIEW_FAILURE_CODE_DEADLINE, REVIEW_FAILURE_CODE_DEADLINE);
        }
    }

    /** The survivor has just saved something itself, and takes over both reviews at once. */
    @Test
    void allReviewsOfACoordinatorThatIsGoneEnd() throws Exception {
        String second = uuid("second task");
        try (var survivor = new Coordinator("survivor")) {
            try (var leaving = new Coordinator("leaving")) {
                leaving.worker = new Worker(leaving.api, WORKER, 1);
                leaving.offerAndAccept(TASK, LEASE);
                leaving.offerAndAccept(second, LEASE);
                survivor.api.reloadFromTranscript();
                message(survivor);
                leaving.api.reloadFromTranscript();
                leaving.complete(TASK, 1);
                leaving.complete(second, 1);
                awaitCount(leaving.reviews, 2); // From here on only the timers can end them.
            }
            survivor.clock.advance(LEASE);
            awaitKnown(survivor, store.entries().count());
            survivor.clock.advance(REVIEW_WINDOW);

            awaitFailures(REVIEW_FAILURE_CODE_DEADLINE, REVIEW_FAILURE_CODE_DEADLINE);
            assertThat(survivor.api.state().tasks().values()).hasSize(2)
                    .allMatch(task -> task.review().status() == ReviewStatus.FAILED);
        }
    }

    /** Its worker came back during the review and was refused. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theReviewOfARefusedWorkerEndsAtItsDeadline(boolean adopted) throws Exception {
        try (var log = new CoordinatorWarnings(); var survivor = new Coordinator("survivor")) {
            try (var runner = new Coordinator("runner")) {
                adoptReview(runner, survivor);
                runner.refuseWorker(2);
                if (!adopted) {
                    runner.clock.advance(REVIEW_WINDOW);
                    awaitFailures(REVIEW_FAILURE_CODE_DEADLINE);
                }
            }
            survivor.clock.advance(REVIEW_WINDOW);
            awaitKnown(survivor, store.entries().count());

            awaitFailures(REVIEW_FAILURE_CODE_DEADLINE);
            assertThat(review(survivor)).isEqualTo(ReviewStatus.FAILED);
            assertThat(survivor.api.workers()).singleElement().matches(worker -> !worker.admitted());
            assertThat(log.messages).isEmpty();
        }
    }

    /** The timer waits an hour in real time, so only the hello can wake it after the clock was set forward. */
    @ParameterizedTest
    @ValueSource(strings = {"admitted", "refused", "refused again", "refused while connected"})
    void aHelloEndsAnOverdueReview(String hello) throws Exception {
        try (var runner = new Coordinator("runner", LONG_LEASE)) {
            runner.worker = new Worker(runner.api, WORKER, 1);
            runner.offerAndAccept(TASK, LONG_LEASE);
            runner.newTimer(1, () -> runner.complete(TASK, 1));
            awaitCount(runner.reviews, 1);
            if (hello.equals("refused again")) {
                runner.refuseWorker(2);
            }
            long stored = store.entries().count();
            runner.clock.advance(LONG_LEASE);

            switch (hello) {
                case "admitted" -> new Worker(runner.api, WORKER, 2);
                case "refused" -> runner.refuseWorker(2);
                default -> {
                    runner.policy = REFUSE;
                    long sequence = hello.equals("refused again") ? 3 : 2;
                    assertThatThrownBy(() -> new Worker(runner.api, WORKER, sequence))
                            .hasMessageContaining("PERMISSION_DENIED: not allowed any more");
                }
            }

            awaitFailures(REVIEW_FAILURE_CODE_DEADLINE);
            assertThat(store.entries().count() - stored).as("the hello with its answer, and the failure")
                    .isEqualTo(hello.equals("admitted") || hello.equals("refused") ? 3 : 1);
        }
    }

    /** Each takeover finds the running review again. */
    @Test
    void severalTakeoversLeaveOneTimer() throws Exception {
        try (var runner = new Coordinator("runner", LONG_LEASE); var adopter = new Coordinator("adopter")) {
            runner.worker = new Worker(runner.api, WORKER, 1);
            for (int i = 2; i <= 4; i++) {
                runner.api.offer(WORKER, uuid("open offer " + i), DelegationFixtures.spec("tests"),
                        LEASE.multipliedBy(i));
            }
            runner.offerAndAccept(TASK, LEASE);
            adopter.api.reloadFromTranscript();
            runner.complete(TASK, 1);
            Thread timer = adopter.newTimer(4, () -> adopter.clock.advance(LEASE));

            for (int i = 2; i <= 4; i++) {
                message(runner);
                long written = store.entries().count();
                adopter.clock.advance(LEASE); // The adopter looks at the deadline of the next offer.
                awaitKnown(adopter, written);
            }

            assertThat(adopter.timers()).containsExactly(timer);
        }
    }

    /** A takeover by the coordinator that runs the review does not make a second timer either. */
    @Test
    void aTakeoverLeavesTheTimerOfTheOwnReviewAlone() throws Exception {
        store.saveTimeout = SAVE_TIMEOUT;
        try (var runner = new Coordinator("runner", LONG_LEASE); var adopter = new Coordinator("adopter")) {
            runner.worker = new Worker(runner.api, WORKER, 1);
            runner.api.offer(WORKER, uuid("open offer"), DelegationFixtures.spec("tests"), LEASE.multipliedBy(2));
            runner.offerAndAccept(TASK, LEASE);
            adopter.api.reloadFromTranscript();
            Thread timer = runner.newTimer(2, () -> runner.complete(TASK, 1));
            adopter.newTimer(2, () -> adopter.clock.advance(LEASE));
            message(adopter);
            long written = store.entries().count();
            runner.clock.advance(LEASE.multipliedBy(2));
            awaitKnown(runner, written);

            assertThat(runner.timers()).containsExactly(timer);
        }
    }

    /** Without a time that a save can take, both save at the same moment. */
    @ParameterizedTest
    @ValueSource(strings = {"runner", "adopter"})
    void bothCoordinatorsReachTheDeadline(String winner) throws Exception {
        CountDownLatch bothSave = new CountDownLatch(2);
        CountDownLatch won = new CountDownLatch(1);
        try (var log = new CoordinatorWarnings();
             var runner = new Coordinator("runner"); var adopter = new Coordinator("adopter")) {
            adoptReview(runner, adopter);
            store.beforeSave = (view, last) -> {
                if (last.getCoordinatorFrame().hasReviewFailed() && bothSave.getCount() > 0) {
                    bothSave.countDown();
                    await(bothSave);
                    if (!view.equals(winner)) {
                        await(won);
                    }
                }
            };
            store.afterSave = last -> won.countDown();
            runner.clock.instant = START.plus(REVIEW_WINDOW).plusMillis(1);
            adopter.clock.instant = runner.clock.instant;

            awaitFailures(REVIEW_FAILURE_CODE_DEADLINE);
            for (Coordinator each : List.of(runner, adopter)) {
                awaitKnown(each, store.entries().count());
                assertThat(review(each)).isEqualTo(ReviewStatus.FAILED);
            }
            awaitFailures(REVIEW_FAILURE_CODE_DEADLINE);
            assertThat(log.messages).isEmpty();
        }
    }

    /** The clocks differ by less than the time that a save can take. */
    @ParameterizedTest
    @ValueSource(longs = {-2, 0, 2})
    void aLivingCoordinatorEndsItsOwnReview(long adopterAhead) throws Exception {
        store.saveTimeout = SAVE_TIMEOUT;
        try (var log = new CoordinatorWarnings();
             var runner = new Coordinator("runner"); var adopter = new Coordinator("adopter")) {
            adoptReview(runner, adopter);
            // The timer of the adopter is due in the sixth second of its own clock.
            for (long second = 2; second <= 5; second++) {
                runner.clock.instant = START.plusSeconds(second);
                adopter.clock.instant = START.plusSeconds(second + adopterAhead);
                if (second == 3) {
                    awaitFailures(REVIEW_FAILURE_CODE_DEADLINE);
                }
            }
            awaitKnown(adopter, store.entries().count(), () -> adopter.clock.advance(LEASE));

            assertThat(review(adopter)).isEqualTo(ReviewStatus.FAILED);
            awaitFailures(REVIEW_FAILURE_CODE_DEADLINE);
            assertThat(adopter.api.isPublicationFenced()).isFalse();
            assertThat(runner.api.isPublicationFenced()).isFalse();
            assertThat(log.messages).isEmpty();
        }
    }

    /** The reviewer accepted in time, and the storage takes until after the deadline. */
    @Test
    void aVerdictThatIsStillBeingSavedAtTheDeadlineCounts() throws Exception {
        store.saveTimeout = SAVE_TIMEOUT;
        CountDownLatch saving = new CountDownLatch(1);
        CountDownLatch goesOn = new CountDownLatch(1);
        try (var log = new CoordinatorWarnings();
             var runner = new Coordinator("runner"); var adopter = new Coordinator("adopter")) {
            adoptReview(runner, adopter);
            store.beforeSave = (view, last) -> {
                if (view.equals("runner") && last.getCoordinatorFrame().hasAccepted()) {
                    saving.countDown();
                    await(goesOn);
                }
            };
            runner.decisions.add(() -> ReviewDecision.accept("good"));
            await(saving);
            adopter.clock.instant = START.plus(REVIEW_WINDOW).plusSeconds(1);
            Thread.sleep(REVIEW_WINDOW); // The timers wait in real time too.
            goesOn.countDown();
            awaitEntry(entry -> entry.getCoordinatorFrame().hasAccepted());
            adopter.clock.advance(SAVE_TIMEOUT);

            awaitKnown(adopter, store.entries().count());
            assertThat(review(adopter)).isEqualTo(ReviewStatus.ACCEPTED);
            awaitFailures();
            assertThat(runner.api.isPublicationFenced()).isFalse();
            assertThat(adopter.api.isPublicationFenced()).isFalse();
            assertThat(log.messages).isEmpty();
        }
    }

    /** The look at the deadline finds it, and not only the timer after the time that a save can take. */
    @Test
    void aCandidateThatWasHandedBackIsFoundAtTheDeadline() throws Exception {
        store.saveTimeout = SAVE_TIMEOUT;
        try (var adopter = new Coordinator("adopter")) {
            try (var leaving = new Coordinator("leaving")) {
                adoptReview(leaving, adopter);
                leaving.api.review(TASK, 1, 1, ReviewDecision.revise("once more", List.of()));
            }
            adopter.clock.instant = START.plus(REVIEW_WINDOW).plusMillis(1);

            // The lease that came back is over by now, so its timer ends it at once.
            awaitExpiry(adopter.api, 1);
            awaitFailures();
        }
    }

    /** As for a lease: the save is in doubt, so publication is fenced until a reload. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aSaveThatFailsFencesAndTheReloadEndsTheReview(boolean own) throws Exception {
        IllegalStateException broken = new IllegalStateException("storage went away");
        try (var log = new CoordinatorWarnings();
             var runner = new Coordinator("runner"); var adopter = new Coordinator("adopter")) {
            adoptReview(runner, adopter);
            Coordinator subject = own ? runner : adopter;
            store.beforeSave = (view, last) -> {
                throw broken;
            };
            subject.clock.instant = START.plus(REVIEW_WINDOW).plusMillis(1);

            assertThat(log.failure.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS)).as("the logged failure")
                    .hasRootCause(broken);
            assertThat(log.messages).singleElement().asString().contains("review deadline timer failed", TASK);
            assertThat(subject.api.isPublicationFenced()).isTrue();
            store.beforeSave = (view, last) -> { };
            subject.api.reloadFromTranscript();
            awaitFailures(REVIEW_FAILURE_CODE_INTERRUPTED);
        }
    }

    /** The timer has found the deadline over, and then the clock is set back before it saves. */
    @Test
    void aClockThatIsSetBackAtTheDeadlineDoesNotEndTheTimer() throws Exception {
        try (var runner = new Coordinator("runner")) {
            runner.worker = new Worker(runner.api, WORKER, 1);
            runner.offerAndAccept(TASK, LONG_LEASE);
            runner.complete(TASK, 1);
            awaitCount(runner.reviews, 1);
            CountDownLatch setBack = new CountDownLatch(1);
            runner.clock.beforeRead = () -> {
                if (setBack.getCount() > 0 && Arrays.stream(Thread.currentThread().getStackTrace())
                        .anyMatch(frame -> frame.getMethodName().equals("settleExpiredReview"))) {
                    runner.clock.instant = START.plus(LEASE);
                    setBack.countDown();
                }
            };
            runner.clock.instant = START.plus(REVIEW_WINDOW);
            await(setBack);
            Thread.sleep(200);
            awaitFailures();
            runner.clock.instant = START.plus(REVIEW_WINDOW);

            awaitFailures(REVIEW_FAILURE_CODE_DEADLINE);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"accepted", "revised", "deferred", "failed", "cancelled"})
    void theTimerEndsWithItsReview(String outcome) throws Exception {
        try (var runner = new Coordinator("runner", LONG_LEASE)) {
            runner.worker = new Worker(runner.api, WORKER, 1);
            runner.offerAndAccept(TASK, LONG_LEASE.multipliedBy(2));
            runner.complete(TASK, 1);
            switch (outcome) {
                case "accepted" -> runner.decisions.add(() -> ReviewDecision.accept("good"));
                case "revised" -> runner.decisions.add(() -> ReviewDecision.revise("once more", List.of()));
                case "deferred" -> runner.decisions.add(ReviewDecision::pending);
                case "failed" -> runner.decisions.add(() -> {
                    throw new IllegalStateException("the reviewer is broken");
                });
                default -> {
                    runner.api.cancel(TASK, "not needed");
                    runner.decisions.add(ReviewDecision::pending); // Lets the reviewer go.
                }
            }

            // Only the lease that comes back with a revision still has a timer.
            int left = outcome.equals("revised") ? 1 : 0;
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (waiting(runner) != left && System.nanoTime() < deadline) {
                pause();
            }
            assertThat(waiting(runner)).as("the threads that wait").isEqualTo(left);
        }
    }

    private static long waiting(Coordinator coordinator) {
        return coordinator.clock.timers.stream().filter(Thread::isAlive).count();
    }

    /**
     * Starts a review at {@code runner}, which {@code adopter} takes over when its expiry of the
     * lease is refused.
     */
    private void adoptReview(Coordinator runner, Coordinator adopter) throws InterruptedException {
        runner.worker = new Worker(runner.api, WORKER, 1);
        runner.offerAndAccept(TASK, LEASE);
        adopter.api.reloadFromTranscript();
        runner.complete(TASK, 1);
        awaitCount(runner.reviews, 1); // From here on only the timers can end it.
        adopter.clock.advance(LEASE);
        awaitKnown(adopter, store.entries().count());
        assertThat(review(adopter)).isEqualTo(ReviewStatus.RUNNING);
    }

    private static void retry(Coordinator coordinator) {
        var failed = coordinator.api.state().tasks().get(TASK).review().started().getIdentity();
        coordinator.api.retryCandidateReview(RetryCandidateReviewRequest.newBuilder().setTaskId(TASK)
                .setAttempt(1).setRevision(1).setExpectedInvocationId(failed.getInvocationId())
                .setRetryId(UUID.randomUUID().toString()).build());
    }

    private static ReviewStatus review(Coordinator coordinator) {
        return coordinator.api.state().tasks().get(TASK).review().status();
    }

    private static void message(Coordinator coordinator) {
        coordinator.api.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE, "in between", "",
                List.of());
    }

    private static void awaitKnown(Coordinator coordinator, long entries) {
        awaitKnown(coordinator, entries, () -> { });
    }

    /** Waits until the coordinator knows this many entries, and calls {@code meanwhile} again and again. */
    private static void awaitKnown(Coordinator coordinator, long entries, Runnable meanwhile) {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        while (coordinator.api.isPublicationFenced()
                || coordinator.api.transcript().getEntriesCount() < entries) {
            assertThat(System.nanoTime()).as("what " + coordinator.name + " knows").isLessThan(deadline);
            meanwhile.run();
            pause();
        }
    }

    /** Waits until so many reviews have failed, and expects these reasons. */
    private void awaitFailures(ReviewFailureCode... expected) {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        List<ReviewFailureCode> codes;
        do {
            pause();
            codes = store.entries().filter(entry -> entry.getCoordinatorFrame().hasReviewFailed())
                    .map(entry -> entry.getCoordinatorFrame().getReviewFailed()).map(ReviewFailed::getCode)
                    .collect(Collectors.toList());
        } while (codes.size() < expected.length && System.nanoTime() < deadline);
        assertThat(codes).as("the reviews that failed").containsExactly(expected);
    }
}
