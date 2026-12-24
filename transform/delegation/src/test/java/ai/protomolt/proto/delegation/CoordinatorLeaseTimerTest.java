package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.v1.BlockedReport;
import ai.protomolt.proto.delegation.v1.CancelledNotice;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.FailureReport;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import ai.protomolt.proto.delegation.v1.ProgressEvent;
import ai.protomolt.proto.delegation.v1.TaskMessage;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskReject;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;

/** What the timer of a lease does when its task changes while it waits. */
class CoordinatorLeaseTimerTest extends CoordinatorLeaseFixture {

    /** The lease would run for an hour, and nothing is left to wait for after each of these. */
    @ParameterizedTest
    @ValueSource(strings = {"cancelled", "completed", "rejected", "blocked", "failed", "renewed", "expired"})
    void aTimerEndsWhenItsLeaseEndsOrChanges(String event) throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            if (!event.equals("rejected")) {
                worker.accept(TASK, 1);
            }
            Set<Thread> waiting = theWaitingTimers(1);

            switch (event) {
                case "cancelled" -> coordinator.cancel(TASK, "not needed");
                case "completed" -> complete(worker);
                case "rejected" -> worker.send(TASK, 1, DelegateRequest.newBuilder()
                        .setReject(TaskReject.newBuilder().setAttempt(1).setReason("busy")));
                case "blocked" -> worker.send(TASK, 1, DelegateRequest.newBuilder()
                        .setBlocked(BlockedReport.newBuilder().setAttempt(1).setReason("no input")));
                case "failed" -> worker.send(TASK, 1, DelegateRequest.newBuilder()
                        .setFailed(FailureReport.newBuilder().setAttempt(1).setError("broken")));
                case "renewed" -> renew(worker);
                default -> assertThat(coordinator.expireLeases(clock.instant().plus(LONG_LEASE.multipliedBy(2))))
                        .isEqualTo(1);
            }

            assertEnd(waiting);
        }
    }

    @Test
    void manyRenewalsLeaveOneTimer() throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            worker.accept(TASK, 1);
            for (int i = 0; i < 50; i++) {
                renew(worker);
            }

            theWaitingTimers(1);
        }
    }

    /** The clock jumps past the resume window after the timer has found the lease over. */
    @Test
    void theExpiryAndTheOfferAfterItAreDecidedAtOneTime() throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual())) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, reoffering(), LEASE);
            worker.accept(TASK, 1);
            worker.checkpoint(TASK);
            var due = START.plus(LEASE).plusMillis(1);
            AtomicReference<Thread> decided = new AtomicReference<>();
            clock.beforeRead = () -> {
                if (decided.get() == Thread.currentThread()) {
                    clock.instant = due.plus(LONG_LEASE);
                } else if (decided.get() == null && clock.instant.equals(due)
                        && Arrays.stream(Thread.currentThread().getStackTrace())
                                .anyMatch(frame -> frame.getMethodName().equals("awaitTurn"))) {
                    decided.set(Thread.currentThread());
                }
            };
            clock.instant = due;

            assertThat(awaitSecondOffer(coordinator)).isEqualTo(WORKER);
            assertThat(store.entries().map(TranscriptEntry::getCoordinatorFrame)
                    .filter(DelegateResponse::hasExpired).map(DelegateResponse::getSentAt))
                    .containsExactly(DelegationTimes.toTimestamp(due));
        }
    }

    /** The timer ended with the candidate, and the lease that comes back still has the same expiry. */
    @Test
    void aLeaseThatComesBackWithARevisionHasATimerAgain() throws Exception {
        CandidateReviewer onceMore = context -> CandidateReviewer.ReviewDecision.revise("once more", List.of());
        try (var coordinator = coordinator(onceMore)) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.accept(TASK, 1);
            complete(worker);
            long deadline = System.nanoTime() + PATIENCE.toNanos();
            while (store.entries().noneMatch(entry -> entry.getCoordinatorFrame().hasRevisionRequested())) {
                assertThat(System.nanoTime()).as("the revision").isLessThan(deadline);
                Thread.sleep(10);
            }
            clock.advance(LEASE);

            awaitExpiry(coordinator, 1);
        }
    }

    /** The reload that lifts the fence arms the lease again, so the timer must not wait for its time. */
    @Test
    void aTimerThatWakesUpFencedEndsAlsoWhenTheClockStandsStill() throws Exception {
        try (var coordinator = coordinator(CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            Worker worker = new Worker(coordinator, WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.accept(TASK, 1);
            Set<Thread> waiting = theWaitingTimers(1);
            fence(coordinator, other);

            assertEnd(waiting);
            coordinator.reloadFromTranscript();
            clock.advance(LEASE);
            awaitExpiry(coordinator, 1);
        }
    }

    /** The other clock is an hour ahead, so the lease would still run for an hour here. */
    @Test
    void aTimerEndsWhenAnotherCoordinatorCancelsTheTaskThatItOffersAgain() throws Exception {
        try (var log = new CoordinatorWarnings();
             var survivor = coordinator("survivor", CandidateReviewer.manual());
             var other = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     Clock.offset(clock, LONG_LEASE), store.view("other"), false)) {
            new Worker(survivor, HEALTHY_WORKER, 1);
            other.reloadFromTranscript();
            Worker lost = new Worker(other, WORKER, 1);
            other.offer(WORKER, TASK, reofferingToOthers(), LEASE);
            lost.accept(TASK, 1);
            lost.checkpoint(TASK);
            lost.disconnect();
            clock.advance(LEASE);
            assertThat(other.expireLeases(clock.instant().plus(LONG_LEASE))).isEqualTo(1);
            AtomicInteger refusals = new AtomicInteger();
            store.beforeSave = (view, last) -> {
                if (view.equals("survivor") && last.getCoordinatorFrame().hasOffer()
                        && refusals.incrementAndGet() == 1) {
                    other.cancel(TASK, "not needed");
                }
            };
            survivor.reloadFromTranscript();
            awaitCount(refusals, 1);

            theWaitingTimers(0);
            assertThat(survivor.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.CANCELLED);
            assertThat(log.messages).isEmpty();
        }
    }

    /** The second refusal is a renewal. Nothing is left to try, so nothing is announced. */
    @Test
    void aConflictThatSettlesTheMatterIsNoWarning() throws Exception {
        AtomicInteger refusals = new AtomicInteger();
        try (var log = new CoordinatorWarnings();
             var idle = coordinator("idle", CandidateReviewer.manual());
             var busy = coordinatorWithoutTimers("busy")) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.accept(TASK, 1);
            idle.reloadFromTranscript();
            store.beforeSave = (view, last) -> {
                if (view.equals("idle") && last.getCoordinatorFrame().hasExpired()) {
                    if (refusals.incrementAndGet() == 1) {
                        // Not after a reload, which would expire the lease of the connected worker.
                        busy.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE,
                                "unrelated", "", List.of());
                    } else {
                        renew(worker);
                    }
                }
            };
            clock.advance(LEASE);
            awaitCount(refusals, 2);

            theWaitingTimers(1);
            assertThat(refusals).hasValue(2);
            assertThat(log.messages).isEmpty();
        }
    }

    /** After the sixth refusal the timer pauses for 3.2 seconds. */
    @Test
    void aTimerThatPausesEndsAtOnceWhenItsTaskIsCancelled() throws Exception {
        AtomicInteger refusals = new AtomicInteger();
        try (var idle = coordinator("idle", CandidateReviewer.manual());
             var busy = coordinatorWithoutTimers("busy")) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.accept(TASK, 1);
            idle.reloadFromTranscript();
            Set<Thread> waiting = theWaitingTimers(1);
            store.beforeSave = (view, last) -> {
                if (view.equals("idle") && last.getCoordinatorFrame().hasExpired()) {
                    busy.sendMessage(WORKER, TASK, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE,
                            "refusal " + refusals.incrementAndGet(), "", List.of());
                }
            };
            clock.advance(LEASE);
            awaitCount(refusals, 6);
            // Waits for the lock, which the timer holds until its pause begins.
            assertThat(idle.isPublicationFenced()).isFalse();

            busy.cancel(TASK, "not needed");
            idle.reloadFromTranscript();

            for (Thread timer : waiting) {
                assertThat(timer.join(Duration.ofMillis(1500))).as("the timer ends").isTrue();
            }
        }
    }

    /**
     * The machine was suspended or its clock was set forward, so the timer still waits for an hour
     * although the lease is over.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aReloadWakesTheTimerOfALeaseThatIsOver(boolean acceptedElsewhere) throws Exception {
        try (var survivor = coordinator("survivor", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            Worker lost = new Worker(other, WORKER, 1);
            other.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            if (acceptedElsewhere) {
                survivor.reloadFromTranscript();
            }
            lost.accept(TASK, 1);
            lost.disconnect();
            if (!acceptedElsewhere) {
                survivor.reloadFromTranscript();
            }
            theWaitingTimers(1);
            clock.advance(LONG_LEASE);

            survivor.reloadFromTranscript();

            awaitExpiry(survivor, 1);
        }
    }

    /** Also the first refusal, which is only a debug line, is not followed by a pause. */
    @Test
    void anExpiryThatTheOtherCoordinatorSavedFirstLeavesNothingToTry() throws Exception {
        try (var log = new CoordinatorWarnings();
             var idle = coordinator("idle", CandidateReviewer.manual());
             var busy = coordinatorWithoutTimers("busy")) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            worker.accept(TASK, 1);
            idle.reloadFromTranscript();
            AtomicInteger refusals = new AtomicInteger();
            store.beforeSave = (view, last) -> {
                if (view.equals("idle") && last.getCoordinatorFrame().hasExpired()) {
                    busy.expireLeases(clock.instant());
                    refusals.incrementAndGet();
                }
            };
            log.logger.setLevel(Level.FINE);
            clock.advance(LEASE);
            awaitCount(refusals, 1);

            theWaitingTimers(0);
            assertThat(log.messages).isEmpty();
        } finally {
            Logger.getLogger(InProcessDelegationCoordinator.class.getName()).setLevel(null);
        }
    }

    /** Nobody reloads. The timer ends after its pause, and the coordinator still looks by itself. */
    @Test
    void aReofferThatAnotherCoordinatorMadeDuringThePauseIsFoundAfterTheResumeWindow() throws Exception {
        try (var log = new CoordinatorWarnings();
             var survivor = coordinator("survivor", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            new Worker(survivor, HEALTHY_WORKER, 1);
            refusedReoffer(survivor, other);
            new Worker(other, WORKER, 2).accept(TASK, 2); // Its hello makes the other one offer the task again.
            clock.advance(Duration.ofMinutes(2)); // The resume window is one minute.

            long deadline = System.nanoTime() + PATIENCE.toNanos();
            while (store.entries().noneMatch(
                    entry -> entry.getCoordinatorFrame().getExpired().getAttempt() == 2)) {
                assertThat(System.nanoTime()).as("the expiry of attempt 2").isLessThan(deadline);
                Thread.sleep(10);
            }
            assertThat(log.messages.getLast()).contains(TASK, "attempt 1", "not possible now",
                    "stays expired until someone offers it");
        }
    }

    @Test
    void aTimerThatPausesEndsAtOnceWhenItsTaskIsOfferedAgain() throws Exception {
        try (var survivor = coordinator("survivor", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            new Worker(survivor, HEALTHY_WORKER, 1);
            Thread timer = refusedReoffer(survivor, other);

            survivor.offer(HEALTHY_WORKER, TASK, DelegationFixtures.spec("tests"), LONG_LEASE);

            assertThat(timer.join(Duration.ofMillis(1500))).as("the timer ends").isTrue();
        }
    }

    @Test
    void aRefusedReofferWhoseWorkerIsGoneAfterThePauseIsLogged() throws Exception {
        try (var log = new CoordinatorWarnings();
             var survivor = coordinator("survivor", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            Worker healthy = new Worker(survivor, HEALTHY_WORKER, 1);
            Thread timer = refusedReoffer(survivor, other);

            healthy.disconnect();

            assertThat(timer.join(PATIENCE)).as("the timer ends").isTrue();
            assertThat(log.messages.getLast()).contains(TASK, "attempt 1", "not possible now",
                    "stays expired until a worker registers or someone offers it");
        }
    }

    /** These frames end no lease and change no expiry, so they leave a timer that pauses alone. */
    @Test
    void aFrameThatChangesNoLeaseWakesNoTimer() throws Exception {
        try (var survivor = coordinator("survivor", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            Worker worker = new Worker(survivor, HEALTHY_WORKER, 1);
            Thread timer = refusedReoffer(survivor, other);
            survivor.offer(HEALTHY_WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            assertNoWake(() -> worker.accept(REVIEWED_TASK, 1));

            assertNoWake(() -> {
                worker.send(REVIEWED_TASK, 1, DelegateRequest.newBuilder().setProgress(ProgressEvent.newBuilder()
                        .setAttempt(1).setProgressSeq(1).setMessage("half")));
                worker.checkpoint(REVIEWED_TASK);
                worker.send(REVIEWED_TASK, 0, DelegateRequest.newBuilder().setTaskMessage(TaskMessage.newBuilder()
                        .setMessageId(UUID.randomUUID().toString()).setSender(HEALTHY_WORKER)
                        .setRecipient("coordinator").setTaskId(REVIEWED_TASK)
                        .setKind(TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE).setText("a question")
                        .setSentAt(Timestamp.newBuilder().setSeconds(clock.instant().getEpochSecond()))));
            });
            survivor.cancel(REVIEWED_TASK, "not needed");
            assertNoWake(() -> worker.send(REVIEWED_TASK, 1, DelegateRequest.newBuilder()
                    .setCancelled(CancelledNotice.newBuilder().setAttempt(1))));
            assertThat(timer.isAlive()).as("the pause goes on").isTrue();
        }
    }

    private void assertNoWake(Runnable frames) throws Exception {
        Thread.sleep(200); // Lets the timers go back to sleep that something before has woken.
        long reads = clock.reads.get();
        long leases = leaseFrames();

        frames.run();

        Thread.sleep(200);
        assertThat(clock.reads).hasValue(reads);
        assertThat(leaseFrames()).as("frames that end a lease or change its expiry").isEqualTo(leases);
    }

    private long leaseFrames() {
        return store.entries().map(TranscriptEntry::getCoordinatorFrame).filter(frame -> frame.hasRenewal()
                || frame.hasOffer() || frame.hasExpired() || frame.hasCancellation() || frame.hasAccepted()).count();
    }

    /** Returns the timer of a re-offer, which pauses for 3.2 seconds after the sixth refusal. */
    private Thread refusedReoffer(InProcessDelegationCoordinator survivor,
            InProcessDelegationCoordinator other) throws Exception {
        other.reloadFromTranscript();
        Worker lost = new Worker(other, WORKER, 1);
        other.offer(WORKER, TASK, reofferingToOthers(), LEASE);
        lost.accept(TASK, 1);
        lost.checkpoint(TASK);
        lost.disconnect();
        survivor.reloadFromTranscript();
        Thread timer = theWaitingTimers(1).iterator().next();
        AtomicInteger refusals = new AtomicInteger();
        store.beforeSave = (view, last) -> {
            if (view.equals("survivor") && last.getCoordinatorFrame().hasOffer()) {
                writeInBetween(other, "refusal " + (refusals.get() + 1));
                if (refusals.incrementAndGet() == 6) {
                    store.beforeSave = (anyView, anyEntry) -> { };
                }
            }
        };
        clock.advance(LEASE);
        awaitCount(refusals, 6);
        // Waits for the lock, which the timer holds until its pause begins.
        assertThat(survivor.isPublicationFenced()).isFalse();
        return timer;
    }

    private static void complete(Worker worker) {
        worker.send(TASK, 1, DelegateRequest.newBuilder().setCompletion(CompletionCandidate.newBuilder()
                .setAttempt(1).setRevision(1).setSummary("done")
                .addCommits(DelegationFixtures.commit("done"))
                .addArtifacts(DelegationFixtures.artifact("done"))
                .addEvidence(DelegationFixtures.evidence("tests"))));
    }

    private static void renew(Worker worker) {
        worker.send(TASK, 1, DelegateRequest.newBuilder().setHeartbeat(Heartbeat.newBuilder().setAttempt(1)));
    }

    private static void assertEnd(Set<Thread> timers) throws InterruptedException {
        for (Thread timer : timers) {
            assertThat(timer.join(Duration.ofSeconds(5))).as("the timer ends").isTrue();
        }
    }
}
