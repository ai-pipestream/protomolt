package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Heartbeat;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.Transcript;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What a lease timer does when another coordinator writes to the same transcript. */
class CoordinatorLeaseConflictTest extends CoordinatorLeaseFixture {

    /**
     * A worker must not take one of its frames for a bad one because another coordinator has written.
     * A refusal for good can be about the frame that was to be saved, and says nothing about others.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aWorkerHearsWhenNoFrameIsToBlame(boolean forGood) {
        try (var coordinator = coordinatorWithoutTimers("coordinator");
             var other = coordinatorWithoutTimers("other")) {
            Worker first = new Worker(coordinator, WORKER, 1);
            Worker second = new Worker(coordinator, HEALTHY_WORKER, 1);
            coordinator.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            coordinator.offer(HEALTHY_WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            if (forGood) {
                store.beforeSave = (view, last) -> {
                    throw Status.FAILED_PRECONDITION.asRuntimeException();
                };
            } else {
                writeInBetween(other, "first");
            }

            assertThatThrownBy(() -> first.accept(TASK, 1)).isInstanceOf(AssertionError.class);
            assertThat(coordinator.isPublicationFenced()).isTrue();
            assertThatThrownBy(() -> second.accept(REVIEWED_TASK, 1)).isInstanceOf(AssertionError.class);

            assertThat(List.of(first.failure, second.failure))
                    .allMatch(failure -> Status.fromThrowable(failure).getCode() == Status.Code.INTERNAL);
            assertThat(RefusedFrameException.frameId(first.failure))
                    .isEqualTo(forGood ? Optional.empty() : Optional.of(""));
            assertThat(RefusedFrameException.frameId(second.failure)).as("nobody has read this one").contains("");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"busy", "idle"})
    void twoCoordinatorsThatExpireTheSameLeaseTogetherBothStayUsable(String loser) throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var idle = coordinator("idle", CandidateReviewer.manual())) {
            Worker lost = new Worker(busy, WORKER, 1);
            Worker healthy = new Worker(busy, HEALTHY_WORKER, 1);
            busy.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
            busy.offer(HEALTHY_WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LONG_LEASE);
            lost.accept(TASK, 1);
            healthy.accept(REVIEWED_TASK, 1);
            lost.disconnect();
            idle.reloadFromTranscript();
            CountDownLatch bothSave = new CountDownLatch(2);
            CountDownLatch won = new CountDownLatch(1);
            store.beforeSave = (view, last) -> {
                if (last.getCoordinatorFrame().hasExpired() && bothSave.getCount() > 0) {
                    bothSave.countDown();
                    await(view.equals(loser) ? won : bothSave);
                }
            };
            store.afterSave = last -> {
                if (last.getCoordinatorFrame().hasExpired()) {
                    won.countDown();
                }
            };
            clock.advance(LEASE);

            awaitExpiry(busy, 1);
            awaitExpiry(idle, 1);
            assertThat(busy.isPublicationFenced()).isFalse();
            assertThat(idle.isPublicationFenced()).isFalse();
            assertThat(idle.transcript()).isEqualTo(busy.transcript());
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasExpired())).hasSize(1);
            healthy.send(REVIEWED_TASK, 1, DelegateRequest.newBuilder()
                    .setHeartbeat(Heartbeat.newBuilder().setAttempt(1)));
            assertThat(store.entries().reduce((first, last) -> last).orElseThrow()
                    .getCoordinatorFrame().hasRenewal()).isTrue();
        }
    }

    @Test
    void anExpiredTaskIsStillReofferedWhenAnotherCoordinatorWritesInBetween() throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinator("other", CandidateReviewer.manual())) {
            startLease(busy);
            store.beforeSave = (view, last) -> {
                if (view.equals("busy") && last.getCoordinatorFrame().hasOffer()) {
                    store.beforeSave = (anyView, anyEntry) -> { };
                    writeInBetween(other, "in between");
                }
            };
            clock.advance(LEASE);

            awaitExpiry(busy, 1);
            awaitSecondOffer(busy);
            assertThat(busy.isPublicationFenced()).isFalse();
            assertThat(busy.state().tasks().get(TASK).attempt()).isEqualTo(2);
            assertThat(busy.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(store.entries().map(entry -> entry.getCoordinatorFrame().getTaskMessage().getText()))
                    .contains("in between");
        }
    }

    /**
     * The idle coordinator has no worker to offer the task to. It saves the expiry just before
     * the busy one does, or already before the timer of the busy one looks at the task.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aTaskWhoseExpiryAnotherCoordinatorSavedIsStillReoffered(boolean duringTheSave) throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var idle = coordinatorWithoutTimers("idle")) {
            startLease(busy);
            idle.reloadFromTranscript();
            if (duringTheSave) {
                store.beforeSave = (view, last) -> {
                    if (view.equals("busy") && last.getCoordinatorFrame().hasExpired()) {
                        store.beforeSave = (anyView, anyEntry) -> { };
                        idle.expireLeases(clock.instant());
                    }
                };
            } else {
                idle.expireLeases(clock.instant().plus(LEASE));
                busy.reloadFromTranscript();
            }
            clock.advance(LEASE);

            awaitSecondOffer(busy);
            assertThat(busy.isPublicationFenced()).isFalse();
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasExpired())).hasSize(1);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasOffer())).hasSize(2);
        }
    }

    /**
     * The repository refuses the save for good, although every load works. That is no conflict to
     * recover from: one attempt, the cause in the log, and a fence, as for any failed save. The
     * same holds when it reports a conflict but nobody has written, and when somebody else, who
     * may write, does so all the time.
     */
    @ParameterizedTest
    @CsvSource({
            "expiry, FAILED_PRECONDITION, false", "re-offer, FAILED_PRECONDITION, false",
            "expiry, ABORTED, false", "re-offer, ABORTED, false",
            "expiry, FAILED_PRECONDITION, true", "re-offer, FAILED_PRECONDITION, true"})
    void aRefusalThatAReloadCannotCureFencesWithItsCause(String refused, Status.Code code, boolean peerWrites)
            throws Exception {
        StatusRuntimeException refusal = Status.fromCode(code)
                .withDescription("No writer grant covers this owner in the account").asRuntimeException();
        try (var log = new CoordinatorWarnings();
             var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other");
             var threads = Executors.newVirtualThreadPerTaskExecutor();
             var hook = store.hookUntilTheEnd()) {
            startLease(busy);
            AtomicInteger attempts = new AtomicInteger();
            store.beforeSave = (view, last) -> {
                DelegateResponse frame = last.getCoordinatorFrame();
                if (view.equals("busy") && (refused.equals("expiry") ? frame.hasExpired() : frame.hasOffer())) {
                    attempts.incrementAndGet();
                    if (peerWrites) {
                        writeInBetween(other, "write " + attempts.get());
                    }
                    throw refusal;
                }
            };
            clock.advance(LEASE);

            assertThat(log.failure.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS))
                    .as("the logged failure").isNotNull().hasRootCause(refusal);
            assertThat(threads.submit(busy::isPublicationFenced).get(5, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(500);
            assertThat(attempts).hasValue(1);
            assertThat(log.failure).isEmpty();
        }
    }

    /**
     * The other coordinator writes before every save of the timer, first of the expiry and then
     * of the re-offer. This one has to stay usable, and to get both done once the other stops.
     */
    @ParameterizedTest
    @ValueSource(strings = {"expiry", "re-offer"})
    void aCoordinatorThatWritesAllTheTimeDoesNotBlockTheOneWhoseLeaseEnds(String refused) throws Exception {
        try (var log = new CoordinatorWarnings();
             var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other");
             var threads = Executors.newVirtualThreadPerTaskExecutor();
             var hook = store.hookUntilTheEnd()) {
            startLease(busy);
            CountDownLatch fifthRefusal = new CountDownLatch(5);
            AtomicInteger writes = new AtomicInteger();
            store.beforeSave = (view, last) -> {
                DelegateResponse frame = last.getCoordinatorFrame();
                if (view.equals("busy") && (refused.equals("expiry") ? frame.hasExpired() : frame.hasOffer())) {
                    writeInBetween(other, "write " + writes.incrementAndGet());
                    fifthRefusal.countDown();
                }
            };
            clock.advance(LEASE);
            await(fifthRefusal);

            // The pause that starts now takes 1.6 seconds, and the lock is free all that time.
            assertThat(busy.publicationLock().tryLock(1, TimeUnit.SECONDS)).as("the lock is free").isTrue();
            busy.publicationLock().unlock();
            int before = writes.get();
            Thread.sleep(1000);
            assertThat(writes.get() - before).as("attempts in one second").isLessThan(3);
            assertThat(threads.submit(busy::isPublicationFenced).get(5, TimeUnit.SECONDS)).isFalse();
            assertThat(log.messages).as("the warnings of the refusals 2 and 4").hasSize(2)
                    .allSatisfy(message -> assertThat(message).contains(TASK, refused, "again"));

            store.beforeSave = (view, last) -> { };
            awaitExpiry(busy, 1);
            awaitSecondOffer(busy);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasExpired())).hasSize(1);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasOffer())).hasSize(2);
        }
    }

    /** The timer of the busy coordinator finds the fence and ends; the idle one has no worker. */
    @Test
    void anExpiredTaskIsReofferedByTheReloadWhenItsTimerFoundTheFence() throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var idle = coordinatorWithoutTimers("idle")) {
            Worker lost = new Worker(busy, WORKER, 1);
            new Worker(busy, HEALTHY_WORKER, 1);
            busy.offer(WORKER, TASK, reofferingToOthers(), LEASE);
            lost.accept(TASK, 1);
            lost.checkpoint(TASK);
            lost.disconnect();
            fence(busy, idle);
            clock.advance(LEASE);
            Thread.sleep(LEASE.plusMillis(500)); // The timer of the busy one fires in here.
            assertThat(idle.expireLeases(clock.instant())).isEqualTo(1);

            busy.reloadFromTranscript();

            assertThat(awaitSecondOffer(busy)).isEqualTo(HEALTHY_WORKER);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasOffer())).hasSize(2);
        }
    }

    /** Taking over the transcript fails once, so the timer ends and the coordinator stays fenced. */
    @ParameterizedTest
    @ValueSource(strings = {"expiry", "re-offer"})
    void anExpiredTaskIsReofferedByTheReloadWhenTheLoadAfterAConflictFailed(String refused) throws Exception {
        IllegalStateException unavailable = new IllegalStateException("storage went away");
        try (var log = new CoordinatorWarnings();
             var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            startLease(busy);
            other.reloadFromTranscript();
            store.beforeSave = (view, last) -> {
                DelegateResponse frame = last.getCoordinatorFrame();
                if (view.equals("busy") && (refused.equals("expiry") ? frame.hasExpired() : frame.hasOffer())) {
                    store.beforeSave = (anyView, anyEntry) -> { };
                    if (refused.equals("expiry")) {
                        other.expireLeases(clock.instant());
                    } else {
                        writeInBetween(other, "in between");
                    }
                    store.beforeLoad = loading -> {
                        store.beforeLoad = anyView -> { };
                        throw unavailable;
                    };
                }
            };
            clock.advance(LEASE);
            Throwable logged = log.failure.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS);
            assertThat(logged).isSameAs(unavailable);
            assertThat(busy.isPublicationFenced()).isTrue();

            busy.reloadFromTranscript();

            awaitSecondOffer(busy);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasExpired())).hasSize(1);
            assertThat(logged.getSuppressed()).as("the conflict that made it load")
                    .singleElement().isInstanceOf(TranscriptConflictException.class);
        }
    }

    @Test
    void anExpiredTaskIsReofferedByTheNextReloadWhenTheReofferOfAReloadMetAConflict() throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            startLease(busy);
            fence(busy, other);
            clock.advance(LEASE);
            Thread.sleep(LEASE.plusMillis(500)); // The timer of the busy one fires in here.
            store.beforeSave = (view, last) -> {
                if (view.equals("busy") && last.getCoordinatorFrame().hasOffer()) {
                    store.beforeSave = (anyView, anyEntry) -> { };
                    writeInBetween(other, "in between");
                }
            };
            assertThatThrownBy(busy::reloadFromTranscript).isInstanceOf(TranscriptConflictException.class);

            busy.reloadFromTranscript();

            awaitSecondOffer(busy);
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasExpired())).hasSize(1);
        }
    }

    /** The coordinator is fenced and reloaded while the timer of its expired task pauses. */
    @Test
    void aReloadDuringAPauseLeavesOneReoffer() throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other");
             var hook = store.hookUntilTheEnd()) {
            startLease(busy);
            CountDownLatch fourthRefusal = new CountDownLatch(4);
            store.beforeSave = (view, last) -> {
                if (view.equals("busy") && last.getCoordinatorFrame().hasOffer()) {
                    writeInBetween(other, "write " + fourthRefusal.getCount());
                    fourthRefusal.countDown();
                }
            };
            clock.advance(LEASE);
            await(fourthRefusal);
            busy.publicationLock().lock();
            try {
                store.beforeSave = (view, last) -> { };
                fence(busy, other);
                for (int i = 0; i < 20; i++) {
                    busy.reloadFromTranscript();
                }
            } finally {
                busy.publicationLock().unlock();
            }

            awaitSecondOffer(busy);
            Thread.sleep(1000); // Longer than the pause of the timer.
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasOffer())).hasSize(2);
            assertThat(clock.timers).as("no reload adds a timer").hasSize(2);
        }
    }

    /** A renewal is normal operation, so the coordinator that learns of it warns about nothing. */
    @Test
    void aCoordinatorThatTookOverARenewalExpiresTheLeaseWhenTheOtherOneGoesAway() throws Exception {
        ModelProfile profile = ModelProfile.newBuilder().setProfileId("other-profile")
                .setProvider("fixture").setModelId("fixture-1")
                .addTierTags("tier-1").setStructuredOutput(StructuredOutput.STRUCTURED_OUTPUT_ENFORCED)
                .setContextWindow(8_000).setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD)
                .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(60))
                .setCostInput(1.0).setCostOutput(1.0).setCurrency("USD").build();
        try (var log = new CoordinatorWarnings();
             var idle = coordinator("idle", CandidateReviewer.manual())) {
            ModelProfileStore profiles = ModelProfileStore.inMemory();
            idle.attachProfileStore(profiles);
            try (var leaving = coordinatorWithoutTimers("leaving")) {
                Worker worker = new Worker(leaving, WORKER, 1);
                leaving.offer(WORKER, TASK, DelegationFixtures.spec("tests"), LEASE);
                worker.accept(TASK, 1);
                idle.reloadFromTranscript();
                worker.send(TASK, 1, DelegateRequest.newBuilder()
                        .setHeartbeat(Heartbeat.newBuilder().setAttempt(1)));
                new Worker(leaving, hello("profiled-worker").toBuilder().addProfiles(profile).build(), 1);
            }
            int seen = idle.transcript().getEntriesCount();
            clock.advance(LEASE);
            assertThat(idle.waitForEvent(TASK, seen, PATIENCE)).as("the renewal").isPresent();
            assertThat(profiles.list()).as("the profile of the other's worker").singleElement()
                    .satisfies(saved -> assertThat(saved.getProfileId()).isEqualTo("other-profile"));
            assertThat(idle.state().tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.LEASED);
            clock.advance(LEASE);

            awaitExpiry(idle, 1);
            assertThat(log.messages).isEmpty();
        }
    }

    /** The other coordinator offered, leased and expired the task, and this one knew nothing of it. */
    @Test
    void aTakenOverTaskThatHasAlreadyExpiredIsReofferedToAWorkerOfThisCoordinator() throws Exception {
        try (var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            Worker healthy = new Worker(busy, HEALTHY_WORKER, 1);
            busy.offer(HEALTHY_WORKER, REVIEWED_TASK, DelegationFixtures.spec("tests"), LEASE);
            healthy.accept(REVIEWED_TASK, 1);
            other.reloadFromTranscript();
            Worker lost = new Worker(other, WORKER, 1);
            other.offer(WORKER, TASK, reofferingToOthers(), LEASE);
            lost.accept(TASK, 1);
            lost.checkpoint(TASK);
            lost.disconnect();
            assertThat(other.expireLeases(clock.instant().plus(LEASE).plusMillis(1))).isEqualTo(2);
            clock.advance(LEASE);

            // The conflict on the other lease makes the busy coordinator take over the transcript.
            assertThat(awaitSecondOffer(busy)).isEqualTo(HEALTHY_WORKER);
        }
    }

    /**
     * Other coordinators only add entries. Whatever else happened to the stored transcript, a
     * timer does not take it over: it logs the conflict and leaves the coordinator fenced.
     */
    @ParameterizedTest
    @ValueSource(strings = {"deleted", "older copy", "older copy with other entries"})
    void aStoredTranscriptThatDoesNotContinueTheKnownOneIsNotTakenOver(String stored) throws Exception {
        try (var log = new CoordinatorWarnings();
             var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            Worker worker = new Worker(busy, WORKER, 1);
            busy.offer(WORKER, TASK, reoffering(), LEASE);
            Transcript older = store.stored();
            worker.accept(TASK, 1);
            worker.checkpoint(TASK);
            store.replace(stored.equals("deleted") ? null : older);
            if (stored.equals("older copy with other entries")) {
                for (int i = 0; i < 5; i++) {
                    writeInBetween(other, "after the older copy " + i);
                }
            }
            clock.advance(LEASE);

            assertThat(log.failure.poll(PATIENCE.toSeconds(), TimeUnit.SECONDS))
                    .as("the logged failure").isInstanceOf(TranscriptConflictException.class);
            assertThat(busy.isPublicationFenced()).isTrue();
            assertThat(worker.failure).as("the stream of the worker goes on").isNull();
        }
    }

    @Test
    void aReofferThatIsNoLongerPossibleAfterAConflictIsLogged() throws Exception {
        try (var log = new CoordinatorWarnings();
             var busy = coordinator("busy", CandidateReviewer.manual());
             var other = coordinatorWithoutTimers("other")) {
            startLease(busy);
            store.beforeSave = (view, last) -> {
                if (view.equals("busy") && last.getCoordinatorFrame().hasOffer()) {
                    store.beforeSave = (anyView, anyEntry) -> { };
                    writeInBetween(other, "in between");
                    clock.advance(Duration.ofMinutes(2)); // The resume window is one minute.
                }
            };
            clock.advance(LEASE);

            long deadline = System.nanoTime() + PATIENCE.toNanos();
            while (log.messages.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertThat(log.messages).singleElement().satisfies(message ->
                    assertThat(message).contains(TASK, "attempt 1", "not possible now"));
            assertThat(store.entries().filter(entry -> entry.getCoordinatorFrame().hasOffer())).hasSize(1);
        }
    }

    @Test
    void thePauseAfterAConflictDoublesUpToTenSeconds() {
        assertThat(IntStream.of(0, 1, 2, 3, 7, 8, 9, 1_000_000)
                .mapToObj(count -> CoordinatorLeaseSchedule.conflictPause(count).toMillis()))
                .containsExactly(0L, 100L, 200L, 400L, 6_400L, 10_000L, 10_000L, 10_000L);
    }

    /** Leases the task to a connected worker that has saved a checkpoint. */
    private void startLease(InProcessDelegationCoordinator coordinator) {
        Worker worker = new Worker(coordinator, WORKER, 1);
        coordinator.offer(WORKER, TASK, reoffering(), LEASE);
        worker.accept(TASK, 1);
        worker.checkpoint(TASK);
    }
}
