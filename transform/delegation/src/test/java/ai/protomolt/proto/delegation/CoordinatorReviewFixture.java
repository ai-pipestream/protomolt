package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.CandidateReviewer.ReviewDecision;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;

/** Coordinators on one shared transcript, each with its own clock and a reviewer that the test controls. */
abstract class CoordinatorReviewFixture extends CoordinatorLeaseFixture {
    static final Duration REVIEW_WINDOW = Duration.ofSeconds(3);
    static final Duration SAVE_TIMEOUT = Duration.ofSeconds(3);
    static final AdmissionPolicy REFUSE = hello -> AdmissionPolicy.Decision.reject("not allowed any more");

    /** One coordinator, all of whose timers are on. */
    final class Coordinator implements AutoCloseable {
        final String name;
        final MutableClock clock = new MutableClock();
        /** The reviewer waits for the next of these. */
        final BlockingQueue<Callable<ReviewDecision>> decisions = new LinkedBlockingQueue<>();
        /** How many reviews the reviewer has begun. */
        final AtomicInteger reviews = new AtomicInteger();
        final InProcessDelegationCoordinator api;
        volatile AdmissionPolicy policy = AdmissionPolicy.allowAll();
        Worker worker;

        Coordinator(String name) {
            this(name, REVIEW_WINDOW);
        }

        Coordinator(String name, Duration reviewWindow) {
            this.name = name;
            api = new InProcessDelegationCoordinator(hello -> policy.admit(hello),
                    context -> {
                        reviews.incrementAndGet();
                        return decisions.take().call();
                    }, clock, store.view(name), reviewWindow);
        }

        void offerAndAccept(String task, Duration lease) {
            api.offer(WORKER, task, DelegationFixtures.spec("tests"), lease);
            worker.accept(task, 1);
        }

        /** The worker comes back, and the policy refuses it. */
        void refuseWorker(long helloSequence) {
            worker.disconnect();
            policy = REFUSE;
            new Worker(api, WORKER, helloSequence);
        }

        void complete(String task, int revision) {
            worker.send(task, 1, DelegateRequest.newBuilder().setCompletion(CompletionCandidate.newBuilder()
                    .setAttempt(1).setRevision(revision).setSummary("done")
                    .addCommits(DelegationFixtures.commit("done"))
                    .addArtifacts(DelegationFixtures.artifact("done"))
                    .addEvidence(DelegationFixtures.evidence("tests"))));
        }

        /** The timers of leases and reviews that wait. Reviewers and looks also read the clock. */
        Set<Thread> timers() {
            return clock.timers.stream().filter(thread -> Arrays.stream(thread.getStackTrace())
                    .anyMatch(frame -> frame.getMethodName().equals("awaitTurn"))).collect(Collectors.toSet());
        }

        /** Waits for the {@code before} timers, and returns the one that {@code action} adds. */
        Thread newTimer(int before, Runnable action) {
            long deadline = System.nanoTime() + PATIENCE.toNanos();
            Set<Thread> old;
            while ((old = timers()).size() != before) {
                assertThat(System.nanoTime()).as("the timers of " + name).isLessThan(deadline);
                pause();
            }
            action.run();
            Set<Thread> added = new HashSet<>();
            while (added.isEmpty()) {
                assertThat(System.nanoTime()).as("the new timer of " + name).isLessThan(deadline);
                pause();
                added.addAll(timers());
                added.removeAll(old);
            }
            assertThat(added).hasSize(1);
            return added.iterator().next();
        }

        @Override
        public void close() {
            api.close();
        }
    }

    TranscriptEntry awaitEntry(Predicate<TranscriptEntry> expected) {
        long deadline = System.nanoTime() + PATIENCE.toNanos();
        Optional<TranscriptEntry> found;
        while ((found = store.entries().filter(expected).findFirst()).isEmpty()) {
            assertThat(System.nanoTime()).as("the entry").isLessThan(deadline);
            pause();
        }
        return found.get();
    }

    static void pause() {
        LockSupport.parkNanos(5_000_000);
    }
}
