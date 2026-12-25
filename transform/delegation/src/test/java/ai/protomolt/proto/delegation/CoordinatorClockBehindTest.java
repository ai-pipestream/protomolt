package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.CandidateReviewer.ReviewDecision;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer.Phase;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.RetryCandidateReviewRequest;
import ai.protomolt.proto.delegation.v1.ReviewFailureCode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.UUID;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two coordinators share a transcript, and the clock of the one that loads it is behind the clock of
 * the one that wrote it.
 */
class CoordinatorClockBehindTest extends CoordinatorReviewFixture {
    private static final String WARNING = "is behind the coordinator that started the review";

    /** The failure cannot be earlier than the review, so it gets the time at which the review began. */
    @ParameterizedTest
    @CsvSource({"reload, PT0S", "reload, PT0.001S", "reload, PT1H",
            "start, PT0S", "start, PT0.001S", "start, PT1H"})
    void aRunningReviewIsInterrupted(String way, Duration behind) throws Exception {
        try (var log = new CoordinatorWarnings(); var ahead = new Coordinator("ahead", LONG_LEASE)) {
            ahead.clock.instant = START.plus(behind);
            try (Coordinator late = loadedAfter(way, () -> {
                ahead.worker = new Worker(ahead.api, WORKER, 1);
                ahead.offerAndAccept(TASK, LONG_LEASE);
                ahead.complete(TASK, 1);
                awaitCount(ahead.reviews, 1);
            })) {
                assertThat(late.api.isPublicationFenced()).isFalse();
                var started = awaitEntry(entry -> entry.getCoordinatorFrame().hasReviewStarted())
                        .getCoordinatorFrame().getReviewStarted();
                DelegateResponse failed = awaitEntry(entry -> entry.getCoordinatorFrame().hasReviewFailed())
                        .getCoordinatorFrame();
                assertThat(failed.getReviewFailed().getCode())
                        .isEqualTo(ReviewFailureCode.REVIEW_FAILURE_CODE_INTERRUPTED);
                assertThat(failed.getSentAt()).isEqualTo(started.getStartedAt());
                assertThat(log.messages).filteredOn(message -> message.contains(WARNING))
                        .hasSize(behind.isZero() ? 0 : 1).allMatch(message -> message.contains(TASK));

                // The coordinator is of use at once, and does not have to wait for its clock.
                late.decisions.add(() -> ReviewDecision.accept("good"));
                retry(late, started.getIdentity().getInvocationId());
                awaitEntry(entry -> entry.getCoordinatorFrame().hasAccepted());
                ahead.api.reloadFromTranscript();
                assertThat(ahead.api.state().clean()).isTrue();
                assertThat(ahead.api.state().tasks().get(TASK).phase()).isEqualTo(Phase.ACCEPTED);
            }
        }
    }

    /** A coordinator that loads the transcript after {@code work}: with a reload, or when it starts. */
    private Coordinator loadedAfter(String way, Work work) throws Exception {
        if (way.equals("start")) {
            work.run();
            return new Coordinator("late", LONG_LEASE);
        }
        Coordinator late = new Coordinator("late", LONG_LEASE);
        try {
            work.run();
            late.api.reloadFromTranscript();
            return late;
        } catch (Exception | Error failure) {
            late.close();
            throw failure;
        }
    }

    private interface Work {
        void run() throws Exception;
    }

    /**
     * The clock is set back during the review, and then the reviewer answers. An answer cannot be
     * earlier than the review either, so it does not count, and the review can be retried at once.
     */
    @ParameterizedTest
    @ValueSource(strings = {"accepts", "defers", "fails"})
    void aReviewEndsAlthoughTheClockWasSetBack(String answer) throws Exception {
        try (var runner = new Coordinator("runner", LONG_LEASE)) {
            runner.worker = new Worker(runner.api, WORKER, 1);
            runner.offerAndAccept(TASK, LONG_LEASE);
            runner.complete(TASK, 1);
            awaitCount(runner.reviews, 1);
            runner.clock.instant = START.minusSeconds(1);
            runner.decisions.add(() -> switch (answer) {
                case "accepts" -> ReviewDecision.accept("too early");
                case "defers" -> ReviewDecision.pending();
                default -> throw new IllegalStateException("the reviewer is broken");
            });

            var failed = awaitEntry(entry -> entry.getCoordinatorFrame().hasReviewFailed()).getCoordinatorFrame()
                    .getReviewFailed();
            assertThat(failed.getCode()).isEqualTo(ReviewFailureCode.REVIEW_FAILURE_CODE_INFRASTRUCTURE);
            assertThat(runner.api.isPublicationFenced()).isFalse();

            runner.decisions.add(() -> ReviewDecision.accept("good"));
            retry(runner, failed.getIdentity().getInvocationId());
            assertThat(awaitEntry(entry -> entry.getCoordinatorFrame().hasAccepted()).getCoordinatorFrame()
                    .getAccepted().getVerdict()).isEqualTo("good");
            assertThat(runner.api.state().clean()).isTrue();
        }
    }

    private static void retry(Coordinator coordinator, String failedInvocation) {
        coordinator.api.retryCandidateReview(RetryCandidateReviewRequest.newBuilder().setTaskId(TASK)
                .setAttempt(1).setRevision(1).setExpectedInvocationId(failedInvocation)
                .setRetryId(UUID.randomUUID().toString()).build());
    }

    /** The other times in a transcript refuse nothing: an open offer, a lease, and the resume window. */
    @ParameterizedTest
    @CsvSource({"reload, OFFERED", "reload, LEASED", "reload, EXPIRED",
            "start, OFFERED", "start, LEASED", "start, EXPIRED"})
    void aTaskWithoutAReviewIsTakenOver(String way, Phase phase) throws Exception {
        try (var log = new CoordinatorWarnings(); var ahead = new Coordinator("ahead")) {
            ahead.clock.instant = START.plus(LONG_LEASE);
            try (Coordinator late = loadedAfter(way, () -> {
                ahead.worker = new Worker(ahead.api, WORKER, 1);
                ahead.api.offer(WORKER, TASK, reofferingToOthers(), LEASE);
                if (phase != Phase.OFFERED) {
                    ahead.worker.accept(TASK, 1);
                    ahead.worker.checkpoint(TASK);
                }
                if (phase == Phase.EXPIRED) {
                    ahead.worker.disconnect();
                    ahead.clock.advance(LEASE);
                    awaitExpiry(ahead.api, 1);
                }
            })) {
                assertThat(late.api.isPublicationFenced()).isFalse();
                assertThat(late.api.state().tasks().get(TASK).phase()).isEqualTo(phase);
                late.worker = new Worker(late.api, HEALTHY_WORKER, 1);
                if (phase == Phase.LEASED) {
                    late.clock.instant = START.plus(LONG_LEASE).plus(LEASE).plusMillis(1);
                    late.api.expireLeases(late.clock.instant); // The timer waits in real time.
                    awaitExpiry(late.api, 1);
                }
                if (phase == Phase.OFFERED) {
                    new Worker(late.api, WORKER, 2).accept(TASK, 1);
                    assertThat(late.api.state().tasks().get(TASK).phase()).isEqualTo(Phase.LEASED);
                } else {
                    assertThat(awaitSecondOffer(late.api)).isIn(WORKER, HEALTHY_WORKER);
                }
                assertThat(late.api.state().clean()).isTrue();
                assertThat(log.messages).noneMatch(message -> message.contains(WARNING));
            }
        }
    }
}
