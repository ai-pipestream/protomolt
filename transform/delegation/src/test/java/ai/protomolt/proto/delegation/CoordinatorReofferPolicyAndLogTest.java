package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.AutoReofferPolicy;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.RoutingRule;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerCapability;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What an automatic re-offer does with the routing policy recorded on the expired offer, and
 * what the coordinator logs when the re-offer is refused or fails. The recorded policy is
 * evaluated for the next attempt; a refusal leaves one bounded warning; a failure on the
 * expiry timer, which has no caller, leaves an error with its cause.
 */
class CoordinatorReofferPolicyAndLogTest {
    private static final Instant START = Instant.parse("2026-12-10T06:00:00Z");
    private static final Duration LEASE = Duration.ofSeconds(30);
    /**
     * A lease whose real timer fires. The timer looks at the clock once, so the test has to move
     * the clock before then: long enough for a busy machine to accept and checkpoint the task.
     */
    private static final Duration TIMED_LEASE = Duration.ofSeconds(3);
    private static final String OTHER_TASK = uuid("task-2");
    private static final String OTHER_WORKER = "worker-enforced";

    @Test
    void anAttemptRuleChangesTheAllowedProfileOnALiveReoffer() {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = coordinator(clock, new InMemoryTranscriptRepository());
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(bothProfiles());
            startUnder(bridge, promptedThenEnforced(), "prompted");
            clock.advance(LEASE);

            assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(1);

            assertAttemptTwoIsEnforcedOnly(coordinator);
        }
    }

    @Test
    void anAttemptRuleChangesTheAllowedProfileAfterRestart() {
        MutableClock clock = new MutableClock(START);
        var store = new InMemoryTranscriptRepository();
        try (var first = coordinator(clock, store);
             var bridge = new DelegationBridge(first)) {
            bridge.registerWorker(bothProfiles());
            startUnder(bridge, promptedThenEnforced(), "prompted");
        }
        clock.advance(LEASE.multipliedBy(2));
        try (var restarted = coordinator(clock, store);
             var bridge = new DelegationBridge(restarted)) {
            bridge.registerWorker(bothProfiles());

            assertAttemptTwoIsEnforcedOnly(restarted);
        }
    }

    @Test
    void anAttemptRuleMovesTheReofferToAnotherWorkerWithoutAWarning() {
        MutableClock clock = new MutableClock(START);
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = coordinator(clock, new InMemoryTranscriptRepository());
             var bridge = new DelegationBridge(coordinator);
             var other = new DelegationBridge(coordinator)) {
            bridge.registerWorker(hello(WORKER,
                    profile("prompted", StructuredOutput.STRUCTURED_OUTPUT_PROMPTED)));
            other.registerWorker(hello(OTHER_WORKER,
                    profile("enforced", StructuredOutput.STRUCTURED_OUTPUT_ENFORCED)));
            startUnder(bridge, promptedThenEnforced(), "prompted");
            clock.advance(LEASE);

            assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(1);

            assertAttemptTwoIsEnforcedOnly(coordinator);
            assertThat(coordinator.transcript().getEntriesList())
                    .filteredOn(entry -> entry.getCoordinatorFrame().getOffer().getAttempt() == 2)
                    .extracting(TranscriptEntry::getWorkerId).containsExactly(OTHER_WORKER);
            assertThat(log.records()).isEmpty();
        }
    }

    @Test
    void aRefusedReofferStaysExpiredAndWarnsOnceWithoutThePolicyText() {
        MutableClock clock = new MutableClock(START);
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = coordinator(clock, new InMemoryTranscriptRepository())) {
            try (var bridge = new DelegationBridge(coordinator)) {
                bridge.registerWorker(bothProfiles());
                startUnder(bridge, require("offer.attempt == 1"), "enforced");
                clock.advance(LEASE);
                assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(1);
                assertExpiredOnAttemptOne(coordinator);
            }
            for (int reconnect = 0; reconnect < 3; reconnect++) {
                try (var bridge = new DelegationBridge(coordinator)) {
                    assertThat(bridge.registerWorker(bothProfiles()).admitted()).isTrue();
                }
            }

            assertExpiredOnAttemptOne(coordinator);
            assertThat(log.records()).singleElement().satisfies(warning -> {
                assertThat(warning.getLevel()).isEqualTo(Level.WARNING);
                assertThat(warning.getMessage()).contains(TASK, "attempt 2")
                        .doesNotContain("reoffer-rule", "the reoffer rule decides", "offer.attempt");
                assertThat(warning.getThrown()).isNull();
            });
        }
    }

    @Test
    void aRefusalOfALaterAttemptWarnsAgain() {
        MutableClock clock = new MutableClock(START);
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = coordinator(clock, new InMemoryTranscriptRepository());
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(bothProfiles());
            startUnder(bridge, require("offer.attempt == 1"), "enforced");
            clock.advance(LEASE);
            coordinator.expireLeases(clock.instant());

            bridge.offer(WORKER, TASK, reoffering(), LEASE, null);
            bridge.accept(WORKER, TASK, 2, "enforced");
            bridge.checkpoint(WORKER, TASK, 2, "second-token", "saved", null);
            coordinator.setRoutingPolicy(require("offer.attempt < 3"));
            clock.advance(LEASE);
            coordinator.expireLeases(clock.instant());

            assertThat(log.records()).extracting(LogRecord::getMessage).satisfiesExactly(
                    first -> assertThat(first).contains(TASK, "attempt 2"),
                    second -> assertThat(second).contains(TASK, "attempt 3"));
        }
    }

    @Test
    void aReofferThatWaitsForItsWorkerLogsNothing() {
        MutableClock clock = new MutableClock(START);
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = coordinator(clock, new InMemoryTranscriptRepository())) {
            try (var bridge = new DelegationBridge(coordinator)) {
                bridge.registerWorker(bothProfiles());
                startUnder(bridge, promptedThenEnforced(), "prompted");
            }
            clock.advance(LEASE);

            assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(1);

            assertExpiredOnAttemptOne(coordinator);
            assertThat(log.records()).isEmpty();
        }
    }

    @Test
    void aRuleThatCannotBeEvaluatedLeavesOnlyItsTaskExpiredAndIsNamed() {
        MutableClock clock = new MutableClock(START);
        var store = new InMemoryTranscriptRepository();
        try (CoordinatorLog log = CoordinatorLog.capture()) {
            try (var coordinator = coordinator(clock, store);
                 var bridge = new DelegationBridge(coordinator)) {
                bridge.registerWorker(bothProfiles());
                startUnder(bridge, require("10 / (2 - offer.attempt) > 0"), "enforced");
                bridge.offer(WORKER, OTHER_TASK, reoffering(), LEASE, null);
                bridge.accept(WORKER, OTHER_TASK, 1, "enforced");
                bridge.checkpoint(WORKER, OTHER_TASK, 1, "other-token", "saved", null);
                clock.advance(LEASE);

                assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(2);

                assertExpiredOnAttemptOne(coordinator);
                assertThat(coordinator.state().tasks().get(OTHER_TASK).attempt()).isEqualTo(2);
            }
            assertThat(log.records()).singleElement().satisfies(warning -> {
                assertThat(warning.getMessage()).contains(TASK, "attempt 2", "reoffer-rule");
                assertThat(warning.getThrown()).isNull();
            });
        }
        try (var restarted = coordinator(clock, store);
             var bridge = new DelegationBridge(restarted)) {
            assertThat(bridge.registerWorker(bothProfiles()).admitted()).isTrue();
            assertExpiredOnAttemptOne(restarted);
        }
    }

    @Test
    void aReloadDoesNotRepeatTheWarningOfARefusedAttempt() {
        MutableClock clock = new MutableClock(START);
        for (String rule : List.of("offer.attempt == 1", "10 / (2 - offer.attempt) > 0")) {
            try (CoordinatorLog log = CoordinatorLog.capture();
                 var coordinator = coordinator(clock, new InMemoryTranscriptRepository())) {
                try (var bridge = new DelegationBridge(coordinator)) {
                    bridge.registerWorker(bothProfiles());
                    startUnder(bridge, require(rule), "enforced");
                    clock.advance(LEASE);
                    assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(1);
                }
                assertThat(log.records()).as(rule).hasSize(1);

                coordinator.reloadFromTranscript();
                try (var bridge = new DelegationBridge(coordinator)) {
                    assertThat(bridge.registerWorker(bothProfiles()).admitted()).isTrue();
                }

                assertExpiredOnAttemptOne(coordinator);
                assertThat(log.records()).as(rule).hasSize(1);
            }
        }
    }

    @Test
    void aRuleThatFirstFailsAfterAnOrdinaryRefusalIsStillNamedOnce() {
        // A prompted profile is refused by the first operand, so the division never decides.
        String rule = "profile.structured_output == ENFORCED && 10 / (2 - offer.attempt) > 0";
        WorkerHello promptedOnly = hello(WORKER,
                profile("prompted", StructuredOutput.STRUCTURED_OUTPUT_PROMPTED));
        MutableClock clock = new MutableClock(START);
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = coordinator(clock, new InMemoryTranscriptRepository())) {
            try (var bridge = new DelegationBridge(coordinator)) {
                bridge.registerWorker(bothProfiles());
                startUnder(bridge, require(rule), "enforced");
            }
            clock.advance(LEASE);
            assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(1);
            assertThat(log.records()).isEmpty();

            for (WorkerHello hello : List.of(promptedOnly, promptedOnly, bothProfiles(),
                    bothProfiles(), promptedOnly)) {
                try (var bridge = new DelegationBridge(coordinator)) {
                    assertThat(bridge.registerWorker(hello).admitted()).isTrue();
                }
            }

            assertExpiredOnAttemptOne(coordinator);
            assertThat(log.records()).extracting(LogRecord::getMessage).satisfiesExactly(
                    ordinary -> assertThat(ordinary).contains(TASK, "attempt 2")
                            .doesNotContain("reoffer-rule"),
                    broken -> assertThat(broken).contains(TASK, "attempt 2", "reoffer-rule"));
        }
    }

    @Test
    void aSweepThatStopsAtAnotherBrokenRuleNamesThatOneToo() {
        RoutingPolicy policy = RoutingPolicy.newBuilder().setPolicyId("reoffer-policy")
                .addRules(requireRule("prompted-rule", "profile.structured_output != PROMPTED"
                        + " || 10 / (2 - offer.attempt) > 0"))
                .addRules(requireRule("enforced-rule", "profile.structured_output != ENFORCED"
                        + " || 10 / (2 - offer.attempt) > 0")).build();
        WorkerHello promptedOnly = hello(WORKER,
                profile("prompted", StructuredOutput.STRUCTURED_OUTPUT_PROMPTED));
        WorkerHello enforcedOnly = hello(WORKER,
                profile("enforced", StructuredOutput.STRUCTURED_OUTPUT_ENFORCED));
        MutableClock clock = new MutableClock(START);
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = coordinator(clock, new InMemoryTranscriptRepository())) {
            try (var bridge = new DelegationBridge(coordinator)) {
                bridge.registerWorker(bothProfiles());
                startUnder(bridge, policy, "enforced");
            }
            clock.advance(LEASE);
            assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(1);

            for (WorkerHello hello : List.of(promptedOnly, enforcedOnly, promptedOnly, enforcedOnly)) {
                try (var bridge = new DelegationBridge(coordinator)) {
                    assertThat(bridge.registerWorker(hello).admitted()).isTrue();
                }
            }

            assertExpiredOnAttemptOne(coordinator);
            assertThat(log.records()).extracting(LogRecord::getMessage).satisfiesExactly(
                    first -> assertThat(first).contains(TASK, "attempt 2", "prompted-rule"),
                    second -> assertThat(second).contains(TASK, "attempt 2", "enforced-rule"));
        }
    }

    @Test
    void aSaveThatFailsWhileReloadingStaysTheDirectCauseOfLaterCalls() {
        MutableClock clock = new MutableClock(START);
        IllegalStateException storageDown = new IllegalStateException("storage went away");
        try (var coordinator = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                     CandidateReviewer.manual(), clock, new ReofferRefusingRepository(storageDown), false);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(bothProfiles());
            bridge.offer(WORKER, TASK, reoffering(), LEASE, null);
            bridge.accept(WORKER, TASK, 1, "enforced");
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
            bridge.offer(WORKER, OTHER_TASK, reoffering(), LEASE, null);
            bridge.accept(WORKER, OTHER_TASK, 1, "enforced");
            bridge.checkpoint(WORKER, OTHER_TASK, 1, "other-token", "saved", null);
            clock.advance(LEASE);
            assertThatThrownBy(() -> coordinator.expireLeases(clock.instant())).hasCause(storageDown);
            assertThatThrownBy(coordinator::transcript).hasCause(storageDown);

            assertThatThrownBy(coordinator::reloadFromTranscript).hasCause(storageDown);

            assertThatThrownBy(coordinator::transcript)
                    .hasMessage("transcript publication is unavailable")
                    .hasCause(storageDown);
        }
    }

    @Test
    void aReofferUnderAnOverrideIsAcceptedAfterTheCoordinatorPolicyChanges() {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = coordinator(clock, new InMemoryTranscriptRepository());
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(bothProfiles());
            startUnder(bridge, require("profile.structured_output == ENFORCED"), "enforced");
            coordinator.setRoutingPolicy(require("profile.structured_output == PROMPTED"));
            clock.advance(LEASE);
            assertThat(coordinator.expireLeases(clock.instant())).isEqualTo(1);
            assertAttemptTwoIsEnforcedOnly(coordinator);

            bridge.accept(WORKER, TASK, 2, "enforced");

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aReofferFailureOnTheExpiryTimerIsLoggedAndStaysTheCauseOfLaterCalls() throws Exception {
        MutableClock clock = new MutableClock(START);
        IllegalStateException storageDown = new IllegalStateException("storage went away");
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                     CandidateReviewer.manual(), clock, new ReofferRefusingRepository(storageDown));
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(bothProfiles());
            bridge.offer(WORKER, TASK, reoffering(), TIMED_LEASE, null);
            bridge.accept(WORKER, TASK, 1, "enforced");
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
            clock.advance(TIMED_LEASE.multipliedBy(2));

            LogRecord failure = log.awaitFirst(Duration.ofSeconds(20));

            assertThat(failure.getLevel()).isEqualTo(Level.SEVERE);
            assertThat(failure.getMessage()).contains(TASK, "attempt 1");
            assertThat(failure.getThrown()).hasRootCause(storageDown);
            assertThatThrownBy(coordinator::transcript)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("transcript publication is unavailable")
                    .hasCause(storageDown);
            assertThat(log.records()).hasSize(1);
        }
    }

    @Test
    void aTimerThatFiresWhileFencedIsQuietAndItsLeaseExpiresAfterTheReload() throws Exception {
        MutableClock clock = new MutableClock(START);
        var repository = new ReofferRefusingRepository(new IllegalStateException("storage went away"));
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                     CandidateReviewer.manual(), clock, repository);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(bothProfiles());
            bridge.offer(WORKER, OTHER_TASK, reoffering(), TIMED_LEASE.plusSeconds(2), null);
            bridge.accept(WORKER, OTHER_TASK, 1, "enforced");
            bridge.checkpoint(WORKER, OTHER_TASK, 1, "other-token", "saved", null);
            bridge.offer(WORKER, TASK, reoffering(), TIMED_LEASE, null);
            bridge.accept(WORKER, TASK, 1, "enforced");
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
            clock.advance(TIMED_LEASE);
            log.awaitFirst(Duration.ofSeconds(20));

            clock.advance(TIMED_LEASE);
            Thread.sleep(TIMED_LEASE.toMillis()); // The other task's timer fires in here.

            assertThat(coordinator.isPublicationFenced()).isTrue();
            assertThat(log.records()).singleElement()
                    .satisfies(record -> assertThat(record.getMessage()).contains(TASK));

            repository.failure = null;
            coordinator.reloadFromTranscript();

            assertThat(coordinator.state().tasks().get(OTHER_TASK).attempt()).isEqualTo(2);
            assertThat(coordinator.state().tasks().get(OTHER_TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aLeaseOfADisconnectedWorkerThatElapsedWhileFencedExpiresAfterTheReload() throws Exception {
        MutableClock clock = new MutableClock(START);
        var repository = new ReofferRefusingRepository(new IllegalStateException("storage went away"));
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                     CandidateReviewer.manual(), clock, repository);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(bothProfiles());
            try (var leaving = new DelegationBridge(coordinator)) {
                leaving.registerWorker(hello(OTHER_WORKER,
                        profile("enforced", StructuredOutput.STRUCTURED_OUTPUT_ENFORCED)));
                leaving.offer(OTHER_WORKER, OTHER_TASK, reoffering(), TIMED_LEASE.plusSeconds(2), null);
                leaving.accept(OTHER_WORKER, OTHER_TASK, 1, "enforced");
                leaving.checkpoint(OTHER_WORKER, OTHER_TASK, 1, "other-token", "saved", null);
            }
            bridge.offer(WORKER, TASK, reoffering(), TIMED_LEASE, null);
            bridge.accept(WORKER, TASK, 1, "enforced");
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
            clock.advance(TIMED_LEASE);
            log.awaitFirst(Duration.ofSeconds(20));
            clock.advance(TIMED_LEASE);
            Thread.sleep(TIMED_LEASE.toMillis()); // The other task's timer fires in here.
            assertThat(coordinator.isPublicationFenced()).isTrue();

            repository.failure = null;
            coordinator.reloadFromTranscript();

            long beforeExpiry = coordinator.transcript().getEntriesList().stream()
                    .takeWhile(entry -> !entry.getCoordinatorFrame().hasExpired()).count();
            assertThat(awaitOffer(coordinator, OTHER_TASK, 2, beforeExpiry).workerId()).isEqualTo(WORKER);
            assertThat(coordinator.state().tasks().get(OTHER_TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(coordinator.state().clean()).isTrue();
            assertThat(log.records()).hasSize(1);
        }
    }

    @Test
    void aLeaseOfADisconnectedWorkerIsNotExpiredByAReloadBeforeItsTime() throws Exception {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                CandidateReviewer.manual(), clock, new InMemoryTranscriptRepository())) {
            try (var leaving = new DelegationBridge(coordinator)) {
                leaving.registerWorker(bothProfiles());
                leaving.offer(WORKER, TASK, reoffering(), LEASE, null);
                leaving.accept(WORKER, TASK, 1, "enforced");
            }
            long cursor = coordinator.transcript().getEntriesCount();

            coordinator.reloadFromTranscript();

            assertThat(coordinator.waitForEvent(TASK, cursor, Duration.ofMillis(500))).isEmpty();
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
        }
    }

    /** Waits for the offer that opens {@code attempt} of a task after {@code cursor}. */
    private static InProcessDelegationCoordinator.Event awaitOffer(
            InProcessDelegationCoordinator coordinator, String taskId, int attempt, long cursor)
            throws InterruptedException {
        while (true) {
            var event = coordinator.waitForEvent(taskId, cursor, Duration.ofSeconds(20));
            assertThat(event).as("offer of attempt " + attempt).isPresent();
            if (event.get().entry().getCoordinatorFrame().getOffer().getAttempt() == attempt) {
                return event.get();
            }
            cursor = event.get().cursor();
        }
    }

    private static void assertAttemptTwoIsEnforcedOnly(InProcessDelegationCoordinator coordinator) {
        assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(2);
        assertThat(coordinator.state().tasks().get(TASK).phase())
                .isEqualTo(DelegationReducer.Phase.OFFERED);
        TaskOffer offer = latestOffer(coordinator);
        assertThat(offer.getAttempt()).isEqualTo(2);
        assertThat(offer.getAllowedProfileIdsList()).containsExactly("enforced");
        assertThat(offer.getSelectedProfileId()).isEqualTo("enforced");
        assertThat(coordinator.state().clean()).isTrue();
    }

    private static void assertExpiredOnAttemptOne(InProcessDelegationCoordinator coordinator) {
        assertThat(coordinator.state().tasks().get(TASK).phase())
                .isEqualTo(DelegationReducer.Phase.EXPIRED);
        assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(1);
        assertThat(coordinator.state().clean()).isTrue();
    }

    private static InProcessDelegationCoordinator coordinator(Clock clock,
                                                              TranscriptRepository store) {
        return new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                CandidateReviewer.manual(), clock, store, false);
    }

    private static void startUnder(DelegationBridge bridge, RoutingPolicy policy, String profile) {
        bridge.routeOffer(TASK, reoffering(), LEASE, null, policy);
        bridge.accept(WORKER, TASK, 1, profile);
        bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
    }

    /** Allows only the prompted profile on attempt 1 and only the enforced one afterwards. */
    private static RoutingPolicy promptedThenEnforced() {
        return require("offer.attempt == 1 ? profile.structured_output == PROMPTED"
                + " : profile.structured_output == ENFORCED");
    }

    private static RoutingPolicy require(String when) {
        return RoutingPolicy.newBuilder().setPolicyId("reoffer-policy")
                .addRules(requireRule("reoffer-rule", when)).build();
    }

    private static RoutingRule requireRule(String id, String when) {
        return RoutingRule.newBuilder().setId(id).setWhen(when)
                .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                .setMessage("the reoffer rule decides").build();
    }

    private static TaskSpec reoffering() {
        return DelegationFixtures.spec("tests").toBuilder()
                .setAutoReoffer(AutoReofferPolicy.newBuilder().setMaxAttempt(3)
                        .setResumeWindow(com.google.protobuf.Duration.newBuilder().setSeconds(3_600))
                        .setAllowOtherWorkers(true))
                .build();
    }

    private static TaskOffer latestOffer(InProcessDelegationCoordinator coordinator) {
        TaskOffer offer = null;
        for (TranscriptEntry entry : coordinator.transcript().getEntriesList()) {
            if (entry.getCoordinatorFrame().hasOffer()) {
                offer = entry.getCoordinatorFrame().getOffer();
            }
        }
        assertThat(offer).isNotNull();
        return offer;
    }

    private static WorkerHello bothProfiles() {
        return hello(WORKER,
                profile("enforced", StructuredOutput.STRUCTURED_OUTPUT_ENFORCED),
                profile("prompted", StructuredOutput.STRUCTURED_OUTPUT_PROMPTED));
    }

    private static WorkerHello hello(String workerId, ModelProfile... profiles) {
        return WorkerHello.newBuilder()
                .setWorkerId(workerId).setProtocolVersion(1)
                .setProvider("fixture").setModel("fixture-1")
                .addCapabilities(WorkerCapability.newBuilder().setName("structured-delegation"))
                .addAllProfiles(List.of(profiles))
                .build();
    }

    private static ModelProfile profile(String profileId, StructuredOutput structuredOutput) {
        return ModelProfile.newBuilder()
                .setProfileId(profileId).setProvider("fixture").setModelId("fixture-1")
                .addTierTags("tier-1").addSkillTags("java-gradle")
                .setStructuredOutput(structuredOutput).setToolUse(true).setContextWindow(8_000)
                .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD)
                .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(60))
                .setCostInput(1.0).setCostOutput(1.0).setCurrency("USD")
                .build();
    }

    /** Fails to save the re-offer that opens a second attempt while {@code failure} is set. */
    private static final class ReofferRefusingRepository implements TranscriptRepository {
        private final InMemoryTranscriptRepository delegate = new InMemoryTranscriptRepository();
        private volatile RuntimeException failure;

        private ReofferRefusingRepository(RuntimeException failure) {
            this.failure = failure;
        }

        @Override
        public Optional<Transcript> load() {
            return delegate.load();
        }

        @Override
        public void save(Transcript transcript) {
            TranscriptEntry last = transcript.getEntries(transcript.getEntriesCount() - 1);
            RuntimeException refusal = failure;
            if (refusal != null && last.getCoordinatorFrame().getOffer().getAttempt() == 2) {
                throw refusal;
            }
            delegate.save(transcript);
        }
    }

    /** Collects what the coordinator logs while a test runs. */
    private static final class CoordinatorLog extends Handler implements AutoCloseable {
        private final Logger logger =
                Logger.getLogger(InProcessDelegationCoordinator.class.getName());
        private final List<LogRecord> records = new ArrayList<>();

        static CoordinatorLog capture() {
            CoordinatorLog log = new CoordinatorLog();
            log.logger.addHandler(log);
            return log;
        }

        synchronized List<LogRecord> records() {
            return List.copyOf(records);
        }

        synchronized LogRecord awaitFirst(Duration timeout) throws InterruptedException {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (records.isEmpty()) {
                long left = Duration.ofNanos(deadline - System.nanoTime()).toMillis();
                assertThat(left).as("milliseconds left to wait for a log record").isPositive();
                wait(left);
            }
            return records.getFirst();
        }

        @Override
        public synchronized void publish(LogRecord record) {
            records.add(record);
            notifyAll();
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }

    private static final class MutableClock extends Clock {
        private volatile Instant instant;

        private MutableClock(Instant instant) {
            this.instant = instant;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant;
        }

        private void advance(Duration duration) {
            instant = instant.plus(duration);
        }
    }
}
