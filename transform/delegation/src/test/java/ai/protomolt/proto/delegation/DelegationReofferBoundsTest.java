package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.RoutingRule;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.TaskOffer;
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
import static ai.protomolt.proto.delegation.DelegationFixtures.spec;
import static ai.protomolt.proto.delegation.DelegationFixtures.uuid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Bounds on the coordinator's automatic re-offer of an expired attempt: it needs a resume
 * token the task never reported before, it stops at the attempt limit without failing the
 * worker's session, a routed task needs registered profiles, and a failure on the expiry
 * timer is logged and stops the coordinator.
 */
class DelegationReofferBoundsTest {
    private static final Instant START = Instant.parse("2026-09-25T12:00:00Z");
    private static final int MAX_ATTEMPT = 1_024;
    private static final String OTHER_TASK = uuid("task-2");

    @Test
    void aWorkerAlternatingTwoResumeTokensIsReofferedOncePerNewToken() {
        MutableClock clock = new MutableClock(START);
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             var bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
            String[] tokens = {"token-a", "token-b", "token-a", "token-b", "token-a"};
            int attempt = 1;
            for (String token : tokens) {
                if (coordinator.state().tasks().get(TASK).phase()
                        != DelegationReducer.Phase.OFFERED) {
                    break;
                }
                bridge.accept(WORKER, TASK, attempt);
                bridge.checkpoint(WORKER, TASK, attempt, token, "saved", null);
                assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);
                attempt++;
            }

            assertThat(offerCount(coordinator)).isEqualTo(3);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(3);
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(log.records()).anySatisfy(record -> {
                assertThat(record.getLevel()).isEqualTo(Level.INFO);
                assertThat(record.getMessage()).contains("token-a")
                        .contains("an earlier attempt");
            });
            bridge.close();
            try (var returned = new DelegationBridge(coordinator)) {
                register(returned);
            }
            assertThat(offerCount(coordinator)).isEqualTo(3);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aTokenAnEarlierAttemptReportedIsNotProgress() {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             var bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
            bridge.accept(WORKER, TASK, 1);
            bridge.checkpoint(WORKER, TASK, 1, "token-a", "first", null);
            bridge.checkpoint(WORKER, TASK, 1, "token-b", "second", null);
            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);
            assertThat(latestOffer(coordinator).getResumeFrom().getResumeToken())
                    .isEqualTo("token-b");
            bridge.accept(WORKER, TASK, 2);
            bridge.checkpoint(WORKER, TASK, 2, "token-a", "back to the first point", null);

            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);

            assertThat(offerCount(coordinator)).isEqualTo(2);
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(2);
        }
    }

    @Test
    void aWorkerReconnectsWhenItsTaskReachedTheAttemptLimit() {
        Transcript stored = attemptsUpToTheLimit(false).build();
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = restored(stored);
             var bridge = new DelegationBridge(coordinator)) {
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
            int offers = offerCount(coordinator);

            assertThat(bridge.registerWorker(hello()).admitted()).isTrue();

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(MAX_ATTEMPT);
            assertThat(offerCount(coordinator)).isEqualTo(offers);
            assertThat(log.records()).anySatisfy(record -> {
                assertThat(record.getLevel()).isEqualTo(Level.WARNING);
                assertThat(record.getMessage()).contains(String.valueOf(MAX_ATTEMPT));
            });
            bridge.close();
            try (var returned = new DelegationBridge(coordinator)) {
                assertThat(returned.registerWorker(hello()).admitted()).isTrue();
            }
            assertThat(offerCount(coordinator)).isEqualTo(offers);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aTaskAtTheAttemptLimitDoesNotHoldBackTheWorkersOtherTasks() {
        Transcript stored = attemptsUpToTheLimit(true)
                .offer(OTHER_TASK, WORKER, 1, spec("tests"))
                .accept(OTHER_TASK, WORKER, 1)
                .checkpoint(OTHER_TASK, WORKER, 1, 1, "other-token")
                .expire(OTHER_TASK, WORKER, 1)
                .build();
        try (var coordinator = restored(stored);
             var bridge = new DelegationBridge(coordinator)) {
            assertThat(bridge.registerWorker(hello()).admitted()).isTrue();

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.state().tasks().get(OTHER_TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
            TaskOffer reoffer = latestOffer(coordinator);
            assertThat(reoffer.getAttempt()).isEqualTo(2);
            assertThat(reoffer.getResumeFrom().getResumeToken()).isEqualTo("other-token");
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aReofferFailureOnTheExpiryTimerIsLoggedAndStopsTheCoordinator() throws Exception {
        MutableClock clock = new MutableClock(START);
        IllegalStateException storageDown = new IllegalStateException("storage went away");
        ReofferRefusingRepository repository = new ReofferRefusingRepository(storageDown);
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, repository);
             var bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofMillis(300), null);
            bridge.accept(WORKER, TASK, 1);
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
            clock.advance(Duration.ofSeconds(1));

            Optional<LogRecord> failure = log.await(record ->
                    record.getLevel() == Level.SEVERE && causedBy(record.getThrown(), storageDown),
                    Duration.ofSeconds(10));

            assertThat(failure).isPresent();
            assertThatThrownBy(coordinator::transcript)
                    .isInstanceOf(IllegalStateException.class)
                    .satisfies(thrown -> assertThat(causedBy(thrown, storageDown)).isTrue());
            Transcript saved = repository.load().orElseThrow();
            assertThat(saved.getEntriesList()).last()
                    .satisfies(entry -> assertThat(entry.getCoordinatorFrame().hasExpired())
                            .isTrue());
            assertThat(new DelegationReducer().reduce(saved).clean()).isTrue();
        }
    }

    @Test
    void aRoutedTaskStaysExpiredWhenItsWorkerReturnsWithTheSameModelButNoProfiles() {
        MutableClock clock = new MutableClock(START);
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock)) {
            try (var bridge = new DelegationBridge(coordinator)) {
                bridge.registerWorker(profiledHello());
                bridge.routeOffer(TASK, spec("tests"), Duration.ofSeconds(30), null,
                        requireEnforced());
                bridge.accept(WORKER, TASK, 1, "enforced");
                bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
            }
            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);
            int offers = offerCount(coordinator);

            try (var returned = new DelegationBridge(coordinator)) {
                returned.registerWorker(profiledHello().toBuilder().clearProfiles().build());
            }

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(offerCount(coordinator)).isEqualTo(offers);
            assertThat(log.records()).anySatisfy(record -> {
                assertThat(record.getLevel()).isEqualTo(Level.WARNING);
                assertThat(record.getMessage()).contains("registers no profile");
            });

            try (var profiled = new DelegationBridge(coordinator)) {
                profiled.registerWorker(profiledHello());
            }
            TaskOffer reoffer = latestOffer(coordinator);
            assertThat(reoffer.getAttempt()).isEqualTo(2);
            assertThat(reoffer.getSelectedProfileId()).isEqualTo("enforced");
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aRoutingRuleThatFailsOnTheNextAttemptLeavesOnlyItsTaskExpired() {
        MutableClock clock = new MutableClock(START);
        var repository = new InMemoryTranscriptRepository();
        try (CoordinatorLog log = CoordinatorLog.capture()) {
            try (var coordinator = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                         CandidateReviewer.manual(), clock, repository, false);
                 var bridge = new DelegationBridge(coordinator)) {
                bridge.registerWorker(profiledHello());
                routeUnderAttemptBoundRule(bridge, Duration.ofSeconds(30));
                bridge.offer(WORKER, OTHER_TASK, spec("tests"), Duration.ofSeconds(30), null);
                bridge.accept(WORKER, OTHER_TASK, 1, "enforced");
                bridge.checkpoint(WORKER, OTHER_TASK, 1, "other-token", "saved", null);

                assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(2);

                assertOnlyTheOtherTaskWasReoffered(coordinator);
                assertThat(log.records()).anySatisfy(record -> {
                    assertThat(record.getLevel()).isEqualTo(Level.WARNING);
                    assertThat(record.getMessage()).contains(TASK).contains("attempt 2");
                    assertThat(record.getThrown()).hasMessageContaining("breaks-on-attempt-2");
                });
            }
            try (var restarted = new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                         CandidateReviewer.manual(), clock, repository, false);
                 var bridge = new DelegationBridge(restarted)) {
                assertThat(bridge.registerWorker(profiledHello()).admitted()).isTrue();
                assertOnlyTheOtherTaskWasReoffered(restarted);
            }
        }
    }

    @Test
    void aRoutingRuleThatFailsOnTheExpiryTimerDoesNotStopTheCoordinator() throws Exception {
        MutableClock clock = new MutableClock(START);
        try (CoordinatorLog log = CoordinatorLog.capture();
             var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(profiledHello());
            routeUnderAttemptBoundRule(bridge, Duration.ofMillis(300));
            clock.advance(Duration.ofSeconds(1));

            assertThat(log.await(record -> record.getThrown() != null,
                    Duration.ofSeconds(10))).isPresent();

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            bridge.offer(WORKER, OTHER_TASK, spec("tests"), Duration.ofSeconds(30), null);
            assertThat(coordinator.state().tasks().get(OTHER_TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
        }
    }

    @Test
    void anOverrideStandsInForTheCoordinatorPolicyWhenTheWorkerAccepts() {
        try (var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     new MutableClock(START));
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(profiledHello());
            coordinator.setRoutingPolicy(excludeEnforced());
            bridge.routeOffer(TASK, spec("tests"), Duration.ofSeconds(30), null,
                    requireEnforced());

            bridge.accept(WORKER, TASK, 1, "enforced");

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
        }
    }

    @Test
    void aReofferUnderAnOverrideCanBeAcceptedAfterTheCoordinatorPolicyChanges() {
        try (var coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                     new MutableClock(START));
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(profiledHello());
            bridge.routeOffer(TASK, spec("tests"), Duration.ofSeconds(30), null,
                    requireEnforced());
            bridge.accept(WORKER, TASK, 1, "enforced");
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
            coordinator.setRoutingPolicy(excludeEnforced());
            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);
            assertThat(latestOffer(coordinator).getSelectedProfileId()).isEqualTo("enforced");

            bridge.accept(WORKER, TASK, 2, "enforced");

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(2);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    private static RoutingPolicy excludeEnforced() {
        return RoutingPolicy.newBuilder()
                .setPolicyId("no-enforced")
                .addRules(RoutingRule.newBuilder()
                        .setId("exclude-enforced")
                        .setWhen("profile.structured_output == ENFORCED")
                        .setAction(RoutingAction.ROUTING_ACTION_EXCLUDE)
                        .setMessage("the coordinator policy excludes enforced output"))
                .build();
    }

    private static void routeUnderAttemptBoundRule(DelegationBridge bridge, Duration lease) {
        bridge.routeOffer(TASK, spec("tests"), lease, null, RoutingPolicy.newBuilder()
                .setPolicyId("attempt-bound")
                .addRules(RoutingRule.newBuilder()
                        .setId("breaks-on-attempt-2")
                        .setWhen("10 / (2 - offer.attempt) > 0")
                        .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                        .setMessage("a rule with no value on attempt 2"))
                .build());
        bridge.accept(WORKER, TASK, 1, "enforced");
        bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
    }

    private static void assertOnlyTheOtherTaskWasReoffered(
            InProcessDelegationCoordinator coordinator) {
        var tasks = coordinator.state().tasks();
        assertThat(tasks.get(TASK).phase()).isEqualTo(DelegationReducer.Phase.EXPIRED);
        assertThat(tasks.get(TASK).attempt()).isEqualTo(1);
        assertThat(tasks.get(OTHER_TASK).phase()).isEqualTo(DelegationReducer.Phase.OFFERED);
        assertThat(tasks.get(OTHER_TASK).attempt()).isEqualTo(2);
        assertThat(coordinator.state().clean()).isTrue();
    }

    /**
     * One task driven to its last allowed attempt, each attempt checkpointing a token no
     * earlier attempt reported. The last attempt is left leased past its deadline, or
     * expired when {@code expireLast} is set.
     */
    private static DelegationFixtures.TranscriptBuilder attemptsUpToTheLimit(
            boolean expireLast) {
        var builder = new DelegationFixtures.TranscriptBuilder()
                .hello(WORKER).admit(WORKER)
                .offer(TASK, WORKER, 1, spec("tests"));
        for (int attempt = 1; attempt <= MAX_ATTEMPT; attempt++) {
            if (attempt > 1) {
                builder.offerResuming(TASK, WORKER, attempt, spec("tests"),
                        DelegationFixtures.TranscriptBuilder.resumeFrom(
                                attempt - 1, 1, "token-" + (attempt - 1)));
            }
            builder.accept(TASK, WORKER, attempt)
                    .checkpoint(TASK, WORKER, attempt, 1, "token-" + attempt);
            if (attempt < MAX_ATTEMPT || expireLast) {
                builder.expire(TASK, WORKER, attempt);
            }
        }
        return builder;
    }

    private static InProcessDelegationCoordinator restored(Transcript stored) {
        var repository = new InMemoryTranscriptRepository();
        repository.save(stored);
        return new InProcessDelegationCoordinator(AdmissionPolicy.allowAll(),
                CandidateReviewer.manual(), new MutableClock(START), repository, false);
    }

    private static boolean causedBy(Throwable thrown, Throwable cause) {
        for (Throwable current = thrown; current != null; current = current.getCause()) {
            if (current == cause) {
                return true;
            }
        }
        return false;
    }

    private static int offerCount(InProcessDelegationCoordinator coordinator) {
        int offers = 0;
        for (TranscriptEntry entry : coordinator.transcript().getEntriesList()) {
            if (entry.getCoordinatorFrame().hasOffer()) {
                offers++;
            }
        }
        return offers;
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

    private static void register(DelegationBridge bridge) {
        bridge.registerWorker(WorkerHello.newBuilder()
                .setWorkerId(WORKER).setProtocolVersion(1).setProvider("fixture")
                .addCapabilities(WorkerCapability.newBuilder().setName("structured-delegation"))
                .build());
    }

    /** The hello {@link DelegationFixtures.TranscriptBuilder} records for the worker. */
    private static WorkerHello hello() {
        return WorkerHello.newBuilder()
                .setWorkerId(WORKER).setProtocolVersion(1)
                .setProvider("sol").setModel("sol-large")
                .addCapabilities(WorkerCapability.newBuilder().setName("java-build"))
                .build();
    }

    private static WorkerHello profiledHello() {
        return WorkerHello.newBuilder()
                .setWorkerId(WORKER).setProtocolVersion(1).setProvider("fixture")
                .setModel("fixture-1")
                .addCapabilities(WorkerCapability.newBuilder().setName("structured-delegation"))
                .addProfiles(profile("enforced", StructuredOutput.STRUCTURED_OUTPUT_ENFORCED))
                .addProfiles(profile("prompted", StructuredOutput.STRUCTURED_OUTPUT_PROMPTED))
                .build();
    }

    private static ModelProfile profile(String profileId, StructuredOutput structuredOutput) {
        return ModelProfile.newBuilder()
                .setProfileId(profileId)
                .setProvider("fixture")
                .setModelId("fixture-1")
                .addTierTags("tier-1")
                .addSkillTags("java-gradle")
                .setStructuredOutput(structuredOutput)
                .setToolUse(true)
                .setContextWindow(8_000)
                .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD)
                .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(60).build())
                .setCostInput(1.0)
                .setCostOutput(1.0)
                .setCurrency("USD")
                .build();
    }

    private static RoutingPolicy requireEnforced() {
        return RoutingPolicy.newBuilder()
                .setPolicyId("enforced-only")
                .addRules(RoutingRule.newBuilder()
                        .setId("require-enforced")
                        .setWhen("profile.structured_output == ENFORCED")
                        .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                        .setMessage("the poster needs enforced output")
                        .build())
                .build();
    }

    /**
     * An in-memory repository whose storage fails when asked to save the re-offer of a
     * second attempt, after recording everything before it.
     */
    private static final class ReofferRefusingRepository implements TranscriptRepository {
        private final InMemoryTranscriptRepository delegate = new InMemoryTranscriptRepository();
        private final RuntimeException failure;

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
            if (last.getCoordinatorFrame().hasOffer()
                    && last.getCoordinatorFrame().getOffer().getAttempt() == 2) {
                throw failure;
            }
            delegate.save(transcript);
        }
    }

    /** Collects the coordinator logger's records while a test runs. */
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

        Optional<LogRecord> await(java.util.function.Predicate<LogRecord> match,
                Duration timeout) throws InterruptedException {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                Optional<LogRecord> found = records().stream().filter(match).findFirst();
                if (found.isPresent() || System.nanoTime() > deadline) {
                    return found;
                }
                Thread.sleep(20);
            }
        }

        @Override
        public synchronized void publish(LogRecord record) {
            records.add(record);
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
