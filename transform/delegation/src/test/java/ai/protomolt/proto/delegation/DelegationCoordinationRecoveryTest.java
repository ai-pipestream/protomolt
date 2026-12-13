package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;

import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;

import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.RoutingRule;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.TaskAccept;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerCapability;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.util.Timestamps;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.spec;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises lease and checkpoint recovery through the live in-process coordinator. */
class DelegationCoordinationRecoveryTest {
    private static final Instant START = Instant.parse("2026-09-25T12:00:00Z");

    @Test
    void lateAcceptIsRejectedBeforeRecordingWhenExpiryTimerHasNotRun() {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock,
                new InMemoryTranscriptRepository(), false);
             var bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofMinutes(5), null);
            int before = coordinator.transcript().getEntriesCount();
            clock.advance(Duration.ofMinutes(5));

            assertThatThrownBy(() -> bridge.accept(WORKER, TASK, 1))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("task lease has expired");
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(before);
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void lateCandidateIsRejectedBeforeRecordingOrReviewWhenExpiryTimerHasNotRun() {
        MutableClock clock = new MutableClock(START);
        var reviews = new java.util.concurrent.atomic.AtomicInteger();
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), context -> {
                    reviews.incrementAndGet();
                    return CandidateReviewer.ReviewDecision.accept("reviewed");
                }, clock, new InMemoryTranscriptRepository(), false);
             var bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofMinutes(5), null);
            bridge.accept(WORKER, TASK, 1);
            int before = coordinator.transcript().getEntriesCount();
            clock.advance(Duration.ofMinutes(5));
            CompletionCandidate candidate = CompletionCandidate.newBuilder()
                    .setAttempt(1).setRevision(1).setSummary("completed")
                    .addEvidence(DelegationFixtures.evidence("tests"))
                    .addCommits(DelegationFixtures.commit("late-output"))
                    .build();

            assertThatThrownBy(() -> bridge.submitCandidate(WORKER, TASK, candidate))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("task lease has expired");
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(before);
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
            assertThat(reviews).hasValue(0);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void committedAcceptFrameCanBeRetriedAfterDeadlineWithoutAnotherEntry() {
        MutableClock clock = new MutableClock(START);
        AtomicReference<Throwable> streamFailure = new AtomicReference<>();
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock,
                new InMemoryTranscriptRepository(), false)) {
            var stream = coordinator.delegate(new StreamObserver<DelegateResponse>() {
                @Override public void onNext(DelegateResponse response) {}
                @Override public void onError(Throwable failure) { streamFailure.set(failure); }
                @Override public void onCompleted() {}
            });
            stream.onNext(DelegateRequest.newBuilder().setFrameId(UUID.randomUUID().toString())
                    .setSeq(1).setSentAt(Timestamps.fromMillis(START.toEpochMilli()))
                    .setHello(WorkerHello.newBuilder().setWorkerId(WORKER)
                            .setProtocolVersion(1).setProvider("fixture")
                            .addCapabilities(WorkerCapability.newBuilder()
                                    .setName("structured-delegation"))).build());
            coordinator.offer(WORKER, TASK, spec("tests"), Duration.ofMinutes(5));
            DelegateRequest accept = DelegateRequest.newBuilder()
                    .setFrameId(UUID.randomUUID().toString()).setTaskId(TASK).setSeq(1)
                    .setSentAt(Timestamps.fromMillis(START.toEpochMilli()))
                    .setAccept(TaskAccept.newBuilder().setAttempt(1)).build();
            stream.onNext(accept);
            int before = coordinator.transcript().getEntriesCount();
            clock.advance(Duration.ofMinutes(5));

            stream.onNext(accept);

            assertThat(streamFailure.get()).isNull();
            assertThat(coordinator.transcript().getEntriesCount()).isEqualTo(before);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void anAcceptedAttemptWithoutFollowupExpiresUnacceptedAndCanBeReoffered() {
        MutableClock clock = new MutableClock(START);
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
            bridge.accept(WORKER, TASK, 1);

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.transcript().getEntriesList())
                    .noneSatisfy(entry -> assertThat(entry.getCoordinatorFrame()
                            .hasAccepted()).isTrue());

            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(2);
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {30_000_000_000L, 30_000_123_456L, 500_000L})
    void leaseExpiryReoffersFromTheLatestRecordedCheckpoint(long leaseNanos) {
        MutableClock clock = new MutableClock(START);
        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                     AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock,
                     new InMemoryTranscriptRepository(), false);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            TaskOffer original = bridge.offer(WORKER, TASK, spec("tests"),
                    Duration.ofNanos(leaseNanos), null);
            bridge.accept(WORKER, TASK, 1);
            assertThat(bridge.checkpoint(WORKER, TASK, 1, "resume-token-1",
                    "saved after the first check", null)).isEqualTo(1);
            assertThat(bridge.checkpoint(WORKER, TASK, 1, "resume-token-2",
                    "saved after the second check", null)).isEqualTo(2);

            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(2);
            TaskOffer reoffer = latestOffer(coordinator);
            assertThat(reoffer.getAttempt()).isEqualTo(2);
            assertThat(reoffer.getLeaseDuration()).isEqualTo(original.getLeaseDuration());
            assertThat(reoffer.hasResumeFrom()).isTrue();
            assertThat(reoffer.getResumeFrom().getAttempt()).isEqualTo(1);
            assertThat(reoffer.getResumeFrom().getCheckpointSeq()).isEqualTo(2);
            assertThat(reoffer.getResumeFrom().getResumeToken()).isEqualTo("resume-token-2");
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void restartAfterAnElapsedLeaseReoffersTheLatestCheckpoint() throws Exception {
        var repository = new InMemoryTranscriptRepository();
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, repository);
             var bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
            bridge.accept(WORKER, TASK, 1);
            assertThat(bridge.checkpoint(WORKER, TASK, 1, "resume-token-1", "first", null))
                    .isEqualTo(1);
            assertThat(bridge.checkpoint(WORKER, TASK, 1, "resume-token-2", "second", null))
                    .isEqualTo(2);
        }

        clock.advance(Duration.ofSeconds(31));
        var reloaded = new InMemoryTranscriptRepository();
        reloaded.save(Transcript.parseFrom(repository.load().orElseThrow().toByteArray()));
        try (var restored = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, reloaded);
             var bridge = new DelegationBridge(restored)) {
            register(bridge);

            assertThat(restored.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(restored.state().tasks().get(TASK).attempt()).isEqualTo(2);
            TaskOffer reoffer = latestOffer(restored);
            assertThat(reoffer.getResumeFrom().getAttempt()).isEqualTo(1);
            assertThat(reoffer.getResumeFrom().getCheckpointSeq()).isEqualTo(2);
            assertThat(reoffer.getResumeFrom().getResumeToken()).isEqualTo("resume-token-2");
            assertThat(reoffer.getSpec()).isEqualTo(spec("tests"));
            assertThat(reoffer.getLeaseDuration().getSeconds()).isEqualTo(30);
            assertThat(Timestamps.toMillis(reoffer.getExpiresAt()))
                    .isEqualTo(START.plusSeconds(61).toEpochMilli());
            assertThat(restored.state().clean()).isTrue();
        }
    }

    @Test
    void anAttemptThatExpiresWhileItsWorkerIsDisconnectedStaysExpired() {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock)) {
            try (WorkerPipe worker = new WorkerPipe(coordinator)) {
                worker.hello();
                coordinator.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
                worker.accept(1);
                worker.checkpoint(1, 1, "resume-token");
                worker.disconnect();
            }
            int offers = offerCount(coordinator);

            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(1);
            assertThat(offerCount(coordinator)).isEqualTo(offers);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void reconnectReoffersAnAttemptThatExpiredWhileItsWorkerWasDisconnected() {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock)) {
            try (WorkerPipe worker = new WorkerPipe(coordinator)) {
                worker.hello();
                coordinator.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
                worker.accept(1);
                worker.checkpoint(1, 1, "resume-token");
                worker.disconnect();
            }
            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);

            try (WorkerPipe returned = new WorkerPipe(coordinator)) {
                returned.hello();
            }
            TaskOffer reoffer = latestOffer(coordinator);
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(reoffer.getAttempt()).isEqualTo(2);
            assertThat(reoffer.getResumeFrom().getAttempt()).isEqualTo(1);
            assertThat(reoffer.getResumeFrom().getCheckpointSeq()).isEqualTo(1);
            assertThat(reoffer.getResumeFrom().getResumeToken()).isEqualTo("resume-token");
            assertThat(reoffer.getSpec()).isEqualTo(spec("tests"));
            assertThat(reoffer.getLeaseDuration().getSeconds()).isEqualTo(30);
            int offers = offerCount(coordinator);

            try (WorkerPipe again = new WorkerPipe(coordinator)) {
                again.hello();
            }
            assertThat(offerCount(coordinator)).isEqualTo(offers);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(2);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aSecondExpiryResumesFromTheSecondAttemptsOwnCheckpoint() {
        MutableClock clock = new MutableClock(START);
        TaskSpec spec = spec("tests");
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             var bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            bridge.offer(WORKER, TASK, spec, Duration.ofSeconds(30), null);
            bridge.accept(WORKER, TASK, 1);
            bridge.checkpoint(WORKER, TASK, 1, "first-attempt-token", "saved", null);
            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);
            bridge.accept(WORKER, TASK, 2);
            assertThat(bridge.checkpoint(WORKER, TASK, 2, "second-attempt-token",
                    "saved on the second attempt", null)).isEqualTo(1);

            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.OFFERED);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(3);
            TaskOffer reoffer = latestOffer(coordinator);
            assertThat(reoffer.getAttempt()).isEqualTo(3);
            assertThat(reoffer.getResumeFrom().getAttempt()).isEqualTo(2);
            assertThat(reoffer.getResumeFrom().getCheckpointSeq()).isEqualTo(1);
            assertThat(reoffer.getResumeFrom().getResumeToken())
                    .isEqualTo("second-attempt-token");
            assertThat(reoffer.getSpec()).isEqualTo(spec);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aResumedAttemptThatRecordsNoCheckpointStaysExpired() {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             var bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
            bridge.accept(WORKER, TASK, 1);
            bridge.checkpoint(WORKER, TASK, 1, "first-attempt-token", "saved", null);
            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);
            bridge.accept(WORKER, TASK, 2);
            int offers = offerCount(coordinator);

            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(2);
            assertThat(offerCount(coordinator)).isEqualTo(offers);
            assertThat(latestOffer(coordinator).hasResumeFrom()).isTrue();
            assertThat(latestOffer(coordinator).getResumeFrom().getResumeToken())
                    .isEqualTo("first-attempt-token");
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aRefusedCheckpointFrameDoesNotChangeTheResumePoint() {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock)) {
            try (WorkerPipe worker = new WorkerPipe(coordinator)) {
                worker.hello();
                coordinator.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
                worker.accept(1);
                worker.checkpoint(1, 1, "good-token");
                worker.checkpoint(1, 1, "evil-token");
                assertThat(worker.failure().getMessage()).contains("regresses");
            }
            try (WorkerPipe returned = new WorkerPipe(coordinator)) {
                returned.hello();
                assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);
                TaskOffer reoffer = latestOffer(coordinator);
                assertThat(reoffer.getAttempt()).isEqualTo(2);
                assertThat(reoffer.getResumeFrom().getCheckpointSeq()).isEqualTo(1);
                assertThat(reoffer.getResumeFrom().getResumeToken()).isEqualTo("good-token");
                assertThat(coordinator.state().clean()).isTrue();
            }
        }
    }

    @Test
    void aRefusedReofferLeavesTheAttemptExpired() {
        MutableClock clock = new MutableClock(START);
        ModelProfile profile = ModelProfile.newBuilder()
                .setProfileId("fixture")
                .setProvider("fixture")
                .setModelId("fixture-1")
                .addTierTags("tier-1")
                .addSkillTags("java-gradle")
                .setStructuredOutput(StructuredOutput.STRUCTURED_OUTPUT_PROMPTED)
                .setToolUse(true)
                .setContextWindow(8_000)
                .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD)
                .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(60).build())
                .setCostInput(1.0)
                .setCostOutput(1.0)
                .setCurrency("USD")
                .build();
        RoutingPolicy excludeFixture = RoutingPolicy.newBuilder()
                .setPolicyId("hold-fixture")
                .addRules(RoutingRule.newBuilder()
                        .setId("exclude-fixture")
                        .setWhen("profile.profile_id == 'fixture'")
                        .setAction(RoutingAction.ROUTING_ACTION_EXCLUDE)
                        .setMessage("held back after the lease")
                        .build())
                .build();
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(WorkerHello.newBuilder()
                    .setWorkerId(WORKER)
                    .setProtocolVersion(1)
                    .setProvider("fixture")
                    .setModel("fixture-1")
                    .addCapabilities(WorkerCapability.newBuilder().setName("structured-delegation"))
                    .addProfiles(profile)
                    .build());
            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
            bridge.accept(WORKER, TASK, 1, "fixture");
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
            coordinator.setRoutingPolicy(excludeFixture);
            int offers = offerCount(coordinator);

            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(1);
            assertThat(offerCount(coordinator)).isEqualTo(offers);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aReofferEvaluatesTheRoutingOverrideTheTaskWasRoutedUnder() {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             var bridge = new DelegationBridge(coordinator)) {
            registerWithProfiles(bridge);
            TaskOffer original = bridge.routeOffer(TASK, spec("tests"), Duration.ofSeconds(30),
                    null, requireEnforced()).offer();
            assertThat(original.getAllowedProfileIdsList()).containsExactly("enforced");
            bridge.accept(WORKER, TASK, 1, "enforced");
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);

            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);

            TaskOffer reoffer = latestOffer(coordinator);
            assertThat(reoffer.getAttempt()).isEqualTo(2);
            assertThat(reoffer.getAllowedProfileIdsList()).containsExactly("enforced");
            assertThat(reoffer.getSelectedProfileId()).isEqualTo("enforced");
            assertThat(reoffer.getRoutingPolicy()).isEqualTo(requireEnforced());
            assertThatThrownBy(() -> bridge.accept(WORKER, TASK, 2, "prompted"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("not among the offer's allowed profiles");
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aReofferEvaluatesTheRoutingOverrideForTheNextAttempt() {
        MutableClock clock = new MutableClock(START);
        RoutingPolicy promptedOnlyFirst = RoutingPolicy.newBuilder()
                .setPolicyId("prompted-only-first")
                .addRules(RoutingRule.newBuilder()
                        .setId("no-prompted-retry")
                        .setWhen("offer.attempt > 1 && profile.profile_id == 'prompted'")
                        .setAction(RoutingAction.ROUTING_ACTION_EXCLUDE)
                        .setMessage("a retry needs enforced output")
                        .build())
                .build();
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             var bridge = new DelegationBridge(coordinator)) {
            registerWithProfiles(bridge);
            TaskOffer original = bridge.routeOffer(TASK, spec("tests"), Duration.ofSeconds(30),
                    null, promptedOnlyFirst).offer();
            assertThat(original.getAllowedProfileIdsList())
                    .containsExactlyInAnyOrder("enforced", "prompted");
            bridge.accept(WORKER, TASK, 1, original.getSelectedProfileId());
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);

            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);

            TaskOffer reoffer = latestOffer(coordinator);
            assertThat(reoffer.getAttempt()).isEqualTo(2);
            assertThat(reoffer.getAllowedProfileIdsList()).containsExactly("enforced");
            assertThat(reoffer.getSelectedProfileId()).isEqualTo("enforced");
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aReofferTheRoutingOverrideRefusesForTheNextAttemptLeavesTheTaskExpired() {
        MutableClock clock = new MutableClock(START);
        RoutingPolicy firstAttemptOnly = RoutingPolicy.newBuilder()
                .setPolicyId("first-attempt-only")
                .addRules(RoutingRule.newBuilder()
                        .setId("no-retry")
                        .setWhen("offer.attempt > 1")
                        .setAction(RoutingAction.ROUTING_ACTION_EXCLUDE)
                        .setMessage("the poster allows one attempt")
                        .build())
                .build();
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             var bridge = new DelegationBridge(coordinator)) {
            registerWithProfiles(bridge);
            TaskOffer original = bridge.routeOffer(TASK, spec("tests"), Duration.ofSeconds(30),
                    null, firstAttemptOnly).offer();
            bridge.accept(WORKER, TASK, 1, original.getSelectedProfileId());
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
            int offers = offerCount(coordinator);

            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(1);
            assertThat(offerCount(coordinator)).isEqualTo(offers);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void restartReoffersUnderTheRoutingOverrideTheTaskWasRoutedUnder() throws Exception {
        var repository = new InMemoryTranscriptRepository();
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, repository);
             var bridge = new DelegationBridge(coordinator)) {
            registerWithProfiles(bridge);
            bridge.routeOffer(TASK, spec("tests"), Duration.ofSeconds(30), null,
                    requireEnforced());
            bridge.accept(WORKER, TASK, 1, "enforced");
            bridge.checkpoint(WORKER, TASK, 1, "resume-token", "saved", null);
        }

        clock.advance(Duration.ofSeconds(31));
        var reloaded = new InMemoryTranscriptRepository();
        reloaded.save(Transcript.parseFrom(repository.load().orElseThrow().toByteArray()));
        try (var restored = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, reloaded);
             var bridge = new DelegationBridge(restored)) {
            registerWithProfiles(bridge);

            TaskOffer reoffer = latestOffer(restored);
            assertThat(reoffer.getAttempt()).isEqualTo(2);
            assertThat(reoffer.getResumeFrom().getResumeToken()).isEqualTo("resume-token");
            assertThat(reoffer.getAllowedProfileIdsList()).containsExactly("enforced");
            assertThat(reoffer.getSelectedProfileId()).isEqualTo("enforced");
            assertThat(reoffer.getRoutingPolicy()).isEqualTo(requireEnforced());
            assertThat(restored.state().clean()).isTrue();
        }
    }

    @Test
    void anAttemptWhoseCheckpointRepeatsItsResumePointStaysExpired() {
        MutableClock clock = new MutableClock(START);
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             var bridge = new DelegationBridge(coordinator)) {
            register(bridge);
            bridge.offer(WORKER, TASK, spec("tests"), Duration.ofSeconds(30), null);
            bridge.accept(WORKER, TASK, 1);
            bridge.checkpoint(WORKER, TASK, 1, "same-token", "saved", null);
            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);
            assertThat(latestOffer(coordinator).getAttempt()).isEqualTo(2);
            bridge.accept(WORKER, TASK, 2);
            bridge.checkpoint(WORKER, TASK, 2, "same-token", "saved again", null);
            int offers = offerCount(coordinator);

            assertThat(coordinator.expireLeases(START.plusSeconds(31))).isEqualTo(1);

            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.state().tasks().get(TASK).attempt()).isEqualTo(2);
            assertThat(offerCount(coordinator)).isEqualTo(offers);
            try (WorkerPipe returned = new WorkerPipe(coordinator)) {
                returned.hello();
            }
            assertThat(offerCount(coordinator)).isEqualTo(offers);
            assertThat(coordinator.state().tasks().get(TASK).phase())
                    .isEqualTo(DelegationReducer.Phase.EXPIRED);
            assertThat(coordinator.state().clean()).isTrue();
        }
    }

    @Test
    void aNewAttemptMustSatisfyItsChangedScopeAndAnAcceptedTaskCannotBeReoffered() {
        var firstScope = spec("old-tests").toBuilder()
                .clearAllowedScope().addAllowedScope("old/**").build();
        var changedScope = spec("new-tests").toBuilder()
                .clearAllowedScope().addAllowedScope("new/**").build();
        var transcript = new DelegationFixtures.TranscriptBuilder()
                .hello(WORKER).admit(WORKER)
                .offer(TASK, WORKER, 1, firstScope)
                .accept(TASK, WORKER, 1)
                .progress(TASK, WORKER, 1, 1, "worked only in old scope")
                .expire(TASK, WORKER, 1)
                .offer(TASK, WORKER, 2, changedScope)
                .accept(TASK, WORKER, 2)
                // Even a well-formed completion for attempt 1 is stale after the scope change.
                .candidateForAttempt(TASK, WORKER, 1, 1, firstScope)
                .candidateForAttempt(TASK, WORKER, 2, 1, changedScope)
                .accepted(TASK, WORKER, 1, "new-scope check passed")
                .offer(TASK, WORKER, 3, firstScope)
                .build();

        DelegationReducer.Result result = new DelegationReducer().reduce(transcript);
        assertThat(result.findings()).anySatisfy(finding -> {
            assertThat(finding.kind()).isEqualTo("lease");
            assertThat(finding.error()).contains("attempt 1").contains("current attempt is 2");
        });
        assertThat(result.findings()).anySatisfy(finding ->
                assertThat(finding.kind()).isEqualTo("terminal"));
        assertThat(result.tasks().get(TASK).phase()).isEqualTo(DelegationReducer.Phase.ACCEPTED);
        assertThat(result.tasks().get(TASK).attempt()).isEqualTo(2);

        TranscriptEntry accepted = transcript.getEntriesList().stream()
                .filter(entry -> entry.getCoordinatorFrame().hasAccepted())
                .findFirst().orElseThrow();
        assertThat(accepted.getCoordinatorFrame().getAccepted().getAttempt()).isEqualTo(2);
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

    private static void registerWithProfiles(DelegationBridge bridge) {
        bridge.registerWorker(WorkerHello.newBuilder()
                .setWorkerId(WORKER).setProtocolVersion(1).setProvider("fixture")
                .setModel("fixture-1")
                .addCapabilities(WorkerCapability.newBuilder().setName("structured-delegation"))
                .addProfiles(profile("enforced", StructuredOutput.STRUCTURED_OUTPUT_ENFORCED))
                .addProfiles(profile("prompted", StructuredOutput.STRUCTURED_OUTPUT_PROMPTED))
                .build());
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
     * One worker stream on the coordinator. Frame sequences follow the recorded transcript
     * for the session scope, so a replacement stream continues the hello sequence.
     */
    private static final class WorkerPipe implements AutoCloseable {
        private final InProcessDelegationCoordinator coordinator;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Map<String, Long> sequences = new HashMap<>();
        private final StreamObserver<DelegateRequest> outbound;
        private boolean open = true;

        private WorkerPipe(InProcessDelegationCoordinator coordinator) {
            this.coordinator = coordinator;
            this.outbound = coordinator.delegate(new StreamObserver<>() {
                @Override public void onNext(DelegateResponse response) {}
                @Override public void onError(Throwable error) { failure.set(error); }
                @Override public void onCompleted() {}
            });
        }

        private Throwable failure() {
            return failure.get();
        }

        private void hello() {
            long next = 1;
            for (TranscriptEntry entry : coordinator.transcript().getEntriesList()) {
                DelegateRequest frame = entry.getWorkerFrame();
                if (frame.hasHello() && WORKER.equals(entry.getWorkerId())) {
                    next = Math.max(next, frame.getSeq() + 1);
                }
            }
            send("", 0, next, DelegateRequest.newBuilder()
                    .setHello(WorkerHello.newBuilder()
                            .setWorkerId(WORKER)
                            .setProtocolVersion(1)
                            .setProvider("fixture")
                            .addCapabilities(WorkerCapability.newBuilder()
                                    .setName("structured-delegation"))));
            assertThat(failure.get()).isNull();
        }

        private void accept(int attempt) {
            send(TASK, attempt, DelegateRequest.newBuilder()
                    .setAccept(TaskAccept.newBuilder().setAttempt(attempt)));
            assertThat(failure.get()).isNull();
        }

        private void checkpoint(int attempt, int checkpointSeq, String token) {
            send(TASK, attempt, DelegateRequest.newBuilder()
                    .setCheckpoint(Checkpoint.newBuilder()
                            .setAttempt(attempt)
                            .setCheckpointSeq(checkpointSeq)
                            .setResumeToken(token)));
        }

        private void send(String taskId, int attempt, DelegateRequest.Builder payload) {
            String key = taskId + "\n" + attempt;
            long seq = sequences.getOrDefault(key, 0L) + 1;
            send(taskId, attempt, seq, payload);
        }

        private void send(String taskId, int attempt, long seq, DelegateRequest.Builder payload) {
            sequences.put(taskId + "\n" + attempt, seq);
            outbound.onNext(payload
                    .setFrameId(UUID.randomUUID().toString())
                    .setTaskId(taskId)
                    .setSeq(seq)
                    .setSentAt(Timestamps.fromMillis(START.toEpochMilli()))
                    .build());
        }

        private void disconnect() {
            if (open && failure.get() == null) {
                open = false;
                outbound.onCompleted();
            }
        }

        @Override
        public void close() {
            disconnect();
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
