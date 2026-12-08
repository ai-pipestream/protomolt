package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.ProfileScorecards;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.CheckVerdict;
import ai.protomolt.proto.delegation.v1.CommitReference;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.RoutingRule;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.TagScorecard;
import ai.protomolt.proto.delegation.v1.TaskSettlement;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Coordinator and bridge tests for capability/policy-routed offers, acceptance-time poster
 * policy gating, {@code model_used} settlement evidence, empirical scorecard updates, and
 * durable restart persistence.
 */
class CoordinatorModelRoutingTest {

    private static final String TASK_1 = "11111111-1111-4111-8111-111111111111";
    private static final String TASK_2 = "22222222-2222-4222-8222-222222222222";
    private static final String TASK_3 = "33333333-3333-4333-8333-333333333333";

    @Test
    void routeOfferAndVerifyAcceptanceEnforcePosterPolicyAndShiftRoutingOnEmpiricalScores() {
        InMemoryTranscriptRepository transcripts = new InMemoryTranscriptRepository();
        ModelProfileStore profileStore = ModelProfileStore.inMemory();
        Clock clock = Clock.fixed(Instant.parse("2026-12-08T12:00:00Z"), ZoneOffset.UTC);

        ModelProfile cursorAuto = profile("cursor-auto", "cursor", "auto",
                StructuredOutput.STRUCTURED_OUTPUT_PROMPTED, 1.0, 3.0, true,
                List.of("tier-1", "tier-2"), List.of("java-gradle"));
        ModelProfile openaiEnforced = profile("openai-enforced", "openai", "gpt-5-mini",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED, 2.0, 6.0, false,
                List.of("tier-1", "tier-2"), List.of("java-gradle"));

        RoutingPolicy posterPolicy = RoutingPolicy.newBuilder()
                .setPolicyId("poster-scorecard-policy")
                .addRules(RoutingRule.newBuilder()
                        .setId("contract-needs-enforced")
                        .setWhen("!has(offer.spec.contract) || profile.structured_output == ENFORCED")
                        .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                        .setMessage("contract requires ENFORCED structured output")
                        .build())
                .addRules(RoutingRule.newBuilder()
                        .setId("penalize-revisions")
                        .setWhen("('java-gradle' in profile.score) "
                                + "&& profile.score['java-gradle'].revised >= 1")
                        .setAction(RoutingAction.ROUTING_ACTION_EXCLUDE)
                        .setMessage("profile required revision on java-gradle")
                        .build())
                .addRules(RoutingRule.newBuilder()
                        .setId("prefer-accepted-history")
                        .setWhen("('java-gradle' in profile.score) "
                                + "&& profile.score['java-gradle'].accepted >= 1")
                        .setAction(RoutingAction.ROUTING_ACTION_PREFER)
                        .setWeight(10.0)
                        .build())
                .build();

        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, transcripts)
                .attachProfileStore(profileStore);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            coordinator.setRoutingPolicy(posterPolicy);

            bridge.registerWorker(WorkerHello.newBuilder()
                    .setWorkerId("cursor-host")
                    .setProtocolVersion(1)
                    .setProvider("cursor")
                    .setModel("auto")
                    .addProfileIds("cursor-auto")
                    .addProfiles(cursorAuto)
                    .build());
            bridge.registerWorker(WorkerHello.newBuilder()
                    .setWorkerId("openai-host")
                    .setProtocolVersion(1)
                    .setProvider("openai")
                    .setModel("gpt-5-mini")
                    .addProfileIds("openai-enforced")
                    .addProfiles(openaiEnforced)
                    .build());

            // Task 1: no deliverable contract; both profiles have empty scorecards, so
            // cursor-auto wins on lower unit cost (4.0 < 8.0).
            TaskSpec plainJavaSpec = javaSpec(false);
            InProcessDelegationCoordinator.RoutedOffer routed1 = bridge.routeOffer(
                    TASK_1, plainJavaSpec, Duration.ofMinutes(10), null, null);
            assertThat(routed1.workerId()).isEqualTo("cursor-host");
            assertThat(routed1.profileId()).isEqualTo("cursor-auto");
            assertThat(routed1.offer().getSelectedProfileId()).isEqualTo("cursor-auto");
            assertThat(routed1.offer().getAllowedProfileIdsList())
                    .containsExactly("cursor-auto");

            bridge.accept("cursor-host", TASK_1, 1, "cursor-auto");
            bridge.submitCandidate("cursor-host", TASK_1, candidate(1, 1),
                    TaskSettlement.newBuilder()
                            .setProfileId("cursor-auto")
                            .setModelUsed("claude-4-sonnet")
                            .setInputTokens(900)
                            .setOutputTokens(350)
                            .build());
            // Request one revision, then accept revision 2 so cursor-auto records revised=1,
            // accepted=1, and concrete model_used=claude-4-sonnet.
            bridge.review(TASK_1, 1, 1,
                    CandidateReviewer.ReviewDecision.revise("fix assertion", List.of()));
            bridge.submitCandidate("cursor-host", TASK_1, candidate(1, 2),
                    TaskSettlement.newBuilder()
                            .setProfileId("cursor-auto")
                            .setModelUsed("claude-4-sonnet")
                            .setInputTokens(1400)
                            .setOutputTokens(500)
                            .build());
            bridge.review(TASK_1, 1, 2,
                    CandidateReviewer.ReviewDecision.accept("verified"));

            ProfileScorecards.SettlementSummary settled1 =
                    coordinator.settlement(TASK_1).orElseThrow();
            assertThat(settled1.profileId()).isEqualTo("cursor-auto");
            assertThat(settled1.modelUsed()).isEqualTo("claude-4-sonnet");
            assertThat(settled1.inputTokens()).isEqualTo(1400L);
            assertThat(settled1.outputTokens()).isEqualTo(500L);

            TagScorecard cursorScore = coordinator.profile("cursor-auto")
                    .orElseThrow().getScoreOrThrow("java-gradle");
            assertThat(cursorScore.getAccepted()).isEqualTo(1L);
            assertThat(cursorScore.getRevised()).isEqualTo(1L);
            assertThat(profileStore.find("cursor-auto").orElseThrow()
                    .getScoreOrThrow("java-gradle").getRevised()).isEqualTo(1L);

            // Task 2: same plain spec, but empirical scorecard now shows cursor-auto has
            // revised >= 1 on java-gradle, so penalize-revisions EXCLUDEs cursor-auto and
            // routes Task 2 to openai-host (openai-enforced)!
            InProcessDelegationCoordinator.RoutedOffer routed2 = bridge.routeOffer(
                    TASK_2, plainJavaSpec, Duration.ofMinutes(10), null, null);
            assertThat(routed2.workerId()).isEqualTo("openai-host");
            assertThat(routed2.profileId()).isEqualTo("openai-enforced");

            // Task 3: explicit offer to cursor-host with a deliverable contract fails at
            // offer time because cursor-auto only has PROMPTED structured output!
            TaskSpec contractJavaSpec = javaSpec(true);
            assertThatThrownBy(() -> bridge.offer(
                    "cursor-host", TASK_3, contractJavaSpec, Duration.ofMinutes(10), null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("contract requires ENFORCED structured output");
        }

        // Restart coordinator over the durable transcript + profileStore: empirical scorecards
        // and task settlements survive without double-counting!
        try (InProcessDelegationCoordinator restarted = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock, transcripts)
                .attachProfileStore(profileStore)) {
            ModelProfile restoredCursor = restarted.profile("cursor-auto").orElseThrow();
            TagScorecard restoredScore = restoredCursor.getScoreOrThrow("java-gradle");
            assertThat(restoredScore.getAccepted()).isEqualTo(1L);
            assertThat(restoredScore.getRevised()).isEqualTo(1L);
            assertThat(restoredScore.getInputTokens()).isEqualTo(1400L);
            assertThat(restoredScore.getOutputTokens()).isEqualTo(500L);
            assertThat(restarted.settlement(TASK_1).orElseThrow().modelUsed())
                    .isEqualTo("claude-4-sonnet");
        }
    }

    @Test
    void verifyAcceptanceRejectsUnpermittedProfileBidOnMultiProfileWorker() {
        Clock clock = Clock.fixed(Instant.parse("2026-12-08T12:00:00Z"), ZoneOffset.UTC);
        ModelProfile promptedProfile = profile("openai-prompted", "openai", "gpt-4o-mini",
                StructuredOutput.STRUCTURED_OUTPUT_PROMPTED, 0.5, 1.5, false,
                List.of("tier-1"), List.of("java-gradle"));
        ModelProfile enforcedProfile = profile("openai-enforced", "openai", "gpt-5-mini",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED, 2.0, 6.0, false,
                List.of("tier-1"), List.of("java-gradle"));

        RoutingPolicy contractRequiresEnforced = RoutingPolicy.newBuilder()
                .setPolicyId("strict-contracts")
                .addRules(RoutingRule.newBuilder()
                        .setId("enforced-for-contract")
                        .setWhen("!has(offer.spec.contract) || profile.structured_output == ENFORCED")
                        .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                        .setMessage("contract requires ENFORCED")
                        .build())
                .build();

        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            coordinator.setRoutingPolicy(contractRequiresEnforced);
            bridge.registerWorker(WorkerHello.newBuilder()
                    .setWorkerId("multi-openai")
                    .setProtocolVersion(1)
                    .setProvider("openai")
                    .setModel("gpt-5-mini")
                    .addProfiles(promptedProfile)
                    .addProfiles(enforcedProfile)
                    .build());

            bridge.offer("multi-openai", TASK_1, javaSpec(true), Duration.ofMinutes(10), null);

            // Trying to accept with the PROMPTED profile closes the stream with an error;
            // re-registering and accepting with the ENFORCED profile succeeds.
            assertThatThrownBy(() ->
                    bridge.accept("multi-openai", TASK_1, 1, "openai-prompted"))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("openai-prompted");

            bridge.registerWorker(WorkerHello.newBuilder()
                    .setWorkerId("multi-openai")
                    .setProtocolVersion(1)
                    .setProvider("openai")
                    .setModel("gpt-5-mini")
                    .addProfiles(promptedProfile)
                    .addProfiles(enforcedProfile)
                    .build());
            bridge.accept("multi-openai", TASK_1, 1, "openai-enforced");
            assertThat(coordinator.state().findings()).isEmpty();
        }
    }

    @Test
    void unratedProfileOfferIsRefusedAndAcceptanceMustNameAnAllowedProfile() {
        Clock clock = Clock.fixed(Instant.parse("2026-12-08T12:00:00Z"), ZoneOffset.UTC);
        ModelProfile tierOne = profile("openai-tier1", "openai", "gpt-5-mini",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED, 1.0, 2.0, false,
                List.of("tier-1"), List.of("java-gradle"));
        TaskSpec tierTwo = TaskSpec.newBuilder()
                .setObjective("Tier two Java change")
                .addConstraints("tier: tier-2; tags: java-gradle")
                .addRequiredChecks(AcceptanceCheck.newBuilder().setName("gradle-test").build())
                .build();

        try (InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(), clock);
             DelegationBridge bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(WorkerHello.newBuilder()
                    .setWorkerId("tier-host")
                    .setProtocolVersion(1)
                    .setProvider("openai")
                    .setModel("gpt-5-mini")
                    .addProfiles(tierOne)
                    .build());

            assertThatThrownBy(() -> bridge.offer(
                    "tier-host", TASK_2, tierTwo, Duration.ofMinutes(10), null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("tier-2");

            var offered = bridge.offer(
                    "tier-host", TASK_1, javaSpec(false), Duration.ofMinutes(10), null);
            assertThat(offered.getAllowedProfileIdsList()).containsExactly("openai-tier1");
            assertThatThrownBy(() -> bridge.accept("tier-host", TASK_1, 1))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("allowed profiles");

            bridge.registerWorker(WorkerHello.newBuilder()
                    .setWorkerId("tier-host")
                    .setProtocolVersion(1)
                    .setProvider("openai")
                    .setModel("gpt-5-mini")
                    .addProfiles(tierOne)
                    .build());
            bridge.accept("tier-host", TASK_1, 1, "openai-tier1");
            assertThat(coordinator.state().findings()).isEmpty();
        }
    }

    private static ModelProfile profile(String id, String provider, String modelId,
                                        StructuredOutput structuredOutput,
                                        double costInput, double costOutput,
                                        boolean providerSelected,
                                        List<String> tiers, List<String> skills) {
        return ModelProfile.newBuilder()
                .setProfileId(id)
                .setProvider(provider)
                .setModelId(modelId)
                .addAllTierTags(tiers)
                .addAllSkillTags(skills)
                .setStructuredOutput(structuredOutput)
                .setToolUse(true)
                .setContextWindow(128000)
                .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD)
                .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(1800).build())
                .setCostInput(costInput)
                .setCostOutput(costOutput)
                .setCurrency("USD")
                .setProviderSelected(providerSelected)
                .build();
    }

    private static TaskSpec javaSpec(boolean withDeliverableContract) {
        TaskSpec.Builder builder = TaskSpec.newBuilder()
                .setObjective("Implement Java module fix")
                .addConstraints("tier: tier-1; tags: java-gradle")
                .addRequiredChecks(AcceptanceCheck.newBuilder().setName("gradle-test").build());
        if (withDeliverableContract) {
            builder.setContract(DeliverableFixtures.contract());
        }
        return builder.build();
    }

    private static CompletionCandidate candidate(int attempt, int revision) {
        return CompletionCandidate.newBuilder()
                .setAttempt(attempt)
                .setRevision(revision)
                .setSummary("tests pass")
                .addEvidence(CheckEvidence.newBuilder()
                        .setCheckName("gradle-test")
                        .setVerdict(CheckVerdict.CHECK_VERDICT_PASSED)
                        .setRanAt(Timestamp.newBuilder().setSeconds(1700000000L).build())
                        .build())
                .addCommits(CommitReference.newBuilder()
                        .setRepository("repo/main")
                        .setCommit("b".repeat(40))
                        .setSubject("fix test")
                        .build())
                .build();
    }
}
