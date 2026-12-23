package ai.protomolt.proto.delegation.contract;

import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.Cancellation;
import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.CheckVerdict;
import ai.protomolt.proto.delegation.v1.CommitReference;
import ai.protomolt.proto.delegation.v1.CompletionAccepted;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.DeliverableContract;
import ai.protomolt.proto.delegation.v1.FailureReport;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RevisionRequested;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingOffer;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.RoutingRule;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.TagScorecard;
import ai.protomolt.proto.delegation.v1.TaskAccept;
import ai.protomolt.proto.delegation.v1.TaskMessage;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSettlement;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link WorkTags}, {@link RoutingPolicies}, {@link RoutingEvaluator}, and
 * {@link ProfileScorecards}.
 */
class RoutingEvaluatorAndScorecardTest {

    @Test
    void workTagsEnforcesGrammarVocabularyAndConstraintHeaderParsing() {
        assertThat(WorkTags.isTierTag("tier-0")).isTrue();
        assertThat(WorkTags.isTierTag("tier-2")).isTrue();
        assertThat(WorkTags.isTierTag("tier-4")).isFalse();
        assertThat(WorkTags.isSkillTag("java-gradle")).isTrue();
        assertThat(WorkTags.isSkillTag("local-model")).isTrue();
        assertThat(WorkTags.isSkillTag("unknown-tag")).isFalse();
        assertThat(WorkTags.isHyphenSlug("-leading")).isFalse();
        assertThat(WorkTags.isHyphenSlug("trailing-")).isFalse();
        assertThat(WorkTags.isHyphenSlug("double--hyphen")).isFalse();
        assertThat(WorkTags.isHyphenSlug("UpperCase")).isFalse();

        TaskSpec spec = TaskSpec.newBuilder()
                .setObjective("Implement routing evaluator")
                .addConstraints("Do not touch unrelated modules")
                .addConstraints("tier: tier-2; tags: java-gradle, proto-buf, java-gradle")
                .addRequiredChecks(AcceptanceCheck.newBuilder().setName("unit-tests").build())
                .build();
        WorkTags.ParsedConstraints parsed = WorkTags.parseSpec(spec);
        assertThat(parsed.tier()).isEqualTo("tier-2");
        assertThat(parsed.requiredTags()).containsExactly("java-gradle", "proto-buf");
        assertThat(parsed.allWorkTags()).containsExactly("tier-2", "java-gradle", "proto-buf");
    }

    @Test
    void routingPoliciesRejectInvalidCelAndNonBooleanPredicates() {
        RoutingPolicy unknownField = RoutingPolicy.newBuilder()
                .setPolicyId("bad-field")
                .addRules(RoutingRule.newBuilder()
                        .setId("r1")
                        .setWhen("offer.does_not_exist == true")
                        .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                        .build())
                .build();
        assertThatThrownBy(() -> RoutingPolicies.compile(unknownField))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does_not_exist");

        RoutingPolicy nonBool = RoutingPolicy.newBuilder()
                .setPolicyId("bad-return")
                .addRules(RoutingRule.newBuilder()
                        .setId("r2")
                        .setWhen("profile.context_window")
                        .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                        .build())
                .build();
        assertThatThrownBy(() -> RoutingPolicies.compile(nonBool))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must return bool");
    }

    @Test
    void requireExcludePreferCostTieBreakAndLexicographicProfileIdTieBreakAreDeterministic() {
        ModelProfile cursorAuto = profile("cursor-auto", "cursor", "auto",
                StructuredOutput.STRUCTURED_OUTPUT_PROMPTED, 2.0, 8.0, true,
                List.of("tier-1", "tier-2"), List.of("java-gradle", "proto-buf"));
        ModelProfile openaiEnforcedExpensive = profile("openai-pro-b", "openai", "gpt-5",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED, 5.0, 15.0, false,
                List.of("tier-1", "tier-2"), List.of("java-gradle", "proto-buf"));
        ModelProfile openaiEnforcedCheapZ = profile("openai-mini-z", "openai", "gpt-5-mini",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED, 1.0, 4.0, false,
                List.of("tier-1", "tier-2"), List.of("java-gradle", "proto-buf"));
        ModelProfile openaiEnforcedCheapA = profile("openai-mini-a", "openai", "gpt-5-mini",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED, 1.0, 4.0, false,
                List.of("tier-1", "tier-2"), List.of("java-gradle", "proto-buf"));
        ModelProfile excludedVendor = profile("openai-excluded", "openai", "legacy-1",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED, 0.1, 0.2, false,
                List.of("tier-1", "tier-2"), List.of("java-gradle", "proto-buf"));

        RoutingPolicy policy = RoutingPolicy.newBuilder()
                .setPolicyId("contract-and-cost")
                .addRules(RoutingRule.newBuilder()
                        .setId("contract-enforced")
                        .setWhen("!has(offer.spec.contract) || profile.structured_output == ENFORCED")
                        .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                        .setMessage("deliverable contract requires structured_output == ENFORCED")
                        .build())
                .addRules(RoutingRule.newBuilder()
                        .setId("ban-legacy")
                        .setWhen("profile.model_id == 'legacy-1'")
                        .setAction(RoutingAction.ROUTING_ACTION_EXCLUDE)
                        .setMessage("legacy-1 is retired")
                        .build())
                .addRules(RoutingRule.newBuilder()
                        .setId("prefer-large-context")
                        .setWhen("profile.context_window >= 100000")
                        .setAction(RoutingAction.ROUTING_ACTION_PREFER)
                        .setWeight(5.0)
                        .build())
                .addRules(RoutingRule.newBuilder()
                        .setId("prefer-tool-use")
                        .setWhen("profile.tool_use")
                        .setAction(RoutingAction.ROUTING_ACTION_PREFER)
                        .setWeight(3.0)
                        .build())
                .build();

        TaskSpec contractSpec = TaskSpec.newBuilder()
                .setObjective("Emit typed deliverable")
                .addConstraints("tier: tier-2; tags: java-gradle, proto-buf")
                .addRequiredChecks(AcceptanceCheck.newBuilder().setName("unit-tests").build())
                .setContract(DeliverableContract.newBuilder()
                        .setDescriptorSet(ByteString.copyFromUtf8("stub"))
                        .setTypeName("delivery.v1.ReviewReport")
                        .build())
                .build();
        RoutingOffer contractOffer = RoutingOffers.fromSpec(
                contractSpec, Duration.ofMinutes(15), 1);

        RoutingEvaluator.Evaluation withContract = RoutingEvaluator.evaluate(
                policy, contractOffer, List.of(
                        cursorAuto, openaiEnforcedExpensive,
                        openaiEnforcedCheapZ, openaiEnforcedCheapA, excludedVendor));

        // cursor-auto (PROMPTED) and openai-excluded fail hard filters; surviving three
        // tie on PREFER weight 8.0, then break on unitCost (5.0 < 20.0), then profile_id
        // ("openai-mini-a" < "openai-mini-z").
        assertThat(withContract.allowedProfileIds()).containsExactly(
                "openai-mini-a", "openai-mini-z", "openai-pro-b");
        assertThat(withContract.winner()).contains(openaiEnforcedCheapA);
        assertThat(withContract.eligible().getFirst().preferenceWeight()).isEqualTo(8.0);
        assertThat(withContract.refusals())
                .extracting(RoutingEvaluator.RuleRefusal::profileId)
                .containsExactlyInAnyOrder("cursor-auto", "openai-excluded");

        // Without a deliverable contract, cursor-auto survives and beats openai-pro-b on cost.
        TaskSpec plainSpec = contractSpec.toBuilder().clearContract().build();
        RoutingEvaluator.Evaluation withoutContract = RoutingEvaluator.evaluate(
                policy, RoutingOffers.fromSpec(plainSpec, Duration.ofMinutes(15), 1),
                List.of(cursorAuto, openaiEnforcedExpensive));
        assertThat(withoutContract.allowedProfileIds())
                .containsExactly("cursor-auto", "openai-pro-b");
    }

    @Test
    void workTagMismatchAndCompleteRefusalReportEveryReason() {
        ModelProfile tierOneDocsOnly = profile("docs-only", "openai", "gpt-4.1-mini",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED, 0.5, 1.5, false,
                List.of("tier-1"), List.of("docs"));

        TaskSpec tierTwoJava = TaskSpec.newBuilder()
                .setObjective("Cross-module refactor")
                .addConstraints("tier: tier-2; tags: java-gradle")
                .addRequiredChecks(AcceptanceCheck.newBuilder().setName("check").build())
                .build();

        RoutingEvaluator.Evaluation eval = RoutingEvaluator.evaluate(
                RoutingPolicy.getDefaultInstance(),
                RoutingOffers.fromSpec(tierTwoJava, Duration.ofMinutes(10), 1),
                List.of(tierOneDocsOnly));
        assertThat(eval.winner()).isEmpty();
        assertThat(eval.refusalSummary())
                .contains("tier 'tier-2'")
                .contains("java-gradle");
    }

    @Test
    void profileScorecardsProjectsTranscriptIdempotentlyAcrossAllOutcomeKinds() {
        ModelProfile cursorAuto = profile("cursor-auto", "cursor", "auto",
                StructuredOutput.STRUCTURED_OUTPUT_PROMPTED, 2.0, 8.0, true,
                List.of("tier-1", "tier-2"), List.of("java-gradle", "git-forgejo"));
        ModelProfile openaiMini = profile("openai-mini", "openai", "gpt-5-mini",
                StructuredOutput.STRUCTURED_OUTPUT_ENFORCED, 1.0, 4.0, false,
                List.of("tier-1"), List.of("java-gradle"));

        TaskSpec task1Spec = TaskSpec.newBuilder()
                .setObjective("Fix Java test")
                .addConstraints("tier: tier-1; tags: java-gradle, git-forgejo")
                .addRequiredChecks(AcceptanceCheck.newBuilder().setName("gradle-test").build())
                .build();
        TaskSpec task2Spec = TaskSpec.newBuilder()
                .setObjective("Cancel trial")
                .addConstraints("tier: tier-1; tags: java-gradle")
                .addRequiredChecks(AcceptanceCheck.newBuilder().setName("gradle-test").build())
                .build();
        TaskSpec task3Spec = TaskSpec.newBuilder()
                .setObjective("Fail trial")
                .addConstraints("tier: tier-1; tags: java-gradle")
                .addRequiredChecks(AcceptanceCheck.newBuilder().setName("gradle-test").build())
                .build();

        Transcript transcript = Transcript.newBuilder()
                // Worker hello registering both profiles
                .addEntries(workerEntry("w-1", "", 1L, 100L, DelegateRequest.newBuilder()
                        .setHello(WorkerHello.newBuilder()
                                .setWorkerId("w-1")
                                .setProtocolVersion(1)
                                .setProvider("cursor")
                                .setModel("auto")
                                .addProfileIds("cursor-auto")
                                .addProfileIds("openai-mini")
                                .build())))
                // Task 1 offered -> accepted (t=110) -> candidate1 -> revised -> candidate2
                // -> accepted (t=170, 60s wall time) -> post-terminal settlement note
                .addEntries(coordEntry("w-1", "t-1", 1L, 105L, DelegateResponse.newBuilder()
                        .setOffer(TaskOffer.newBuilder()
                                .setAttempt(1)
                                .setSelectedProfileId("cursor-auto")
                                .setSpec(task1Spec)
                                .build())))
                .addEntries(workerEntry("w-1", "t-1", 1L, 110L, DelegateRequest.newBuilder()
                        .setAccept(TaskAccept.newBuilder()
                                .setAttempt(1)
                                .setProfileId("cursor-auto")
                                .build())))
                .addEntries(workerEntry("w-1", "t-1", 2L, 130L, DelegateRequest.newBuilder()
                        .setCompletion(sampleCandidate(1, 1))
                        .setSettlement(TaskSettlement.newBuilder()
                                .setProfileId("cursor-auto")
                                .setModelUsed("claude-4-sonnet")
                                .setInputTokens(1200)
                                .setOutputTokens(400)
                                .build())))
                .addEntries(coordEntry("w-1", "t-1", 2L, 140L, DelegateResponse.newBuilder()
                        .setRevisionRequested(RevisionRequested.newBuilder()
                                .setAttempt(1)
                                .setRevision(1)
                                .setFeedback("add missing edge case")
                                .build())))
                .addEntries(workerEntry("w-1", "t-1", 3L, 160L, DelegateRequest.newBuilder()
                        .setCompletion(sampleCandidate(1, 2))
                        .setSettlement(TaskSettlement.newBuilder()
                                .setProfileId("cursor-auto")
                                .setModelUsed("claude-4-sonnet")
                                .setInputTokens(2000)
                                .setOutputTokens(750)
                                .build())))
                .addEntries(coordEntry("w-1", "t-1", 3L, 170L, DelegateResponse.newBuilder()
                        .setAccepted(CompletionAccepted.newBuilder()
                                .setAttempt(1)
                                .setRevision(2)
                                .setProfileId("cursor-auto")
                                .setModelUsed("claude-4-sonnet")
                                .build())))
                .addEntries(workerEntry("w-1", "t-1", 4L, 172L, DelegateRequest.newBuilder()
                        .setTaskMessage(TaskMessage.newBuilder()
                                .setMessageId("m-settle-1")
                                .setSender("w-1")
                                .setRecipient("coordinator")
                                .setTaskId("t-1")
                                .setKind(TaskMessageKind.TASK_MESSAGE_KIND_NOTE)
                                .setText("profile: cursor-auto model_used: claude-4-sonnet "
                                        + "input_tokens: 2100 output_tokens: 800")
                                .build())))
                // Task 2 cancelled on openai-mini (t=210..225 => 15s)
                .addEntries(coordEntry("w-1", "t-2", 1L, 200L, DelegateResponse.newBuilder()
                        .setOffer(TaskOffer.newBuilder()
                                .setAttempt(1)
                                .setSelectedProfileId("openai-mini")
                                .setSpec(task2Spec)
                                .build())))
                .addEntries(workerEntry("w-1", "t-2", 1L, 210L, DelegateRequest.newBuilder()
                        .setAccept(TaskAccept.newBuilder()
                                .setAttempt(1)
                                .setProfileId("openai-mini")
                                .build())))
                .addEntries(coordEntry("w-1", "t-2", 2L, 225L, DelegateResponse.newBuilder()
                        .setCancellation(Cancellation.newBuilder()
                                .setAttempt(1)
                                .setReason("superseded")
                                .build())))
                // Task 3 failed on openai-mini (t=310..330 => 20s)
                .addEntries(coordEntry("w-1", "t-3", 1L, 300L, DelegateResponse.newBuilder()
                        .setOffer(TaskOffer.newBuilder()
                                .setAttempt(1)
                                .setSelectedProfileId("openai-mini")
                                .setSpec(task3Spec)
                                .build())))
                .addEntries(workerEntry("w-1", "t-3", 1L, 310L, DelegateRequest.newBuilder()
                        .setAccept(TaskAccept.newBuilder()
                                .setAttempt(1)
                                .setProfileId("openai-mini")
                                .build())))
                .addEntries(workerEntry("w-1", "t-3", 2L, 330L, DelegateRequest.newBuilder()
                        .setFailed(FailureReport.newBuilder()
                                .setAttempt(1)
                                .setError("build broken")
                                .setRetryable(false)
                                .build())))
                .build();

        ProfileScorecards.Projection first = ProfileScorecards.project(
                transcript, List.of(cursorAuto, openaiMini));
        // Projecting again over already-scored profiles is strictly idempotent.
        ProfileScorecards.Projection second = ProfileScorecards.project(
                transcript, first.profiles().values());
        assertThat(second).isEqualTo(first);

        ModelProfile scoredCursor = first.profiles().get("cursor-auto");
        TagScorecard javaCursor = scoredCursor.getScoreOrThrow("java-gradle");
        assertThat(javaCursor.getAccepted()).isEqualTo(1L);
        assertThat(javaCursor.getRevised()).isEqualTo(1L);
        assertThat(javaCursor.getCancelled()).isZero();
        assertThat(javaCursor.getFailed()).isZero();
        assertThat(javaCursor.getInputTokens()).isEqualTo(2100L);
        assertThat(javaCursor.getOutputTokens()).isEqualTo(800L);
        assertThat(javaCursor.getWallTime().getSeconds()).isEqualTo(60L);
        assertThat(scoredCursor.getScoreOrThrow("tier-1")).isEqualTo(javaCursor);
        assertThat(scoredCursor.getScoreOrThrow("git-forgejo")).isEqualTo(javaCursor);

        ProfileScorecards.SettlementSummary t1Settlement =
                first.settlementsByTask().get("t-1");
        assertThat(t1Settlement.profileId()).isEqualTo("cursor-auto");
        assertThat(t1Settlement.modelUsed()).isEqualTo("claude-4-sonnet");
        assertThat(t1Settlement.inputTokens()).isEqualTo(2100L);
        assertThat(t1Settlement.outputTokens()).isEqualTo(800L);
        assertThat(t1Settlement.wallTime()).isEqualTo(Duration.ofSeconds(60));

        ModelProfile scoredOpenAi = first.profiles().get("openai-mini");
        TagScorecard javaOpenAi = scoredOpenAi.getScoreOrThrow("java-gradle");
        assertThat(javaOpenAi.getAccepted()).isZero();
        assertThat(javaOpenAi.getCancelled()).isEqualTo(1L);
        assertThat(javaOpenAi.getFailed()).isEqualTo(1L);
        assertThat(javaOpenAi.getWallTime().getSeconds()).isEqualTo(35L);
    }

    @Test
    void aStoredMessageOfAWorkerWithoutTheTaskDoesNotCountForTheTask() {
        ModelProfile auto = profile("cursor-auto", "cursor", "auto",
                StructuredOutput.STRUCTURED_OUTPUT_PROMPTED, 3.0, 15.0, true,
                List.of("tier-1"), List.of("java-gradle"));
        Transcript own = Transcript.newBuilder()
                .addEntries(coordEntry("w-1", "t-1", 1L, 105L, DelegateResponse.newBuilder()
                        .setOffer(TaskOffer.newBuilder()
                                .setAttempt(1)
                                .setSelectedProfileId("cursor-auto")
                                .setSpec(TaskSpec.newBuilder()
                                        .setObjective("Fix parser")
                                        .addConstraints("tier: tier-1; tags: java-gradle")))))
                .addEntries(settlementNote("w-1", 110L, "claude-4-sonnet", 100L))
                .build();
        Transcript withStray = own.toBuilder()
                .addEntries(settlementNote("w-2", 120L, "gpt-other", 90_000L))
                .build();

        assertThat(ProfileScorecards.project(withStray, List.of(auto)))
                .isEqualTo(ProfileScorecards.project(own, List.of(auto)));
        assertThat(ProfileScorecards.project(own, List.of(auto))
                .settlementsByTask().get("t-1").inputTokens()).isEqualTo(100L);
    }

    private static TranscriptEntry settlementNote(String workerId, long epochSeconds,
                                                  String model, long inputTokens) {
        return workerEntry(workerId, "t-1", 1L, epochSeconds, DelegateRequest.newBuilder()
                .setTaskMessage(TaskMessage.newBuilder()
                        .setMessageId("m-" + workerId)
                        .setSender(workerId)
                        .setRecipient("coordinator")
                        .setTaskId("t-1")
                        .setKind(TaskMessageKind.TASK_MESSAGE_KIND_NOTE)
                        .setText("settled")
                        .setSettlement(TaskSettlement.newBuilder()
                                .setModelUsed(model).setInputTokens(inputTokens))));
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
                .setModelVersion("2026-12")
                .addAllTierTags(tiers)
                .addAllSkillTags(skills)
                .setStructuredOutput(structuredOutput)
                .setToolUse(true)
                .setContextWindow(128000)
                .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD)
                .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(900).build())
                .setCostInput(costInput)
                .setCostOutput(costOutput)
                .setCurrency("USD")
                .setProviderSelected(providerSelected)
                .build();
    }

    private static CompletionCandidate sampleCandidate(int attempt, int revision) {
        return CompletionCandidate.newBuilder()
                .setAttempt(attempt)
                .setRevision(revision)
                .setSummary("tests pass")
                .addEvidence(CheckEvidence.newBuilder()
                        .setCheckName("gradle-test")
                        .setVerdict(CheckVerdict.CHECK_VERDICT_PASSED)
                        .setRanAt(Timestamp.newBuilder().setSeconds(120L).build())
                        .build())
                .addCommits(CommitReference.newBuilder()
                        .setRepository("repo/main")
                        .setCommit("a".repeat(40))
                        .setSubject("fix test")
                        .build())
                .build();
    }

    private static TranscriptEntry workerEntry(String workerId, String taskId,
                                               long seq, long epochSeconds,
                                               DelegateRequest.Builder builder) {
        Timestamp ts = Timestamp.newBuilder().setSeconds(epochSeconds).build();
        DelegateRequest frame = builder
                .setFrameId("wf-" + taskId + "-" + epochSeconds + "-" + seq)
                .setTaskId(taskId)
                .setSeq(seq)
                .setSentAt(ts)
                .build();
        return TranscriptEntry.newBuilder()
                .setWorkerId(workerId)
                .setLane(Lane.LANE_WORKER)
                .setWorkerFrame(frame)
                .build();
    }

    private static TranscriptEntry coordEntry(String workerId, String taskId,
                                              long seq, long epochSeconds,
                                              DelegateResponse.Builder builder) {
        Timestamp ts = Timestamp.newBuilder().setSeconds(epochSeconds).build();
        DelegateResponse frame = builder
                .setFrameId("cf-" + taskId + "-" + epochSeconds + "-" + seq)
                .setTaskId(taskId)
                .setSeq(seq)
                .setSentAt(ts)
                .build();
        return TranscriptEntry.newBuilder()
                .setWorkerId(workerId)
                .setLane(Lane.LANE_COORDINATOR)
                .setCoordinatorFrame(frame)
                .build();
    }
}
