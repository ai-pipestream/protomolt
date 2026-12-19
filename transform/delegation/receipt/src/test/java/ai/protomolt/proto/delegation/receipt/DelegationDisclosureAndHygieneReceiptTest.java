package ai.protomolt.proto.delegation.receipt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.delegation.AdmissionPolicy;
import ai.protomolt.proto.delegation.CandidateReviewer;
import ai.protomolt.proto.delegation.DelegationBridge;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordRequest;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordResponse;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.CheckVerdict;
import ai.protomolt.proto.delegation.v1.CommitReference;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DeliverableContract;
import ai.protomolt.proto.delegation.v1.LatencyClass;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.RoutingAction;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.RoutingRule;
import ai.protomolt.proto.delegation.v1.StructuredOutput;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerCapability;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import ai.protomolt.proto.grpc.workflow.v1.ArtifactReference;
import ai.protomolt.proto.receipt.CompletenessStatus;
import ai.protomolt.proto.receipt.KeyState;
import ai.protomolt.proto.receipt.RecordKeys;
import ai.protomolt.proto.receipt.RecordSigner;
import ai.protomolt.proto.receipt.RecordStep;
import ai.protomolt.proto.receipt.SignatureAlgorithm;
import ai.protomolt.proto.receipt.TrustSnapshot;
import ai.protomolt.proto.receipt.TrustedIssuer;
import ai.protomolt.proto.receipt.TrustedKey;
import ai.protomolt.proto.receipt.WorkRecord;
import ai.protomolt.proto.receipt.WorkRecords;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSource;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import ai.protomolt.receipt.verify.ExternalVerifier;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Timestamp;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Verifies secret and restricted-content hygiene alongside {@link ai.protomolt.proto.meta.SensitivityMasker}
 * disclosure projections over deliverable {@link Any} contracts and {@code internal}
 * delegation transcript fields, checking every emitted record with {@link ExternalVerifier}.
 */
class DelegationDisclosureAndHygieneReceiptTest {

    private static final byte[] SEED = HexFormat.of().parseHex(
            "4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb");
    private static final byte[] PUBLIC_KEY = HexFormat.of().parseHex(
            "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c");
    private static final String ISSUER = "records.protomolt.dev";
    private static final String KEY_ID = "key-disclosure-2026";
    private static final String WORKER = "hygiene-worker";
    private static final String TASK_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
    private static final Instant T0 = Instant.parse("2026-09-02T15:00:00Z");

    private static final byte[] REPORT_ARTIFACT =
            "public-summary-artifact\n".getBytes(StandardCharsets.UTF_8);

    private static final String DELIVERABLE_PROTO = """
            syntax = "proto3";
            package audit.v1;
            import "ai/protomolt/proto/meta/v1/metadata.proto";

            message AuditDeliverable {
              string public_headline = 1;
              string customer_email = 2 [(ai.protomolt.proto.meta.v1.field).sensitivity = "pii"];
              string upstream_credential = 3 [(ai.protomolt.proto.meta.v1.field).sensitivity = "secret"];
            }
            """;

    private static String metadataProtoSource() throws Exception {
        try (var stream = ai.protomolt.proto.meta.MetadataProto.class.getClassLoader()
                .getResourceAsStream("ai/protomolt/proto/meta/v1/metadata.proto")) {
            assertThat(stream).isNotNull();
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    void secretHygieneKeepsCredentialsRawCheckpointTokensAndChatPayloadsOutOfRecords()
            throws Exception {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        String leakedBearer = "sk-live-supersecretbearer987654321";
        String leakedApiToken = "topsecret_operator_token_value_12345";
        String leakedPat = "ghp_1234567890abcdefghijklmnopqrstuvwxyz";
        String leakedPem = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\n-----END PRIVATE KEY-----";
        String rawResumeToken = "opaque-provider-session-token-do-not-inline";
        String restrictedChatText = "RESTRICTED_WORKER_PROMPT_AND_CONVERSATION_BODY";
        String restrictedProgress = "RESTRICTED_INTERNAL_PROGRESS_TRACE";

        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                Clock.fixed(T0, ZoneOffset.UTC), repository);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(WorkerHello.newBuilder()
                    .setWorkerId(WORKER)
                    .setProtocolVersion(1)
                    .setProvider("kimi")
                    .setModel("kimi-k2")
                    .setModelVersion("2026.09")
                    .addCapabilities(WorkerCapability.newBuilder().setName("audit"))
                    .build());

            TaskSpec spec = TaskSpec.newBuilder()
                    .setObjective("Audit connector without leaking Authorization: Bearer "
                            + leakedBearer + " or PROTOMOLT_API_TOKEN=" + leakedApiToken)
                    .addRequiredChecks(AcceptanceCheck.newBuilder()
                            .setName("security-scan")
                            .setDescription("zero credential leaks"))
                    .build();
            bridge.offer(WORKER, TASK_ID, spec, Duration.ofMinutes(10), null);
            bridge.accept(WORKER, TASK_ID, 1);
            bridge.progress(WORKER, TASK_ID, 1, restrictedProgress);
            bridge.sendWorkerMessage(WORKER, TASK_ID, TaskMessageKind.TASK_MESSAGE_KIND_QUESTION,
                    restrictedChatText, "", List.of());
            bridge.sendCoordinatorMessage(WORKER, TASK_ID, TaskMessageKind.TASK_MESSAGE_KIND_GUIDANCE,
                    "Guidance carrying " + restrictedChatText, "", List.of());
            bridge.checkpoint(WORKER, TASK_ID, 1, rawResumeToken,
                    "checkpoint note with password=my_db_password_999", null);

            bridge.submitCandidate(WORKER, TASK_ID, CompletionCandidate.newBuilder()
                    .setAttempt(1)
                    .setRevision(1)
                    .setSummary("Completed scan; scrubbed " + leakedPat + " and " + leakedPem)
                    .addEvidence(CheckEvidence.newBuilder()
                            .setCheckName("security-scan")
                            .setVerdict(CheckVerdict.CHECK_VERDICT_PASSED)
                            .setRanAt(Timestamp.newBuilder().setSeconds(T0.getEpochSecond())))
                    .addCommits(CommitReference.newBuilder()
                            .setRepository("protomolt")
                            .setCommit("fedcba9876543210fedcba9876543210fedcba98")
                            .setSubject("hygiene check"))
                    .addArtifacts(artifactRef(REPORT_ARTIFACT))
                    .build());
            bridge.review(TASK_ID, 1, 1, CandidateReviewer.ReviewDecision.accept(
                    "Approved clean output; api_key: \"secret_inline_key_456\" was rotated"));
        }

        DelegationReceiptPipeline pipeline = new DelegationReceiptPipeline(
                repository, ISSUER, signer());
        ExportDelegationWorkRecordResponse exported = pipeline.export(
                ExportDelegationWorkRecordRequest.newBuilder().setTaskId(TASK_ID).build());

        byte[] recordBytes = Base64.getDecoder().decode(exported.getRecordBase64());
        String rawWireText = new String(recordBytes, StandardCharsets.UTF_8);
        WorkRecord manifest = WorkRecord.parseFrom(
                ai.protomolt.proto.receipt.SignedWorkRecord.parseFrom(recordBytes).getManifest());
        String manifestText = manifest.toString();

        for (String forbidden : List.of(
                leakedBearer,
                leakedApiToken,
                leakedPat,
                "BEGIN PRIVATE KEY",
                "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC",
                "secret_inline_key_456",
                "my_db_password_999",
                rawResumeToken,
                restrictedChatText,
                restrictedProgress)) {
            assertThat(manifestText).doesNotContain(forbidden);
            assertThat(rawWireText).doesNotContain(forbidden);
        }

        assertThat(manifest.getSteps(0).getSummary()).contains("[REDACTED]");
        assertThat(manifest.getSteps(3).getSummary()).contains("[REDACTED]");
        assertThat(manifest.getSteps(4).getSummary()).contains("[REDACTED]");

        ExternalVerifier.Result offline = ExternalVerifier.verify(
                recordBytes, trust().toByteArray());
        assertThat(offline.verified()).as(offline.checks().toString()).isTrue();
    }

    @Test
    void disclosureMasksDeliverableAnyAndInternalTranscriptFieldsAndVerifiesOffline()
            throws Exception {
        CompiledProtos compiled = new ProtoSourceCompiler().compile(ProtoSourceSet.of(List.of(
                new ProtoSource("ai/protomolt/proto/meta/v1/metadata.proto",
                        metadataProtoSource(), "metadata.proto"),
                new ProtoSource("audit/v1/deliverable.proto",
                        DELIVERABLE_PROTO, "deliverable.proto"))));
        Descriptor deliverableDescriptor = compiled.descriptorFor("audit/v1/deliverable.proto")
                .orElseThrow()
                .findMessageTypeByName("AuditDeliverable");

        DynamicMessage deliverableValue = DynamicMessage.newBuilder(deliverableDescriptor)
                .setField(deliverableDescriptor.findFieldByName("public_headline"),
                        "All endpoints conform to policy")
                .setField(deliverableDescriptor.findFieldByName("customer_email"),
                        "alice.private@example.com")
                .setField(deliverableDescriptor.findFieldByName("upstream_credential"),
                        "secret-connector-credential-xyz")
                .build();

        DeliverableContract contract = DeliverableContract.newBuilder()
                .setDescriptorSet(compiled.descriptorSet().toByteString())
                .setTypeName("audit.v1.AuditDeliverable")
                .build();
        TaskSpec spec = TaskSpec.newBuilder()
                .setObjective("Internal objective prose for auditor eyes only")
                .addAllowedScope("internal/scope/**")
                .addConstraints("internal-only constraint")
                .addRequiredChecks(AcceptanceCheck.newBuilder()
                        .setName("contract-check")
                        .setDescription("deliverable validates"))
                .setContract(contract)
                .build();

        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                Clock.fixed(T0, ZoneOffset.UTC), repository);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(WorkerHello.newBuilder()
                    .setWorkerId(WORKER)
                    .setProtocolVersion(1)
                    .setProvider("codex")
                    .setModel("codex-internal-model")
                    .setModelVersion("internal-v9")
                    .addCapabilities(WorkerCapability.newBuilder().setName("audit"))
                    .build());
            bridge.offer(WORKER, TASK_ID, spec, Duration.ofMinutes(10), null);
            bridge.accept(WORKER, TASK_ID, 1);
            bridge.sendWorkerMessage(WORKER, TASK_ID, TaskMessageKind.TASK_MESSAGE_KIND_NOTE,
                    "Internal worker conversation note", "", List.of());
            bridge.checkpoint(WORKER, TASK_ID, 1, "internal-checkpoint-resume-token",
                    "internal checkpoint note", null);
            bridge.submitCandidate(WORKER, TASK_ID, CompletionCandidate.newBuilder()
                    .setAttempt(1)
                    .setRevision(1)
                    .setSummary("Internal worker candidate summary")
                    .addEvidence(CheckEvidence.newBuilder()
                            .setCheckName("contract-check")
                            .setVerdict(CheckVerdict.CHECK_VERDICT_PASSED)
                            .setDetail("internal check detail")
                            .setRanAt(Timestamp.newBuilder().setSeconds(T0.getEpochSecond())))
                    .addArtifacts(artifactRef(REPORT_ARTIFACT))
                    .setResult(Any.newBuilder()
                            .setTypeUrl("type.googleapis.com/audit.v1.AuditDeliverable")
                            .setValue(deliverableValue.toByteString())
                            .build())
                    .build());
            bridge.review(TASK_ID, 1, 1, CandidateReviewer.ReviewDecision.accept(
                    "Internal reviewer acceptance prose"));
        }

        InMemoryWorkRecordLogSink logSink = new InMemoryWorkRecordLogSink();
        DelegationReceiptPipeline pipeline = new DelegationReceiptPipeline(
                repository, ISSUER, signer(), logSink);

        // First export the full source record.
        ExportDelegationWorkRecordResponse original = pipeline.export(
                ExportDelegationWorkRecordRequest.newBuilder().setTaskId(TASK_ID).build());
        String expectedSpecSha = WorkRecords.fingerprint(
                repository.load().orElseThrow().getEntries(2).getCoordinatorFrame()
                        .getOffer().getSpec());

        // 1. Disclose removing "pii" and "secret" from the packed Deliverable Any payload.
        ExportDelegationWorkRecordResponse piiSecretDisclosed = pipeline.export(
                ExportDelegationWorkRecordRequest.newBuilder()
                        .setTaskId(TASK_ID)
                        .setRecordId("record-" + TASK_ID + "-public-deliverable")
                        .setDiscloseOf(original.getManifestDigest())
                        .addMaskClasses("pii")
                        .addMaskClasses("secret")
                        .build());

        assertThat(piiSecretDisclosed.getMaskedPathsList())
                .anyMatch(path -> path.endsWith("result.customer_email"))
                .anyMatch(path -> path.endsWith("result.upstream_credential"));

        byte[] piiDisclosedTranscriptBytes =
                Base64.getDecoder().decode(piiSecretDisclosed.getTranscriptBase64());
        String piiTranscriptText = new String(piiDisclosedTranscriptBytes, StandardCharsets.UTF_8);
        assertThat(piiTranscriptText)
                .contains("All endpoints conform to policy")
                .doesNotContain("alice.private@example.com")
                .doesNotContain("secret-connector-credential-xyz");

        byte[] piiDisclosedRecord = Base64.getDecoder().decode(piiSecretDisclosed.getRecordBase64());
        ExternalVerifier.Result piiVerified = ExternalVerifier.verify(
                piiDisclosedRecord,
                trust().toByteArray(),
                Map.of(
                        WorkRecords.sha256Hex(REPORT_ARTIFACT), REPORT_ARTIFACT,
                        WorkRecords.sha256Hex(piiDisclosedTranscriptBytes),
                        piiDisclosedTranscriptBytes));
        assertThat(piiVerified.verified()).as(piiVerified.checks().toString()).isTrue();

        // 2. Disclose removing "internal", "pii", and "secret" for an external relying party.
        ExportDelegationWorkRecordResponse externalDisclosed = pipeline.export(
                ExportDelegationWorkRecordRequest.newBuilder()
                        .setTaskId(TASK_ID)
                        .setRecordId("record-" + TASK_ID + "-external")
                        .setDiscloseOf(original.getManifestDigest())
                        .addMaskClasses("internal")
                        .addMaskClasses("pii")
                        .addMaskClasses("secret")
                        .build());

        byte[] extRecordBytes = Base64.getDecoder().decode(externalDisclosed.getRecordBase64());
        byte[] extTranscriptBytes =
                Base64.getDecoder().decode(externalDisclosed.getTranscriptBase64());
        WorkRecord extManifest = WorkRecord.parseFrom(
                ai.protomolt.proto.receipt.SignedWorkRecord.parseFrom(extRecordBytes).getManifest());

        assertThat(extManifest.getCompleteness().getStatus())
                .isEqualTo(CompletenessStatus.COMPLETENESS_STATUS_COMPLETE);
        assertThat(extManifest.getSubject().getSpecSha256()).isEqualTo(expectedSpecSha);
        assertThat(extManifest.getDisclosure().getSourceManifestSha256())
                .isEqualTo(original.getManifestDigest());
        assertThat(extManifest.getDisclosure().getPolicy())
                .isEqualTo("remove internal, pii, secret");
        assertThat(extManifest.getStepsList())
                .allSatisfy(step -> {
                    assertThat(step.getSummary()).isEmpty();
                    assertThat(step.getModel()).isEmpty();
                    assertThat(step.getModelVersion()).isEmpty();
                });
        assertThat(extManifest.getStepsList()).extracting(RecordStep::getName)
                .containsExactly("offer", "accept-attempt-1", "checkpoint-c1",
                        "candidate-r1", "accepted");

        String extTranscriptText = new String(extTranscriptBytes, StandardCharsets.UTF_8);
        for (String hidden : List.of(
                "Internal objective prose",
                "Internal worker conversation note",
                "internal-checkpoint-resume-token",
                "Internal worker candidate summary",
                "Internal reviewer acceptance prose",
                "alice.private@example.com",
                "secret-connector-credential-xyz")) {
            assertThat(extTranscriptText).doesNotContain(hidden);
            assertThat(extManifest.toString()).doesNotContain(hidden);
        }

        ExternalVerifier.Result extVerified = ExternalVerifier.verify(
                extRecordBytes,
                trust().toByteArray(),
                Map.of(
                        WorkRecords.sha256Hex(REPORT_ARTIFACT), REPORT_ARTIFACT,
                        WorkRecords.sha256Hex(extTranscriptBytes), extTranscriptBytes));
        assertThat(extVerified.verified()).as(extVerified.checks().toString()).isTrue();
    }

    @Test
    void internalDisclosureRemovesTheRoutingPolicyRecordedOnAnOffer() throws Exception {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        try (var coordinator = new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(), CandidateReviewer.manual(),
                Clock.fixed(T0, ZoneOffset.UTC), repository);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(WorkerHello.newBuilder()
                    .setWorkerId(WORKER)
                    .setProtocolVersion(1)
                    .setProvider("codex")
                    .setModel("codex-model")
                    .addCapabilities(WorkerCapability.newBuilder().setName("audit"))
                    .addProfiles(ModelProfile.newBuilder()
                            .setProfileId("enforced")
                            .setProvider("codex")
                            .setModelId("codex-model")
                            .addTierTags("tier-1")
                            .addSkillTags("java-gradle")
                            .setCostInput(1.0)
                            .setCostOutput(1.0)
                            .setStructuredOutput(StructuredOutput.STRUCTURED_OUTPUT_ENFORCED)
                            .setContextWindow(8_000)
                            .setLatencyClass(LatencyClass.LATENCY_CLASS_STANDARD)
                            .setMaxTurn(com.google.protobuf.Duration.newBuilder().setSeconds(60))
                            .setCurrency("USD"))
                    .build());
            bridge.routeOffer(TASK_ID, TaskSpec.newBuilder()
                            .setObjective("Audit the endpoints")
                            .addRequiredChecks(AcceptanceCheck.newBuilder().setName("audit-check"))
                            .build(),
                    Duration.ofMinutes(10), null, RoutingPolicy.newBuilder()
                            .setPolicyId("hidden-policy-id")
                            .addRules(RoutingRule.newBuilder()
                                    .setId("hidden-rule-id")
                                    .setWhen("profile.context_window > 4321")
                                    .setAction(RoutingAction.ROUTING_ACTION_REQUIRE)
                                    .setMessage("hidden rule message"))
                            .build());
            bridge.accept(WORKER, TASK_ID, 1, "enforced");
            coordinator.cancel(TASK_ID, "no longer needed");
        }
        DelegationReceiptPipeline pipeline = new DelegationReceiptPipeline(
                repository, ISSUER, signer(), new InMemoryWorkRecordLogSink());
        ExportDelegationWorkRecordResponse original = pipeline.export(
                ExportDelegationWorkRecordRequest.newBuilder().setTaskId(TASK_ID).build());
        assertThat(recordedPolicies(original)).containsExactly("hidden-policy-id");

        ExportDelegationWorkRecordResponse disclosed = pipeline.export(
                ExportDelegationWorkRecordRequest.newBuilder()
                        .setTaskId(TASK_ID)
                        .setRecordId("record-" + TASK_ID + "-external")
                        .setDiscloseOf(original.getManifestDigest())
                        .addMaskClasses("internal")
                        .build());

        assertThat(recordedPolicies(disclosed)).isEmpty();
        byte[] transcriptBytes = Base64.getDecoder().decode(disclosed.getTranscriptBase64());
        assertThat(new String(transcriptBytes, StandardCharsets.UTF_8))
                .doesNotContain("hidden-policy-id", "hidden-rule-id", "hidden rule message",
                        "4321");
        assertThat(disclosed.getMaskedPathsList())
                .anyMatch(path -> path.endsWith(".coordinator_frame.offer.routing_policy"));
        ExternalVerifier.Result verified = ExternalVerifier.verify(
                Base64.getDecoder().decode(disclosed.getRecordBase64()),
                trust().toByteArray(),
                Map.of(WorkRecords.sha256Hex(transcriptBytes), transcriptBytes));
        assertThat(verified.verified()).as(verified.checks().toString()).isTrue();
    }

    private static List<String> recordedPolicies(ExportDelegationWorkRecordResponse exported)
            throws Exception {
        return Transcript.parseFrom(Base64.getDecoder().decode(exported.getTranscriptBase64()))
                .getEntriesList().stream()
                .filter(entry -> entry.getCoordinatorFrame().getOffer().hasRoutingPolicy())
                .map(entry -> entry.getCoordinatorFrame().getOffer().getRoutingPolicy()
                        .getPolicyId())
                .toList();
    }

    @Test
    void disclosureFailsClosedWhenPackedAnyPayloadCannotBeResolved() {
        // Construct a synthetic entry list carrying an unresolvable Any payload without contract.
        TaskSpec spec = TaskSpec.newBuilder()
                .setObjective("Task without contract descriptor")
                .addRequiredChecks(AcceptanceCheck.newBuilder().setName("unit-tests"))
                .build();
        List<TranscriptEntry> entries = List.of(
                TranscriptEntry.newBuilder()
                        .setLane(ai.protomolt.proto.delegation.v1.Lane.LANE_COORDINATOR)
                        .setWorkerId(WORKER)
                        .setCoordinatorFrame(ai.protomolt.proto.delegation.v1.DelegateResponse
                                .newBuilder()
                                .setOffer(ai.protomolt.proto.delegation.v1.TaskOffer.newBuilder()
                                        .setAttempt(1)
                                        .setSpec(spec)))
                        .build(),
                TranscriptEntry.newBuilder()
                        .setLane(ai.protomolt.proto.delegation.v1.Lane.LANE_WORKER)
                        .setWorkerId(WORKER)
                        .setWorkerFrame(ai.protomolt.proto.delegation.v1.DelegateRequest
                                .newBuilder()
                                .setCompletion(CompletionCandidate.newBuilder()
                                        .setAttempt(1)
                                        .setRevision(1)
                                        .setSummary("opaque result")
                                        .addArtifacts(artifactRef(REPORT_ARTIFACT))
                                        .setResult(Any.newBuilder()
                                                .setTypeUrl("type.googleapis.com/unknown.v1.SecretBox")
                                                .setValue(ByteString.copyFromUtf8("opaque-bytes")))))
                        .build());

        assertThatThrownBy(() -> DelegationTranscriptDisclosure.apply(
                entries,
                List.of(DelegationMilestoneAccumulator.WorkerEpoch.EMPTY,
                        DelegationMilestoneAccumulator.WorkerEpoch.EMPTY),
                List.of("secret"), "a".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unresolved payload paths");
    }

    @Test
    void benignSkPrefixedProseSurvivesHygieneScrub() {
        // A short "sk-" mention with fewer than 10 token characters is ordinary prose,
        // not a credential, and must survive the scrubber unchanged.
        assertThat(ReceiptSecretHygiene.scrub("notes mention an sk-etch of the design"))
                .isEqualTo("notes mention an sk-etch of the design");
        // Control: a full-length token-shaped value after the prefix is still redacted.
        assertThat(ReceiptSecretHygiene.scrub("leaked sk-abcdefghij1234 in passing"))
                .isEqualTo("leaked [REDACTED] in passing");
    }

    private static RecordSigner signer() {
        return new RecordSigner(KEY_ID, RecordKeys.privateKey(SEED));
    }

    private static TrustSnapshot trust() {
        return TrustSnapshot.newBuilder()
                .addIssuers(TrustedIssuer.newBuilder()
                        .setIssuer(ISSUER)
                        .addKeys(TrustedKey.newBuilder()
                                .setKeyId(KEY_ID)
                                .setAlgorithm(SignatureAlgorithm.SIGNATURE_ALGORITHM_ED25519)
                                .setPublicKey(ByteString.copyFrom(PUBLIC_KEY))
                                .setState(KeyState.KEY_STATE_ACTIVE))
                        .addSubjectKinds(WorkRecords.SUBJECT_KIND_DELEGATION_TASK))
                .build();
    }

    private static ArtifactReference artifactRef(byte[] content) {
        return ArtifactReference.newBuilder()
                .setSha256(WorkRecords.sha256Hex(content))
                .setMediaType("text/plain")
                .setSizeBytes(content.length)
                .build();
    }
}
