package ai.protomolt.proto.delegation.receipt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.delegation.AdmissionPolicy;
import ai.protomolt.proto.delegation.CandidateReviewer;
import ai.protomolt.proto.delegation.DelegationBridge;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordRequest;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordResponse;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.CheckVerdict;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.CommitReference;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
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
import ai.protomolt.proto.receipt.RecordSignature;
import ai.protomolt.proto.receipt.RecordSigner;
import ai.protomolt.proto.receipt.RecordStep;
import ai.protomolt.proto.receipt.RecordVerifier;
import ai.protomolt.proto.receipt.SignatureAlgorithm;
import ai.protomolt.proto.receipt.SignedWorkRecord;
import ai.protomolt.proto.receipt.TrustSnapshot;
import ai.protomolt.proto.receipt.TrustedIssuer;
import ai.protomolt.proto.receipt.TrustedKey;
import ai.protomolt.proto.receipt.Verification;
import ai.protomolt.proto.receipt.WorkRecord;
import ai.protomolt.proto.receipt.WorkRecordLog;
import ai.protomolt.proto.receipt.WorkRecords;
import ai.protomolt.receipt.verify.ExternalVerifier;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Verifies multi-coordinator transcript fencing, duplicate/reordered/gapped frame handling,
 * idempotent restart and replay without duplicate transparency publication, and strict
 * offline tamper rejection via {@link ExternalVerifier}.
 */
class DelegationFencingAndIntegrityReceiptTest {

    private static final byte[] SEED = HexFormat.of().parseHex(
            "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
    private static final byte[] PUBLIC_KEY = HexFormat.of().parseHex(
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
    private static final String ISSUER = "records.protomolt.dev";
    private static final String KEY_ID = "key-delegation-2026";
    private static final String WORKER_A = "worker-alpha";
    private static final String WORKER_B = "worker-beta";
    private static final String TASK_ID = "11111111-2222-4333-8444-555555555555";
    private static final Instant T0 = Instant.parse("2026-09-01T12:00:00Z");

    private static final byte[] SUPERSEDED_ARTIFACT =
            "attempt-1-superseded-diff\n".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CHECKPOINT_STATE_BYTES =
            "checkpoint-1-serialized-state\n".getBytes(StandardCharsets.UTF_8);
    private static final byte[] WINNING_DIFF_BYTES =
            "attempt-2-winning-diff\n".getBytes(StandardCharsets.UTF_8);
    private static final byte[] CHECK_LOG_BYTES =
            "312 tests passed, 0 failures\n".getBytes(StandardCharsets.UTF_8);

    @Test
    void exportedTranscriptAttestsTheWorkerViewAndNamesItsPrivateSource() throws Exception {
        var repository = new InMemoryTranscriptRepository();
        try (var coordinator = coordinator(repository, T0);
             var bridge = new DelegationBridge(coordinator)) {
            bridge.registerWorker(hello(WORKER_A, "kimi-k2", "2026.08"));
            bridge.offer(WORKER_A, TASK_ID, spec("Private routing"), Duration.ofMinutes(10), null);
            bridge.cancel(TASK_ID, "settled");
        }
        var stored = repository.load().orElseThrow().toBuilder();
        var entry = stored.getEntriesBuilder(2);
        entry.getCoordinatorFrameBuilder().getOfferBuilder()
                .setRoutingPolicy(RoutingPolicy.newBuilder().setPolicyId("private-routing"));
        entry.getRequestBindingBuilder().setPrincipal("poster").setOperation("delegation-route")
                .setScope("global").setIdempotencyKey("key").setRequestSha256("a".repeat(64));
        var snapshot = stored.build();
        var source = new InMemoryTranscriptRepository();
        source.save(snapshot);
        var pipeline = new DelegationReceiptPipeline(source, ISSUER, signer());
        var request = ExportDelegationWorkRecordRequest.newBuilder().setTaskId(TASK_ID).build();
        var exported = pipeline.export(request);
        byte[] record = Base64.getDecoder().decode(exported.getRecordBase64());
        byte[] transcript = Base64.getDecoder().decode(exported.getTranscriptBase64());
        var projected = Transcript.parseFrom(transcript).getEntries(0);
        assertThat(projected.hasRequestBinding()).isFalse();
        assertThat(projected.getCoordinatorFrame().getOffer()).isEqualTo(entry.getCoordinatorFrame()
                .getOffer().toBuilder().clearRoutingPolicy().build());
        assertThat(exported.getMaskedPathsList()).containsExactly(
                "entries[0].request_binding", "entries[0].coordinator_frame.offer.routing_policy");
        var verification = RecordVerifier.verify(record, trust(),
                Map.of(WorkRecords.sha256Hex(transcript), transcript));
        assertThat(verification.verified()).as(verification.checks().toString()).isTrue();
        var manifest = verification.manifest();
        var issuance = new DelegationRecordProjector.Issuance(manifest.getRecordId(), ISSUER, KEY_ID,
                manifest.getIssuedAt(), "");
        var original = DelegationRecordProjector.project(snapshot, TASK_ID, issuance);
        assertThat(manifest.getDisclosure().getSourceManifestSha256())
                .isEqualTo(WorkRecords.sha256Hex(WorkRecords.canonicalBytes(original)));
        assertThat(source.load()).contains(snapshot);
        assertThat(pipeline.export(request)).isEqualTo(exported);
        var log = new InMemoryWorkRecordLogSink();
        var logged = new DelegationReceiptPipeline(source, ISSUER, signer(), log);
        var custom = logged.export(request.toBuilder().setRecordId("custom-source").build());
        var before = log.load();
        var masked = request.toBuilder().addMaskClasses("internal").setRecordId("custom-public");
        assertThatThrownBy(() -> logged.export(masked.setDiscloseOf("0".repeat(64)).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("disclose_of");
        assertThat(log.load()).isEqualTo(before);
        var changed = snapshot.toBuilder();
        changed.getEntriesBuilder(2).getRequestBindingBuilder().setPrincipal("different-poster");
        var unrelated = new InMemoryTranscriptRepository();
        unrelated.save(changed.build());
        var wrongSource = new DelegationReceiptPipeline(unrelated, ISSUER, signer(), log);
        assertThatThrownBy(() -> wrongSource.export(masked.setDiscloseOf(custom.getManifestDigest()).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("disclose_of");
        assertThat(log.load()).isEqualTo(before);
        assertThatThrownBy(() -> logged.export(masked.setDiscloseOf(exported.getManifestDigest()).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("disclose_of");
        var rotated = new RecordSigner("rotated-key", RecordKeys.privateKey(SEED));
        var restarted = new DelegationReceiptPipeline(source, ISSUER, rotated, log);
        var first = restarted.export(masked.setDiscloseOf(custom.getManifestDigest()).build());
        assertThat(first.getLogAppended()).isTrue();
        var chain = masked.setDiscloseOf(first.getManifestDigest()).setRecordId("second-disclosure");
        var next = new DelegationReceiptPipeline(source, ISSUER, signer(), log);
        var published = log.load();
        assertThatThrownBy(() -> wrongSource.export(chain.build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("disclose_of");
        assertThatThrownBy(() -> next.export(chain.clone().clearMaskClasses().addMaskClasses("pii").build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("source masks");
        assertThat(log.load()).isEqualTo(published);
        assertThat(next.export(chain.addMaskClasses("pii").build()).getLogAppended()).isTrue();
        var additional = pipeline.export(request.toBuilder().addMaskClasses("internal")
                .setDiscloseOf(exported.getManifestDigest()).build());
        assertThat(additional.getMaskedPathsList()).containsAll(exported.getMaskedPathsList());
        var redacted = Transcript.parseFrom(Base64.getDecoder().decode(additional.getTranscriptBase64()));
        assertThat(redacted.getEntries(0).hasRequestBinding()).isFalse();
        assertThat(redacted.getEntries(0).getCoordinatorFrame().getOffer().hasRoutingPolicy()).isFalse();
    }

    @Test
    void multiCoordinatorFencingRecordsSupersededAttemptAndVerifiesWinningEpochOffline() {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        TaskSpec taskSpec = spec("Harden transcript projection");

        // Epoch 1: Coordinator A offers attempt 1, worker checkpoints and submits a candidate.
        try (var coordinatorA = coordinator(repository, T0);
             var bridgeA = new DelegationBridge(coordinatorA)) {
            bridgeA.registerWorker(hello(WORKER_A, "kimi-k2", "2026.08"));
            bridgeA.offer(WORKER_A, TASK_ID, taskSpec, Duration.ofMinutes(10), null);
            bridgeA.accept(WORKER_A, TASK_ID, 1);
            bridgeA.checkpoint(WORKER_A, TASK_ID, 1, "secret-resume-cursor-epoch-1",
                    "halfway checkpoint note", artifactRef(CHECKPOINT_STATE_BYTES, "application/octet-stream"));
            bridgeA.submitCandidate(WORKER_A, TASK_ID, candidate(
                    1, 1, "attempt 1 draft", SUPERSEDED_ARTIFACT, null));
        }

        // Epoch 2 vs stale Epoch 1B: both load confirmed history; winner cancels attempt 1 while
        // stale coordinator tries to accept attempt 1 and gets permanently fenced.
        try (var winner = coordinator(repository, T0.plusSeconds(30));
             var stale = coordinator(repository, T0.plusSeconds(35))) {
            winner.cancel(TASK_ID, "superseded before review completed");

            assertThatThrownBy(() -> stale.review(
                    TASK_ID, 1, 1, CandidateReviewer.ReviewDecision.accept("stale fenced verdict")))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("transcript publication is unavailable")
                    .hasRootCauseMessage("transcript must preserve confirmed history");
            assertThatThrownBy(stale::transcript)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("transcript publication is unavailable");
        }

        // Epoch 3: recovered coordinator re-offers attempt 2 resuming from attempt 1's checkpoint
        // to worker-beta, requests revision 1, then accepts revision 2.
        try (var recovered = coordinator(repository, T0.plusSeconds(60));
             var bridgeC = new DelegationBridge(recovered)) {
            bridgeC.registerWorker(hello(WORKER_B, "codex-pro", "2026.09"));
            CheckpointReference resume = CheckpointReference.newBuilder()
                    .setAttempt(1)
                    .setCheckpointSeq(1)
                    .setResumeToken("secret-resume-cursor-epoch-1")
                    .build();
            bridgeC.offer(WORKER_B, TASK_ID, taskSpec, Duration.ofMinutes(15), resume);
            bridgeC.accept(WORKER_B, TASK_ID, 2);
            bridgeC.submitCandidate(WORKER_B, TASK_ID, candidate(
                    2, 1, "attempt 2 initial candidate", WINNING_DIFF_BYTES, CHECK_LOG_BYTES));
            bridgeC.review(TASK_ID, 2, 1, CandidateReviewer.ReviewDecision.revise(
                    "tighten negative edge assertions", List.of("unit-tests")));
            bridgeC.submitCandidate(WORKER_B, TASK_ID, candidate(
                    2, 2, "attempt 2 complete candidate", WINNING_DIFF_BYTES, CHECK_LOG_BYTES));
            bridgeC.review(TASK_ID, 2, 2, CandidateReviewer.ReviewDecision.accept(
                    "verified after fenced coordinator recovery"));
        }

        InMemoryWorkRecordLogSink logSink = new InMemoryWorkRecordLogSink();
        DelegationReceiptPipeline pipeline = new DelegationReceiptPipeline(
                repository, ISSUER, signer(), logSink);
        ExportDelegationWorkRecordResponse exported = pipeline.export(
                ExportDelegationWorkRecordRequest.newBuilder().setTaskId(TASK_ID).build());

        assertThat(exported.getLogAppended()).isTrue();
        assertThat(exported.getRecordId()).isEqualTo("record-" + TASK_ID);

        byte[] recordBytes = Base64.getDecoder().decode(exported.getRecordBase64());
        byte[] transcriptBytes = Base64.getDecoder().decode(exported.getTranscriptBase64());
        String transcriptSha = WorkRecords.sha256Hex(transcriptBytes);

        // Verify with both platform RecordVerifier and zero-dependency strict ExternalVerifier,
        // supplying all referenced artifacts for full artifact-rehash verification.
        Map<String, byte[]> artifacts = new LinkedHashMap<>();
        artifacts.put(WorkRecords.sha256Hex(WINNING_DIFF_BYTES), WINNING_DIFF_BYTES);
        artifacts.put(WorkRecords.sha256Hex(CHECK_LOG_BYTES), CHECK_LOG_BYTES);
        artifacts.put(WorkRecords.sha256Hex(CHECKPOINT_STATE_BYTES), CHECKPOINT_STATE_BYTES);
        artifacts.put(transcriptSha, transcriptBytes);

        Verification runtimeVerdict = RecordVerifier.verify(recordBytes, trust(), artifacts);
        assertThat(runtimeVerdict.verified()).as(runtimeVerdict.checks().toString()).isTrue();

        ExternalVerifier.Result offlineVerdict = ExternalVerifier.verify(
                recordBytes, trust().toByteArray(), artifacts);
        assertThat(offlineVerdict.verified()).as(offlineVerdict.checks().toString()).isTrue();
        assertThat(offlineVerdict.manifestDigest()).isEqualTo(exported.getManifestDigest());
        assertThat(offlineVerdict.checks().getLast().id())
                .isEqualTo(ExternalVerifier.CHECK_ARTIFACT_REHASH);
        assertThat(offlineVerdict.checks().getLast().status())
                .isEqualTo(ExternalVerifier.Check.Status.PASSED);

        WorkRecord manifest = runtimeVerdict.manifest();
        assertThat(manifest.getSubject().getKind()).isEqualTo("delegation-task");
        assertThat(manifest.getSubject().getTaskId()).isEqualTo(TASK_ID);
        assertThat(manifest.getSubject().getWorkerId()).isEqualTo(WORKER_B);
        assertThat(manifest.getSubject().getSpecSha256())
                .isEqualTo(WorkRecords.fingerprint(taskSpec));
        assertThat(manifest.getCompleteness().getStatus())
                .isEqualTo(CompletenessStatus.COMPLETENESS_STATUS_COMPLETE);

        // Fenced-off stale verdict is absent; superseded attempt 1 milestones precede attempt 2.
        assertThat(manifest.getStepsList()).extracting(RecordStep::getName)
                .containsExactly(
                        "offer",
                        "accept-attempt-1",
                        "checkpoint-c1",
                        "candidate-r1",
                        "cancelled",
                        "offer-attempt-2",
                        "accept-attempt-2",
                        "candidate-a2-r1",
                        "revision-a2-r1",
                        "candidate-a2-r2",
                        "accepted");
        assertThat(manifest.toString()).doesNotContain("stale fenced verdict");
        assertThat(manifest.toString()).doesNotContain("secret-resume-cursor-epoch-1");
        String expectedTokenSha = WorkRecords.sha256Hex(
                "secret-resume-cursor-epoch-1".getBytes(StandardCharsets.UTF_8));
        assertThat(manifest.getSteps(2).getMethod()).contains("token_sha256=" + expectedTokenSha);
        assertThat(manifest.getSteps(5).getMethod()).contains("resume=a1:c1");
        assertThat(manifest.getSteps(10).getSummary())
                .isEqualTo("verified after fenced coordinator recovery");

        // Superseded attempt 1 candidate artifact is excluded; winning candidate, check, checkpoint,
        // and transcript artifacts appear in deterministic canonical order.
        String supersededSha = WorkRecords.sha256Hex(SUPERSEDED_ARTIFACT);
        assertThat(manifest.getArtifactsList())
                .noneMatch(a -> a.getSha256().equals(supersededSha));
        assertThat(manifest.getArtifactsList()).hasSize(4);
    }

    @Test
    void duplicateFramesDeduplicateDeterministicallyWhileGapsReordersAndConflictsRefuse() {
        Transcript clean = completedTranscript(T0);
        DelegationRecordProjector.Issuance issuance = new DelegationRecordProjector.Issuance(
                "record-" + TASK_ID, ISSUER, KEY_ID,
                DelegationRecordProjector.deterministicIssuedAt(clean, TASK_ID), "");

        DelegationRecordProjector.Projection baseline =
                DelegationRecordProjector.projectDetailed(clean, TASK_ID, issuance);

        // 1. Exact duplicate frame redelivery produces identical canonical manifest and transcript.
        List<TranscriptEntry> withDuplicates = new ArrayList<>(clean.getEntriesList());
        withDuplicates.add(3, clean.getEntries(3)); // duplicate accept
        withDuplicates.add(clean.getEntries(clean.getEntriesCount() - 2)); // duplicate candidate
        withDuplicates.add(clean.getEntries(clean.getEntriesCount() - 1)); // duplicate accepted
        Transcript duplicated = Transcript.newBuilder().addAllEntries(withDuplicates).build();

        DelegationRecordProjector.Projection replayed =
                DelegationRecordProjector.projectDetailed(duplicated, TASK_ID, issuance);
        assertThat(WorkRecords.canonicalBytes(replayed.manifest()))
                .containsExactly(WorkRecords.canonicalBytes(baseline.manifest()));
        assertThat(WorkRecords.deterministicBytes(replayed.taskTranscript()))
                .containsExactly(WorkRecords.deterministicBytes(baseline.taskTranscript()));

        // 2. Conflicting duplicate frame_id (same frame_id, altered verdict) refuses cleanly.
        TranscriptEntry last = clean.getEntries(clean.getEntriesCount() - 1);
        TranscriptEntry conflicting = last.toBuilder()
                .setCoordinatorFrame(last.getCoordinatorFrame().toBuilder()
                        .setAccepted(last.getCoordinatorFrame().getAccepted().toBuilder()
                                .setVerdict("altered verdict under same frame id")))
                .build();
        Transcript withConflict = clean.toBuilder().addEntries(conflicting).build();
        assertThatThrownBy(() -> DelegationRecordProjector.project(withConflict, TASK_ID, issuance))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate");

        // 3. Sequence gap (removing accept frame seq 1 while completion carries seq 2) refuses.
        List<TranscriptEntry> gappedEntries = new ArrayList<>(clean.getEntriesList());
        gappedEntries.remove(3); // drops worker accept (seq 1)
        Transcript gapped = Transcript.newBuilder().addAllEntries(gappedEntries).build();
        assertThatThrownBy(() -> DelegationRecordProjector.project(gapped, TASK_ID, issuance))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sequence");

        // 4. Reordered frames (completion before accept) refuse.
        List<TranscriptEntry> reorderedEntries = new ArrayList<>(clean.getEntriesList());
        TranscriptEntry acceptEntry = reorderedEntries.get(3);
        TranscriptEntry candidateEntry = reorderedEntries.get(4);
        reorderedEntries.set(3, candidateEntry);
        reorderedEntries.set(4, acceptEntry);
        Transcript reordered = Transcript.newBuilder().addAllEntries(reorderedEntries).build();
        assertThatThrownBy(() -> DelegationRecordProjector.project(reordered, TASK_ID, issuance))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("failed lifecycle reduction");

        // 5. Fenced / unavailable TranscriptRepository propagates failure cleanly.
        TranscriptRepository fencedRepo = new TranscriptRepository() {
            @Override
            public Optional<Transcript> load() {
                throw new IllegalStateException(
                        "transcript repository requires recovery; api_token=secret12345");
            }

            @Override
            public void save(Transcript transcript) {
                throw new AssertionError("unexpected save");
            }
        };
        DelegationReceiptPipeline fencedPipeline = new DelegationReceiptPipeline(
                fencedRepo, ISSUER, signer());
        assertThatThrownBy(() -> fencedPipeline.export(
                ExportDelegationWorkRecordRequest.newBuilder().setTaskId(TASK_ID).build()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("delegation transcript read failed")
                .hasMessageNotContaining("secret12345");
    }

    @Test
    void restartAndReplayProduceIdenticalRecordIdentitiesWithoutDuplicateLogPublication() {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        InMemoryWorkRecordLogSink logSink = new InMemoryWorkRecordLogSink();
        ExportDelegationWorkRecordRequest request = ExportDelegationWorkRecordRequest.newBuilder()
                .setTaskId(TASK_ID)
                .build();

        try (var coordinator = coordinator(repository, T0);
             var bridge = new DelegationBridge(coordinator)) {
            driveSimpleAcceptedTask(bridge);
        }

        DelegationReceiptPipeline firstInstance = new DelegationReceiptPipeline(
                repository, ISSUER, signer(), logSink);
        ExportDelegationWorkRecordResponse first = firstInstance.export(request);
        assertThat(first.getLogAppended()).isTrue();
        assertThat(logSink.writeCount()).isEqualTo(1);

        // Same-process replay: identical digest and bytes, no second log write.
        ExportDelegationWorkRecordResponse replay = firstInstance.export(request);
        assertThat(replay.getLogAppended()).isFalse();
        assertThat(replay.getManifestDigest()).isEqualTo(first.getManifestDigest());
        assertThat(replay.getRecordBase64()).isEqualTo(first.getRecordBase64());
        assertThat(replay.getTranscriptBase64()).isEqualTo(first.getTranscriptBase64());
        assertThat(logSink.writeCount()).isEqualTo(1);

        // Simulated process restart: fresh pipeline instance reading durable repository and log.
        DelegationReceiptPipeline restartedInstance = new DelegationReceiptPipeline(
                repository, ISSUER, signer(), logSink);
        ExportDelegationWorkRecordResponse afterRestart = restartedInstance.export(request);
        assertThat(afterRestart.getLogAppended()).isFalse();
        assertThat(afterRestart.getManifestDigest()).isEqualTo(first.getManifestDigest());
        assertThat(afterRestart.getRecordBase64()).isEqualTo(first.getRecordBase64());
        assertThat(logSink.writeCount()).isEqualTo(1);

        // Post-acceptance settlement message advances the transcript digest: reusing the same
        // record_id refuses equivocation, while a linked re-issue appends cleanly.
        try (var recovered = coordinator(repository, T0.plusSeconds(120))) {
            recovered.sendMessage(WORKER_A, TASK_ID, TaskMessageKind.TASK_MESSAGE_KIND_NOTE,
                    "post-settlement accounting note", "", List.of());
        }
        assertThatThrownBy(() -> restartedInstance.export(request))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already published")
                .hasMessageContaining(first.getManifestDigest());
        assertThat(logSink.writeCount()).isEqualTo(1);

        ExportDelegationWorkRecordResponse reissued = restartedInstance.export(
                ExportDelegationWorkRecordRequest.newBuilder()
                        .setTaskId(TASK_ID)
                        .setRecordId("record-" + TASK_ID + "-r2")
                        .setPriorManifestSha256(first.getManifestDigest())
                        .build());
        assertThat(reissued.getLogAppended()).isTrue();
        assertThat(reissued.getManifestDigest()).isNotEqualTo(first.getManifestDigest());
        assertThat(logSink.writeCount()).isEqualTo(2);

        WorkRecordLog committedLog = logSink.load().orElseThrow();
        assertThat(committedLog.getEntriesCount()).isEqualTo(2);
        assertThat(committedLog.getEntries(1).getPriorManifestSha256())
                .isEqualTo(first.getManifestDigest());

        ExternalVerifier.Result verifiedReissue = ExternalVerifier.verify(
                Base64.getDecoder().decode(reissued.getRecordBase64()), trust().toByteArray());
        assertThat(verifiedReissue.verified()).isTrue();
    }

    @Test
    void strictOfflineVerifierRefusesSignatureManifestNonCanonicalTrustAndArtifactTampering()
            throws Exception {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        try (var coordinator = coordinator(repository, T0);
             var bridge = new DelegationBridge(coordinator)) {
            driveSimpleAcceptedTask(bridge);
        }
        DelegationReceiptPipeline pipeline = new DelegationReceiptPipeline(
                repository, ISSUER, signer());
        ExportDelegationWorkRecordResponse exported = pipeline.export(
                ExportDelegationWorkRecordRequest.newBuilder().setTaskId(TASK_ID).build());

        byte[] validRecord = Base64.getDecoder().decode(exported.getRecordBase64());
        byte[] validTranscript = Base64.getDecoder().decode(exported.getTranscriptBase64());
        byte[] trustBytes = trust().toByteArray();
        Map<String, byte[]> validArtifacts = Map.of(
                WorkRecords.sha256Hex(WINNING_DIFF_BYTES), WINNING_DIFF_BYTES,
                WorkRecords.sha256Hex(CHECK_LOG_BYTES), CHECK_LOG_BYTES,
                WorkRecords.sha256Hex(validTranscript), validTranscript);

        assertThat(ExternalVerifier.verify(validRecord, trustBytes, validArtifacts).verified())
                .isTrue();

        // 1. Signature tampering.
        SignedWorkRecord parsed = SignedWorkRecord.parseFrom(validRecord);
        RecordSignature sig = parsed.getSignatures(0);
        byte[] badSig = sig.getSignature().toByteArray();
        badSig[0] ^= 0x01;
        byte[] tamperedSigRecord = parsed.toBuilder()
                .setSignatures(0, sig.toBuilder().setSignature(ByteString.copyFrom(badSig)))
                .build().toByteArray();
        ExternalVerifier.Result sigResult = ExternalVerifier.verify(tamperedSigRecord, trustBytes);
        assertThat(sigResult.verified()).isFalse();
        assertThat(sigResult.refusal().id()).isEqualTo(ExternalVerifier.CHECK_SIGNATURE_VALID);

        // 2. Manifest payload tampering without re-signing.
        WorkRecord tamperedManifest = WorkRecord.parseFrom(parsed.getManifest()).toBuilder()
                .setSteps(3, WorkRecord.parseFrom(parsed.getManifest()).getSteps(3).toBuilder()
                        .setSummary("forged reviewer verdict"))
                .build();
        byte[] tamperedManifestRecord = parsed.toBuilder()
                .setManifest(ByteString.copyFrom(WorkRecords.canonicalBytes(tamperedManifest)))
                .build().toByteArray();
        ExternalVerifier.Result manifestResult =
                ExternalVerifier.verify(tamperedManifestRecord, trustBytes);
        assertThat(manifestResult.verified()).isFalse();
        assertThat(manifestResult.refusal().id()).isEqualTo(ExternalVerifier.CHECK_SIGNATURE_VALID);

        // 3. Non-canonical manifest bytes (duplicate manifest_version tag), signed with real key.
        byte[] canonicalBytes = parsed.getManifest().toByteArray();
        byte[] nonCanonical = new byte[canonicalBytes.length + 2];
        System.arraycopy(canonicalBytes, 0, nonCanonical, 0, canonicalBytes.length);
        nonCanonical[canonicalBytes.length] = 0x08;
        nonCanonical[canonicalBytes.length + 1] = 0x01;
        java.security.Signature ed = java.security.Signature.getInstance("Ed25519");
        ed.initSign(RecordKeys.privateKey(SEED));
        ed.update(nonCanonical);
        byte[] nonCanonicalRecord = SignedWorkRecord.newBuilder()
                .setManifest(ByteString.copyFrom(nonCanonical))
                .addSignatures(sig.toBuilder().setSignature(ByteString.copyFrom(ed.sign())))
                .build().toByteArray();
        ExternalVerifier.Result nonCanonicalResult =
                ExternalVerifier.verify(nonCanonicalRecord, trustBytes);
        assertThat(nonCanonicalResult.verified()).isFalse();
        assertThat(nonCanonicalResult.refusal().id())
                .isEqualTo(ExternalVerifier.CHECK_RESERIALIZATION_EQUALITY);

        // 4. Trust snapshot authorizing only workflow-run refuses delegation-task at authorization.
        TrustSnapshot workflowOnlyTrust = TrustSnapshot.newBuilder()
                .addIssuers(trust().getIssuers(0).toBuilder()
                        .clearSubjectKinds()
                        .addSubjectKinds(WorkRecords.SUBJECT_KIND_WORKFLOW_RUN))
                .build();
        ExternalVerifier.Result authResult =
                ExternalVerifier.verify(validRecord, workflowOnlyTrust.toByteArray());
        assertThat(authResult.verified()).isFalse();
        assertThat(authResult.refusal().id())
                .isEqualTo(ExternalVerifier.CHECK_ISSUER_AUTHORIZED);

        // 5. Tampered transcript artifact bytes refused at artifact-rehash.
        byte[] tamperedTranscript = validTranscript.clone();
        tamperedTranscript[tamperedTranscript.length - 1] ^= 0x01;
        Map<String, byte[]> badArtifacts = new LinkedHashMap<>(validArtifacts);
        badArtifacts.put(WorkRecords.sha256Hex(validTranscript), tamperedTranscript);
        ExternalVerifier.Result rehashResult =
                ExternalVerifier.verify(validRecord, trustBytes, badArtifacts);
        assertThat(rehashResult.verified()).isFalse();
        assertThat(rehashResult.refusal().id())
                .isEqualTo(ExternalVerifier.CHECK_ARTIFACT_REHASH);
    }

    @Test
    void internalDisclosureKeepsLaterSessionOnMilestonesAfterDroppedProgress() {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        TaskSpec taskSpec = spec("Keep the winning session on remaining milestones");

        try (var coordinatorA = coordinator(repository, T0);
             var bridgeA = new DelegationBridge(coordinatorA)) {
            bridgeA.registerWorker(hello(WORKER_A, "kimi-k2", "2026.08"));
            bridgeA.offer(WORKER_A, TASK_ID, taskSpec, Duration.ofMinutes(10), null);
            bridgeA.accept(WORKER_A, TASK_ID, 1);
            bridgeA.progress(WORKER_A, TASK_ID, 1, "still on the first session");
        }
        try (var cancelling = coordinator(repository, T0.plusSeconds(30))) {
            cancelling.cancel(TASK_ID, "move the task to a new session");
        }
        try (var recovered = coordinator(repository, T0.plusSeconds(60));
             var bridgeB = new DelegationBridge(recovered)) {
            bridgeB.registerWorker(hello(WORKER_B, "codex-pro", "2026.09"));
            bridgeB.offer(WORKER_B, TASK_ID, taskSpec, Duration.ofMinutes(15), null);
            bridgeB.accept(WORKER_B, TASK_ID, 2);
            bridgeB.submitCandidate(WORKER_B, TASK_ID, candidate(
                    2, 1, "attempt 2 candidate", WINNING_DIFF_BYTES, CHECK_LOG_BYTES));
            bridgeB.review(TASK_ID, 2, 1, CandidateReviewer.ReviewDecision.accept(
                    "accepted on the second session"));
        }

        Transcript transcript = repository.load().orElseThrow();
        DelegationRecordProjector.Issuance issuance = new DelegationRecordProjector.Issuance(
                "record-" + TASK_ID, ISSUER, KEY_ID,
                DelegationRecordProjector.deterministicIssuedAt(transcript, TASK_ID), "");
        DelegationRecordProjector.Projection full = DelegationRecordProjector.projectDetailed(
                transcript, TASK_ID, issuance);
        String sourceDigest = WorkRecords.sha256Hex(full.manifest().toByteArray());
        DelegationRecordProjector.Projection disclosed = DelegationRecordProjector.disclose(
                transcript, TASK_ID, issuance, List.of("internal"), sourceDigest);

        assertThat(step(disclosed.manifest(), "offer-attempt-2").getMethod())
                .isEqualTo(step(full.manifest(), "offer-attempt-2").getMethod())
                .contains(";session=");
        assertThat(step(disclosed.manifest(), "accept-attempt-2").getMethod())
                .isEqualTo(step(full.manifest(), "accept-attempt-2").getMethod())
                .contains(";session=");
        assertThat(step(disclosed.manifest(), "accept-attempt-2").getMethod())
                .isNotEqualTo(step(full.manifest(), "accept-attempt-1").getMethod());
    }

    private static RecordStep step(WorkRecord manifest, String name) {
        return manifest.getStepsList().stream()
                .filter(candidate -> candidate.getName().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("missing step " + name));
    }

    private static Transcript completedTranscript(Instant at) {
        InMemoryTranscriptRepository repository = new InMemoryTranscriptRepository();
        try (var coordinator = coordinator(repository, at);
             var bridge = new DelegationBridge(coordinator)) {
            driveSimpleAcceptedTask(bridge);
        }
        return repository.load().orElseThrow();
    }

    private static void driveSimpleAcceptedTask(DelegationBridge bridge) {
        TaskSpec taskSpec = spec("Verify deterministic transcript receipt");
        bridge.registerWorker(hello(WORKER_A, "kimi-k2", "2026.08"));
        bridge.offer(WORKER_A, TASK_ID, taskSpec, Duration.ofMinutes(10), null);
        bridge.accept(WORKER_A, TASK_ID, 1);
        bridge.submitCandidate(WORKER_A, TASK_ID, candidate(
                1, 1, "implemented receipt projection", WINNING_DIFF_BYTES, CHECK_LOG_BYTES));
        bridge.review(TASK_ID, 1, 1, CandidateReviewer.ReviewDecision.accept(
                "all checks green and offline verifier agrees"));
    }

    private static InProcessDelegationCoordinator coordinator(TranscriptRepository repository,
                                                              Instant instant) {
        return new InProcessDelegationCoordinator(
                AdmissionPolicy.allowAll(),
                CandidateReviewer.manual(),
                Clock.fixed(instant, ZoneOffset.UTC),
                repository);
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

    private static WorkerHello hello(String workerId, String model, String modelVersion) {
        return WorkerHello.newBuilder()
                .setWorkerId(workerId)
                .setProtocolVersion(1)
                .setProvider("scripted")
                .setModel(model)
                .setModelVersion(modelVersion)
                .addCapabilities(WorkerCapability.newBuilder().setName("java-build"))
                .build();
    }

    private static TaskSpec spec(String objective) {
        return TaskSpec.newBuilder()
                .setObjective(objective)
                .addAllowedScope("transform/delegation/**")
                .addRequiredChecks(AcceptanceCheck.newBuilder()
                        .setName("unit-tests")
                        .setDescription("all receipt tests pass"))
                .build();
    }

    private static CompletionCandidate candidate(int attempt, int revision, String summary,
                                                 byte[] diffBytes, byte[] checkLogBytes) {
        CheckEvidence.Builder check = CheckEvidence.newBuilder()
                .setCheckName("unit-tests")
                .setVerdict(CheckVerdict.CHECK_VERDICT_PASSED)
                .setDetail("suite green")
                .setRanAt(Timestamp.newBuilder().setSeconds(T0.getEpochSecond()));
        if (checkLogBytes != null) {
            check.addArtifacts(artifactRef(checkLogBytes, "text/plain"));
        }
        return CompletionCandidate.newBuilder()
                .setAttempt(attempt)
                .setRevision(revision)
                .setSummary(summary)
                .addEvidence(check)
                .addCommits(CommitReference.newBuilder()
                        .setRepository("protomolt")
                        .setCommit("0123456789abcdef0123456789abcdef01234567")
                        .setSubject("project delegation transcripts"))
                .addArtifacts(artifactRef(diffBytes, "text/x-diff"))
                .build();
    }

    private static ArtifactReference artifactRef(byte[] content, String mediaType) {
        return ArtifactReference.newBuilder()
                .setSha256(WorkRecords.sha256Hex(content))
                .setMediaType(mediaType)
                .setSizeBytes(content.length)
                .build();
    }
}
