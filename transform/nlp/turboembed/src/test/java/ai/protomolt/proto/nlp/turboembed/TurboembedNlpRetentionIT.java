package ai.protomolt.proto.nlp.turboembed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.nlp.v1.NlpAnnotationRecord;
import ai.protomolt.proto.nlp.v1.NlpArtifactKind;
import ai.protomolt.proto.nlp.v1.NlpDisclosureMode;
import ai.protomolt.proto.nlp.v1.NlpEditChain;
import ai.protomolt.proto.nlp.v1.NlpEditRun;
import ai.protomolt.proto.nlp.v1.NlpInputBinding;
import ai.protomolt.proto.nlp.v1.NlpLayerProvenance;
import ai.protomolt.proto.nlp.v1.NlpLayerReceipt;
import ai.protomolt.proto.nlp.v1.NlpModelProvenance;
import ai.protomolt.proto.nlp.v1.NlpProcessingReceipt;
import ai.protomolt.proto.nlp.v1.NlpProcessingStatus;
import ai.protomolt.proto.nlp.v1.NlpResultIdentity;
import ai.protomolt.proto.nlp.v1.NlpScopedRef;
import ai.protomolt.proto.nlp.v1.NlpSpanFragment;
import ai.protomolt.proto.nlp.v1.NlpSpanOutcome;
import ai.protomolt.proto.nlp.v1.NlpViewChain;
import ai.protomolt.proto.nlp.v1.PiiDisclosureDecision;
import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import ai.protomolt.proto.nlp.v1.TgrfDigestVerification;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.repo.v1.NodeAddress;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TurboembedNlpRetentionIT {

    private static final NodeAddress DOC_ADDRESS = NodeAddress.newBuilder()
            .setAccountId("acct-nlp")
            .setGraphId("intake:acct-nlp")
            .setGraphAddressId("ds-legal")
            .setDocId("doc-contract-42")
            .build();

    @TempDir
    Path tempDir;

    @Test
    void retainsWithRealRepositoryLookupAcrossRestartAndReadsHistoricalRevisionAfterNewerRevision()
            throws Exception {
        String rev1Text = "\uD83D\uDE80 \uFB01le e\u0301";
        String rev2Text = "Completely rewritten revision 2 document";

        try (InProcessDocumentRepository repo = new InProcessDocumentRepository()) {
            byte[] rev1ParseDigest = repo.putRevision(DOC_ADDRESS, 1L, "parse-r1", rev1Text);
            byte[] rev2ParseDigest = repo.putRevision(DOC_ADDRESS, 2L, "parse-r2", rev2Text);
            RepositoryParseArtifactLookup repoLookup = repo.lookup();

            FileNlpEnvelopeStore initialStore = new FileNlpEnvelopeStore(tempDir.resolve("store"));
            NlpEnvelopeRetentionService retention =
                    new NlpEnvelopeRetentionService(initialStore, repoLookup);

            RetainedNlpEnvelope rev1Envelope = buildEnvelope(
                    1L, "parse-r1", rev1ParseDigest, rev1Text, "op-rev-1", "attempt-1",
                    "model-v1", "cfg-v1", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 1,
                    NlpEditChain.newBuilder()
                            .setMappingSchemaVersion(1)
                            .addViews(NlpViewChain.newBuilder().setViewId(0).setTextLen(14))
                            .addViews(NlpViewChain.newBuilder()
                                    .setViewId(1)
                                    .setInstance("nfkc")
                                    .setParentViewId(0)
                                    .setTextLen(13)
                                    .setEditCount(1)
                                    .addEdits(NlpEditRun.newBuilder()
                                            .setParentStart(5).setParentWidth(3)
                                            .setChildStart(5).setChildWidth(2)
                                            .setCount(1)))
                            .build(),
                    List.of(NlpAnnotationRecord.newBuilder()
                            .setLayer("turbo:pii")
                            .setIndex(0)
                            .setNativeViewId(1)
                            .setCategory("PERSON_REF")
                            .addSpans(NlpSpanFragment.newBuilder()
                                    .setStart(5).setEnd(7)
                                    .setOutcome(NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT)
                                    .setUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE))
                            .setScopedRef(NlpScopedRef.newBuilder()
                                    .setLayer("turbo:pii").setIndex(0).setViewInstance("nfkc"))
                            .build()));

            retention.retain(rev1Envelope);
            NlpEnvelopeRetentionService.requirePublishableComplete(rev1Envelope);

            // Retain revision 2 with a newer model v2
            RetainedNlpEnvelope rev2Envelope = buildEnvelope(
                    2L, "parse-r2", rev2ParseDigest, rev2Text, "op-rev-2", "attempt-2",
                    "model-v2", "cfg-v2", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0,
                    NlpEditChain.newBuilder()
                            .setMappingSchemaVersion(1)
                            .addViews(NlpViewChain.newBuilder()
                                    .setViewId(0)
                                    .setTextLen(rev2Text.getBytes(StandardCharsets.UTF_8).length))
                            .build(),
                    List.of());
            retention.retain(rev2Envelope);
            assertThat(NlpEnvelopeRetentionService.isVerifiedZeroFindings(rev2Envelope)).isTrue();

            // Restart store and read historical rev 1 after rev 2 exists
            FileNlpEnvelopeStore restartedStore = new FileNlpEnvelopeStore(tempDir.resolve("store"));
            assertThat(restartedStore.listByAddress(DOC_ADDRESS)).hasSize(2);
            HistoricalNlpEnvelopeReader reader =
                    new HistoricalNlpEnvelopeReader(restartedStore, repoLookup);

            HistoricalNlpEnvelopeReader.HistoricalReadResult readRev1 = reader.readHistorical(
                    DOC_ADDRESS, 1L, "parse-r1", 0, rev1Text, OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT);
            assertThat(readRev1.envelope().getModels(0).getBundleId()).isEqualTo("model-v1");
            assertThat(readRev1.projectedAnnotations()).hasSize(1);
            NlpSpanFragment span = readRev1.projectedAnnotations().get(0).projectedSpans().get(0);
            assertThat(span.getStart()).isEqualTo(3);
            assertThat(span.getEnd()).isEqualTo(4);
            assertThat(span.getOutcome()).isEqualTo(NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT);

            // Substituted target view text fails closed
            assertThatThrownBy(() -> reader.readHistorical(
                    DOC_ADDRESS, 1L, "parse-r1", 0, "12345678901234", OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);
        }
    }

    @Test
    void rejectsMissingOrTamperedRepositoryArtifactsAtRetainAndHistoricalReadTime() throws Exception {
        String rev1Text = "Authoritative repository body";
        try (InProcessDocumentRepository repo = new InProcessDocumentRepository()) {
            byte[] rev1ParseDigest = repo.putRevision(DOC_ADDRESS, 1L, "parse-r1", rev1Text);
            RepositoryParseArtifactLookup repoLookup = repo.lookup();
            FileNlpEnvelopeStore store = new FileNlpEnvelopeStore(tempDir.resolve("tamper-store"));
            NlpEnvelopeRetentionService retention = new NlpEnvelopeRetentionService(store, repoLookup);

            NlpEditChain chain = NlpEditChain.newBuilder()
                    .setMappingSchemaVersion(1)
                    .addViews(NlpViewChain.newBuilder()
                            .setViewId(0)
                            .setTextLen(rev1Text.getBytes(StandardCharsets.UTF_8).length))
                    .build();
            RetainedNlpEnvelope valid = buildEnvelope(
                    1L, "parse-r1", rev1ParseDigest, rev1Text, "op-valid", "attempt-1",
                    "model-v1", "cfg-v1", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0,
                    chain, List.of());

            // Missing revision fails closed at retain time
            RetainedNlpEnvelope missingRev = valid.toBuilder()
                    .setInputBinding(valid.getInputBinding().toBuilder().setDocumentRevision(99L))
                    .setReceipt(valid.getReceipt().toBuilder().setOperationKey("op-missing-rev"))
                    .build();
            assertThatThrownBy(() -> retention.retain(missingRev))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.UNVERIFIED_PROVENANCE);

            // Substituted source text digest fails closed at retain time
            RetainedNlpEnvelope wrongSource = valid.toBuilder()
                    .setInputBinding(valid.getInputBinding().toBuilder()
                            .setSourceTextBinding(SourceTextBinding.newBuilder()
                                    .setResolvedTextSha256(HexAndDigestSupport.toLowerHex(
                                            HexAndDigestSupport.sha256Utf8("substituted")))
                                    .setUtf8Length(11)))
                    .setReceipt(valid.getReceipt().toBuilder().setOperationKey("op-wrong-src"))
                    .build();
            assertThatThrownBy(() -> retention.retain(wrongSource))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);

            retention.retain(valid);
            HistoricalNlpEnvelopeReader reader = new HistoricalNlpEnvelopeReader(store, repoLookup);

            // Tampered repository body fails closed on historical read
            repo.overwriteBodyPreservingParseResult(DOC_ADDRESS, 1L, "tampered historical text");
            assertThatThrownBy(() -> reader.readHistorical(
                    DOC_ADDRESS, 1L, "parse-r1", 0, null, OffsetUnit.OFFSET_UNIT_UTF8_BYTE))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);

            // Removed historical revision fails explicitly
            repo.removeRevision(DOC_ADDRESS, 1L);
            assertThatThrownBy(() -> reader.readHistorical(
                    DOC_ADDRESS, 1L, "parse-r1", 0, null, OffsetUnit.OFFSET_UNIT_UTF8_BYTE))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.HISTORICAL_ARTIFACT_UNAVAILABLE);

            // Unsupported reader_contract_version fails explicitly
            HistoricalNlpEnvelopeReader oldReader =
                    new HistoricalNlpEnvelopeReader(store, repoLookup, 0);
            assertThatThrownBy(() -> oldReader.readHistorical(
                    DOC_ADDRESS, 1L, "parse-r1", 0, rev1Text, OffsetUnit.OFFSET_UNIT_UTF8_BYTE))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.UNSUPPORTED_READER_VERSION);
        }
    }

    @Test
    void preservesMultipleDistinctOperationsOnSameParseRevisionAndLeavesZeroPartialStateOnCommitFailure()
            throws Exception {
        String text = "Shared parse revision document";
        try (InProcessDocumentRepository repo = new InProcessDocumentRepository()) {
            byte[] parseDigest = repo.putRevision(DOC_ADDRESS, 1L, "parse-shared", text);
            RepositoryParseArtifactLookup repoLookup = repo.lookup();
            Path storeDir = tempDir.resolve("multi-op-store");
            NlpEnvelopeRetentionService service =
                    new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(storeDir), repoLookup);

            NlpEditChain chain = NlpEditChain.newBuilder()
                    .setMappingSchemaVersion(1)
                    .addViews(NlpViewChain.newBuilder()
                            .setViewId(0)
                            .setTextLen(text.getBytes(StandardCharsets.UTF_8).length))
                    .build();

            RetainedNlpEnvelope op1 = buildEnvelope(
                    1L, "parse-shared", parseDigest, text, "op-1", "attempt-1",
                    "model-a", "cfg-a", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0,
                    chain, List.of());
            RetainedNlpEnvelope op2 = buildEnvelope(
                    1L, "parse-shared", parseDigest, text, "op-2", "attempt-2",
                    "model-b", "cfg-b", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0,
                    chain, List.of());

            service.retain(op1);
            service.retain(op2);

            FileNlpEnvelopeStore reopened = new FileNlpEnvelopeStore(storeDir);
            assertThat(reopened.listByAddressAndRevision(DOC_ADDRESS, 1L, "parse-shared"))
                    .containsExactly(op1, op2);
            var restarted = new NlpEnvelopeRetentionService(reopened, repoLookup);
            var retry = op1.toBuilder()
                    .setReceipt(op1.getReceipt().toBuilder().setAttemptId("attempt-3"))
                    .build();
            assertThat(restarted.retain(retry)).isEqualTo(op1);

            // A replay must leave both original receipts and their model outputs intact on disk.
            var verified = new FileNlpEnvelopeStore(storeDir);
            assertThat(verified.listByAddressAndRevision(DOC_ADDRESS, 1L, "parse-shared"))
                    .containsExactly(op1, op2);
            assertThat(verified.findByOperationKey(DOC_ADDRESS, "op-1")).contains(op1);
            assertThat(verified.findByOperationKey(DOC_ADDRESS, "op-2")).contains(op2);

            // Without an operation key the shared revision is ambiguous: refused, not
            // answered with whichever operation sorts first.
            HistoricalNlpEnvelopeReader reader = new HistoricalNlpEnvelopeReader(verified, repoLookup);
            assertThatThrownBy(() -> reader.readHistorical(
                    DOC_ADDRESS, 1L, "parse-shared", 0, text, OffsetUnit.OFFSET_UNIT_UTF8_BYTE))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.AMBIGUOUS_ENVELOPE);
            assertThat(reader.readHistorical(
                            DOC_ADDRESS, 1L, "parse-shared", "op-2", 0, text, OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                    .envelope().getModels(0).getBundleId())
                    .isEqualTo("model-b");

            // Inject a failure at each commit stage through the store's seam; permission
            // bits are not used because root ignores them. Before the rename nothing is
            // left; after it the complete record is in place but unacknowledged. Either
            // way no temp file remains and a retry recovers.
            for (DurableFileSupport.Stage stage : DurableFileSupport.Stage.values()) {
                Path failStoreDir = tempDir.resolve("fail-" + stage);
                AtomicBoolean armed = new AtomicBoolean(false);
                FileNlpEnvelopeStore failStore = new FileNlpEnvelopeStore(failStoreDir, at -> {
                    if (armed.get() && at == stage) {
                        throw new IOException("injected failure at " + at);
                    }
                });
                NlpEnvelopeRetentionService failService =
                        new NlpEnvelopeRetentionService(failStore, repoLookup);
                armed.set(true);
                assertThatThrownBy(() -> failService.retain(op1))
                        .as(stage.name())
                        .isInstanceOf(NlpRetentionException.class)
                        .extracting(e -> ((NlpRetentionException) e).code())
                        .isEqualTo(NlpRetentionException.Code.STORAGE_FAILURE);
                try (Stream<Path> files = Files.walk(failStoreDir)) {
                    assertThat(files.filter(f -> f.getFileName().toString().endsWith(".tmp")).toList())
                            .as(stage.name())
                            .isEmpty();
                }
                FileNlpEnvelopeStore afterFailure = new FileNlpEnvelopeStore(failStoreDir);
                if (stage == DurableFileSupport.Stage.MOVED) {
                    assertThat(afterFailure.findByOperationKey(DOC_ADDRESS, "op-1")).contains(op1);
                } else {
                    assertThat(afterFailure.listByAddress(DOC_ADDRESS)).as(stage.name()).isEmpty();
                    assertThat(afterFailure.findByOperationKey(DOC_ADDRESS, "op-1")).as(stage.name()).isEmpty();
                }
                armed.set(false);
                assertThat(failService.retain(op1)).isEqualTo(op1);
                assertThat(new FileNlpEnvelopeStore(failStoreDir).listByAddress(DOC_ADDRESS))
                        .as(stage.name())
                        .containsExactly(op1);
            }

            // A crash between createTempFile and the rename leaves a temp file with
            // envelope bytes; the next open removes it.
            Path crashDir = tempDir.resolve("fail-" + DurableFileSupport.Stage.MOVED)
                    .resolve("records");
            Path stale;
            try (Stream<Path> dirs = Files.walk(crashDir, 2)) {
                Path envelopeDir = dirs.filter(Files::isDirectory)
                        .filter(d -> crashDir.relativize(d).getNameCount() == 2)
                        .findFirst().orElseThrow();
                stale = Files.writeString(envelopeDir.resolve(".env-crashed.tmp"), "partial TGRF bytes");
            }
            new FileNlpEnvelopeStore(crashDir.getParent());
            assertThat(stale).doesNotExist();
        }
    }

    @Test
    void lookupsReadOnlyTheirOwnAddressSoACorruptOrLargeRecordElsewhereDoesNotBreakThem()
            throws Exception {
        String text = "Small lookup document";
        NodeAddress otherAccount = DOC_ADDRESS.toBuilder().setAccountId("acct-other").build();
        NodeAddress thirdDoc = DOC_ADDRESS.toBuilder().setDocId("doc-large").build();
        try (InProcessDocumentRepository repo = new InProcessDocumentRepository()) {
            byte[] digest = repo.putRevision(DOC_ADDRESS, 1L, "parse-small", text);
            byte[] otherDigest = repo.putRevision(otherAccount, 1L, "parse-small", text);
            byte[] largeDigest = repo.putRevision(thirdDoc, 1L, "parse-small", text);
            Path storeDir = tempDir.resolve("isolation-store");
            NlpEnvelopeRetentionService service =
                    new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(storeDir), repo.lookup());
            NlpEditChain chain = NlpEditChain.newBuilder()
                    .setMappingSchemaVersion(1)
                    .addViews(NlpViewChain.newBuilder()
                            .setViewId(0)
                            .setTextLen(text.getBytes(StandardCharsets.UTF_8).length))
                    .build();
            RetainedNlpEnvelope small = buildEnvelope(
                    1L, "parse-small", digest, text, "op-small", "attempt-1",
                    "model-a", "cfg-a", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0,
                    chain, List.of());
            RetainedNlpEnvelope other = rebind(buildEnvelope(
                    1L, "parse-small", otherDigest, text, "op-other", "attempt-1",
                    "model-a", "cfg-a", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0,
                    chain, List.of()), otherAccount);
            byte[] graph = new byte[16 * 1024 * 1024];
            TgrfDigestVerification largeEvidence = TgrfDigestVerifier.verifyBytes(
                    NlpArtifactKind.NLP_ARTIFACT_KIND_FULL_TGRF, 1, graph);
            RetainedNlpEnvelope base = rebind(buildEnvelope(
                    1L, "parse-small", largeDigest, text, "op-large", "attempt-1",
                    "model-a", "cfg-a", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0,
                    chain, List.of()), thirdDoc);
            RetainedNlpEnvelope large = base.toBuilder()
                    .setTgrfBytes(ByteString.copyFrom(graph))
                    .setResultIdentity(base.getResultIdentity().toBuilder()
                            .setTgrfVerification(largeEvidence)
                            .setResultId(HexAndDigestSupport.toLowerHex(
                                    largeEvidence.getContentDigest().toByteArray())))
                    .build();
            service.retain(small);
            service.retain(other);
            service.retain(large);

            // Truncate the other account's record: a partial copy or a disk error.
            Path otherRecord;
            try (Stream<Path> files = Files.walk(storeDir.resolve("records"))) {
                otherRecord = files.filter(f -> f.getFileName().toString().equals(
                                HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("op-other")) + ".rec"))
                        .findFirst().orElseThrow();
            }
            try (var channel = Files.newByteChannel(otherRecord, java.nio.file.StandardOpenOption.WRITE)) {
                channel.truncate(Files.size(otherRecord) / 2);
            }

            FileNlpEnvelopeStore reopened = new FileNlpEnvelopeStore(storeDir);
            assertThat(reopened.findByAddressAndRevision(DOC_ADDRESS, 1L, "parse-small")).contains(small);
            assertThat(reopened.findByOperationKey(DOC_ADDRESS, "op-small")).contains(small);
            assertThat(reopened.listByAddress(DOC_ADDRESS)).containsExactly(small);
            assertThat(new HistoricalNlpEnvelopeReader(reopened, repo.lookup())
                    .readHistorical(DOC_ADDRESS, 1L, "parse-small", 0, text, OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                    .envelope()).isEqualTo(small);
            // The corrupt record still fails loudly where it is actually read.
            assertThatThrownBy(() -> reopened.findByOperationKey(otherAccount, "op-other"))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.STORAGE_FAILURE);
            assertThatThrownBy(() -> reopened.listByAddress(otherAccount))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.STORAGE_FAILURE);
        }
    }

    @Test
    void aNonTerminalCheckpointSettlesIntoItsTerminalResultOnceAndOtherDifferencesConflict()
            throws Exception {
        String text = "Checkpointed stream document";
        try (InProcessDocumentRepository repo = new InProcessDocumentRepository()) {
            byte[] digest = repo.putRevision(DOC_ADDRESS, 1L, "parse-ckpt", text);
            Path storeDir = tempDir.resolve("checkpoint-store");
            NlpEnvelopeRetentionService service =
                    new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(storeDir), repo.lookup());
            NlpEditChain chain = NlpEditChain.newBuilder()
                    .setMappingSchemaVersion(1)
                    .addViews(NlpViewChain.newBuilder()
                            .setViewId(0)
                            .setTextLen(text.getBytes(StandardCharsets.UTF_8).length))
                    .build();
            RetainedNlpEnvelope partial = buildEnvelope(
                    1L, "parse-ckpt", digest, text, "op-1", "attempt-1",
                    "model-a", "cfg-a", NlpProcessingStatus.NLP_PROCESSING_STATUS_PARTIAL, false, 0,
                    chain, List.of());
            RetainedNlpEnvelope complete = buildEnvelope(
                    1L, "parse-ckpt", digest, text, "op-1", "attempt-2",
                    "model-a", "cfg-a", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0,
                    chain, List.of());

            assertThat(service.retain(partial)).isEqualTo(partial);
            // The retry under the same key with the terminal result replaces the checkpoint.
            assertThat(service.retain(complete)).isEqualTo(complete);
            FileNlpEnvelopeStore reopened = new FileNlpEnvelopeStore(storeDir);
            RetainedNlpEnvelope stored = reopened.findByOperationKey(DOC_ADDRESS, "op-1").orElseThrow();
            assertThat(stored).isEqualTo(complete);
            assertThat(NlpEnvelopeRetentionService.canPublishAsComplete(stored)).isTrue();

            // A replay of the same result under a new attempt id is idempotent.
            RetainedNlpEnvelope replay = complete.toBuilder()
                    .setReceipt(complete.getReceipt().toBuilder().setAttemptId("attempt-3"))
                    .build();
            assertThat(service.retain(replay)).isEqualTo(complete);

            // The settled result is never replaced: neither by the old checkpoint nor by
            // a different terminal result. Both are refused, not dropped silently.
            RetainedNlpEnvelope failed = buildEnvelope(
                    1L, "parse-ckpt", digest, text, "op-1", "attempt-4",
                    "model-a", "cfg-a", NlpProcessingStatus.NLP_PROCESSING_STATUS_FAILED, true, 0,
                    chain, List.of());
            for (RetainedNlpEnvelope later : List.of(partial, failed)) {
                assertThatThrownBy(() -> service.retain(later))
                        .isInstanceOf(NlpRetentionException.class)
                        .extracting(e -> ((NlpRetentionException) e).code())
                        .isEqualTo(NlpRetentionException.Code.OPERATION_KEY_CONFLICT);
            }
            assertThat(new FileNlpEnvelopeStore(storeDir).findByOperationKey(DOC_ADDRESS, "op-1"))
                    .contains(complete);
        }
    }

    @Test
    void separateProcessesRacingOneKeyKeepExactlyTheAcknowledgedPayload() throws Exception {
        List<Process> writers = new ArrayList<>();
        try {
            for (int id = 0; id < 4; id++) {
                writers.add(new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx128m", "-cp", System.getProperty("protomolt.test.runtimeClasspath"),
                        Writer.class.getName(), tempDir.toString(), Integer.toString(id))
                        .inheritIO().start());
            }
            for (int id = 0; id < writers.size(); id++) {
                awaitMarker(tempDir.resolve("ready-" + id));
            }
            Files.createFile(tempDir.resolve("start"));

            // The first writer has flushed its temporary file but has not renamed it.
            // Probe from a different JVM so an in-process lock cannot satisfy this check.
            awaitMarker(tempDir.resolve("committing"));
            try (var channel = FileChannel.open(tempDir.resolve("store/.store.lock"), StandardOpenOption.WRITE);
                 var lock = channel.tryLock()) {
                assertThat(lock).as("writer holds the operation lock through commit").isNull();
            }
            Files.createFile(tempDir.resolve("resume"));
            for (Process writer : writers) {
                assertThat(writer.waitFor(30, TimeUnit.SECONDS)).isTrue();
                assertThat(writer.exitValue()).isZero();
            }
        } finally {
            for (Process writer : writers) {
                if (writer.isAlive()) writer.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        }

        var reopened = new FileNlpEnvelopeStore(tempDir.resolve("store"));
        var stored = reopened.findByOperationKey(DOC_ADDRESS, "op-race").orElseThrow();
        assertThat(reopened.listByAddress(DOC_ADDRESS)).containsExactly(stored);
        int acknowledgements = 0;
        try (var repo = new InProcessDocumentRepository()) {
            var service = new NlpEnvelopeRetentionService(reopened, repo.lookup());
            for (int id = 0; id < writers.size(); id++) {
                var input = writerEnvelope(repo, id);
                Path ack = tempDir.resolve("ack-" + id);
                if (Files.exists(ack)) {
                    acknowledgements++;
                    assertThat(RetainedNlpEnvelope.parseFrom(Files.readAllBytes(ack))).isEqualTo(input);
                    assertThat(input).isEqualTo(stored);
                    assertThat(service.retain(input)).isEqualTo(stored);
                } else {
                    assertThat(tempDir.resolve("conflict-" + id)).exists();
                    assertThatThrownBy(() -> service.retain(input))
                            .isInstanceOf(NlpRetentionException.class)
                            .extracting(e -> ((NlpRetentionException) e).code())
                            .isEqualTo(NlpRetentionException.Code.OPERATION_KEY_CONFLICT);
                }
            }
        }
        assertThat(acknowledgements).isOne();
        assertThat(reopened.listByAddress(DOC_ADDRESS)).containsExactly(stored);
    }

    static class Writer {
        public static void main(String[] args) throws Exception {
            Path dir = Path.of(args[0]);
            int id = Integer.parseInt(args[1]);
            try (var repo = new InProcessDocumentRepository()) {
                var input = writerEnvelope(repo, id);
                var store = new FileNlpEnvelopeStore(dir.resolve("store"), stage -> {
                    if (stage == DurableFileSupport.Stage.TEMP_WRITTEN) {
                        Files.writeString(dir.resolve("committing"), "");
                        awaitMarker(dir.resolve("resume"));
                    }
                });
                var service = new NlpEnvelopeRetentionService(store, repo.lookup());
                Files.createFile(dir.resolve("ready-" + id));
                awaitMarker(dir.resolve("start"));
                try {
                    Files.write(dir.resolve("ack-" + id), service.retain(input).toByteArray());
                } catch (NlpRetentionException ex) {
                    if (ex.code() != NlpRetentionException.Code.OPERATION_KEY_CONFLICT) throw ex;
                    Files.createFile(dir.resolve("conflict-" + id));
                }
            }
        }
    }

    private static RetainedNlpEnvelope writerEnvelope(InProcessDocumentRepository repo, int id) {
        String text = "Shared input";
        byte[] digest = repo.putRevision(DOC_ADDRESS, 1L, "parse", text);
        var chain = NlpEditChain.newBuilder().setMappingSchemaVersion(1)
                .addViews(NlpViewChain.newBuilder().setViewId(0).setTextLen(text.getBytes(StandardCharsets.UTF_8).length)).build();
        return buildEnvelope(1, "parse", digest, text, "op-race", "attempt-" + id,
                "model-" + id, "shared-config", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE,
                true, 0, chain, List.of());
    }

    private static void awaitMarker(Path marker) throws IOException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!Files.exists(marker)) {
            if (System.nanoTime() >= deadline) throw new IOException("Timed out waiting for " + marker);
            try {
                Thread.sleep(10);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted waiting for " + marker, interrupted);
            }
        }
    }

    @Test
    void enforcesIdempotencyAcrossCompetingStoreInstancesInterruptedStreamsAndSourceChanges()
            throws Exception {
        String text = "Concurrent document text";
        try (InProcessDocumentRepository repo = new InProcessDocumentRepository()) {
            byte[] parseDigest1 = repo.putRevision(DOC_ADDRESS, 1L, "parse-c1", text);
            NodeAddress otherAccount = DOC_ADDRESS.toBuilder().setAccountId("other").build();
            byte[] otherDigest = repo.putRevision(otherAccount, 1L, "parse-c1", text);
            RepositoryParseArtifactLookup repoLookup = repo.lookup();

            Path storeDir = tempDir.resolve("concurrent-store");
            NlpEnvelopeRetentionService serviceA =
                    new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(storeDir), repoLookup);
            NlpEnvelopeRetentionService serviceB =
                    new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(storeDir), repoLookup);

            NlpEditChain chain = NlpEditChain.newBuilder()
                    .setMappingSchemaVersion(1)
                    .addViews(NlpViewChain.newBuilder()
                            .setViewId(0)
                            .setTextLen(text.getBytes(StandardCharsets.UTF_8).length))
                    .build();
            RetainedNlpEnvelope env = buildEnvelope(
                    1L, "parse-c1", parseDigest1, text, "op-shared-key", "attempt-a",
                    "model-v1", "cfg-v1", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0,
                    chain, List.of());

            int threads = 8;
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch start = new CountDownLatch(1);
            try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
                List<Future<RetainedNlpEnvelope>> futures = new ArrayList<>();
                for (int i = 0; i < threads; i++) {
                    final int idx = i;
                    NlpEnvelopeRetentionService target = (i % 2 == 0) ? serviceA : serviceB;
                    Callable<RetainedNlpEnvelope> task = () -> {
                        RetainedNlpEnvelope attempt = env.toBuilder()
                                .setReceipt(env.getReceipt().toBuilder().setAttemptId("attempt-" + idx))
                                .build();
                        ready.countDown();
                        start.await();
                        return target.retain(attempt);
                    };
                    futures.add(pool.submit(task));
                }
                ready.await();
                start.countDown();
                String canonicalResultId = env.getResultIdentity().getResultId();
                for (Future<RetainedNlpEnvelope> f : futures) {
                    assertThat(f.get().getResultIdentity().getResultId()).isEqualTo(canonicalResultId);
                }
            }

            // Restart store and verify altered-intent retry is refused
            NlpEnvelopeRetentionService restarted =
                    new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(storeDir), repoLookup);
            RetainedNlpEnvelope alteredConfig = env.toBuilder()
                    .setReceipt(env.getReceipt().toBuilder()
                            .setAttemptId("attempt-altered")
                            .setProcessingConfigDigest(
                                    ByteString.copyFrom(HexAndDigestSupport.sha256Utf8("cfg-DIFFERENT"))))
                    .build();
            assertThatThrownBy(() -> restarted.retain(alteredConfig))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.OPERATION_KEY_CONFLICT);

            // Operation keys are scoped by address: another account using the same key
            // neither collides with this one nor learns that it exists.
            RetainedNlpEnvelope otherAccountSameKey = env.toBuilder()
                    .setInputBinding(env.getInputBinding().toBuilder()
                            .setDocumentAddress(otherAccount)
                            .setParseArtifactDigest(ByteString.copyFrom(otherDigest)))
                    .build();
            assertThat(restarted.retain(otherAccountSameKey)).isEqualTo(otherAccountSameKey);
            FileNlpEnvelopeStore scoped = new FileNlpEnvelopeStore(storeDir);
            assertThat(scoped.findByOperationKey(otherAccount, "op-shared-key")).contains(otherAccountSameKey);
            assertThat(scoped.findByOperationKey(DOC_ADDRESS, "op-shared-key").orElseThrow()
                    .getInputBinding().getDocumentAddress()).isEqualTo(DOC_ADDRESS);

            // Reusing the key on the same address for another revision fails closed.
            byte[] parseDigest2 = repo.putRevision(DOC_ADDRESS, 2L, "parse-c1", text);
            RetainedNlpEnvelope otherRevision = env.toBuilder()
                    .setInputBinding(env.getInputBinding().toBuilder()
                            .setDocumentRevision(2L)
                            .setParseArtifactDigest(ByteString.copyFrom(parseDigest2)))
                    .build();
            assertThatThrownBy(() -> restarted.retain(otherRevision))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.OPERATION_KEY_CONFLICT);
        }
    }

    @Test
    void handlesInterruptedStreamWithoutTerminalReceiptThroughProductionRetentionPath()
            throws Exception {
        String text = "Interrupted stream document text";
        try (InProcessDocumentRepository repo = new InProcessDocumentRepository()) {
            byte[] parseDigest = repo.putRevision(DOC_ADDRESS, 2L, "parse-c2", text);
            NlpEnvelopeRetentionService service = new NlpEnvelopeRetentionService(
                    new FileNlpEnvelopeStore(tempDir.resolve("interrupted-store")), repo.lookup());
            NlpEditChain chain = NlpEditChain.newBuilder()
                    .setMappingSchemaVersion(1)
                    .addViews(NlpViewChain.newBuilder()
                            .setViewId(0)
                            .setTextLen(text.getBytes(StandardCharsets.UTF_8).length))
                    .build();

            RetainedNlpEnvelope interruptedComplete = buildEnvelope(
                    2L, "parse-c2", parseDigest, text, "op-interrupted-complete", "attempt-ic",
                    "model-v1", "cfg-v1", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, false, 0,
                    chain, List.of());
            assertThatThrownBy(() -> service.retain(interruptedComplete))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.INCOMPLETE_RECEIPT);

            RetainedNlpEnvelope partial = buildEnvelope(
                    2L, "parse-c2", parseDigest, text, "op-partial", "attempt-p1",
                    "model-v1", "cfg-v1", NlpProcessingStatus.NLP_PROCESSING_STATUS_PARTIAL, false, 0,
                    chain, List.of());
            RetainedNlpEnvelope savedPartial = service.retain(partial);
            assertThat(NlpEnvelopeRetentionService.canPublishAsComplete(savedPartial)).isFalse();
            assertThat(NlpEnvelopeRetentionService.isVerifiedZeroFindings(savedPartial)).isFalse();
            assertThatThrownBy(() -> NlpEnvelopeRetentionService.requirePublishableComplete(savedPartial))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.INCOMPLETE_RECEIPT);
        }
    }

    @Test
    void embeddedSeparatorsCannotMoveBytesBetweenAddressFields() {
        NodeAddress first = DOC_ADDRESS.toBuilder().setGraphAddressId("a\0b").setDocId("c").build();
        NodeAddress second = DOC_ADDRESS.toBuilder().setGraphAddressId("a").setDocId("b\0c").build();
        assertThat(FileNlpEnvelopeStore.envelopeStorageKey(first, 1, "parse"))
                .isNotEqualTo(FileNlpEnvelopeStore.envelopeStorageKey(second, 1, "parse"));
    }

    private static RetainedNlpEnvelope rebind(RetainedNlpEnvelope envelope, NodeAddress address) {
        return envelope.toBuilder()
                .setInputBinding(envelope.getInputBinding().toBuilder().setDocumentAddress(address))
                .build();
    }

    private static RetainedNlpEnvelope buildEnvelope(
            long revision,
            String parseId,
            byte[] parseDigest,
            String sourceText,
            String opKey,
            String attemptId,
            String bundleId,
            String configName,
            NlpProcessingStatus status,
            boolean terminal,
            long itemCount,
            NlpEditChain chain,
            List<NlpAnnotationRecord> annotations) {
        byte[] textBytes = sourceText.getBytes(StandardCharsets.UTF_8);
        String textSha = HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256(textBytes));
        byte[] tgrf = ("TGRF:" + parseId + ":" + bundleId).getBytes(StandardCharsets.UTF_8);
        TgrfDigestVerification verification = TgrfDigestVerifier.verifyBytes(
                NlpArtifactKind.NLP_ARTIFACT_KIND_FULL_TGRF, 1, tgrf);
        String resultId = HexAndDigestSupport.toLowerHex(verification.getContentDigest().toByteArray());
        return RetainedNlpEnvelope.newBuilder()
                .setReaderContractVersion(NlpEnvelopeValidator.CURRENT_READER_CONTRACT_VERSION)
                .setInputBinding(NlpInputBinding.newBuilder()
                        .setDocumentAddress(DOC_ADDRESS)
                        .setDocumentRevision(revision)
                        .setParseArtifactId(parseId)
                        .setParseArtifactDigest(ByteString.copyFrom(parseDigest))
                        .setSourceTextBinding(SourceTextBinding.newBuilder()
                                .setResolvedTextSha256(textSha)
                                .setUtf8Length(textBytes.length))
                        .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE))
                .setResultIdentity(NlpResultIdentity.newBuilder()
                        .setResultId(resultId)
                        .setEnvelopeSchemaVersion(1)
                        .setTgrfVerification(verification))
                .setReceipt(NlpProcessingReceipt.newBuilder()
                        .setReceiptSchemaVersion(1)
                        .setOperationKey(opKey)
                        .setAttemptId(attemptId)
                        .setStatus(status)
                        .setTerminalReceiptReceived(terminal)
                        .setItemCount(itemCount)
                        .addLayers(NlpLayerReceipt.newBuilder()
                                .setLayer("turbo:pii")
                                .setStatus(status)
                                .setItemCount((int) itemCount))
                        .setProcessingConfigDigest(
                                ByteString.copyFrom(HexAndDigestSupport.sha256Utf8(configName))))
                .setEditChain(chain)
                .addModels(NlpModelProvenance.newBuilder()
                        .setModelRef("m0")
                        .setAnnotator("turbo-pii:pii")
                        .setVersion("1.0.0")
                        .setBundleId(bundleId)
                        .setBundleRevision("r1")
                        .setTokenizerId("tiktoken-v1")
                        .setNormalizerId("nfkc-v1"))
                .addLayerProvenance(NlpLayerProvenance.newBuilder()
                        .setLayer("turbo:pii")
                        .setModelRef("m0")
                        .setCodecSchema(1))
                .addAllAnnotations(annotations)
                .setDisclosure(PiiDisclosureDecision.newBuilder()
                        .setMode(NlpDisclosureMode.NLP_DISCLOSURE_MODE_FINDINGS_ONLY)
                        .addAllowedCategories("PERSON_REF"))
                .setTgrfBytes(ByteString.copyFrom(tgrf))
                .build();
    }
}
