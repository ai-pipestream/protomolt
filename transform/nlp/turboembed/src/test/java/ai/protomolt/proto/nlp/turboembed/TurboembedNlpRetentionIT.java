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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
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

            // Reopen after restart: BOTH op-1 and op-2 are preserved independently
            FileNlpEnvelopeStore reopened = new FileNlpEnvelopeStore(storeDir);
            assertThat(reopened.listByAddressAndRevision(DOC_ADDRESS, 1L, "parse-shared"))
                    .extracting(e -> e.getReceipt().getOperationKey())
                    .containsExactly("op-1", "op-2");
            assertThat(reopened.findByOperationKey("op-1"))
                    .isPresent()
                    .get()
                    .extracting(e -> e.getModels(0).getBundleId())
                    .isEqualTo("model-a");
            assertThat(reopened.findByOperationKey("op-2"))
                    .isPresent()
                    .get()
                    .extracting(e -> e.getModels(0).getBundleId())
                    .isEqualTo("model-b");

            // Inject commit failure on a fresh store by making records/ read-only
            Path failStoreDir = tempDir.resolve("fail-atomic-store");
            FileNlpEnvelopeStore failStore = new FileNlpEnvelopeStore(failStoreDir);
            NlpEnvelopeRetentionService failService =
                    new NlpEnvelopeRetentionService(failStore, repoLookup);
            Path recordsDir = failStoreDir.resolve("records");
            Files.setPosixFilePermissions(recordsDir, PosixFilePermissions.fromString("r-xr-xr-x"));
            try {
                assertThatThrownBy(() -> failService.retain(op1))
                        .isInstanceOf(NlpRetentionException.class)
                        .extracting(e -> ((NlpRetentionException) e).code())
                        .isEqualTo(NlpRetentionException.Code.STORAGE_FAILURE);
            } finally {
                Files.setPosixFilePermissions(recordsDir, PosixFilePermissions.fromString("rwxr-xr-x"));
            }

            // Reopen after failed commit: ZERO partial or unindexed envelopes and ZERO leftover temp files
            FileNlpEnvelopeStore afterFailure = new FileNlpEnvelopeStore(failStoreDir);
            assertThat(afterFailure.listByAddress(DOC_ADDRESS)).isEmpty();
            assertThat(afterFailure.findByOperationKey("op-1")).isEmpty();
            try (Stream<Path> files = Files.list(recordsDir)) {
                assertThat(files.toList()).isEmpty();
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

            // Reusing same operation_key against a different address/revision fails closed
            RetainedNlpEnvelope otherAccountRetry = env.toBuilder()
                    .setInputBinding(env.getInputBinding().toBuilder()
                            .setDocumentAddress(otherAccount)
                            .setParseArtifactDigest(ByteString.copyFrom(otherDigest)))
                    .build();
            assertThatThrownBy(() -> restarted.retain(otherAccountRetry))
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
