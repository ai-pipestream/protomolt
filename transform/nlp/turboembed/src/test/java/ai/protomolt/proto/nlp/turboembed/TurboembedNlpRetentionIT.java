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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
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
    void retainsAcrossRestartAndReadsHistoricalRevisionLockedAfterNewerRevisionAndModelExist() {
        // Revision 1 text with emoji, combining mark, and ligature:
        // "🚀 ﬁle e\u0301" -> UTF-8: 🚀(4) + " "(1) + ﬁ(3) + "le "(3) + e\u0301(3) = 14 bytes
        String rev1Text = "\uD83D\uDE80 \uFB01le e\u0301";
        byte[] rev1ParseDigest = HexAndDigestSupport.sha256Utf8("parse-rev-1");
        String rev2Text = "Completely rewritten revision 2 document";
        byte[] rev2ParseDigest = HexAndDigestSupport.sha256Utf8("parse-rev-2");

        FileNlpEnvelopeStore initialStore = new FileNlpEnvelopeStore(tempDir.resolve("store"));
        NlpEnvelopeRetentionService retention = new NlpEnvelopeRetentionService(initialStore);

        // Retain revision 1 with model v1 and a normalized view 1 ("ﬁ" -> "fi")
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

        // Simulate process restart by opening a fresh store over the same directory
        FileNlpEnvelopeStore restartedStore = new FileNlpEnvelopeStore(tempDir.resolve("store"));
        assertThat(restartedStore.listByAddress(DOC_ADDRESS)).hasSize(2);

        Map<String, HistoricalNlpEnvelopeReader.HistoricalParseArtifact> artifacts = new ConcurrentHashMap<>();
        artifacts.put("1:parse-r1", new HistoricalNlpEnvelopeReader.HistoricalParseArtifact(
                "parse-r1", rev1ParseDigest, rev1Text));
        artifacts.put("2:parse-r2", new HistoricalNlpEnvelopeReader.HistoricalParseArtifact(
                "parse-r2", rev2ParseDigest, rev2Text));

        HistoricalNlpEnvelopeReader reader = new HistoricalNlpEnvelopeReader(
                restartedStore,
                (addr, rev, id) -> Optional.ofNullable(artifacts.get(rev + ":" + id)));

        // Read historical rev 1 projected back to source view 0 in UTF-16 code units:
        // "🚀 " is 3 UTF-16 code units (2 surrogate + 1 space); "ﬁ" is [3, 4) in UTF-16!
        HistoricalNlpEnvelopeReader.HistoricalReadResult readRev1 = reader.readHistorical(
                DOC_ADDRESS, 1L, "parse-r1", 0, rev1Text, OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT);
        assertThat(readRev1.envelope().getModels(0).getBundleId()).isEqualTo("model-v1");
        assertThat(readRev1.projectedAnnotations()).hasSize(1);
        NlpSpanFragment span = readRev1.projectedAnnotations().get(0).projectedSpans().get(0);
        assertThat(span.getStart()).isEqualTo(3);
        assertThat(span.getEnd()).isEqualTo(4);
        assertThat(span.getOutcome()).isEqualTo(NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT);

        assertThatThrownBy(() -> reader.readHistorical(
                DOC_ADDRESS, 1L, "parse-r1", 0, "12345678901234", OffsetUnit.OFFSET_UNIT_UTF16_CODE_UNIT))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);

        // Changed historical input must be refused fail-closed (never attach old detections)
        artifacts.put("1:parse-r1", new HistoricalNlpEnvelopeReader.HistoricalParseArtifact(
                "parse-r1", rev1ParseDigest, "tampered historical text"));
        assertThatThrownBy(() -> reader.readHistorical(
                DOC_ADDRESS, 1L, "parse-r1", 0, null, OffsetUnit.OFFSET_UNIT_UTF8_BYTE))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);

        // Missing historical parse artifact must fail explicitly (never rerun current model)
        artifacts.remove("1:parse-r1");
        assertThatThrownBy(() -> reader.readHistorical(
                DOC_ADDRESS, 1L, "parse-r1", 0, null, OffsetUnit.OFFSET_UNIT_UTF8_BYTE))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.HISTORICAL_ARTIFACT_UNAVAILABLE);

        // Unsupported reader_contract_version fails explicitly
        HistoricalNlpEnvelopeReader oldReader = new HistoricalNlpEnvelopeReader(
                restartedStore,
                (addr, rev, id) -> Optional.ofNullable(artifacts.get(rev + ":" + id)),
                0);
        assertThatThrownBy(() -> oldReader.readHistorical(
                DOC_ADDRESS, 2L, "parse-r2", 0, rev2Text, OffsetUnit.OFFSET_UNIT_UTF8_BYTE))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.UNSUPPORTED_READER_VERSION);
    }

    @Test
    void enforcesOperationKeyIdempotencyUnderConcurrencyAndRestartAndRefusesAlteredIntent()
            throws Exception {
        Path storeDir = tempDir.resolve("concurrent-store");
        FileNlpEnvelopeStore store = new FileNlpEnvelopeStore(storeDir);
        NlpEnvelopeRetentionService service = new NlpEnvelopeRetentionService(store);

        String text = "Concurrent document text";
        byte[] parseDigest = HexAndDigestSupport.sha256Utf8("parse-c1");
        RetainedNlpEnvelope env = buildEnvelope(
                1L, "parse-c1", parseDigest, text, "op-shared-key", "attempt-a",
                "model-v1", "cfg-v1", NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0,
                NlpEditChain.newBuilder()
                        .setMappingSchemaVersion(1)
                        .addViews(NlpViewChain.newBuilder()
                                .setViewId(0)
                                .setTextLen(text.getBytes(StandardCharsets.UTF_8).length))
                        .build(),
                List.of());

        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Future<RetainedNlpEnvelope>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                Callable<RetainedNlpEnvelope> task = () -> {
                    RetainedNlpEnvelope attempt = env.toBuilder()
                            .setReceipt(env.getReceipt().toBuilder().setAttemptId("attempt-" + idx))
                            .build();
                    ready.countDown();
                    start.await();
                    return service.retain(attempt);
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

        // Restart store and verify altered-intent retry with same operation_key is refused fail-closed
        NlpEnvelopeRetentionService restarted =
                new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(storeDir));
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

        // Interrupted stream retained as PARTIAL cannot be published as complete
        RetainedNlpEnvelope partial = buildEnvelope(
                2L, "parse-c2", HexAndDigestSupport.sha256Utf8("parse-c2"), text,
                "op-partial", "attempt-p1", "model-v1", "cfg-v1",
                NlpProcessingStatus.NLP_PROCESSING_STATUS_PARTIAL, false, 0,
                NlpEditChain.newBuilder()
                        .setMappingSchemaVersion(1)
                        .addViews(NlpViewChain.newBuilder()
                                .setViewId(0)
                                .setTextLen(text.getBytes(StandardCharsets.UTF_8).length))
                        .build(),
                List.of());
        RetainedNlpEnvelope savedPartial = restarted.retain(partial);
        assertThat(NlpEnvelopeRetentionService.canPublishAsComplete(savedPartial)).isFalse();
        assertThat(NlpEnvelopeRetentionService.isVerifiedZeroFindings(savedPartial)).isFalse();
        assertThatThrownBy(() -> NlpEnvelopeRetentionService.requirePublishableComplete(savedPartial))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.INCOMPLETE_RECEIPT);
    }

    @Test
    void retriesCannotChangeTheSourceEvenWhenAllDigestsMatch() {
        RetainedNlpEnvelope original = NlpEnvelopeValidatorAndDigestTest.sampleEnvelope(
                NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0);
        new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(tempDir)).retain(original);
        NlpEnvelopeRetentionService restarted = new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(tempDir));
        NlpInputBinding binding = original.getInputBinding();
        NodeAddress otherAccount = binding.getDocumentAddress().toBuilder().setAccountId("other").build();
        for (NlpInputBinding changed : List.of(
                binding.toBuilder().setDocumentAddress(otherAccount).build(),
                binding.toBuilder().setDocumentRevision(2).build(),
                binding.toBuilder().setParseArtifactId("other").build())) {
            RetainedNlpEnvelope retry = original.toBuilder().setInputBinding(changed).build();
            assertThatThrownBy(() -> restarted.retain(retry))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.OPERATION_KEY_CONFLICT);
        }
        assertThat(restarted.retain(original)).isEqualTo(original);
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
                        .setOffsetUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                        .setProvenanceVerified(true))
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
