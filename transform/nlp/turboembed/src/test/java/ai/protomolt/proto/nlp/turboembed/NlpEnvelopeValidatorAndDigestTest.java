package ai.protomolt.proto.nlp.turboembed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.nlp.v1.NlpAnnotationRecord;
import ai.protomolt.proto.nlp.v1.NlpArtifactKind;
import ai.protomolt.proto.nlp.v1.NlpDisclosureMode;
import ai.protomolt.proto.nlp.v1.NlpEditChain;
import ai.protomolt.proto.nlp.v1.NlpInputBinding;
import ai.protomolt.proto.nlp.v1.NlpLayerReceipt;
import ai.protomolt.proto.nlp.v1.NlpModelProvenance;
import ai.protomolt.proto.nlp.v1.NlpProcessingReceipt;
import ai.protomolt.proto.nlp.v1.NlpProcessingStatus;
import ai.protomolt.proto.nlp.v1.NlpResultIdentity;
import ai.protomolt.proto.nlp.v1.NlpSpanFragment;
import ai.protomolt.proto.nlp.v1.NlpSpanOutcome;
import ai.protomolt.proto.nlp.v1.NlpTruncationReason;
import ai.protomolt.proto.nlp.v1.NlpViewChain;
import ai.protomolt.proto.nlp.v1.PiiAuditAckRecord;
import ai.protomolt.proto.nlp.v1.PiiDisclosureDecision;
import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import ai.protomolt.proto.nlp.v1.TgrfDigestVerification;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.repo.v1.NodeAddress;
import com.google.protobuf.ByteString;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class NlpEnvelopeValidatorAndDigestTest {

    static final String SAMPLE_TEXT = "Hello Alice";
    static final byte[] SAMPLE_PARSE_DIGEST = HexAndDigestSupport.sha256Utf8("parse-v1");
    private static final byte[] TGRF_BYTES = "TGRF\0\1sample-graph-payload".getBytes(StandardCharsets.UTF_8);

    @Test
    void verifiesFullTgrfAndRejectsDisclosedProjectionMarkedIdenticalToFullGraph() {
        TgrfDigestVerification full = TgrfDigestVerifier.verifyBytes(
                NlpArtifactKind.NLP_ARTIFACT_KIND_FULL_TGRF, 1, TGRF_BYTES);
        assertThat(full.getBytesAvailable()).isTrue();
        assertThat(full.getDigestVerified()).isTrue();
        assertThat(full.getByteIdenticalToFullGraph()).isTrue();

        TgrfDigestVerification disclosed = TgrfDigestVerifier.verifyBytes(
                NlpArtifactKind.NLP_ARTIFACT_KIND_DISCLOSED_PROJECTION, 1, TGRF_BYTES);
        assertThat(disclosed.getByteIdenticalToFullGraph()).isFalse();

        NlpResultIdentity invalidDisclosed = NlpResultIdentity.newBuilder()
                .setResultId(HexAndDigestSupport.toLowerHex(disclosed.getContentDigest().toByteArray()))
                .setEnvelopeSchemaVersion(1)
                .setTgrfVerification(disclosed.toBuilder().setByteIdenticalToFullGraph(true))
                .build();
        assertThatThrownBy(() -> TgrfDigestVerifier.validate(invalidDisclosed, ByteString.copyFrom(TGRF_BYTES)))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);
    }

    @Test
    void rejectsAbsentRevisionMissingOrMismatchedProvenanceInterruptedStreamAndUnauditedProtectedValues() {
        RetainedNlpEnvelope valid = sampleEnvelope(NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0);
        NlpEnvelopeValidator.validate(valid);
        assertThat(NlpEnvelopeRetentionService.canPublishAsComplete(valid)).isTrue();
        assertThat(NlpEnvelopeRetentionService.isVerifiedZeroFindings(valid)).isTrue();

        // Absent revision (0) must be rejected fail-closed
        RetainedNlpEnvelope noRevision = valid.toBuilder()
                .setInputBinding(valid.getInputBinding().toBuilder().setDocumentRevision(0))
                .build();
        assertThatThrownBy(() -> NlpEnvelopeValidator.validate(noRevision))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.INVALID_BINDING);

        // Missing or mismatched authoritative artifact fails closed
        assertThatThrownBy(() -> NlpEnvelopeValidator.verifyProvenanceAgainstArtifact(
                valid.getInputBinding(), null))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.UNVERIFIED_PROVENANCE);

        HistoricalNlpEnvelopeReader.HistoricalParseArtifact wrongText =
                new HistoricalNlpEnvelopeReader.HistoricalParseArtifact(
                        "parse-v1", SAMPLE_PARSE_DIGEST, "Different source text");
        assertThatThrownBy(() -> NlpEnvelopeValidator.verifyProvenanceAgainstArtifact(
                valid.getInputBinding(), wrongText))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);

        HistoricalNlpEnvelopeReader.HistoricalParseArtifact wrongDigest =
                new HistoricalNlpEnvelopeReader.HistoricalParseArtifact(
                        "parse-v1", HexAndDigestSupport.sha256Utf8("other-parse"), SAMPLE_TEXT);
        assertThatThrownBy(() -> NlpEnvelopeValidator.verifyProvenanceAgainstArtifact(
                valid.getInputBinding(), wrongDigest))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);

        // Interrupted stream (COMPLETE without terminal receipt) must be rejected
        RetainedNlpEnvelope interruptedComplete = sampleEnvelope(
                NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, false, 0);
        assertThatThrownBy(() -> NlpEnvelopeValidator.validate(interruptedComplete))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.INCOMPLETE_RECEIPT);

        // Partial receipt is valid to checkpoint, but not publishable as complete and not zero-findings
        RetainedNlpEnvelope partial = sampleEnvelope(
                NlpProcessingStatus.NLP_PROCESSING_STATUS_PARTIAL, false, 0);
        NlpEnvelopeValidator.validate(partial);
        assertThat(NlpEnvelopeRetentionService.canPublishAsComplete(partial)).isFalse();
        assertThat(NlpEnvelopeRetentionService.isVerifiedZeroFindings(partial)).isFalse();

        // Protected values without audit acknowledgement must be rejected
        RetainedNlpEnvelope unauditedProtected = valid.toBuilder()
                .setDisclosure(PiiDisclosureDecision.newBuilder()
                        .setMode(NlpDisclosureMode.NLP_DISCLOSURE_MODE_PROTECTED_VALUES))
                .build();
        assertThatThrownBy(() -> NlpEnvelopeValidator.validate(unauditedProtected))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.AUDIT_REQUIRED);
    }

    @Test
    void protectedDisclosureRequiresTheAcknowledgedAttemptAndInput() {
        RetainedNlpEnvelope envelope = sampleEnvelope(NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0);
        ByteString digest = ByteString.copyFrom(HexAndDigestSupport.sha256Utf8(SAMPLE_TEXT));
        PiiAuditAckRecord ack = PiiAuditAckRecord.newBuilder()
                .setEventId(HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("event")))
                .setOperationKey(envelope.getReceipt().getOperationKey())
                .setAttemptId(envelope.getReceipt().getAttemptId())
                .setServiceFingerprint(ByteString.copyFrom(HexAndDigestSupport.sha256Utf8("service")))
                .setPolicyId("policy")
                .setPolicyDigest(ByteString.copyFrom(HexAndDigestSupport.sha256Utf8("policy")))
                .setInputDigest(digest)
                .build();
        PiiDisclosureDecision disclosure = PiiDisclosureDecision.newBuilder()
                .setMode(NlpDisclosureMode.NLP_DISCLOSURE_MODE_PROTECTED_VALUES)
                .setAuditAck(ack)
                .build();
        NlpEnvelopeValidator.validate(envelope.toBuilder().setDisclosure(disclosure).build());
        for (PiiAuditAckRecord mismatch : List.of(
                ack.toBuilder().setAttemptId("different").build(),
                ack.toBuilder().setInputDigest(ack.getPolicyDigest()).build())) {
            RetainedNlpEnvelope replay = envelope.toBuilder()
                    .setDisclosure(disclosure.toBuilder().setAuditAck(mismatch))
                    .build();
            assertThatThrownBy(() -> NlpEnvelopeValidator.validate(replay))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.AUDIT_REQUIRED);
        }
    }

    @Test
    void incompleteOrContradictoryLayersCannotProveZeroFindings() {
        RetainedNlpEnvelope envelope = sampleEnvelope(NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0);
        NlpProcessingReceipt receipt = envelope.getReceipt();
        NlpLayerReceipt layer = receipt.getLayers(0);
        for (NlpLayerReceipt invalid : List.of(
                layer.toBuilder().setStatus(NlpProcessingStatus.NLP_PROCESSING_STATUS_NOT_ASSESSED).build(),
                layer.toBuilder().addTruncations(NlpTruncationReason.NLP_TRUNCATION_REASON_MAX_ITEMS).build(),
                layer.toBuilder().setItemCount(1).build(),
                layer.toBuilder().setItemCount(-1).build())) {
            RetainedNlpEnvelope changed = envelope.toBuilder()
                    .setReceipt(receipt.toBuilder().setLayers(0, invalid))
                    .build();
            assertThat(NlpEnvelopeRetentionService.canPublishAsComplete(changed)).isFalse();
            assertThat(NlpEnvelopeRetentionService.isVerifiedZeroFindings(changed)).isFalse();
            assertThatThrownBy(() -> NlpEnvelopeValidator.validate(changed))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.INCOMPLETE_RECEIPT);
        }
        RetainedNlpEnvelope noEvidence = envelope.toBuilder()
                .setReceipt(receipt.toBuilder().clearLayers())
                .build();
        assertThat(NlpEnvelopeRetentionService.isVerifiedZeroFindings(noEvidence)).isFalse();

        RetainedNlpEnvelope unsignedCount = envelope.toBuilder()
                .setReceipt(receipt.toBuilder()
                        .setLayers(0, layer.toBuilder().setItemCount(-1))
                        .setItemCount(4_294_967_295L))
                .build();
        NlpEnvelopeValidator.validate(unsignedCount);
        assertThat(NlpEnvelopeRetentionService.canPublishAsComplete(unsignedCount)).isTrue();
        assertThat(NlpEnvelopeRetentionService.isVerifiedZeroFindings(unsignedCount)).isFalse();
    }

    @Test
    void rejectsUnknownTgrfArtifactKindsOnTheWire() {
        RetainedNlpEnvelope envelope = sampleEnvelope(NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0);
        NlpResultIdentity identity = envelope.getResultIdentity();
        NlpResultIdentity unknown = identity.toBuilder()
                .setTgrfVerification(identity.getTgrfVerification().toBuilder().setArtifactKindValue(99))
                .build();
        assertThatThrownBy(() -> TgrfDigestVerifier.validate(unknown, envelope.getTgrfBytes()))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.DIGEST_MISMATCH);
    }

    @Test
    void enforcesTheSchemaRulesTheHandWrittenChecksDoNotCover() {
        RetainedNlpEnvelope valid = sampleEnvelope(NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0);
        NlpEnvelopeValidator.validate(valid);
        NlpSpanFragment span = NlpSpanFragment.newBuilder()
                .setStart(0).setEnd(5)
                .setUnit(OffsetUnit.OFFSET_UNIT_UTF8_BYTE)
                .setOutcome(NlpSpanOutcome.NLP_SPAN_OUTCOME_EXACT)
                .build();
        List<java.util.Map.Entry<String, RetainedNlpEnvelope>> broken = List.of(
                java.util.Map.entry("operation_key", valid.toBuilder()
                        .setReceipt(valid.getReceipt().toBuilder().setOperationKey("k".repeat(257)))
                        .build()),
                java.util.Map.entry("annotator", valid.toBuilder()
                        .addModels(NlpModelProvenance.newBuilder()
                                .setModelRef("m0").setAnnotator("").setVersion("1.0.0"))
                        .build()),
                java.util.Map.entry("layer", valid.toBuilder()
                        .addAnnotations(NlpAnnotationRecord.newBuilder()
                                .setLayer("").setCategory("PERSON").addSpans(span))
                        .build()),
                java.util.Map.entry("outcome", valid.toBuilder()
                        .addAnnotations(NlpAnnotationRecord.newBuilder()
                                .setLayer("turbo:pii").setCategory("PERSON")
                                .addSpans(span.toBuilder().setOutcomeValue(99)))
                        .build()));
        for (var entry : broken) {
            assertThatThrownBy(() -> NlpEnvelopeValidator.validate(entry.getValue()))
                    .as(entry.getKey())
                    .isInstanceOf(NlpRetentionException.class)
                    .satisfies(e -> {
                        NlpRetentionException nre = (NlpRetentionException) e;
                        assertThat(nre.code()).isEqualTo(NlpRetentionException.Code.SCHEMA_VIOLATION);
                        assertThat(nre.getMessage()).contains(entry.getKey());
                    });
        }
    }

    static RetainedNlpEnvelope sampleEnvelope(
            NlpProcessingStatus status, boolean terminalReceipt, long itemCount) {
        byte[] textBytes = SAMPLE_TEXT.getBytes(StandardCharsets.UTF_8);
        String textSha = HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256(textBytes));
        TgrfDigestVerification verification = TgrfDigestVerifier.verifyBytes(
                NlpArtifactKind.NLP_ARTIFACT_KIND_FULL_TGRF, 1, TGRF_BYTES);
        String resultId = HexAndDigestSupport.toLowerHex(verification.getContentDigest().toByteArray());
        return RetainedNlpEnvelope.newBuilder()
                .setReaderContractVersion(NlpEnvelopeValidator.CURRENT_READER_CONTRACT_VERSION)
                .setInputBinding(NlpInputBinding.newBuilder()
                        .setDocumentAddress(NodeAddress.newBuilder()
                                .setAccountId("acct-1")
                                .setGraphId("intake:acct-1")
                                .setGraphAddressId("ds-1")
                                .setDocId("doc-1"))
                        .setDocumentRevision(1)
                        .setParseArtifactId("parse-v1")
                        .setParseArtifactDigest(ByteString.copyFrom(SAMPLE_PARSE_DIGEST))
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
                        .setOperationKey("op-1")
                        .setAttemptId("attempt-1")
                        .setStatus(status)
                        .setTerminalReceiptReceived(terminalReceipt)
                        .setItemCount(itemCount)
                        .addLayers(NlpLayerReceipt.newBuilder()
                                .setLayer("turbo:pii")
                                .setStatus(status)
                                .setItemCount((int) itemCount))
                        .setProcessingConfigDigest(ByteString.copyFrom(HexAndDigestSupport.sha256Utf8("cfg-1"))))
                .setEditChain(NlpEditChain.newBuilder()
                        .setMappingSchemaVersion(1)
                        .addViews(NlpViewChain.newBuilder()
                                .setViewId(0)
                                .setTextLen(textBytes.length)))
                .setDisclosure(PiiDisclosureDecision.newBuilder()
                        .setMode(NlpDisclosureMode.NLP_DISCLOSURE_MODE_FINDINGS_ONLY)
                        .addAllowedCategories("PERSON"))
                .setTgrfBytes(ByteString.copyFrom(TGRF_BYTES))
                .build();
    }
}
