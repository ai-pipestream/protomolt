package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.nlp.v1.NlpDisclosureMode;
import ai.protomolt.proto.nlp.v1.NlpInputBinding;
import ai.protomolt.proto.nlp.v1.NlpLayerReceipt;
import ai.protomolt.proto.nlp.v1.NlpProcessingReceipt;
import ai.protomolt.proto.nlp.v1.NlpProcessingStatus;
import ai.protomolt.proto.nlp.v1.NlpTruncationReason;
import ai.protomolt.proto.nlp.v1.NlpViewChain;
import ai.protomolt.proto.nlp.v1.PiiAuditAckRecord;
import ai.protomolt.proto.nlp.v1.PiiDisclosureDecision;
import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import ai.protomolt.proto.repo.semantic.v1.OffsetUnit;
import ai.protomolt.proto.repo.semantic.v1.SourceTextBinding;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * Fail-closed validator for {@link RetainedNlpEnvelope} instances prior to retention
 * or historical interpretation.
 */
public final class NlpEnvelopeValidator {

    /** Current supported reader contract version. */
    public static final int CURRENT_READER_CONTRACT_VERSION = 1;

    private static final ProtoValidator SCHEMA = ProtoValidator.create();

    private NlpEnvelopeValidator() {
    }

    /** Validates every section of {@code envelope} fail-closed. */
    public static void validate(RetainedNlpEnvelope envelope) {
        Objects.requireNonNull(envelope, "envelope");
        if (envelope.getReaderContractVersion() <= 0) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.UNSUPPORTED_READER_VERSION,
                    "reader_contract_version must be positive");
        }
        validateInputBinding(envelope.hasInputBinding() ? envelope.getInputBinding() : null);
        if (!envelope.hasResultIdentity()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "result_identity is required");
        }
        TgrfDigestVerifier.validate(envelope.getResultIdentity(), envelope.getTgrfBytes());
        validateReceipt(envelope.hasReceipt() ? envelope.getReceipt() : null);
        if (!envelope.hasEditChain()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_EDIT_CHAIN,
                    "edit_chain is required");
        }
        StepwiseEditChainMapper.validateChain(envelope.getEditChain());
        NlpViewChain source = envelope.getEditChain().getViews(0);
        SourceTextBinding binding = envelope.getInputBinding().getSourceTextBinding();
        if (Integer.toUnsignedLong(source.getTextLen()) != binding.getUtf8Length()
                || (!source.getTextDigest().isEmpty()
                        && !HexAndDigestSupport.toLowerHex(source.getTextDigest().toByteArray())
                                .equals(binding.getResolvedTextSha256()))) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "source view does not match the resolved input text");
        }
        validateDisclosure(
                envelope.hasDisclosure() ? envelope.getDisclosure() : null,
                envelope.getReceipt(),
                envelope.getInputBinding().getSourceTextBinding());
        validateSchema(envelope);
    }

    /**
     * Enforces every {@code validate.v1} and {@code buf.validate} rule that
     * {@code nlp_retention.proto} declares (operation_key length, model provenance
     * identifiers, annotation layers, defined span enums and the rest) through the
     * shared {@link ProtoValidator}. The hand-written checks above keep their own
     * codes for the cases they already covered and for the cross-field rules the
     * schema cannot express; this catches everything else the schema declares.
     */
    static void validateSchema(RetainedNlpEnvelope envelope) {
        ValidationResult result = SCHEMA.validate(envelope);
        if (result.valid()) {
            return;
        }
        // Paths and rule ids only: a rule message may quote a field value, and these
        // messages must stay safe for logs and wire errors.
        StringBuilder detail = new StringBuilder();
        for (ValidationResult.Violation violation : result.violations()) {
            if (!detail.isEmpty()) {
                detail.append("; ");
            }
            detail.append(violation.path()).append(" (").append(violation.ruleId()).append(')');
        }
        throw new NlpRetentionException(
                NlpRetentionException.Code.SCHEMA_VIOLATION,
                "retained NLP envelope breaks its schema rules: " + detail);
    }

    /** Validates exact repository address, positive revision, parse digest, and source text binding. */
    public static void validateInputBinding(NlpInputBinding binding) {
        if (binding == null) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "input_binding is required");
        }
        if (!binding.hasDocumentAddress()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "document_address is required");
        }
        NodeAddress address = binding.getDocumentAddress();
        if (HexAndDigestSupport.isBlank(address.getDocId())
                || HexAndDigestSupport.isBlank(address.getGraphAddressId())
                || HexAndDigestSupport.isBlank(address.getAccountId())
                || HexAndDigestSupport.isBlank(address.getGraphId())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "document_address requires non-blank doc_id, graph_address_id, account_id, and graph_id");
        }
        if (binding.getDocumentRevision() <= 0) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "document_revision must be positive; absent revision is never treated as current");
        }
        if (HexAndDigestSupport.isBlank(binding.getParseArtifactId())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "parse_artifact_id is required");
        }
        if (binding.getParseArtifactDigest().size() != HexAndDigestSupport.SHA256_BYTES) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "parse_artifact_digest must be a 32-byte SHA-256 digest");
        }
        if (!binding.hasSourceTextBinding()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "source_text_binding is required");
        }
        SourceTextBinding sourceText = binding.getSourceTextBinding();
        if (!HexAndDigestSupport.isLowerHex(
                sourceText.getResolvedTextSha256(), HexAndDigestSupport.SHA256_HEX_LEN)) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "source_text_binding.resolved_text_sha256 must be 64 lowercase hex characters");
        }
        if (sourceText.getUtf8Length() < 0) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "source_text_binding.utf8_length must be non-negative");
        }
        if (binding.getOffsetUnit() == OffsetUnit.OFFSET_UNIT_UNSPECIFIED
                || binding.getOffsetUnit() == OffsetUnit.UNRECOGNIZED) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "offset_unit must be explicitly specified");
        }
    }

    /**
     * Verifies {@code binding} fail-closed against an authoritative repository
     * {@link HistoricalNlpEnvelopeReader.HistoricalParseArtifact}.
     */
    public static void verifyProvenanceAgainstArtifact(
            NlpInputBinding binding,
            HistoricalNlpEnvelopeReader.HistoricalParseArtifact artifact) {
        Objects.requireNonNull(binding, "binding");
        if (artifact == null) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.UNVERIFIED_PROVENANCE,
                    "authoritative parse artifact is required to verify input provenance");
        }
        if (!binding.getParseArtifactId().equals(artifact.parseArtifactId())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "parse_artifact_id does not match authoritative repository artifact");
        }
        if (!Arrays.equals(binding.getParseArtifactDigest().toByteArray(), artifact.parseArtifactDigest())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "parse_artifact_digest does not match authoritative repository artifact");
        }
        byte[] sourceBytes = artifact.sourceText().getBytes(StandardCharsets.UTF_8);
        String computedSha256 = HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256(sourceBytes));
        if (!computedSha256.equals(binding.getSourceTextBinding().getResolvedTextSha256())
                || sourceBytes.length != binding.getSourceTextBinding().getUtf8Length()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "source text does not match retained SourceTextBinding");
        }
    }

    /** Validates receipt schema, operation key, statuses, and terminal-receipt consistency. */
    public static void validateReceipt(NlpProcessingReceipt receipt) {
        if (receipt == null) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "receipt is required");
        }
        if (receipt.getReceiptSchemaVersion() <= 0) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "receipt_schema_version must be positive");
        }
        if (HexAndDigestSupport.isBlank(receipt.getOperationKey())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "receipt operation_key is required");
        }
        if (HexAndDigestSupport.isBlank(receipt.getAttemptId())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "receipt attempt_id is required");
        }
        if (receipt.getProcessingConfigDigest().size() != HexAndDigestSupport.SHA256_BYTES) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "processing_config_digest must be 32 bytes");
        }
        NlpProcessingStatus status = receipt.getStatus();
        if (status == NlpProcessingStatus.NLP_PROCESSING_STATUS_UNSPECIFIED
                || status == NlpProcessingStatus.UNRECOGNIZED) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "receipt status must be specified");
        }
        if (status == NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE
                && !receipt.getTerminalReceiptReceived()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "interrupted stream without terminal receipt cannot be marked COMPLETE");
        }
        long totalItems = 0;
        for (NlpLayerReceipt layer : receipt.getLayersList()) {
            validateLayerReceipt(layer, status);
            totalItems += Integer.toUnsignedLong(layer.getItemCount());
        }
        if (status == NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE
                && (receipt.getLayersCount() == 0 || receipt.getItemCount() != totalItems)) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "complete receipt requires layer evidence with a matching total item count");
        }
    }

    private static void validateLayerReceipt(
            NlpLayerReceipt layer, NlpProcessingStatus overallStatus) {
        if (HexAndDigestSupport.isBlank(layer.getLayer())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "layer receipt requires non-blank layer name");
        }
        NlpProcessingStatus layerStatus = layer.getStatus();
        if (layerStatus == NlpProcessingStatus.NLP_PROCESSING_STATUS_UNSPECIFIED
                || layerStatus == NlpProcessingStatus.UNRECOGNIZED) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "layer receipt status must be specified");
        }
        for (NlpTruncationReason reason : layer.getTruncationsList()) {
            if (reason == NlpTruncationReason.NLP_TRUNCATION_REASON_UNSPECIFIED
                    || reason == NlpTruncationReason.UNRECOGNIZED) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                        "layer truncation reason must be specified");
            }
        }
        if (overallStatus == NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE
                && (layerStatus != NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE
                        || layer.getTruncationsCount() != 0)) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "complete receipt requires fully assessed layers without truncation");
        }
    }

    private static void validateDisclosure(
            PiiDisclosureDecision disclosure, NlpProcessingReceipt receipt, SourceTextBinding source) {
        if (disclosure == null) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DISCLOSURE_VIOLATION,
                    "disclosure decision is required");
        }
        NlpDisclosureMode mode = disclosure.getMode();
        if (mode == NlpDisclosureMode.NLP_DISCLOSURE_MODE_UNSPECIFIED
                || mode == NlpDisclosureMode.UNRECOGNIZED) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DISCLOSURE_VIOLATION,
                    "disclosure mode must be specified");
        }
        if (mode == NlpDisclosureMode.NLP_DISCLOSURE_MODE_PROTECTED_VALUES) {
            if (!disclosure.hasAuditAck()) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.AUDIT_REQUIRED,
                        "protected value disclosure requires an acknowledged PII audit record");
            }
            validateAuditAck(disclosure.getAuditAck(), receipt, source);
        }
    }

    private static void validateAuditAck(
            PiiAuditAckRecord ack, NlpProcessingReceipt receipt, SourceTextBinding source) {
        if (!HexAndDigestSupport.isLowerHex(ack.getEventId(), HexAndDigestSupport.SHA256_HEX_LEN)) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.AUDIT_REQUIRED,
                    "audit_ack.event_id must be 64 lowercase hex characters");
        }
        if (ack.getServiceFingerprint().size() != HexAndDigestSupport.SHA256_BYTES
                || ack.getPolicyDigest().size() != HexAndDigestSupport.SHA256_BYTES
                || ack.getInputDigest().size() != HexAndDigestSupport.SHA256_BYTES) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.AUDIT_REQUIRED,
                    "audit_ack digests and service_fingerprint must each be 32 bytes");
        }
        if (HexAndDigestSupport.isBlank(ack.getPolicyId())
                || !ack.getOperationKey().equals(receipt.getOperationKey())
                || !ack.getAttemptId().equals(receipt.getAttemptId())
                || !HexAndDigestSupport.toLowerHex(ack.getInputDigest().toByteArray())
                        .equals(source.getResolvedTextSha256())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.AUDIT_REQUIRED,
                    "audit_ack must name a policy and match the operation, attempt and source digest");
        }
    }
}
