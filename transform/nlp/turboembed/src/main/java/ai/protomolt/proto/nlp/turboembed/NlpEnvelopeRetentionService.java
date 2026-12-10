package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.nlp.v1.NlpInputBinding;
import ai.protomolt.proto.nlp.v1.NlpProcessingReceipt;
import ai.protomolt.proto.nlp.v1.NlpProcessingStatus;
import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import java.util.Objects;

/**
 * Coordinates validation, idempotent operation-key enforcement, and durable retention
 * of versioned Turboembed NLP envelopes.
 *
 * <p>Checkpointing a processing envelope and publishing a complete result are distinct:
 * interrupted streams or partial receipts can be retained for diagnostics or replay
 * checkpoints, but {@link #requirePublishableComplete(RetainedNlpEnvelope)} refuses to
 * publish any incomplete or non-terminal envelope as complete.
 */
public final class NlpEnvelopeRetentionService {

    private final NlpEnvelopeStore store;

    /** Creates a retention service backed by {@code store}. */
    public NlpEnvelopeRetentionService(NlpEnvelopeStore store) {
        this.store = Objects.requireNonNull(store, "store");
    }

    /**
     * Validates and idempotently retains {@code envelope}.
     *
     * <p>Reusing the same {@code operation_key} with identical source text digest,
     * parse artifact digest, and processing configuration digest returns the retained
     * envelope idempotently. Reusing the key with altered input or configuration fails
     * closed with {@link NlpRetentionException.Code#OPERATION_KEY_CONFLICT}.
     */
    public RetainedNlpEnvelope retain(RetainedNlpEnvelope envelope) {
        NlpEnvelopeValidator.validate(envelope);
        NlpInputBinding binding = envelope.getInputBinding();
        NlpProcessingReceipt receipt = envelope.getReceipt();
        String envelopeKey = FileNlpEnvelopeStore.envelopeStorageKey(
                binding.getDocumentAddress(),
                binding.getDocumentRevision(),
                binding.getParseArtifactId());
        NlpEnvelopeStore.OperationIntent intent = new NlpEnvelopeStore.OperationIntent(
                receipt.getOperationKey(),
                binding.getSourceTextBinding().getResolvedTextSha256(),
                HexAndDigestSupport.toLowerHex(binding.getParseArtifactDigest().toByteArray()),
                HexAndDigestSupport.toLowerHex(receipt.getProcessingConfigDigest().toByteArray()),
                envelopeKey);
        return store.saveIdempotent(intent, envelope);
    }

    /**
     * Returns {@code true} only when the envelope received its terminal stream receipt
     * and completed all layers with {@link NlpProcessingStatus#NLP_PROCESSING_STATUS_COMPLETE}.
     */
    public static boolean canPublishAsComplete(RetainedNlpEnvelope envelope) {
        Objects.requireNonNull(envelope, "envelope");
        if (!envelope.hasReceipt()) {
            return false;
        }
        NlpProcessingReceipt receipt = envelope.getReceipt();
        return receipt.getTerminalReceiptReceived()
                && receipt.getStatus() == NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE;
    }

    /**
     * Enforces that {@code envelope} is eligible to be published as a complete result.
     */
    public static void requirePublishableComplete(RetainedNlpEnvelope envelope) {
        if (!canPublishAsComplete(envelope)) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INCOMPLETE_RECEIPT,
                    "partial or non-terminal NLP envelope cannot be published as complete");
        }
    }

    /**
     * Returns {@code true} when the document was completely assessed with zero findings,
     * distinguishing verified zero-findings from partial or not-assessed results.
     */
    public static boolean isVerifiedZeroFindings(RetainedNlpEnvelope envelope) {
        return canPublishAsComplete(envelope) && envelope.getReceipt().getItemCount() == 0;
    }
}
