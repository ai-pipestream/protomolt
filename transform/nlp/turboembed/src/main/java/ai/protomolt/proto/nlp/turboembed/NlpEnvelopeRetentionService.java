package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.nlp.v1.NlpInputBinding;
import ai.protomolt.proto.nlp.v1.NlpProcessingReceipt;
import ai.protomolt.proto.nlp.v1.NlpProcessingStatus;
import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import java.util.Objects;

/**
 * Coordinates authoritative provenance verification, validation, idempotent operation-key
 * enforcement, and durable retention of versioned Turboembed NLP envelopes.
 *
 * <p>Every envelope is verified against an authoritative
 * {@link HistoricalNlpEnvelopeReader.ParseArtifactLookup} (never a caller-supplied boolean)
 * before retention. Checkpointing a processing envelope and publishing a complete result
 * remain distinct: interrupted streams or partial receipts can be retained for diagnostics
 * or replay checkpoints, while {@link #requirePublishableComplete(RetainedNlpEnvelope)}
 * refuses to publish any incomplete or non-terminal envelope as complete.
 */
public final class NlpEnvelopeRetentionService {

    private final NlpEnvelopeStore store;
    private final HistoricalNlpEnvelopeReader.ParseArtifactLookup artifactLookup;

    /**
     * Creates a retention service backed by {@code store} and an authoritative
     * {@code artifactLookup} verifying document revision, parse artifact digest, and source text.
     */
    public NlpEnvelopeRetentionService(
            NlpEnvelopeStore store,
            HistoricalNlpEnvelopeReader.ParseArtifactLookup artifactLookup) {
        this.store = Objects.requireNonNull(store, "store");
        this.artifactLookup = Objects.requireNonNull(artifactLookup, "artifactLookup");
    }

    /**
     * Validates, verifies authoritative repository provenance, and idempotently retains {@code envelope}.
     *
     * <p>Reusing the same {@code operation_key} with the exact document revision,
     * input binding and processing configuration returns the retained envelope.
     * Changing the input or configuration raises {@link NlpRetentionException.Code#OPERATION_KEY_CONFLICT}.
     */
    public RetainedNlpEnvelope retain(RetainedNlpEnvelope envelope) {
        NlpEnvelopeValidator.validate(envelope);
        NlpInputBinding binding = envelope.getInputBinding();
        HistoricalNlpEnvelopeReader.HistoricalParseArtifact authoritative = artifactLookup
                .find(binding.getDocumentAddress(), binding.getDocumentRevision(), binding.getParseArtifactId())
                .orElseThrow(() -> new NlpRetentionException(
                        NlpRetentionException.Code.UNVERIFIED_PROVENANCE,
                        "authoritative parse artifact not found for document revision"));
        NlpEnvelopeValidator.verifyProvenanceAgainstArtifact(binding, authoritative);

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
        if (envelope.getReceipt().getStatus() != NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE) {
            return false;
        }
        try {
            NlpEnvelopeValidator.validate(envelope);
            return true;
        } catch (NlpRetentionException invalidEnvelope) {
            return false;
        }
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
