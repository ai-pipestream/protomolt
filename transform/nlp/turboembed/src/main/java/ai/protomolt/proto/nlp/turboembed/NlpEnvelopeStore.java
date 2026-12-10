package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import ai.protomolt.proto.repo.v1.NodeAddress;
import java.util.List;
import java.util.Optional;

/**
 * Durable storage contract for versioned {@link RetainedNlpEnvelope} records and
 * operation-key idempotency intents.
 */
public interface NlpEnvelopeStore {

    /** Intent tuple bound to an operation key for idempotent retry enforcement. */
    record OperationIntent(
            String operationKey,
            String sourceTextSha256,
            String parseArtifactDigestHex,
            String processingConfigDigestHex,
            String envelopeKey) {
    }

    /**
     * Atomically checks {@code intent} against any previously recorded intent for
     * {@code intent.operationKey()}, persists {@code envelope} if new or idempotent,
     * and returns the stored envelope.
     *
     * <p>Throws {@link NlpRetentionException} with {@code OPERATION_KEY_CONFLICT} when
     * the same operation key was previously used with different input or configuration.
     */
    RetainedNlpEnvelope saveIdempotent(OperationIntent intent, RetainedNlpEnvelope envelope);

    /** Returns the retained envelope for an exact address and revision, if present. */
    Optional<RetainedNlpEnvelope> findByAddressAndRevision(
            NodeAddress address, long documentRevision, String parseArtifactId);

    /** Lists all retained envelopes stored for {@code address} across revisions. */
    List<RetainedNlpEnvelope> listByAddress(NodeAddress address);
}
