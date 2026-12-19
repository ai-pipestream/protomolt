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
     * {@code intent.operationKey()} on the same document address, persists
     * {@code envelope} if new, and returns the stored envelope.
     *
     * <p>Operation keys are scoped by document address: two addresses may use the
     * same key independently. Distinct operation keys on the same
     * {@code (address, revision, parseArtifactId)} are retained independently without
     * overwriting each other.
     *
     * <p>A retry under a stored key returns the stored envelope when it carries the same
     * result (only {@code attempt_id} and {@code recorded_at} may differ). A stored
     * checkpoint whose receipt is not terminal is replaced, atomically and once, by a
     * retry with the same intent whose receipt is terminal. Every other difference
     * throws {@link NlpRetentionException} with {@code OPERATION_KEY_CONFLICT}, as does
     * reusing the key with different input or configuration; a differing envelope is
     * never dropped silently.
     */
    RetainedNlpEnvelope saveIdempotent(OperationIntent intent, RetainedNlpEnvelope envelope);

    /** Returns the retained envelope for an exact {@code operationKey} on {@code address}, if present. */
    Optional<RetainedNlpEnvelope> findByOperationKey(NodeAddress address, String operationKey);

    /**
     * Returns the retained envelope for an exact address, revision, and parse artifact, if
     * present. Throws {@link NlpRetentionException} with {@code AMBIGUOUS_ENVELOPE} when
     * more than one operation retained an envelope there: the caller must then name the
     * operation key instead of receiving one of them by an implicit order.
     */
    Optional<RetainedNlpEnvelope> findByAddressAndRevision(
            NodeAddress address, long documentRevision, String parseArtifactId);

    /** Lists all retained envelopes for an exact address, revision, and parse artifact across operations. */
    List<RetainedNlpEnvelope> listByAddressAndRevision(
            NodeAddress address, long documentRevision, String parseArtifactId);

    /** Lists all retained envelopes stored for {@code address} across revisions and operations. */
    List<RetainedNlpEnvelope> listByAddress(NodeAddress address);
}
