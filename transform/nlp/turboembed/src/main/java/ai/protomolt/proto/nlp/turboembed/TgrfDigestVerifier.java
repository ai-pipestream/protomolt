package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.nlp.v1.NlpArtifactKind;
import ai.protomolt.proto.nlp.v1.NlpResultIdentity;
import ai.protomolt.proto.nlp.v1.TgrfDigestVerification;
import com.google.protobuf.ByteString;
import java.util.Arrays;
import java.util.Objects;

/**
 * Verifies Turboembed TGRF graph byte digests and artifact disclosure boundaries.
 *
 * <p>Result digests identify raw TGRF bytes, never reconstructed protobuf bytes.
 * A sanitized or partially disclosed projection is never marked byte-identical to
 * a withheld full graph.
 */
public final class TgrfDigestVerifier {

    private TgrfDigestVerifier() {
    }

    /**
     * Builds a verified {@link TgrfDigestVerification} for raw TGRF bytes.
     */
    public static TgrfDigestVerification verifyBytes(
            NlpArtifactKind artifactKind,
            int graphFormatVersion,
            byte[] tgrfBytes) {
        Objects.requireNonNull(artifactKind, "artifactKind");
        Objects.requireNonNull(tgrfBytes, "tgrfBytes");
        if (artifactKind == NlpArtifactKind.NLP_ARTIFACT_KIND_UNSPECIFIED || artifactKind == NlpArtifactKind.UNRECOGNIZED) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "artifact_kind must be specified");
        }
        if (graphFormatVersion <= 0) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "graph_format_version must be positive");
        }
        byte[] digest = HexAndDigestSupport.sha256(tgrfBytes);
        boolean fullGraph = artifactKind == NlpArtifactKind.NLP_ARTIFACT_KIND_FULL_TGRF;
        return TgrfDigestVerification.newBuilder()
                .setArtifactKind(artifactKind)
                .setContentDigest(ByteString.copyFrom(digest))
                .setGraphBytesLen(tgrfBytes.length)
                .setGraphFormatVersion(graphFormatVersion)
                .setBytesAvailable(true)
                .setDigestVerified(true)
                .setByteIdenticalToFullGraph(fullGraph)
                .build();
    }

    /**
     * Validates an envelope's {@link NlpResultIdentity} against optional retained
     * raw TGRF bytes.
     */
    public static void validate(NlpResultIdentity identity, ByteString tgrfBytes) {
        Objects.requireNonNull(identity, "identity");
        if (identity.getEnvelopeSchemaVersion() <= 0) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "envelope_schema_version must be positive");
        }
        if (!identity.hasTgrfVerification()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "tgrf_verification is required");
        }
        TgrfDigestVerification verification = identity.getTgrfVerification();
        NlpArtifactKind kind = verification.getArtifactKind();
        if (kind == NlpArtifactKind.NLP_ARTIFACT_KIND_UNSPECIFIED || kind == NlpArtifactKind.UNRECOGNIZED) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "artifact_kind must be specified");
        }
        if (kind == NlpArtifactKind.NLP_ARTIFACT_KIND_DISCLOSED_PROJECTION
                && verification.getByteIdenticalToFullGraph()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "disclosed projection cannot be marked byte-identical to withheld full graph");
        }

        ByteString declaredDigest = verification.getContentDigest();
        if (!declaredDigest.isEmpty()) {
            if (declaredDigest.size() != HexAndDigestSupport.SHA256_BYTES) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.DIGEST_MISMATCH,
                        "content_digest must be 32 bytes when present");
            }
            String expectedId = HexAndDigestSupport.toLowerHex(declaredDigest.toByteArray());
            if (!expectedId.equals(identity.getResultId())) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.DIGEST_MISMATCH,
                        "result_id must equal lowercase hex of content_digest");
            }
        } else if (!identity.getResultId().isEmpty()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.DIGEST_MISMATCH,
                    "result_id must be empty when content_digest is withheld");
        }

        boolean hasBytes = tgrfBytes != null && !tgrfBytes.isEmpty();
        if (verification.getBytesAvailable()) {
            if (!hasBytes) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.DIGEST_MISMATCH,
                        "bytes_available is true but tgrf_bytes are absent");
            }
            byte[] raw = tgrfBytes.toByteArray();
            if (raw.length != verification.getGraphBytesLen()) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.DIGEST_MISMATCH,
                        "tgrf_bytes length does not match declared graph_bytes_len");
            }
            if (declaredDigest.size() != HexAndDigestSupport.SHA256_BYTES) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.DIGEST_MISMATCH,
                        "content_digest is required when tgrf_bytes are available");
            }
            byte[] computed = HexAndDigestSupport.sha256(raw);
            if (!Arrays.equals(computed, declaredDigest.toByteArray())) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.DIGEST_MISMATCH,
                        "computed SHA-256 over tgrf_bytes does not match content_digest");
            }
            if (!verification.getDigestVerified()) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.DIGEST_MISMATCH,
                        "digest_verified must be true when tgrf_bytes are available and verified");
            }
        } else {
            if (verification.getDigestVerified()) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.DIGEST_MISMATCH,
                        "digest_verified cannot be true when tgrf_bytes are unavailable");
            }
            if (hasBytes) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.DIGEST_MISMATCH,
                        "bytes_available must be true when tgrf_bytes are supplied");
            }
        }
    }
}
