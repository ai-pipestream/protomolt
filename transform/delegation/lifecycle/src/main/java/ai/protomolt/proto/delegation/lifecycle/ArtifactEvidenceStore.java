package ai.protomolt.proto.delegation.lifecycle;

import java.util.Objects;
import java.util.Optional;

/**
 * Store-backed read seam for verifying content-addressed artifact references during candidate
 * review.
 */
@FunctionalInterface
public interface ArtifactEvidenceStore {

    /** Verified content bytes and optional declared media type loaded from an artifact store. */
    record StoredArtifact(String declaredMediaType, byte[] content) {
        public StoredArtifact {
            declaredMediaType = declaredMediaType == null ? "" : declaredMediaType;
            Objects.requireNonNull(content, "content");
            content = content.clone();
        }

        @Override
        public byte[] content() {
            return content.clone();
        }

        /** Returns the exact byte length of the stored artifact payload. */
        public long sizeBytes() {
            return content.length;
        }
    }

    /**
     * Loads the stored bytes for lowercase hex digest {@code sha256}, returning
     * {@link Optional#empty()} when absent or throwing {@link EvidenceAccessException} on
     * authorization, integrity, or store-availability failures.
     */
    Optional<StoredArtifact> fetchArtifact(String sha256) throws EvidenceAccessException;
}
