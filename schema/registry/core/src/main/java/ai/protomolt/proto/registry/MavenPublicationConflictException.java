package ai.protomolt.proto.registry;

import java.util.Objects;

/**
 * Thrown when publishing a {@link MavenDescriptorArtifact} encounters an existing immutable release
 * coordinate whose stored content differs from the candidate artifact.
 */
public final class MavenPublicationConflictException extends RegistryStoreException {

    private static final long serialVersionUID = 1L;

    private final MavenCoordinate coordinate;
    private final String existingSha256;
    private final String candidateSha256;

    /**
     * Creates an immutable-coordinate conflict exception.
     *
     * @param coordinate      conflicting Maven release coordinate
     * @param existingSha256  SHA-256 digest of the already-published artifact (or {@code "unknown"})
     * @param candidateSha256 SHA-256 digest of the candidate artifact
     * @param detail          sanitized repository conflict description
     */
    public MavenPublicationConflictException(
            MavenCoordinate coordinate,
            String existingSha256,
            String candidateSha256,
            String detail) {
        super("Immutable Maven coordinate '"
                + Objects.requireNonNull(coordinate, "coordinate").toCanonicalString()
                + "' conflict (" + detail + "): existing sha256=" + existingSha256
                + ", candidate sha256=" + candidateSha256);
        this.coordinate = coordinate;
        this.existingSha256 = Objects.requireNonNull(existingSha256, "existingSha256");
        this.candidateSha256 = Objects.requireNonNull(candidateSha256, "candidateSha256");
    }

    /** Conflicting Maven release coordinate. */
    public MavenCoordinate coordinate() {
        return coordinate;
    }

    /** SHA-256 hex digest of the existing artifact in the target repository. */
    public String existingSha256() {
        return existingSha256;
    }

    /** SHA-256 hex digest of the candidate artifact that was refused. */
    public String candidateSha256() {
        return candidateSha256;
    }
}
