package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.lifecycle.ArtifactEvidenceStore;
import ai.protomolt.proto.delegation.lifecycle.EvidenceAccessException;
import ai.protomolt.proto.delegation.lifecycle.EvidenceAccessException.Reason;
import ai.protomolt.proto.formats.Formats;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;

/**
 * Production content-addressed filesystem/archive {@link ArtifactEvidenceStore}.
 *
 * <p>Resolves artifacts strictly within a configured root directory (either flat
 * {@code <root>/<sha256>} or fan-out {@code <root>/<sha256[0..1]>/<sha256>}), enforces a hard
 * maximum read size, rejects symlinks or paths escaping the root, and optionally applies an
 * authorization predicate before reading bytes.</p>
 */
public final class FileSystemArtifactEvidenceStore implements ArtifactEvidenceStore {

    /** Default maximum artifact size read during evidence verification (16 MiB). */
    public static final int DEFAULT_MAX_ARTIFACT_BYTES = 16 * 1024 * 1024;

    private final Path root;
    private final int maxArtifactBytes;
    private final Predicate<String> authorizedDigest;

    /** Creates an artifact store rooted at {@code root} allowing all digests in the archive. */
    public FileSystemArtifactEvidenceStore(Path root) {
        this(root, DEFAULT_MAX_ARTIFACT_BYTES, digest -> true);
    }

    /** Creates an artifact store with explicit byte bound and digest authorization predicate. */
    public FileSystemArtifactEvidenceStore(Path root, int maxArtifactBytes,
                                           Predicate<String> authorizedDigest) {
        this.root = Objects.requireNonNull(root, "root").toAbsolutePath().normalize();
        if (maxArtifactBytes < 1) {
            throw new IllegalArgumentException("maxArtifactBytes must be positive");
        }
        this.maxArtifactBytes = maxArtifactBytes;
        this.authorizedDigest = Objects.requireNonNull(authorizedDigest, "authorizedDigest");
    }

    @Override
    public Optional<StoredArtifact> fetchArtifact(String sha256) throws EvidenceAccessException {
        if (sha256 == null || !Formats.isSha256Hex(sha256)) {
            throw new EvidenceAccessException(Reason.CORRUPT,
                    "artifact reference digest is not valid lowercase SHA-256");
        }
        if (!authorizedDigest.test(sha256)) {
            throw new EvidenceAccessException(Reason.UNAUTHORIZED,
                    "access to referenced artifact was denied");
        }
        Path candidate = resolveArtifactPath(sha256);
        if (candidate == null) {
            return Optional.empty();
        }
        try {
            Path realRoot = root.toRealPath();
            Path realFile = candidate.toRealPath();
            if (!realFile.startsWith(realRoot) || !Files.isRegularFile(realFile)) {
                throw new EvidenceAccessException(Reason.UNAUTHORIZED,
                        "referenced artifact path escaped configured store root");
            }
            long size = Files.size(realFile);
            if (size > maxArtifactBytes) {
                throw new EvidenceAccessException(Reason.CORRUPT,
                        "referenced artifact exceeds configured verification byte bound");
            }
            try (InputStream in = Files.newInputStream(realFile)) {
                byte[] bytes = in.readNBytes(maxArtifactBytes + 1);
                if (bytes.length > maxArtifactBytes) {
                    throw new EvidenceAccessException(Reason.CORRUPT,
                            "referenced artifact exceeds configured verification byte bound");
                }
                return Optional.of(new StoredArtifact("", bytes));
            }
        } catch (EvidenceAccessException e) {
            throw e;
        } catch (IOException e) {
            throw new EvidenceAccessException(Reason.UNAVAILABLE,
                    "artifact evidence store could not read referenced artifact", e);
        }
    }

    private Path resolveArtifactPath(String sha256) {
        Path flat = root.resolve(sha256).normalize();
        if (flat.startsWith(root) && Files.exists(flat)) {
            return flat;
        }
        Path fanout = root.resolve(sha256.substring(0, 2)).resolve(sha256).normalize();
        if (fanout.startsWith(root) && Files.exists(fanout)) {
            return fanout;
        }
        return null;
    }
}
