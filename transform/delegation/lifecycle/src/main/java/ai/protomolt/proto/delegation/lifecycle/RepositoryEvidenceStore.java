package ai.protomolt.proto.delegation.lifecycle;

import java.util.Map;
import java.util.Objects;

/**
 * Store-backed read seam for verifying repository document revisions and part integrity during
 * candidate review.
 */
@FunctionalInterface
public interface RepositoryEvidenceStore {

    /** Identifies one exact repository document revision to verify. */
    record DocumentKey(String accountId, String graphId, String graphAddressId,
                       String docId, long expectedRevision) {
        public DocumentKey {
            requireNonBlank(accountId, "accountId");
            requireNonBlank(graphId, "graphId");
            requireNonBlank(graphAddressId, "graphAddressId");
            requireNonBlank(docId, "docId");
            if (expectedRevision < 1) {
                throw new IllegalArgumentException("expectedRevision must be >= 1");
            }
        }

        /** Convenience factory when {@code graphAddressId} equals {@code docId}. */
        public static DocumentKey of(String accountId, String graphId, String docId,
                                     long expectedRevision) {
            return new DocumentKey(accountId, graphId, docId, docId, expectedRevision);
        }
    }

    /** Expected part existence, SHA-256 digest, and byte-length assertion for one document part. */
    record PartExpectation(String partName, String expectedSha256, long expectedSizeBytes) {
        public PartExpectation {
            requireNonBlank(partName, "partName");
            expectedSha256 = expectedSha256 == null ? "" : expectedSha256;
            if (!expectedSha256.isEmpty() && !isLowercaseSha256(expectedSha256)) {
                throw new IllegalArgumentException("expectedSha256 must be 64 lowercase hex chars");
            }
            if (expectedSizeBytes < 0) {
                throw new IllegalArgumentException("expectedSizeBytes must be >= 0");
            }
        }
    }

    /** Authoritative stored metadata for one present document part. */
    record StoredPart(String partName, boolean present, String sha256, long sizeBytes) {
        public StoredPart {
            requireNonBlank(partName, "partName");
            sha256 = sha256 == null ? "" : sha256;
            if (sizeBytes < 0) {
                throw new IllegalArgumentException("sizeBytes must be >= 0");
            }
        }
    }

    /** Authoritative manifest view of one repository document revision. */
    record StoredDocument(String accountId, String graphId, String graphAddressId,
                          String docId, long revision, boolean tombstone,
                          Map<String, StoredPart> parts) {
        public StoredDocument {
            requireNonBlank(accountId, "accountId");
            requireNonBlank(graphId, "graphId");
            requireNonBlank(graphAddressId, "graphAddressId");
            requireNonBlank(docId, "docId");
            if (revision < 1) {
                throw new IllegalArgumentException("revision must be >= 1");
            }
            parts = Map.copyOf(Objects.requireNonNull(parts, "parts"));
        }
    }

    /**
     * Fetches the authoritative manifest for {@code key}, throwing {@link EvidenceAccessException}
     * on missing, unauthorized, wrong-revision, corrupt, or unavailable documents.
     */
    StoredDocument fetchDocument(DocumentKey key) throws EvidenceAccessException;

    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    private static boolean isLowercaseSha256(String value) {
        if (value.length() != 64) {
            return false;
        }
        for (int i = 0; i < 64; i++) {
            char c = value.charAt(i);
            if ((c < '0' || c > '9') && (c < 'a' || c > 'f')) {
                return false;
            }
        }
        return true;
    }
}
