package ai.protomolt.proto.registry;

import com.google.protobuf.ByteString;

import java.util.Objects;

/**
 * Outcome of registering a binary {@code google.protobuf.FileDescriptorSet} under a subject.
 *
 * @param schema      registered or replayed subject version
 * @param artifact    preserved binary descriptor-set artifact metadata and exact bytes
 * @param operationId echoed operation identifier, or empty when none was supplied
 * @param replayed    {@code true} when answered from an existing version or operation ledger replay
 */
public record DescriptorRegistrationResult(
        StoredSchema schema,
        Artifact artifact,
        String operationId,
        boolean replayed) {

    /**
     * Preserved binary descriptor-set payload and deterministic fingerprints for a subject version.
     *
     * @param entryFile            resolved entry {@code .proto} file name within the set
     * @param descriptorSha256     lowercase SHA-256 hex digest of the exact {@code descriptorSet} bytes
     * @param canonicalFingerprint deterministic sorted-file closure SHA-256 hex digest
     * @param descriptorSet        exact registered {@code FileDescriptorSet} bytes
     */
    public record Artifact(
            String entryFile,
            String descriptorSha256,
            String canonicalFingerprint,
            ByteString descriptorSet) {

        public Artifact {
            Objects.requireNonNull(entryFile, "entryFile");
            if (entryFile.isBlank()) {
                throw new IllegalArgumentException("entryFile must not be blank");
            }
            DescriptorSetArtifacts.requireFingerprint(descriptorSha256);
            DescriptorSetArtifacts.requireFingerprint(canonicalFingerprint);
            Objects.requireNonNull(descriptorSet, "descriptorSet");
            if (descriptorSet.isEmpty()) {
                throw new IllegalArgumentException("descriptorSet must not be empty");
            }
        }
    }

    public DescriptorRegistrationResult {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(artifact, "artifact");
        operationId = operationId == null ? "" : operationId.trim();
    }

    /** Resolved entry {@code .proto} file name within {@link #descriptorSet()}. */
    public String entryFile() {
        return artifact.entryFile();
    }

    /** Lowercase SHA-256 hex digest of the exact {@link #descriptorSet()} bytes. */
    public String descriptorSha256() {
        return artifact.descriptorSha256();
    }

    /** Deterministic sorted-file closure SHA-256 hex digest. */
    public String canonicalFingerprint() {
        return artifact.canonicalFingerprint();
    }

    /** Exact registered {@code FileDescriptorSet} bytes. */
    public ByteString descriptorSet() {
        return artifact.descriptorSet();
    }
}
