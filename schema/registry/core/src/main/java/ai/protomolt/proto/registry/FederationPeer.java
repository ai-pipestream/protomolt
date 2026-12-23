package ai.protomolt.proto.registry;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Bidirectional subject/version endpoint contract for subject-selective registry federation across
 * Git-backed stores, Confluent-compatible schema registries, and Apicurio Registry v3.
 */
public interface FederationPeer {

    /**
     * One schema reference linking an import path in {@code schemaText} to another subject version.
     *
     * @param name         import path as written in the referencing {@code .proto} file
     * @param subject      referenced subject or artifact identifier in the owning peer
     * @param versionLabel version identifier of the referenced schema in the owning peer
     */
    record FederatedReference(String name, String subject, String versionLabel) {
        public FederatedReference {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(subject, "subject");
            Objects.requireNonNull(versionLabel, "versionLabel");
            if (name.isBlank() || subject.isBlank() || versionLabel.isBlank()) {
                throw new IllegalArgumentException(
                        "reference name, subject, and versionLabel must not be blank");
            }
        }
    }

    /**
     * One historical version of a subject read from a {@link FederationPeer}.
     *
     * @param subject        subject or artifact identifier
     * @param versionLabel   peer-assigned version label (e.g. {@code "1"})
     * @param schemaText     {@code .proto} schema text
     * @param references     direct schema references for this version
     * @param binaryArtifact optional preserved binary {@code FileDescriptorSet} artifact
     */
    record FederatedVersion(
            String subject,
            String versionLabel,
            String schemaText,
            List<FederatedReference> references,
            DescriptorRegistrationResult.Artifact binaryArtifact) {

        public FederatedVersion {
            Objects.requireNonNull(subject, "subject");
            Objects.requireNonNull(versionLabel, "versionLabel");
            Objects.requireNonNull(schemaText, "schemaText");
            references = List.copyOf(Objects.requireNonNull(references, "references"));
        }
    }

    /**
     * Result of registering or matching one version on a destination {@link FederationPeer}.
     *
     * @param versionLabel destination-assigned version label
     * @param created      {@code true} when a new version was written; {@code false} when matched
     */
    record RegisteredVersion(String versionLabel, boolean created) {
        public RegisteredVersion {
            Objects.requireNonNull(versionLabel, "versionLabel");
            if (versionLabel.isBlank()) {
                throw new IllegalArgumentException("versionLabel must not be blank");
            }
        }
    }

    /** Sanitized human-readable target identifier (never containing credentials). */
    String target();

    /** Lists all subjects or artifacts currently held by this peer. */
    List<String> subjects();

    /**
     * Returns the full ascending registration history of {@code subject}, or an empty list when
     * {@code subject} does not exist in this peer.
     *
     * @param subject subject or artifact identifier
     * @return immutable ascending version list
     */
    List<FederatedVersion> history(String subject);

    /**
     * Returns the effective compatibility mode configured on this peer for {@code subject}, or
     * empty when the peer delegates compatibility policy to the federation coordinator's default.
     *
     * @param subject target subject identifier
     * @return configured Confluent-vocabulary compatibility mode, when known
     */
    default Optional<String> compatibilityMode(String subject) {
        return Optional.empty();
    }

    /** Whether {@link #registerBinaryVersion} preserves exact binary {@code FileDescriptorSet} bytes. */
    default boolean supportsBinaryDescriptorSets() {
        return false;
    }

    /**
     * Registers (or idempotently resolves) a {@code .proto} text schema version with resolved
     * destination references.
     *
     * @param subject    destination subject or artifact identifier
     * @param schemaText {@code .proto} source text
     * @param references destination references in {@code destination} coordinates
     * @return destination version label and whether a new version was written
     * @throws IncompatibleRegistrationException on server-side compatibility refusal
     * @throws InvalidSchemaException            on server-side validity refusal
     * @throws RegistryStoreException            on transport, authentication, or storage failure
     */
    RegisteredVersion registerTextVersion(
            String subject,
            String schemaText,
            List<FederatedReference> references) throws RegistryStoreException;

    /**
     * Registers (or idempotently replays) an exact binary {@code FileDescriptorSet} artifact.
     *
     * @param subject     destination subject identifier
     * @param artifact    exact binary descriptor-set artifact
     * @param operationId optional idempotency key (empty when omitted)
     * @return destination version label and whether a new version was written
     * @throws RegistryStoreException on conflict, incompatibility, invalidity, or storage failure
     */
    default RegisteredVersion registerBinaryVersion(
            String subject,
            DescriptorRegistrationResult.Artifact artifact,
            String operationId) throws RegistryStoreException {
        throw new UnsupportedOperationException(
                "binary FileDescriptorSet registration is not supported by " + target());
    }
}
