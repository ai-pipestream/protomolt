package ai.protomolt.proto.registry;

import com.google.protobuf.ByteString;

import java.util.List;
import java.util.Optional;

/**
 * Subject/version schema and descriptor-artifact store, the persistence contract behind the
 * registry server.
 *
 * <p>Subjects hold ascending 1-based versions; every registered schema also gets a
 * {@code globalId} unique and monotonic across the whole store. Content identity (schema text
 * plus references) makes registration idempotent: registering identical content returns the
 * existing version unchanged.</p>
 *
 * <h2>Registration pipeline</h2>
 * <ol>
 *   <li>every {@link SchemaReference} must already exist ({@link ReferenceNotFoundException});</li>
 *   <li>content-identical registrations short-circuit to the existing version;</li>
 *   <li>the {@link WriteGate}, when configured, sees the subject's full history and effective
 *       compatibility mode (per-subject, falling back to global) unless that mode is
 *       {@code NONE} — violations become {@link IncompatibleRegistrationException};</li>
 *   <li>the candidate is compiled together with its resolved transitive reference texts, so
 *       unparseable or unlinkable schemas are rejected ({@link InvalidSchemaException}).</li>
 * </ol>
 *
 * <p>Compatibility modes are opaque validated strings from the Confluent vocabulary
 * ({@link CompatibilityModes}); setters throw {@link IllegalArgumentException} for anything
 * else.</p>
 */
public interface SchemaRegistryStore extends SchemaVersionView, AutoCloseable {

    /** All subjects holding at least one version, sorted lexicographically. */
    @Override
    List<String> subjects();

    /** Versions of the subject in ascending order; empty for an unknown subject. */
    List<Integer> versions(String subject);

    /** The given version of the subject, when both exist. */
    @Override
    Optional<StoredSchema> version(String subject, int version);

    /** The subject's highest version, when the subject exists. */
    @Override
    Optional<StoredSchema> latest(String subject);

    /** The schema registered under the given store-wide id. */
    Optional<StoredSchema> byGlobalId(int globalId);

    /** Whether this store persists compiled descriptor-set artifacts. */
    default boolean supportsDescriptorSets() {
        return false;
    }

    /**
     * Loads a compiled descriptor set by its lowercase SHA-256 content fingerprint.
     *
     * <p>Implementations that do not support descriptor artifacts return empty. The built-in
     * in-memory and Git stores support them.</p>
     */
    default Optional<ByteString> descriptorSet(String fingerprint) {
        return Optional.empty();
    }

    /**
     * Stores a compiled descriptor set under its lowercase SHA-256 content fingerprint.
     * Repeating the same write is idempotent.
     *
     * @throws UnsupportedOperationException when the implementation has no descriptor store
     * @throws IllegalArgumentException when the fingerprint is malformed or does not match bytes
     */
    default void putDescriptorSet(String fingerprint, ByteString descriptorSet) {
        throw new UnsupportedOperationException("descriptor artifacts are not supported");
    }

    /**
     * Registers a compiled binary {@code FileDescriptorSet} under the target subject, preserving
     * exact descriptor bytes, enforcing linkage and compatibility rules, and honoring optional
     * {@code operationId} idempotency and conflict refusal.
     *
     * @param request binary descriptor registration request
     * @return registration outcome with preserved bytes and fingerprints
     * @throws OperationConflictException              when {@code operationId} was committed with different intent
     * @throws IncompatibleRegistrationException       when the write gate reports compatibility violations
     * @throws InvalidSchemaException                  when the descriptor set fails validation or linkage
     * @throws ConcurrentRegistrationConflictException when concurrent writes win optimistic compare-and-swap
     * @throws RegistryStoreException                  on storage failure
     * @throws UnsupportedOperationException           when binary descriptor registration is unsupported
     */
    default DescriptorRegistrationResult registerDescriptorSet(DescriptorRegistrationRequest request)
            throws RegistryStoreException {
        throw new UnsupportedOperationException(
                "binary FileDescriptorSet registration is not supported");
    }

    /**
     * Returns the exact preserved binary {@code FileDescriptorSet} artifact for the given subject
     * version when that version was registered or federated with binary descriptor bytes.
     *
     * <p>Empty means the version was registered as text. A version recorded as binary whose bytes
     * the store cannot find is an error, never empty: a caller such as federation would otherwise
     * register the derived text in place of the binary.</p>
     *
     * @param subject subject name
     * @param version 1-based subject version
     * @return preserved binary descriptor artifact, or empty for text-only registrations
     * @throws RegistryStoreException when the version is recorded as binary but its bytes are
     *                                missing or do not match the recorded fingerprint
     */
    default Optional<DescriptorRegistrationResult.Artifact> versionDescriptorArtifact(
            String subject,
            int version) {
        return Optional.empty();
    }

    /**
     * Returns the exact preserved binary {@code FileDescriptorSet} bytes for the given subject
     * version when present.
     *
     * @param subject subject name
     * @param version 1-based subject version
     * @return preserved binary {@code FileDescriptorSet} bytes, or empty
     */
    default Optional<ByteString> versionDescriptorSet(String subject, int version) {
        return versionDescriptorArtifact(subject, version)
                .map(DescriptorRegistrationResult.Artifact::descriptorSet);
    }

    /**
     * The subject's version whose content (schema text plus references) is identical to the
     * candidate — the idempotent-lookup counterpart of {@link #register}.
     */
    Optional<StoredSchema> findByContent(String subject, String schemaText, List<SchemaReference> references);

    /**
     * Registers a schema under the subject, running the full registration pipeline (see the
     * class javadoc). Identical content returns the existing version unchanged.
     *
     * @throws ReferenceNotFoundException        when a reference does not exist in the store
     * @throws IncompatibleRegistrationException when the write gate reports violations
     * @throws InvalidSchemaException            when the candidate fails to compile
     * @throws RegistryStoreException            on storage failure
     */
    StoredSchema register(String subject, String schemaText, List<SchemaReference> references)
            throws RegistryStoreException;

    /** The subject's own compatibility mode; empty when unset (the global mode applies). */
    Optional<String> compatibilityMode(String subject);

    /**
     * Sets the subject's compatibility mode.
     *
     * @throws IllegalArgumentException for a mode outside the Confluent vocabulary
     */
    void setCompatibilityMode(String subject, String mode);

    /** The store-wide compatibility mode; defaults to {@link CompatibilityModes#DEFAULT_GLOBAL}. */
    String globalCompatibilityMode();

    /**
     * Sets the store-wide compatibility mode.
     *
     * @throws IllegalArgumentException for a mode outside the Confluent vocabulary
     */
    void setGlobalCompatibilityMode(String mode);

    /**
     * Drops any cached view so the next read reflects external changes to the backing storage
     * (e.g. a {@code git pull} done out-of-band). No-op for stores without external state.
     */
    default void refresh() {
    }

    @Override
    void close();

    /**
     * Write-gate seam: compatibility enforcement plugs in here without this module depending
     * on any particular checker.
     */
    interface WriteGate {

        /**
         * Returns violations (empty = allowed).
         *
         * @param subject    subject being registered
         * @param mode       the subject's effective compatibility mode (never {@code NONE};
         *                   the store skips the gate for {@code NONE})
         * @param history    the subject's full existing history, ascending by version
         * @param schemaText candidate schema text
         * @param references candidate references, already verified to exist in {@code store}
         * @param store      the store, for resolving reference texts
         */
        List<String> validate(String subject, String mode, List<StoredSchema> history,
                              String schemaText, List<SchemaReference> references,
                              SchemaRegistryStore store);
    }
}
