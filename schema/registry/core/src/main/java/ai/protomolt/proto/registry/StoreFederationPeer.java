package ai.protomolt.proto.registry;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * {@link FederationPeer} backed directly by a {@link SchemaRegistryStore} (such as
 * {@code GitSchemaRegistryStore} or {@link InMemorySchemaRegistryStore}).
 *
 * <p>Preserves exact binary {@code FileDescriptorSet} bytes, entry-file linkage, and operation
 * idempotency whenever a source version carries a binary descriptor artifact.</p>
 */
public final class StoreFederationPeer implements FederationPeer {

    private final SchemaRegistryStore store;
    private final String target;

    private StoreFederationPeer(SchemaRegistryStore store, String target) {
        this.store = Objects.requireNonNull(store, "store");
        this.target = Objects.requireNonNull(target, "target");
        if (target.isBlank()) {
            throw new IllegalArgumentException("target must not be blank");
        }
    }

    /** Creates a federation peer over {@code store} with a default target label. */
    public static StoreFederationPeer of(SchemaRegistryStore store) {
        Objects.requireNonNull(store, "store");
        return new StoreFederationPeer(store, "store:" + store.getClass().getSimpleName());
    }

    /** Creates a federation peer over {@code store} with an explicit sanitized {@code target} label. */
    public static StoreFederationPeer of(SchemaRegistryStore store, String target) {
        return new StoreFederationPeer(store, target);
    }

    /** Underlying schema registry store. */
    public SchemaRegistryStore store() {
        return store;
    }

    @Override
    public String target() {
        return target;
    }

    @Override
    public List<String> subjects() {
        return store.subjects();
    }

    @Override
    public List<FederatedVersion> history(String subject) {
        RegistrationSupport.requireSubject(subject);
        List<Integer> versions = store.versions(subject);
        if (versions.isEmpty()) {
            return List.of();
        }
        List<FederatedVersion> out = new ArrayList<>(versions.size());
        for (int versionNumber : versions) {
            StoredSchema stored = store.version(subject, versionNumber)
                    .orElseThrow(() -> new RegistryStoreException(
                            "Missing listed version " + versionNumber + " for subject " + subject));
            List<FederatedReference> refs = stored.references().stream()
                    .map(r -> new FederatedReference(
                            r.name(), r.subject(), Integer.toString(r.version())))
                    .toList();
            DescriptorRegistrationResult.Artifact artifact =
                    store.versionDescriptorArtifact(subject, versionNumber).orElse(null);
            out.add(new FederatedVersion(
                    subject,
                    Integer.toString(versionNumber),
                    stored.schemaText(),
                    refs,
                    artifact));
        }
        return List.copyOf(out);
    }

    @Override
    public Optional<String> compatibilityMode(String subject) {
        return Optional.of(
                store.compatibilityMode(subject).orElseGet(store::globalCompatibilityMode));
    }

    @Override
    public boolean supportsBinaryDescriptorSets() {
        return store.supportsDescriptorSets();
    }

    @Override
    public RegisteredVersion registerTextVersion(
            String subject,
            String schemaText,
            List<FederatedReference> references) throws RegistryStoreException {
        List<SchemaReference> storeRefs = toStoreReferences(subject, references);
        Optional<StoredSchema> existing = store.findByContent(subject, schemaText, storeRefs);
        if (existing.isPresent()) {
            return new RegisteredVersion(Integer.toString(existing.get().version()), false);
        }
        int beforeCount = store.versions(subject).size();
        StoredSchema registered = store.register(subject, schemaText, storeRefs);
        boolean created = store.versions(subject).size() > beforeCount;
        return new RegisteredVersion(Integer.toString(registered.version()), created);
    }

    @Override
    public RegisteredVersion registerBinaryVersion(
            String subject,
            DescriptorRegistrationResult.Artifact artifact,
            String operationId) throws RegistryStoreException {
        Objects.requireNonNull(artifact, "artifact");
        DescriptorRegistrationRequest request = new DescriptorRegistrationRequest(
                subject,
                artifact.descriptorSet(),
                artifact.entryFile(),
                operationId == null ? "" : operationId);
        DescriptorRegistrationResult result = store.registerDescriptorSet(request);
        return new RegisteredVersion(
                Integer.toString(result.schema().version()),
                !result.replayed());
    }

    private static List<SchemaReference> toStoreReferences(
            String subject,
            List<FederatedReference> references) {
        List<SchemaReference> refs = new ArrayList<>(references.size());
        for (FederatedReference ref : references) {
            int version;
            try {
                version = Integer.parseInt(ref.versionLabel());
            } catch (NumberFormatException e) {
                throw new InvalidSchemaException(
                        subject,
                        "non-numeric reference version '" + ref.versionLabel()
                                + "' for reference '" + ref.subject() + "'",
                        e);
            }
            refs.add(new SchemaReference(ref.name(), ref.subject(), version));
        }
        return refs;
    }
}
