package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.config.ConceptSchemeMounts;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.emit.parquet.ParquetRendererProvider;
import ai.protomolt.proto.repo.admission.BuiltinDocumentSchema;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.archive.RepositorySink;
import ai.protomolt.proto.repo.archive.RepositorySinkRenderers;
import ai.protomolt.proto.repo.archive.v1.ArchiveEntryFacts;
import ai.protomolt.proto.repo.v1.PublicationSchemaCondition;
import ai.protomolt.proto.repo.v1.RepositorySchemaAsset;
import ai.protomolt.proto.repo.v1.SchemaCompilationOrigin;
import ai.protomolt.proto.repo.v1.SchemaCompilationProvenance;
import ai.protomolt.proto.repo.v1.SchemaCompilerEvidence;
import com.google.protobuf.Descriptors;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Holds mutable pre-serving schema admission definitions, reflection schema sources,
 * concept-scheme mounts, and bounded sink renderer settings for a {@link RepoServices}
 * host so composition roots can supply co-mounted capabilities between construction and
 * transport startup while {@link RepoV2Wiring} and {@link RepositorySink} read live state.
 */
final class RepoSchemaMounts {

    private static final String TYPE_URL_PREFIX = "type.googleapis.com/";
    private static final String CONTRIBUTED_COMPILER_REASON =
            "Descriptor contributed by a co-mounted module";

    private volatile Map<String, DocumentSchemaAdmission.Definition> admittedSchemas =
            defaultAdmittedSchemas();
    private volatile ReflectedSchemas reflectedSchemas;
    private volatile ConceptSchemeMounts conceptSchemes;
    private volatile RepositorySinkRenderers sinkRenderers = RepositorySinkRenderers.none();
    private volatile RepositorySink.LeaseConfig sinkLeaseConfig =
            RepositorySink.LeaseConfig.DEFAULT;

    /**
     * Initializes mounts with optional startup concept-scheme files from the service
     * configuration; bound concept tags fail closed when no schemes are configured.
     *
     * @param initialConceptSchemePaths configured concept-scheme paths, possibly empty
     */
    RepoSchemaMounts(List<Path> initialConceptSchemePaths) {
        Objects.requireNonNull(initialConceptSchemePaths, "initialConceptSchemePaths");
        this.conceptSchemes = initialConceptSchemePaths.isEmpty()
                ? ConceptSchemeMounts.empty()
                : ConceptSchemeFiles.load(initialConceptSchemePaths);
    }

    /**
     * Returns the immutable map of currently admitted descriptor definitions keyed by type URL.
     *
     * @return admitted schema definitions beyond the built-in repository contract
     */
    Map<String, DocumentSchemaAdmission.Definition> admittedSchemas() {
        return admittedSchemas;
    }

    /**
     * Registers message and nested message descriptors contributed by co-mounted modules so
     * typed {@code Any} payloads of those types pass repository schema admission.
     *
     * @param contributed file descriptors contributed by co-mounted modules
     */
    void admitContributed(List<Descriptors.FileDescriptor> contributed) {
        Objects.requireNonNull(contributed);
        if (contributed.isEmpty()) {
            return;
        }
        var byTypeUrl = new HashMap<>(defaultAdmittedSchemas());
        for (var file : contributed) {
            for (var type : file.getMessageTypes()) {
                registerAdmitted(type, byTypeUrl);
            }
        }
        this.admittedSchemas = Map.copyOf(byTypeUrl);
    }

    /**
     * Attaches gRPC server-reflection schema sources and transfers their close ownership to
     * {@code owned}; rejects duplicate configuration to keep reflection provenance unambiguous.
     *
     * @param reflected open reflection schema sources
     * @param owned host resource registry taking close ownership
     */
    void bindReflectedSchemas(ReflectedSchemas reflected, OwnedResources owned) {
        Objects.requireNonNull(reflected);
        Objects.requireNonNull(owned);
        if (reflectedSchemas != null) {
            throw new IllegalStateException("Reflected schema sources are already configured");
        }
        owned.add(reflected);
        this.reflectedSchemas = reflected;
    }

    /**
     * Resolves an admitted schema definition from configured server-reflection sources when
     * no compiled-in or module-contributed definition matches {@code typeUrl}.
     *
     * @param typeUrl the full protobuf type URL requested at admission
     * @return the reflected definition, or {@code null} when unconfigured or unmatched
     */
    DocumentSchemaAdmission.Definition reflectedSchema(String typeUrl) {
        ReflectedSchemas reflected = reflectedSchemas;
        return reflected == null ? null : reflected.select(typeUrl);
    }

    /**
     * Returns the active concept-scheme mounts used for bound tag validation and filter expansion.
     *
     * @return the active {@link ConceptSchemeMounts}
     */
    ConceptSchemeMounts conceptSchemes() {
        return conceptSchemes;
    }

    /**
     * Replaces the mounted concept schemes before transports start serving.
     *
     * @param mounts validated concept-scheme mounts
     */
    void mountConceptSchemes(ConceptSchemeMounts mounts) {
        this.conceptSchemes = Objects.requireNonNull(mounts);
    }

    /**
     * Returns the enabled bounded renderer capabilities exposed through {@link RepositorySink}.
     *
     * @return the mounted {@link RepositorySinkRenderers}
     */
    RepositorySinkRenderers sinkRenderers() {
        return sinkRenderers;
    }

    /**
     * Replaces the bounded renderer capabilities exposed through {@link RepositorySink}.
     *
     * @param renderers enabled renderer capabilities and option descriptors
     */
    void mountRenderers(RepositorySinkRenderers renderers) {
        this.sinkRenderers = Objects.requireNonNull(renderers, "renderers");
    }

    /**
     * Returns the active lease timing configuration for durable {@link RepositorySink} jobs.
     *
     * @return the active {@link RepositorySink.LeaseConfig}
     */
    RepositorySink.LeaseConfig sinkLeaseConfig() {
        return sinkLeaseConfig;
    }

    /**
     * Overrides the lease timing configuration used by {@link RepositorySink} claim and settlement.
     *
     * @param leaseConfig non-null lease timing settings
     */
    void useSinkLeaseConfig(RepositorySink.LeaseConfig leaseConfig) {
        this.sinkLeaseConfig = Objects.requireNonNull(leaseConfig, "leaseConfig");
    }

    /**
     * Loads the standard bounded {@code Save as...} renderer providers enabled on standalone
     * and platform repository hosts.
     *
     * @return the default {@link RepositorySinkRenderers}
     */
    static RepositorySinkRenderers defaultSaveAsRenderers() {
        return RepositorySinkRenderers.load(
                RepoServices.class.getClassLoader(),
                Set.of(ParquetRendererProvider.PROVIDER_ID));
    }

    private static Map<String, DocumentSchemaAdmission.Definition> defaultAdmittedSchemas() {
        var byTypeUrl = new HashMap<String, DocumentSchemaAdmission.Definition>();
        registerAdmitted(ArchiveEntryFacts.getDescriptor(), byTypeUrl);
        return Map.copyOf(byTypeUrl);
    }

    private static void registerAdmitted(
            Descriptors.Descriptor type,
            Map<String, DocumentSchemaAdmission.Definition> out) {
        var closure = DescriptorFingerprints.closure(type);
        var bytes = closure.toByteString();
        String artifactSha;
        try {
            artifactSha = HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
        var metadata = RepositorySchemaAsset.newBuilder()
                .setTypeUrl(TYPE_URL_PREFIX + type.getFullName())
                .setArtifactSha256(artifactSha)
                .setSchema(PublicationSchemaCondition.newBuilder()
                        .setTypeName(type.getFullName())
                        .setDescriptorFingerprint(DescriptorFingerprints.fingerprint(closure)))
                .setCompilation(SchemaCompilationProvenance.newBuilder()
                        .setOrigin(SchemaCompilationOrigin.SCHEMA_COMPILATION_ORIGIN_IMPORTED_DESCRIPTOR)
                        .setEvidence(SchemaCompilerEvidence.SCHEMA_COMPILER_EVIDENCE_UNKNOWN)
                        .setUnknownCompilerReason(CONTRIBUTED_COMPILER_REASON)
                        .setAdmissionRuntime(BuiltinDocumentSchema.admissionRuntime()))
                .build();
        out.put(
                metadata.getTypeUrl(),
                new DocumentSchemaAdmission.Definition(metadata, bytes, Optional.empty()));
        for (var nested : type.getNestedTypes()) {
            registerAdmitted(nested, out);
        }
    }
}
