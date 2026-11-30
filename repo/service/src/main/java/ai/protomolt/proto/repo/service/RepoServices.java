package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.engine.DriveProvisioner;

import ai.protomolt.proto.repo.spi.ArchiveRepository;
import ai.protomolt.proto.repo.spi.CallerIdentityExpansion;

import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.authz.CallerResolver;
import ai.protomolt.proto.authz.OidcConsoleSessions;
import ai.protomolt.proto.authz.RequestCallerResolver;
import ai.protomolt.proto.http.connect.ConnectGateway;
import ai.protomolt.proto.http.connect.ConnectLimits;
import ai.protomolt.proto.authz.grpc.ApiTokenServerInterceptor;
import ai.protomolt.proto.repo.blob.spi.BlobStore;
import ai.protomolt.proto.repo.container.ledger.DriveLedger;
import ai.protomolt.proto.repo.container.ledger.DriveRecord;
import ai.protomolt.proto.asset.bridge.BridgeEngine;
import ai.protomolt.proto.repo.container.ledger.LedgerDatabase;
import ai.protomolt.proto.repo.container.ledger.Tx;
import ai.protomolt.proto.repo.v1.DriveType;
import com.sun.net.httpserver.HttpHandler;
import io.grpc.BindableService;
import io.grpc.ServerServiceDefinition;
import io.grpc.Server;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import io.grpc.services.HealthStatusManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;

/**
 * The repo service set, transport-agnostic: one factory wires the whole
 * claim-check stack and hands out the gRPC services, so the same set can be
 * embedded in-JVM or run standalone — no DI framework, this factory is the
 * SPI.
 *
 * <p>Same-JVM embedding uses {@link #startInProcess(String)}: the in-process
 * transport is zero-copy (no sockets, no serialization round-trip) while
 * keeping full gRPC semantics (interceptors, deadlines, status codes), which
 * is how a host server mounts the repository alongside its own services and
 * how the integration tests boot the stack. Standalone deployment uses
 * {@link #startNetty(int, String, CallerResolver)}: TCP via Netty, plus the gRPC health-status and
 * reflection services; {@link RepoServiceMain} is exactly that path driven
 * from the environment.
 *
 * <p>Boot order (in {@link #build(RepoServiceConfig)}): ledger database
 * (pool → Flyway migration → validated JPA mappings) → transaction wrapper +
 * drive ledger → blob provider (S3, Redis, or S3 with Redis cache) → the
 * parts-based catalog and v2 accession service alongside the v2 document
 * archive and drive services. Construction fails fast (migrations, mapping
 * validation) — nothing starts lazily. Every server's call executor is a
 * virtual-thread-per-task executor: every handler is plain blocking code
 * (JDBC, S3), and a blocked call parks its virtual thread instead of a
 * carrier, so no offload/directExecutor tricks are needed.
 *
 * <p>Seeded default account ({@code DOCUMENT_PLATFORM_SEED_ACCOUNT_ID}):
 * standalone deployments without an account-service name ONE seed account in
 * the environment, and {@link #seedAccountDrives()} idempotently ensures its
 * two provisioning-time drives ({@code intake} and {@code pipeline}) exist.
 * Seeding is deliberately NOT part of {@code build()}: {@link RepoServiceMain}
 * opts in after building, and embedded hosts ({@link #startInProcess(String)})
 * call the method themselves when they want it. Unset/blank = no seeding.
 *
 * <p>Bulk uploads are served by {@link #startHttp(int, String, RepositoryConsole)}: the streaming HTTP
 * route whose body flows to object storage without buffering, next to the
 * unary gRPC API.
 */
public final class RepoServices implements AutoCloseable {
    private final ReaderHostOptions readerHost;
    private boolean readerHostFenced;

    private static final Logger LOG = LoggerFactory.getLogger(RepoServices.class);
    /** The Connect gateway's message bound, the same as the gRPC transports' inbound limit. */
    private static final int CONNECT_MESSAGE_BYTES = 10 * 1024 * 1024;

    private final RepoServiceConfig config;
    private final LedgerDatabase database;
    private final Tx tx;
    private final DriveLedger driveLedger;
    private final OwnedResources owned = new OwnedResources();
    private final BlobStore blobStore;
    private boolean lifecycleStarted;
    private final UnaryRequestAdmission archiveIngress;
    private final ai.protomolt.proto.repo.engine.ArchivePutAdmission archiveAdmission;
    private final ai.protomolt.proto.repo.engine.ArchiveGetAdmission archiveReadAdmission;
    private final DocumentArchiveRepository archiveRepository;
    private final ai.protomolt.proto.repo.archive.DocumentArchiveGrpcService archiveGrpcService;
    private final boolean managedStorageQualified;
    private final java.util.UUID readerIncarnation;
    private boolean readerIncarnationFenced;
    private boolean readerIncarnationQuiesced;
    /** The host read byte budget shared by v2 document reads and streamed rendition reads. */
    private final ReadByteBudget readBudget;
    private final DriveProvisioner driveProvisioner;
    private final ai.protomolt.proto.repo.spi.DriveRepository driveOperations;
    private final List<BindableService> services;
    private final ExternalPublicationHostConfig externalConfig;
    private final ai.protomolt.proto.grpc.profile.ServiceProfileRepository externalProfiles;
    private final ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver externalCredentials;
    private final ai.protomolt.proto.registry.ConfigDocumentStore externalConfigStore;

    // The parts-based v2 stack: the catalog lives in its own schema on the ledger
    // database, and v2 drives resolve per account through the drive ledger onto this
    // host's blob store.
    private final ai.protomolt.proto.repo.catalog.PostgresCatalog catalog;
    private final ai.protomolt.proto.repo.accession.DocumentUploads v2Uploads;
    private final ai.protomolt.proto.repo.accession.DocumentSaves.Drives v2Drives;
    private final ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Resolver v2Resolver;
    private final ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Limits v2Limits;
    private final ai.protomolt.proto.repo.accession.OutboxRelay v2OutboxRelay;
    private final ai.protomolt.proto.repo.archive.DocumentArchive v2Archive;
    private final ai.protomolt.proto.repo.archive.RepositorySink v2Sink;
    // One caller mapping for the document, drive and archive services; account
    // bindings are set before serving (withAccountBindings).
    private final RepoCallerBindings callerBindings = new RepoCallerBindings();
    // The catalog supplier reads the field this constructor assigns later; the
    // rebinding touches the catalog only once the services are serving.
    private final RepoStepSaveRebinding stepSave = new RepoStepSaveRebinding(this::stepGrantCatalog, callerBindings);

    {
        // Principals whose account binding lists intake writers save through grants the
        // host keeps in the catalog; like the step rebinding, it reads the catalog only
        // once the services are serving.
        callerBindings.provisionWriters(new RepoBindingWriters(this::stepGrantCatalog));
    }

    private ai.protomolt.proto.repo.catalog.PostgresCatalog stepGrantCatalog() {
        return catalog;
    }

    /** Schema the parts-based catalog migrates into when co-hosted with the ledger. */
    private static final String V2_CATALOG_SCHEMA = "repo_catalog";
    /** Schemas admitted beyond the repository contract, keyed by type URL; set before serving. */
    private volatile java.util.Map<String, ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Definition>
            admittedSchemas = defaultAdmittedSchemas();

    private static java.util.Map<String, ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Definition>
            defaultAdmittedSchemas() {
        var byTypeUrl = new java.util.HashMap<String, ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Definition>();
        registerAdmitted(ai.protomolt.proto.repo.archive.v1.ArchiveEntryFacts.getDescriptor(), byTypeUrl);
        return java.util.Map.copyOf(byTypeUrl);
    }

    /**
     * Admits the message types of descriptors co-mounted modules contributed (the parse
     * module's fleet document model), so typed {@code Any} content of those types
     * resolves at admission instead of refusing. Composition roots call this after
     * {@code build} and before any transport starts serving.
     *
     * @param contributed the contributed file descriptors
     * @return this instance, for chaining
     */
    public RepoServices withAdmittedSchemas(java.util.List<com.google.protobuf.Descriptors.FileDescriptor> contributed) {
        java.util.Objects.requireNonNull(contributed);
        if (contributed.isEmpty()) {
            return this;
        }
        var byTypeUrl = new java.util.HashMap<String, ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Definition>(
                defaultAdmittedSchemas());
        for (var file : contributed) {
            for (var type : file.getMessageTypes()) {
                registerAdmitted(type, byTypeUrl);
            }
        }
        this.admittedSchemas = java.util.Map.copyOf(byTypeUrl);
        return this;
    }

    /** Schema sources read over gRPC server reflection; none until a composition root supplies them. */
    private volatile ReflectedSchemas reflectedSchemas;

    /**
     * Admits typed {@code Any} content whose message a named gRPC server defines, read from
     * that server over server reflection at each admission that needs it. Types the
     * repository contract or a co-mounted module defines are never asked of it. These
     * services own the sources from here on and close them. Composition roots call this
     * after {@code build} and before any transport starts serving.
     *
     * @param reflected the open reflection sources
     * @return this instance, for chaining
     */
    public RepoServices withReflectedSchemas(ReflectedSchemas reflected) {
        java.util.Objects.requireNonNull(reflected);
        if (reflectedSchemas != null) {
            throw new IllegalStateException("Reflected schema sources are already configured");
        }
        owned.add(reflected);
        this.reflectedSchemas = reflected;
        return this;
    }

    private ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Definition reflectedSchema(String typeUrl) {
        ReflectedSchemas reflected = reflectedSchemas;
        return reflected == null ? null : reflected.select(typeUrl);
    }

    /** The host's mounted concept schemes; none until a composition root supplies them. */
    private volatile ai.protomolt.proto.config.ConceptSchemeMounts conceptSchemes =
            ai.protomolt.proto.config.ConceptSchemeMounts.empty();

    /**
     * Mounts the concept schemes that decide bound {@code ConceptRef} tags at save and
     * expand {@code DocumentFilter.concept} in {@code ListDocuments} and
     * {@code ResolveLink} (requirements §17). Until a composition root calls this, the
     * host mounts none: a bound tag refuses fail-closed ({@code concept.unmounted}) and a
     * concept filter is FAILED_PRECONDITION. Composition roots call this after
     * {@code build} and before any transport starts serving, typically with
     * {@link ai.protomolt.proto.config.ConceptSchemeMounts#follow} over the host's config lane.
     *
     * @param mounts the mounted schemes
     * @return this instance, for chaining
     */
    public RepoServices withConceptSchemes(ai.protomolt.proto.config.ConceptSchemeMounts mounts) {
        this.conceptSchemes = java.util.Objects.requireNonNull(mounts);
        return this;
    }

    /** Enabled bounded renderer capabilities exposed by {@link #repositorySink()}; none until set. */
    private volatile ai.protomolt.proto.repo.archive.RepositorySinkRenderers sinkRenderers =
            ai.protomolt.proto.repo.archive.RepositorySinkRenderers.none();

    /**
     * Mounts the bounded renderer capabilities exposed through {@code RepositorySinkService} for
     * capability discovery and conversion before repository publication. Until a composition root
     * calls this, direct protobuf publication works and capability discovery reports zero
     * conversion providers.
     *
     * @param renderers the enabled renderer capabilities and options descriptors
     * @return this instance, for chaining
     */
    public RepoServices withRenderers(ai.protomolt.proto.repo.archive.RepositorySinkRenderers renderers) {
        this.sinkRenderers = java.util.Objects.requireNonNull(renderers, "renderers");
        return this;
    }

    /**
     * Loads the standard bounded {@code Save as...} renderer providers enabled on standalone and
     * platform repository hosts ({@link ai.protomolt.proto.emit.parquet.ParquetRendererProvider#PROVIDER_ID}).
     *
     * @return the enabled {@link ai.protomolt.proto.repo.archive.RepositorySinkRenderers}
     */
    public static ai.protomolt.proto.repo.archive.RepositorySinkRenderers defaultSaveAsRenderers() {
        return ai.protomolt.proto.repo.archive.RepositorySinkRenderers.load(
                RepoServices.class.getClassLoader(),
                java.util.Set.of(ai.protomolt.proto.emit.parquet.ParquetRendererProvider.PROVIDER_ID));
    }

    /**
     * Loads and validates {@code ConceptScheme} definitions from files or directories.
     *
     * <p>Each entry in {@code paths} may be:
     * <ul>
     *   <li>a directory whose immediate {@code .pb} or {@code .binpb} files
     *       are loaded (scheme ID = filename stem before the extension),</li>
     *   <li>a file path {@code /path/to/<schemeId>.{pb,binpb}} (scheme ID = filename stem), or</li>
     *   <li>an explicit {@code <schemeId>=/path/to/file.{pb,binpb}} specification.</li>
     * </ul>
     *
     * <p>Every loaded scheme is validated through {@link ai.protomolt.proto.config.ConceptSchemeMounts#follow};
     * any unreadable file, duplicate scheme ID, or validation refusal fails fast with
     * {@link IllegalArgumentException}.
     *
     * @param paths paths to concept scheme files or directories
     * @return the validated {@link ai.protomolt.proto.config.ConceptSchemeMounts}
     */
    public static ai.protomolt.proto.config.ConceptSchemeMounts loadConceptSchemes(
            java.util.List<java.nio.file.Path> paths) {
        java.util.Objects.requireNonNull(paths, "paths");
        if (paths.isEmpty()) {
            return ai.protomolt.proto.config.ConceptSchemeMounts.empty();
        }
        var loaded = new java.util.LinkedHashMap<String, ai.protomolt.proto.config.ConfigSource.Fetched>();
        for (java.nio.file.Path entry : paths) {
            java.util.Objects.requireNonNull(entry, "path entry");
            String raw = entry.toString();
            int eq = raw.indexOf('=');
            if (eq > 0 && !java.nio.file.Files.exists(entry)) {
                String schemeId = raw.substring(0, eq).trim();
                java.nio.file.Path file = java.nio.file.Path.of(raw.substring(eq + 1).trim());
                loadSingleConceptSchemeFile(schemeId, file, loaded);
                continue;
            }
            if (!java.nio.file.Files.exists(entry)) {
                throw new IllegalArgumentException("Concept scheme path does not exist: " + entry);
            }
            if (java.nio.file.Files.isDirectory(entry)) {
                try (var stream = java.nio.file.Files.list(entry)) {
                    var files = stream
                            .filter(java.nio.file.Files::isRegularFile)
                            .filter(RepoServices::isSupportedConceptSchemeFile)
                            .sorted(java.util.Comparator.comparing(p -> p.getFileName().toString()))
                            .toList();
                    for (java.nio.file.Path file : files) {
                        loadSingleConceptSchemeFile(schemeIdFromFileName(file), file, loaded);
                    }
                } catch (IOException failure) {
                    throw new IllegalArgumentException(
                            "Failed to list concept scheme directory " + entry + ": " + failure.getMessage(),
                            failure);
                }
            } else {
                loadSingleConceptSchemeFile(schemeIdFromFileName(entry), entry, loaded);
            }
        }
        if (loaded.isEmpty()) {
            return ai.protomolt.proto.config.ConceptSchemeMounts.empty();
        }
        var schemeIds = new java.util.ArrayList<String>(loaded.size());
        var bySubject = new java.util.LinkedHashMap<String, ai.protomolt.proto.config.ConfigSource.Fetched>();
        for (var e : loaded.entrySet()) {
            schemeIds.add(e.getKey());
            bySubject.put(ai.protomolt.proto.config.ConceptSchemeMounts.SUBJECT_PREFIX + e.getKey(), e.getValue());
        }
        ai.protomolt.proto.config.ConfigSource source = subject -> java.util.Optional.ofNullable(bySubject.get(subject));
        try (var distributed = ai.protomolt.proto.config.DistributedConfig.over(source)) {
            var mounts = ai.protomolt.proto.config.ConceptSchemeMounts.follow(distributed, schemeIds);
            var refresh = distributed.refresh();
            if (!refresh.refused().isEmpty()) {
                var first = refresh.refused().getFirst();
                throw new IllegalArgumentException(
                        "Invalid concept scheme '" + first.subject() + "': " + first.reason());
            }
            return mounts;
        }
    }

    private static boolean isSupportedConceptSchemeFile(java.nio.file.Path file) {
        String name = file.getFileName().toString().toLowerCase(java.util.Locale.ROOT);
        return name.endsWith(".pb") || name.endsWith(".binpb");
    }

    private static String schemeIdFromFileName(java.nio.file.Path file) {
        String name = file.getFileName().toString();
        String lower = name.toLowerCase(java.util.Locale.ROOT);
        if (lower.endsWith(".binpb")) {
            return name.substring(0, name.length() - ".binpb".length());
        }
        if (lower.endsWith(".pb")) {
            return name.substring(0, name.length() - ".pb".length());
        }
        return name;
    }

    private static void loadSingleConceptSchemeFile(
            String schemeId,
            java.nio.file.Path file,
            java.util.Map<String, ai.protomolt.proto.config.ConfigSource.Fetched> out) {
        if (schemeId == null || schemeId.isBlank()) {
            throw new IllegalArgumentException("Concept scheme ID must not be blank for file: " + file);
        }
        if (!java.nio.file.Files.isRegularFile(file)) {
            throw new IllegalArgumentException("Concept scheme file does not exist: " + file);
        }
        if (!isSupportedConceptSchemeFile(file)) {
            throw new IllegalArgumentException(
                    "Concept scheme file must be a binary protobuf (.pb or .binpb): " + file);
        }
        if (out.containsKey(schemeId)) {
            throw new IllegalArgumentException("Duplicate concept scheme ID '" + schemeId + "' at " + file);
        }
        try {
            ai.protomolt.proto.types.ConceptScheme scheme =
                    ai.protomolt.proto.types.ConceptScheme.parseFrom(
                            java.nio.file.Files.readAllBytes(file));
            byte[] encoded = scheme.toByteArray();
            String version = java.util.HexFormat.of().formatHex(
                    java.security.MessageDigest.getInstance("SHA-256").digest(encoded)).substring(0, 16);
            out.put(schemeId, new ai.protomolt.proto.config.ConfigSource.Fetched(version, encoded));
        } catch (IOException | java.security.NoSuchAlgorithmException failure) {
            throw new IllegalArgumentException(
                    "Failed to load concept scheme '" + schemeId + "' from " + file + ": " + failure.getMessage(),
                    failure);
        }
    }

    /**
     * Binds scoped callers to the accounts and ACL identities {@code resolver} names. The
     * document, drive and archive services all read the same binding. Until a composition
     * root calls this, a scoped caller is bound to no account and every account-addressed
     * call refuses it; process authority is unaffected. Composition roots call this after
     * {@code build} and before any transport starts serving.
     *
     * @param resolver the account-binding source
     * @return this instance, for chaining
     */
    public RepoServices withAccountBindings(AccountBindingResolver resolver) {
        callerBindings.use(resolver);
        return this;
    }

    /**
     * Expands every scoped caller's ACL identities along the identity links {@code source}
     * supplies, read again for each bound call so a refreshed link set applies at once.
     * Composition roots call this before any transport starts serving.
     *
     * @param source the current identity expansion
     * @return this instance, for chaining
     */
    public RepoServices withIdentityExpansion(Supplier<CallerIdentityExpansion> source) {
        callerBindings.expandIdentities(source);
        return this;
    }

    private static void registerAdmitted(com.google.protobuf.Descriptors.Descriptor type,
            java.util.Map<String, ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Definition> out) {
        var closure = ai.protomolt.proto.descriptors.DescriptorFingerprints.closure(type);
        var bytes = closure.toByteString();
        String artifactSha;
        try {
            artifactSha = java.util.HexFormat.of().formatHex(
                    java.security.MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (java.security.NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
        var metadata = ai.protomolt.proto.repo.v1.RepositorySchemaAsset.newBuilder()
                .setTypeUrl("type.googleapis.com/" + type.getFullName())
                .setArtifactSha256(artifactSha)
                .setSchema(ai.protomolt.proto.repo.v1.PublicationSchemaCondition.newBuilder()
                        .setTypeName(type.getFullName())
                        .setDescriptorFingerprint(ai.protomolt.proto.descriptors.DescriptorFingerprints.fingerprint(closure)))
                .setCompilation(ai.protomolt.proto.repo.v1.SchemaCompilationProvenance.newBuilder()
                        .setOrigin(ai.protomolt.proto.repo.v1.SchemaCompilationOrigin.SCHEMA_COMPILATION_ORIGIN_IMPORTED_DESCRIPTOR)
                        .setEvidence(ai.protomolt.proto.repo.v1.SchemaCompilerEvidence.SCHEMA_COMPILER_EVIDENCE_UNKNOWN)
                        .setUnknownCompilerReason("Descriptor contributed by a co-mounted module")
                        .setAdmissionRuntime(ai.protomolt.proto.repo.admission.BuiltinDocumentSchema.admissionRuntime()))
                .build();
        out.put(metadata.getTypeUrl(),
                new ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Definition(metadata, bytes, java.util.Optional.empty()));
        for (var nested : type.getNestedTypes()) {
            registerAdmitted(nested, out);
        }
    }

    private final List<GrpcServerLifetime> servers = new CopyOnWriteArrayList<>();
    private final List<UploadHttpServer> httpServers = new CopyOnWriteArrayList<>();
    private final List<Thread> lifecycleThreads = new CopyOnWriteArrayList<>();
    private volatile boolean lifecycleClosed;

    private RepoServices(RepoServiceConfig config) {
        this(config, BridgeEngine.standard());
    }

    private RepoServices(RepoServiceConfig config, BridgeEngine bridges) {
        this(config, bridges, ai.protomolt.proto.repo.blob.spi.BlobStores.discover());
    }

    RepoServices(RepoServiceConfig config, BridgeEngine bridges, ai.protomolt.proto.repo.blob.spi.BlobStores providers) {
        this(config, bridges, providers, null, null, null, null, null, null);
    }

    /** Internal local qualification path; transport allocation is not yet bounded. */
    RepoServices(RepoServiceConfig config, BridgeEngine bridges,
            ai.protomolt.proto.repo.blob.spi.BlobStores providers, BoundedArchiveProfile bounded) {
        this(config, bridges, providers, java.util.Objects.requireNonNull(bounded), null, null, null, null, null);
    }

    RepoServices(RepoServiceConfig config, BridgeEngine bridges,
            ai.protomolt.proto.repo.blob.spi.BlobStores providers, BoundedArchiveProfile bounded,
            ReaderHostOptions readerHost) {
        this(config, bridges, providers, bounded, readerHost, null, null, null, null);
    }

    RepoServices(RepoServiceConfig config, BridgeEngine bridges,
            ai.protomolt.proto.repo.blob.spi.BlobStores providers, BoundedArchiveProfile bounded,
            ReaderHostOptions readerHost,
            ExternalPublicationHostConfig externalConfig,
            ai.protomolt.proto.grpc.profile.ServiceProfileRepository externalProfiles,
            ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver externalCredentials,
            ai.protomolt.proto.registry.ConfigDocumentStore externalConfigStore) {
        if (externalConfig != null && bounded != null) {
            throw new IllegalArgumentException(
                    "External publication is not available in the bounded archive profile");
        }
        this.externalConfig = externalConfig;
        this.externalProfiles = externalConfig == null ? null
                : java.util.Objects.requireNonNull(externalProfiles, "externalProfiles");
        this.externalCredentials = externalConfig == null ? null
                : java.util.Objects.requireNonNull(externalCredentials, "externalCredentials");
        this.externalConfigStore = externalConfigStore;
        if (RepoServiceConfig.BLOB_STORE_REPO.equals(config.blobStore())
                || RepoServiceConfig.BLOB_STORE_REPO_INPROCESS.equals(config.blobStore()))
            throw new IllegalArgumentException("Remote repository blob storage is retired: " + config.blobStore());
        this.readerHost = readerHost;
        if (readerHost != null && !config.managedStorage().retentionQualified())
            throw new IllegalArgumentException("Host-bound readers require qualified managed storage");
        Tx registeredHostTx = null;
        this.readBudget = new ReadByteBudget(config.readBudgetBytes());
        this.archiveAdmission = bounded == null ? null : bounded.openAdmission(config);
        this.archiveReadAdmission = bounded == null ? null : new ai.protomolt.proto.repo.engine.ArchiveGetAdmission(
                bounded.readLimits(), bounded.budget(), bounded.maxActive());
        this.archiveIngress = bounded == null ? null : new UnaryRequestAdmission(bounded.budget(),
                bounded.limits().maxRequestBytes(), bounded.maxActive(), BoundedArchiveMethods.UNARY,
                BoundedArchiveMethods.readResponseLimits(bounded.readLimits().maxResponseBytes()));
        this.managedStorageQualified = config.managedStorage().retentionQualified();
        java.util.UUID startingReader = null;
        try {
            this.config = config;
            if (!config.conceptSchemePaths().isEmpty()) {
                this.conceptSchemes = loadConceptSchemes(config.conceptSchemePaths());
            }
            if (bounded == null && managedStorageQualified
                    && (!config.lifecycleEnabled() || !config.hasS3Backing()))
                throw new IllegalArgumentException("Managed storage requires an S3 backing store and enabled lifecycle recovery");
            this.database = owned.add(new LedgerDatabase(config.ledger()));
            this.tx = new Tx(database.entityManagerFactory());
            if (readerHost != null) {
                ai.protomolt.proto.repo.container.ledger.ReaderHostExecutions.register(tx,
                        readerHost.execution(), readerHost.hostIdentity(), readerHost.bootIdentity());
                // Only an acknowledged fresh registration belongs to this constructor.
                // A duplicate or uncertain reply must not fence another live execution.
                registeredHostTx = tx;
            }
            String selectedDriveProvider = config.hasS3Backing() ? "s3" : config.redisCompatibleProvider();
            var storage = RepoStorageWiring.wire(config, providers, bounded != null, owned, tx, readerHost);
            this.readerIncarnation = startingReader = storage.readerIncarnation();
            var pool = owned.add(new DriveBackingPool(config, providers, storage, bounded != null, System::getenv));
            java.util.function.Consumer<ai.protomolt.proto.repo.container.ledger.DriveRecord> driveGate =
                    record -> pool.requireStorable(record, pool.resolve(record));
            this.driveLedger = new DriveLedger(tx, pool::resolve);
            this.blobStore = storage.blobStore();
            this.driveProvisioner = new DriveProvisioner(driveLedger,
                    config.defaultBucketBase(), config.s3Region(), selectedDriveProvider, driveGate,
                    record -> pool.resolve(record).namespaces());
            this.driveOperations = new ai.protomolt.proto.repo.engine.DriveOperations(driveLedger, driveProvisioner);
            RepoV2Wiring.Wired v2 = RepoV2Wiring.wire(config, owned, driveLedger, pool,
                    V2_CATALOG_SCHEMA, () -> admittedSchemas, this::reflectedSchema, auth -> ArchiveCallerHandoff.bindCaller(auth, stepSave::bindCaller), readBudget,
                    () -> conceptSchemes, externalConfig != null);
            this.catalog = v2.catalog();
            this.v2Uploads = v2.uploads();
            this.v2Drives = v2.drives();
            this.v2Resolver = v2.resolver();
            this.v2Limits = v2.limits();
            this.v2OutboxRelay = bounded == null ? v2.relay() : null;
            var accessionImpl = v2.accession();
            var stepSaveInterceptor = stepSave.interceptor();
            String internalName = InProcessServerBuilder.generateName();
            var internalBuilder = InProcessServerBuilder.forName(internalName)
                    .directExecutor()
                    .maxInboundMessageSize(CONNECT_MESSAGE_BYTES)
                    .addService(io.grpc.ServerInterceptors.intercept(
                            accessionImpl,
                            stepSaveInterceptor,
                            ArchiveCallerHandoff.serverInterceptor()));
            try {
                GrpcServerLifetime.start(internalBuilder, servers::add);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            var internalChannel = io.grpc.inprocess.InProcessChannelBuilder.forName(internalName)
                    .directExecutor()
                    .maxInboundMessageSize(CONNECT_MESSAGE_BYTES)
                    .build();
            owned.add(internalChannel::shutdownNow);
            var interceptedChannel = ArchiveCallerHandoff.interceptChannel(internalChannel);
            var bindingsChannel = ArchiveCallerHandoff.interceptBindingsChannel(internalChannel, callerBindings);
            var archiveBindings = ai.protomolt.proto.repo.archive.ArchiveBindings.overDocuments(
                    bindingsChannel,
                    "ds-archive",
                    (acct, drive) -> driveLedger.findByName(acct, drive).isPresent()
                            || ("default".equals(drive) && driveLedger.findByName(acct, "intake").isPresent()));
            long maxUnaryGetBytes = bounded == null
                    ? ai.protomolt.proto.repo.archive.DocumentArchive.DEFAULT_MAX_UNARY_GET_BYTES
                    : bounded.readLimits().maxResponseBytes();
            this.archiveGrpcService = new ai.protomolt.proto.repo.archive.DocumentArchiveGrpcService(
                    interceptedChannel,
                    archiveBindings,
                    java.time.Clock.systemUTC(),
                    maxUnaryGetBytes,
                    bridges);
            this.v2Archive = archiveGrpcService.archive();
            this.archiveRepository = new DocumentArchiveRepository(
                    v2Archive,
                    new ai.protomolt.proto.repo.archive.RenditionUploads(v2Archive, interceptedChannel),
                    new ai.protomolt.proto.repo.archive.RenditionReads(v2Archive),
                    archiveAdmission,
                    bounded != null);
            var archiveInterceptor = DocumentArchiveRepository.archiveInterceptor(
                    callerBindings, archiveAdmission, bounded != null);
            var configuredServices = new java.util.ArrayList<BindableService>();
            configuredServices.add(() -> io.grpc.ServerInterceptors.intercept(
                    archiveGrpcService, archiveInterceptor));
            if (bounded == null) {
                var sinkJobStore = new JdbcRepositorySinkJobStore(database.dataSource());
                var sinkAuth = new RepoSinkAuthorization(callerBindings, this::stepGrantCatalog);
                this.v2Sink = owned.add(new ai.protomolt.proto.repo.archive.RepositorySink(
                        v2Archive,
                        new ai.protomolt.proto.repo.archive.RenditionUploads(v2Archive, interceptedChannel),
                        new ai.protomolt.proto.repo.archive.RenditionReads(v2Archive),
                        () -> sinkRenderers,
                        sinkJobStore,
                        sinkAuth,
                        () -> sinkLeaseConfig,
                        java.time.Clock.systemUTC()));
                configuredServices.add(new DriveGrpcService(driveOperations, callerBindings));
                configuredServices.add(() -> io.grpc.ServerInterceptors.intercept(
                        accessionImpl,
                        stepSaveInterceptor,
                        ArchiveCallerHandoff.serverInterceptor()));
                var mutationGrpc = new ai.protomolt.proto.repo.archive.DocumentArchiveMutationGrpcService(v2Archive);
                configuredServices.add(() -> io.grpc.ServerInterceptors.intercept(
                        mutationGrpc, archiveInterceptor));
                var sinkGrpc = new ai.protomolt.proto.repo.archive.RepositorySinkGrpcService(v2Sink);
                configuredServices.add(() -> io.grpc.ServerInterceptors.intercept(
                        sinkGrpc, sinkAuth.serverInterceptor()));
                if (externalConfig != null) {
                    configuredServices.add(externalPublicationService(bindingsChannel));
                }
            } else {
                this.v2Sink = null;
            }
            this.services = List.copyOf(configuredServices);
        } catch (RuntimeException | Error failure) {
            if (archiveIngress != null) archiveIngress.close();
            if (archiveAdmission != null) archiveAdmission.close();
            if (archiveReadAdmission != null) archiveReadAdmission.close();
            if (startingReader != null && registeredHostTx != null) {
                try {
                    fenceReaderIncarnation(registeredHostTx, startingReader);
                    attestReaderQuiescence(registeredHostTx, startingReader);
                } catch (RuntimeException | Error cleanup) {
                    if (cleanup != failure) failure.addSuppressed(cleanup);
                }
            }
            if (registeredHostTx != null) {
                try { fenceReaderHost(registeredHostTx, java.time.Duration.ofSeconds(5)); }
                catch (RuntimeException | Error cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
            }
            try { owned.close(); } catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    /**
     * Wire every component the services need, in boot order.
     *
     * @param config the resolved service configuration
     * @return the wired service set, ready to serve over either transport
     */
    public static RepoServices build(RepoServiceConfig config) {
        return new RepoServices(config);
    }

    /**
     * Builds the hosted services with external-system bindings wired in: the binding and
     * ledger schemas are admitted, and the external publication administration and read
     * surface serves alongside the document and archive services. Every dependency is
     * explicit; there is no default drive, datasource, writer set, or verifier.
     *
     * @param config the resolved service configuration
     * @param externalConfig the external publication host configuration
     * @param profiles the durable service-profile repository binding saves resolve against
     * @param credentials the host-owned outbound credential resolver
     * @param configStore the config-lane store bindings mirror to, or {@code null} when
     *        the composition mounts no config lane (mirroring then stays off)
     * @return the wired service set, ready to serve over either transport
     */
    public static RepoServices buildWithExternalPublications(
            RepoServiceConfig config,
            ExternalPublicationHostConfig externalConfig,
            ai.protomolt.proto.grpc.profile.ServiceProfileRepository profiles,
            ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver credentials,
            ai.protomolt.proto.registry.ConfigDocumentStore configStore) {
        java.util.Objects.requireNonNull(externalConfig, "externalConfig");
        return new RepoServices(
                java.util.Objects.requireNonNull(config), BridgeEngine.standard(),
                ai.protomolt.proto.repo.blob.spi.BlobStores.discover(), null, null,
                externalConfig, profiles, credentials, configStore);
    }

    private BindableService externalPublicationService(io.grpc.Channel bindingsChannel) {
        var bindingsSaveOwner = ai.protomolt.proto.repo.v2.SaveOwner.newBuilder()
                .setIntake(ai.protomolt.proto.repo.v2.IntakeOrigin.newBuilder()
                        .setDatasourceId(externalConfig.bindingsDatasourceId()))
                .build();
        var publicationsSaveOwner = ai.protomolt.proto.repo.v2.SaveOwner.newBuilder()
                .setIntake(ai.protomolt.proto.repo.v2.IntakeOrigin.newBuilder()
                        .setDatasourceId(externalConfig.publicationsDatasourceId()))
                .build();
        var bindingStore = new ai.protomolt.proto.repo.accession.external.ExternalBindingStore(
                bindingsChannel, externalProfiles, externalCredentials, externalConfigStore,
                externalConfig.drive(), bindingsSaveOwner, externalConfig.bindingWriters(),
                java.time.Clock.systemUTC());
        var coordinator = new ai.protomolt.proto.repo.accession.external.ExternalPublicationCoordinator(
                bindingsChannel, bindingStore, new UnavailableExternalProviderGateway(),
                new ai.protomolt.proto.repo.accession.external.ExternalProviderVerifier(),
                externalConfig.drive(), callerBindings::current, publicationsSaveOwner,
                java.time.Clock.systemUTC());
        var service = new ExternalPublicationGrpcService(bindingStore, coordinator, callerBindings);
        return () -> io.grpc.ServerInterceptors.intercept(
                service, ArchiveCallerHandoff.serverInterceptor());
    }

    /** Bounded archive profile with the same supervisor identity rules as a hosted build. */
    public static RepoServices buildBoundedArchiveHosted(RepoServiceConfig config, BoundedArchiveOptions options,
            ReaderHostOptions host) {
        return new RepoServices(java.util.Objects.requireNonNull(config), BridgeEngine.standard(),
                ai.protomolt.proto.repo.blob.spi.BlobStores.discover(),
                java.util.Objects.requireNonNull(options).profile(), java.util.Objects.requireNonNull(host));
    }

    /**
     * Builds managed archives with explicit bounded Redis storage and shared input
     * admission. Requires retention-qualified Redis, zero TTL, a finite object cap
     * within 9 MiB and lifecycle recovery. Redis persistence and eviction settings
     * remain the operator's responsibility. This profile supports local archive
     * operations and {@link #startBoundedArchiveNetty}; document operations, bridge
     * generation, streaming uploads and the general transport methods are unavailable.
     */
    public static RepoServices buildBoundedArchive(RepoServiceConfig config, BoundedArchiveOptions options) {
        return new RepoServices(java.util.Objects.requireNonNull(config), BridgeEngine.standard(),
                ai.protomolt.proto.repo.blob.spi.BlobStores.discover(),
                java.util.Objects.requireNonNull(options).profile());
    }

    /**
     * Builds the service set with an explicit bridge engine. The default
     * engine runs what needs no other service; a host that can reach a
     * parser supplies one that also runs the text and OCR bridges.
     *
     * @param config the service configuration
     * @param bridges the bridges this host can execute
     * @return the service set
     */
    public static RepoServices build(RepoServiceConfig config, BridgeEngine bridges) {
        return new RepoServices(config, bridges);
    }

    /** Archive operations sharing this composition's storage lifetime. */
    public ArchiveRepository archiveRepository() {
        requireOpen();
        if (managedStorageQualified) startLifecycle();
        return archiveRepository;
    }

    /**
     * The v2 {@link ai.protomolt.proto.repo.archive.DocumentArchive} projection over
     * this composition's parts-based document store.
     *
     * @return the document archive projection
     */
    public ai.protomolt.proto.repo.archive.DocumentArchive documentArchive() {
        requireOpen();
        requireFullProfile();
        return v2Archive;
    }

    private volatile ai.protomolt.proto.repo.archive.RepositorySink.LeaseConfig sinkLeaseConfig =
            ai.protomolt.proto.repo.archive.RepositorySink.LeaseConfig.DEFAULT;

    RepoServices withSinkLeaseConfig(
            ai.protomolt.proto.repo.archive.RepositorySink.LeaseConfig leaseConfig) {
        this.sinkLeaseConfig = java.util.Objects.requireNonNull(leaseConfig, "leaseConfig");
        return this;
    }

    /**
     * The explicit {@link ai.protomolt.proto.repo.archive.RepositorySink} wired over this
     * composition's parts-based archive, durable sink job store, and caller bindings.
     *
     * @return the repository sink
     */
    public ai.protomolt.proto.repo.archive.RepositorySink repositorySink() {
        requireOpen();
        requireFullProfile();
        return v2Sink;
    }

    /** Identified mutations require qualified storage and running recovery. */
    public ai.protomolt.proto.repo.spi.ArchiveMutationRepository archiveMutationRepository() {
        requireOpen();
        if (!managedStorageQualified) throw new IllegalStateException("Managed archive storage is not configured");
        startLifecycle();
        return archiveRepository;
    }

    /**
     * The parts-based v2 store as the saves run over it: the catalog, the
     * per-account drive resolution, and the schema admission the host applies.
     */
    public record V2Composition(ai.protomolt.proto.repo.catalog.PostgresCatalog catalog,
            ai.protomolt.proto.repo.accession.DocumentSaves.Drives drives,
            ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Resolver resolver,
            ai.protomolt.proto.repo.admission.DocumentSchemaAdmission.Limits limits,
            ai.protomolt.proto.repo.admission.DocumentSchemas schemas) {
    }

    /**
     * The v2 composition for a host that writes through its own
     * {@link ai.protomolt.proto.repo.accession.DocumentSaves} over this store,
     * such as the dev corpus seeder, which commits under a stepped clock. The
     * saves it builds see the same catalog, drives and admission as this host's
     * transports; nothing is copied.
     *
     * @return the catalog, drives and admission of this composition
     */
    public V2Composition v2Composition() {
        requireOpen();
        requireFullProfile();
        return new V2Composition(catalog, v2Drives, v2Resolver, v2Limits,
                ai.protomolt.proto.repo.admission.DocumentSchemas.compiled());
    }

    /** Drive operations sharing this composition's storage lifetime. */
    public ai.protomolt.proto.repo.spi.DriveRepository driveRepository() {
        requireOpen();
        return driveOperations;
    }

    /** Host read byte budget shared by verified v2 document reads and streamed rendition reads. */
    ReadByteBudget readBudget() {
        requireOpen();
        return readBudget;
    }

    /**
     * The wired gRPC services for hosts that register them on their own builder.
     * Mounts {@code DocumentArchiveGrpcService}, {@code DriveGrpcService},
     * {@code AccessionGrpcService}, {@code DocumentArchiveMutationGrpcService},
     * and {@code RepositorySinkGrpcService}.
     *
     * @return the service implementations, unmodifiable
     */
    public List<BindableService> services() {
        requireOpen();
        requireFullProfile();
        if (managedStorageQualified) startLifecycle();
        return services;
    }

    /**
     * Starts all services on an in-process server (same-JVM embedding).
     *
     * @param name the in-process transport name; clients reach it via
     *        {@code InProcessChannelBuilder.forName(name)}
     * @return the started server (also closed by {@link #close()})
     */
    public synchronized Server startInProcess(String name) {
        return startInProcess(name, null, null);
    }

    /** Same credential boundary as Netty, including scoped credential resolution. */
    public synchronized Server startInProcess(String name, String apiToken, CallerResolver resolver) {
        requireOpen();
        requireTransportAuthentication(apiToken, resolver);
        try {
            var builder = InProcessServerBuilder.forName(name).maxInboundMessageSize(10 * 1024 * 1024);
            if (apiToken != null) builder.intercept(new ApiTokenServerInterceptor(apiToken, resolver));
            return registerAndStart(builder);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Starts all services on a Netty TCP server with a required operator credential.
     *
     * <p>The repository holds every account's documents and every claim-check blob, so an
     * unauthenticated listener is a read and write path to all of them. With a token, every
     * call must present it in {@code api_token} metadata (or {@code authorization: Bearer});
     * reflection and health are covered too, because reflection enumerates the very RPCs
     * being guarded. With a {@link CallerResolver}, a credential the mounted access policy
     * names runs as its principal instead of with process authority.
     *
     * @param port the listen port (0 = ephemeral)
     * @param apiToken nonblank operator credential; policy-resolved credentials may also authenticate
     * @param resolver resolves a policy-named credential to its principal; requires a token
     * @return the started server (also closed by {@link #close()})
     */
    public synchronized Server startNetty(int port, String apiToken, CallerResolver resolver) {
        requireOpen();
        RepositoryNetworkAuthentication.requireOperatorToken(apiToken);
        requireTransportAuthentication(apiToken, resolver);
        try {
            HealthStatusManager health = new HealthStatusManager();
            var builder = NettyServerBuilder.forPort(port)
                    .maxInboundMessageSize(10 * 1024 * 1024)
                    .addService(health.getHealthService())
                    .addService(ProtoReflectionServiceV1.newInstance());
            builder.intercept(new ApiTokenServerInterceptor(apiToken, resolver));
            Server server = registerAndStart(builder);
            health.setStatus("", HealthCheckResponse.ServingStatus.SERVING);
            LOG.info("repo-service listening on port {}", server.getPort());
            return server;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Starts the bounded archive-only Netty listener. Requires a nonblank operator
     * token granting process-level access across accounts. The listener is plaintext;
     * use a trusted network or terminate TLS before remote access. Every listener
     * shares this host's input and GetEntry response budget. Decoded heap and network
     * buffers are separate. No document, drive, bridge or streaming RPC is exposed.
     */
    public synchronized Server startBoundedArchiveNetty(int port, String apiToken) {
        requireOpen();
        if (archiveIngress == null) throw new IllegalStateException("Bounded archive profile is not configured");
        if (apiToken == null || apiToken.isBlank()) throw new IllegalArgumentException("Bounded archive transport requires an API token");
        try {
            startLifecycle();
            var archiveInterceptor = DocumentArchiveRepository.archiveInterceptor(
                    callerBindings, archiveAdmission, true);
            var builder = NettyServerBuilder.forPort(port)
                    .addService(io.grpc.ServerInterceptors.intercept(archiveGrpcService, archiveInterceptor))
                    .addService(io.grpc.ServerInterceptors.intercept(
                            new ai.protomolt.proto.repo.archive.DocumentArchiveMutationGrpcService(v2Archive),
                            archiveInterceptor));
            archiveIngress.configure(builder);
            // Last registered runs first: authentication precedes request admission.
            builder.intercept(new ApiTokenServerInterceptor(apiToken, null));
            return GrpcServerLifetime.start(builder, servers::add).server();
        } catch (IOException failure) {
            try { close(); } catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
            throw new UncheckedIOException(failure);
        } catch (RuntimeException | Error failure) {
            try { close(); } catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    private void requireTransportAuthentication(String apiToken, CallerResolver resolver) {
        if (apiToken == null && resolver != null)
            throw new IllegalArgumentException("an access-policy resolver requires the operator api token");
    }

    private Server registerAndStart(io.grpc.ServerBuilder<?> builder) throws IOException {
        GrpcServerLifetime transport = null;
        try {
            services().forEach(builder::addService);
            transport = GrpcServerLifetime.start(builder, servers::add);
            return transport.server();
        } catch (IOException | RuntimeException | Error failure) {
            // services() may have started durable recovery before binding.
            // A failed listener must not leave that composition running unseen.
            try { close(); }
            catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    /**
     * Starts the streaming HTTP upload server with a required operator credential.
     * This administrative route writes into any account's drive. Scoped upload
     * authorization is a separate capability. The parts-based upload handler owns
     * the document route; the archive rendition route stays mounted alongside it.
     * The same port serves {@code console} at {@link RepositoryConsole#PATH}.
     *
     * @param port the listen port (0 = ephemeral; read the bound port back
     *        from the returned server)
     * @param apiToken nonblank operator credential every upload request must present
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     * @return the started HTTP server (also closed by {@link #close()})
     */
    public synchronized UploadHttpServer startHttp(int port, String apiToken,
            RepositoryConsole console) {
        return startHttp(port, apiToken, console, Map.of());
    }

    /**
     * {@link #startHttp(int, String, RepositoryConsole)} plus {@code routes}, extra context
     * path to handler mounted on the same port before it starts ({@link UploadHttpServer}
     * names the paths it refuses). Each upload resolves its caller the way the Connect
     * gateway start does, through {@link #requestCallers} and this host's account bindings,
     * with the operator token as the only credential: the operator token uploads as the
     * process-authority caller it names, and any other credential answers 401.
     *
     * @param port the listen port (0 = ephemeral)
     * @param apiToken nonblank operator credential every upload request must present
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     * @param routes extra routes; each handler owns its credential check
     * @return the started HTTP server (also closed by {@link #close()})
     */
    public synchronized UploadHttpServer startHttp(int port, String apiToken,
            RepositoryConsole console, Map<String, HttpHandler> routes) {
        requireOpen();
        requireFullProfile();
        RepositoryNetworkAuthentication.requireOperatorToken(apiToken);
        RequestCallerResolver resolved = boundWriters(requestCallers(apiToken, null, Optional.empty()));
        if (managedStorageQualified) startLifecycle();
        return startHttp(port, UploadHttpServer.withArchive(v2Uploads, null, apiToken,
                v2Archive, console, routes, null, resolved, callerBindings::bind));
    }

    /**
     * {@link #startHttp(int, String, RepositoryConsole, Map)} plus the Connect gateway at
     * {@link UploadHttpServer#CONNECT_PATH}: the {@link ConsoleProcedures} of this host's
     * services, each request's caller resolved by {@code requestCallers} and run under the
     * same caller context the gRPC transport sets. The started server exposes the same
     * resolver through {@link UploadHttpServer#callers()} for other routes on the port.
     *
     * @param port the listen port (0 = ephemeral)
     * @param apiToken nonblank operator credential every upload request must present
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     * @param routes extra routes; each handler owns its credential check
     * @param requestCallers resolves the caller of every Connect request; hosts compose
     *        {@code RequestCallerResolver.firstOf(List.of(bearer(apiToken, policy), sessions))}.
     *        A scoped caller it resolves without a credential, whose account binding lists
     *        intake writers, runs with the writer credential the host keeps for its principal
     * @return the started HTTP server (also closed by {@link #close()})
     */
    public synchronized UploadHttpServer startHttp(int port, String apiToken,
            RepositoryConsole console, Map<String, HttpHandler> routes,
            RequestCallerResolver requestCallers) {
        requireOpen();
        requireFullProfile();
        RepositoryNetworkAuthentication.requireOperatorToken(apiToken);
        Objects.requireNonNull(requestCallers, "requestCallers");
        RequestCallerResolver resolved = boundWriters(requestCallers);
        if (managedStorageQualified) startLifecycle();
        List<ServerServiceDefinition> definitions = services.stream()
                .map(BindableService::bindService)
                .toList();
        ConnectGateway gateway = new ConnectGateway(definitions, ConsoleProcedures.ALL, resolved,
                new ConnectLimits(CONNECT_MESSAGE_BYTES, CONNECT_MESSAGE_BYTES));
        UploadHttpServer http;
        try {
            http = UploadHttpServer.withArchive(v2Uploads, null, apiToken,
                    v2Archive, console, routes, gateway, resolved, callerBindings::bind);
        } catch (RuntimeException | Error failure) {
            try { gateway.close(); }
            catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
        return startHttp(port, http);
    }

    /**
     * A host's request resolver for the HTTP port: the bearer credentials its gRPC listener
     * accepts (the operator token, plus the credential stores when the host has any), then
     * the console session when sign-in is configured. The bearer form is asked first: an
     * explicit token is a deliberate per-request credential and needs no session lookup.
     *
     * @param apiToken the operator credential
     * @param credentialStores resolves non-operator credentials, or null when the host
     *        authenticates the operator token only (as {@link #startNetty} takes it)
     * @param sessions the console session store, or empty when sign-in is not configured
     * @return the resolver
     */
    public static RequestCallerResolver requestCallers(String apiToken, CallerResolver credentialStores,
            Optional<OidcConsoleSessions> sessions) {
        Objects.requireNonNull(sessions, "sessions");
        RequestCallerResolver bearer = credentialStores == null
                ? RequestCallerResolver.bearer(apiToken)
                : RequestCallerResolver.bearer(apiToken, credentialStores);
        return sessions.<RequestCallerResolver>map(store -> RequestCallerResolver.firstOf(List.of(bearer, store)))
                .orElse(bearer);
    }

    /**
     * A principal whose account binding lists intake writers is resolved with the writer
     * credential the host keeps for it, on the gateway and the upload routes alike.
     */
    private RequestCallerResolver boundWriters(RequestCallerResolver requestCallers) {
        return headers -> requestCallers.resolve(headers).map(callerBindings::withBindingWriter);
    }

    private UploadHttpServer startHttp(int port, UploadHttpServer http) {
        httpServers.add(http);
        try {
            http.start(port);
            return http;
        } catch (RuntimeException | Error failure) {
            try { close(); }
            catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    /**
     * The console's sign-in routes over {@code sessions}, for {@link #startHttp(int, String,
     * RepositoryConsole, java.util.Map)}: the status answer names the accounts this host's
     * bindings map the session's principal to and the intake owners its binding lets it
     * upload and delete as. A host without sign-in mounts the
     * not-configured handler, which answers 503 naming the variables.
     *
     * @param sessions the session store, or empty when sign-in is not configured
     * @return the route map, one entry at {@link ConsoleSignInHandler#PATH}
     */
    public java.util.Map<String, com.sun.net.httpserver.HttpHandler> consoleSignInRoutes(
            java.util.Optional<ai.protomolt.proto.authz.OidcConsoleSessions> sessions) {
        ConsoleSignInHandler handler = sessions
                .map(store -> ConsoleSignInHandler.over(store, callerBindings::boundAccountIds,
                        callerBindings::boundIntakeWriters))
                .orElseGet(ConsoleSignInHandler::notConfigured);
        return java.util.Map.of(ConsoleSignInHandler.PATH, handler);
    }

    /**
     * Seeded default account ({@code DOCUMENT_PLATFORM_SEED_ACCOUNT_ID}):
     * idempotently ensures the seed account's two provisioning-time drives
     * exist — {@code intake} ({@code INTAKE}) and {@code pipeline}
     * ({@code PIPELINE}) — through the same {@link DriveProvisioner} the gRPC
     * {@code CreateDrive} path uses, logging each drive as created vs. found.
     * {@code account_id} stays required on every request; this only
     * pre-creates the drives a standalone deployment would otherwise have to
     * provision by hand. No-op when the variable is unset. Opt-in:
     * {@link RepoServiceMain} calls this after {@link #build(RepoServiceConfig)}
     * and before serving; embedded hosts call it themselves when they want it.
     */
    public void seedAccountDrives() {
        String accountId = config.seedAccountId();
        if (accountId == null) {
            return;
        }
        DriveRecord intake = driveProvisioner.ensureDrive(accountId, "intake",
                DriveType.DRIVE_TYPE_INTAKE);
        DriveRecord pipeline = driveProvisioner.ensureDrive(accountId, "pipeline",
                DriveType.DRIVE_TYPE_PIPELINE);
        LOG.info("Seed account '{}' drives ready: intake (id={}), pipeline (id={})",
                accountId, intake.driveId, pipeline.driveId);
    }

    /**
     * Starts the background lifecycle loops the wired profile needs, including the
     * v2 outbox relay when Kafka eventing is configured. Every loop catches and logs
     * per iteration — one bad record never kills a loop. No-op when
     * {@code DOCUMENT_PLATFORM_LIFECYCLE_ENABLED=false}; the loops stop in
     * {@link #close()}.
     */
    public synchronized void startLifecycle() {
        requireOpen();
        if (lifecycleStarted) return;
        if (!config.lifecycleEnabled()) {
            LOG.info("repo lifecycle loops disabled ({})",
                    RepoServiceConfig.ENV_LIFECYCLE_ENABLED + "=false");
            return;
        }
        try {
            if (v2OutboxRelay != null) {
                startLifecycleThread("repo-v2-outbox-relay", () -> {
                    try {
                        int relayed = v2OutboxRelay.relayOnce(RELAY_BATCH_SIZE);
                        // Idle backoff: work left → relay again immediately; empty → wait.
                        if (relayed == 0) {
                            sleep(config.purgeIntervalMs());
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            LOG.info("repo lifecycle loops started (purge interval {} ms, sweep interval {} ms)",
                    config.purgeIntervalMs(), config.sweepIntervalMs());
            lifecycleStarted = true;
        } catch (RuntimeException | Error failure) {
            // A partial worker set must not leave a usable upload composition.
            try { close(); } catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    /** Outbox-relay drain batch size per loop iteration. */
    private static final int RELAY_BATCH_SIZE = 100;

    /** Runs {@code iteration} forever (until close), catching everything per iteration. */
    private void startLifecycleThread(String name, Runnable iteration) {
        Thread thread = Thread.ofVirtual().name(name).start(() -> {
            while (!lifecycleClosed) {
                try {
                    iteration.run();
                } catch (RuntimeException e) {
                    LOG.warn("{} iteration failed (loop continues): {}", name, e.getMessage(), e);
                    sleep(1000);
                }
            }
        });
        lifecycleThreads.add(thread);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Stops lifecycle workers and transports before releasing providers, messaging clients and the ledger. */
    @Override
    public synchronized void close() {
        close(java.time.Duration.ofSeconds(10));
    }

    synchronized void close(java.time.Duration timeout) {
        java.util.Objects.requireNonNull(timeout);
        if (timeout.isNegative() || timeout.isZero()) throw new IllegalArgumentException("Shutdown timeout must be positive");
        lifecycleClosed = true;
        if (archiveIngress != null) archiveIngress.close();
        if (archiveAdmission != null) archiveAdmission.close();
        if (archiveReadAdmission != null) archiveReadAdmission.close();
        if (readerIncarnation != null && !readerIncarnationFenced) {
            fenceReaderIncarnation(tx, readerIncarnation);
            readerIncarnationFenced = true;
        }
        LifecycleShutdown.stopBeforeRelease(lifecycleThreads, timeout, () -> releaseAfterWorkersStop(timeout));
    }

    private void releaseAfterWorkersStop(java.time.Duration timeout) {
        long started = System.nanoTime();
        // Bounded admission is already closed. Keep transport/executor alive for
        // accepted calls; transport shutdown can otherwise forcibly cancel them.
        // A timeout retains every resource so the owner can retry draining.
        if (archiveIngress != null) awaitArchiveIdle(timeout);
        var transports = new java.util.ArrayList<AutoCloseable>();
        transports.addAll(httpServers);
        transports.addAll(servers);
        ShutdownBarrier.releaseAfter(transports, () -> {
            awaitArchiveIdle(timeout);
            if (readerIncarnation != null && !readerIncarnationQuiesced) {
                attestReaderQuiescence(tx, readerIncarnation);
                readerIncarnationQuiesced = true;
            }
            if (readerHost != null && !readerHostFenced) {
                fenceReaderHost(tx, timeout.minusNanos(System.nanoTime() - started));
                readerHostFenced = true;
            }
            lifecycleThreads.clear();
            httpServers.clear();
            servers.clear();
            owned.close();
        });
        LOG.info("repo-service stopped");
    }

    private static void fenceReaderIncarnation(Tx transaction, java.util.UUID incarnation) {
        transaction.inTransaction(em -> {
            if (!Boolean.TRUE.equals(em.createNativeQuery("SELECT fence_repository_reader(:id)")
                    .setParameter("id", incarnation).getSingleResult()))
                throw new IllegalStateException("Reader fence was not acknowledged");
        });
    }

    private static void attestReaderQuiescence(Tx transaction, java.util.UUID incarnation) {
        transaction.inTransaction(em -> {
            if (!Boolean.TRUE.equals(em.createNativeQuery("SELECT attest_local_reader_quiescence(:id)")
                    .setParameter("id", incarnation).getSingleResult()))
                throw new IllegalStateException("Reader quiescence was not acknowledged");
        });
    }

    private void fenceReaderHost(Tx transaction, java.time.Duration remaining) {
        long milliseconds = Math.min(5000, remaining.toMillis());
        if (milliseconds < 1)
            throw new IllegalStateException("Reader host fence deadline expired; shared resources retained");
        var limit = java.time.Duration.ofMillis(milliseconds);
        var bounded = transaction.withTimeouts(new ai.protomolt.proto.repo.container.ledger.SqlTimeouts(limit, limit));
        ai.protomolt.proto.repo.container.ledger.ReaderHostExecutions.fence(bounded, readerHost.execution());
    }

    private void awaitArchiveIdle(java.time.Duration timeout) {
        String phase = "Archive RPC";
        try {
            if (archiveIngress != null && !archiveIngress.awaitIdle(timeout))
                throw new RepositoryDrainTimeoutException(RepositoryDrainTimeoutException.Phase.ARCHIVE_RPC,
                        "Archive RPCs still active; shared resources retained");
            phase = "Archive put";
            if (archiveAdmission != null && !archiveAdmission.awaitIdle(timeout))
                throw new RepositoryDrainTimeoutException(RepositoryDrainTimeoutException.Phase.ARCHIVE_PUT,
                        "Archive puts still active; shared resources retained");
            phase = "Archive reader";
            if (archiveReadAdmission != null && !archiveReadAdmission.awaitIdle(timeout))
                throw new RepositoryDrainTimeoutException(RepositoryDrainTimeoutException.Phase.ARCHIVE_READ,
                        "Archive response construction still active; shared resources retained");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(phase + " drain interrupted; shared resources retained", interrupted);
        }
    }

    private void requireFullProfile() {
        if (archiveAdmission != null) throw new UnsupportedOperationException(
                "General transport admission and document operations are unavailable in the bounded archive profile");
    }

    private void requireOpen() {
        if (lifecycleClosed) throw new IllegalStateException("repository services are closed");
    }

    // Package-private accessors: the IT asserts on ledger state through the
    // same wired components (no mocks).

    DriveLedger driveLedger() {
        return driveLedger;
    }

    BlobStore blobStore() {
        return blobStore;
    }

    javax.sql.DataSource ledgerDataSource() {
        return database.dataSource();
    }
}
