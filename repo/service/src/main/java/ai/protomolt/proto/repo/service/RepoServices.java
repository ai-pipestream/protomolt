package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.asset.bridge.BridgeEngine;
import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.authz.CallerResolver;
import ai.protomolt.proto.authz.OidcConsoleSessions;
import ai.protomolt.proto.authz.RequestCallerResolver;
import ai.protomolt.proto.config.ConceptSchemeMounts;
import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver;
import ai.protomolt.proto.registry.ConfigDocumentStore;
import ai.protomolt.proto.repo.accession.DocumentSaves;
import ai.protomolt.proto.repo.accession.DocumentUploads;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.admission.DocumentSchemas;
import ai.protomolt.proto.repo.archive.DocumentArchive;
import ai.protomolt.proto.repo.archive.DocumentArchiveGrpcService;
import ai.protomolt.proto.repo.archive.RepositorySink;
import ai.protomolt.proto.repo.archive.RepositorySinkRenderers;
import ai.protomolt.proto.repo.blob.spi.BlobStore;
import ai.protomolt.proto.repo.blob.spi.BlobStores;
import ai.protomolt.proto.repo.catalog.PostgresCatalog;
import ai.protomolt.proto.repo.container.ledger.DriveLedger;
import ai.protomolt.proto.repo.spi.ArchiveMutationRepository;
import ai.protomolt.proto.repo.spi.ArchiveRepository;
import ai.protomolt.proto.repo.spi.CallerIdentityExpansion;
import ai.protomolt.proto.repo.spi.DriveRepository;
import com.google.protobuf.Descriptors;
import com.sun.net.httpserver.HttpHandler;
import io.grpc.BindableService;
import io.grpc.Channel;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import javax.sql.DataSource;

/**
 * The repo service set, transport-agnostic: one factory wires the claim-check stack
 * and hands out the gRPC services so the same set can be embedded in-JVM or run
 * standalone without a dependency-injection framework.
 *
 * <p>Same-JVM embedding uses {@link #startInProcess(String)} over the zero-copy
 * in-process transport while keeping full gRPC semantics (interceptors, deadlines,
 * status codes). Standalone deployment uses {@link #startNetty(int, String, CallerResolver)}
 * over Netty TCP alongside gRPC health-status and server-reflection services;
 * {@link RepoServiceMain} drives that path from the environment.
 *
 * <p>Boot order in {@link #build(RepoServiceConfig)}: ledger database (pool, Flyway
 * migration, validated JPA mappings), transaction wrapper and drive ledger, blob
 * provider (S3, Redis, or S3 with Redis cache), then the parts-based catalog and v2
 * accession service alongside the v2 document archive, repository sink, and drive
 * services. Construction fails fast and every server uses a virtual-thread-per-task
 * executor for blocking JDBC and object-store handlers.
 *
 * <p>Seeded default account ({@code DOCUMENT_PLATFORM_SEED_ACCOUNT_ID}):
 * {@link #seedAccountDrives()} idempotently ensures {@code intake} and {@code pipeline}
 * drives exist when opted into after construction. Bulk streaming uploads are served by
 * {@link #startHttp(int, String, RepositoryConsole)}.
 */
public final class RepoServices implements AutoCloseable {

    /** Schema the parts-based catalog migrates into when co-hosted with the ledger. */
    private static final String V2_CATALOG_SCHEMA = "repo_catalog";

    private final RepoServiceConfig config;
    private final OwnedResources owned = new OwnedResources();
    private final ReadByteBudget readBudget;
    private final RepoDriveSpine driveSpine;
    private final RepoSchemaMounts mounts;
    private final RepoLifecycleCoordinator lifecycle;
    private final RepoTransportBindings transports = new RepoTransportBindings();

    private final PostgresCatalog catalog;
    private final DocumentUploads v2Uploads;
    private final DocumentSaves.Drives v2Drives;
    private final DocumentSchemaAdmission.Resolver v2Resolver;
    private final DocumentSchemaAdmission.Limits v2Limits;
    private final DocumentArchiveGrpcService archiveGrpcService;
    private final DocumentArchive v2Archive;
    private final DocumentArchiveRepository archiveRepository;
    private final RepositorySink v2Sink;
    private final List<BindableService> services;

    private final RepoCallerBindings callerBindings = new RepoCallerBindings();
    private final RepoStepSaveRebinding stepSave =
            new RepoStepSaveRebinding(this::stepGrantCatalog, callerBindings);

    {
        callerBindings.provisionWriters(new RepoBindingWriters(this::stepGrantCatalog));
    }

    private PostgresCatalog stepGrantCatalog() {
        return catalog;
    }

    private record BuildOptions(
            BridgeEngine bridges,
            BlobStores providers,
            BoundedArchiveProfile bounded,
            ReaderHostOptions readerHost,
            RepoExternalPublications.Spec external) {
    }

    private RepoServices(RepoServiceConfig config) {
        this(config, BridgeEngine.standard());
    }

    private RepoServices(RepoServiceConfig config, BridgeEngine bridges) {
        this(config, bridges, BlobStores.discover());
    }

    RepoServices(RepoServiceConfig config, BridgeEngine bridges, BlobStores providers) {
        this(config, new BuildOptions(bridges, providers, null, null, null));
    }

    /** Internal local qualification path; transport allocation is not yet bounded. */
    RepoServices(
            RepoServiceConfig config,
            BridgeEngine bridges,
            BlobStores providers,
            BoundedArchiveProfile bounded) {
        this(config, new BuildOptions(bridges, providers, Objects.requireNonNull(bounded), null, null));
    }

    RepoServices(
            RepoServiceConfig config,
            BridgeEngine bridges,
            BlobStores providers,
            BoundedArchiveProfile bounded,
            ReaderHostOptions readerHost) {
        this(config, new BuildOptions(bridges, providers, bounded, readerHost, null));
    }

    private RepoServices(RepoServiceConfig config, BuildOptions options) {
        BoundedArchiveProfile bounded = options.bounded();
        ReaderHostOptions readerHostOpt = options.readerHost();
        RepoExternalPublications.Spec external = options.external();
        if (external != null && bounded != null) {
            throw new IllegalArgumentException(
                    "External publication is not available in the bounded archive profile");
        }
        if (RepoServiceConfig.BLOB_STORE_REPO.equals(config.blobStore())
                || RepoServiceConfig.BLOB_STORE_REPO_INPROCESS.equals(config.blobStore())) {
            throw new IllegalArgumentException(
                    "Remote repository blob storage is retired: " + config.blobStore());
        }
        this.readBudget = new ReadByteBudget(config.readBudgetBytes());
        this.lifecycle = new RepoLifecycleCoordinator(config, bounded, readerHostOpt);
        try {
            this.config = config;
            this.mounts = new RepoSchemaMounts(config.conceptSchemePaths());
            lifecycle.validateManagedStorageConfig(bounded);
            this.driveSpine = RepoDriveSpine.open(
                    new RepoDriveSpine.OpenSpec(
                            config, options.providers(), bounded != null, readerHostOpt, owned),
                    lifecycle);
            RepoV2Wiring.Wired v2 = RepoV2Wiring.wire(new RepoV2Wiring.WireSpec(
                    new RepoV2Wiring.StorageSpine(
                            config, owned, driveSpine.driveLedger(), driveSpine.pool(), V2_CATALOG_SCHEMA),
                    new RepoV2Wiring.SchemaWiring(
                            mounts::admittedSchemas,
                            mounts::reflectedSchema,
                            mounts::conceptSchemes,
                            external != null),
                    auth -> ArchiveCallerHandoff.bindCaller(auth, stepSave::bindCaller),
                    readBudget));
            this.catalog = v2.catalog();
            this.v2Uploads = v2.uploads();
            this.v2Drives = v2.drives();
            this.v2Resolver = v2.resolver();
            this.v2Limits = v2.limits();
            lifecycle.bindOutboxRelay(bounded == null ? v2.relay() : null);
            var wiredSurface = RepoGrpcSurfaceWiring.wire(new RepoGrpcSurfaceWiring.Spec(
                    new RepoGrpcSurfaceWiring.HostSpine(
                            owned,
                            this::privateDocumentChannel,
                            driveSpine.dataSource(),
                            driveSpine.driveLedger(),
                            driveSpine.driveOperations()),
                    new RepoGrpcSurfaceWiring.AuthAndMounts(
                            callerBindings,
                            stepSave,
                            this::stepGrantCatalog,
                            mounts,
                            lifecycle.archiveAdmission()),
                    v2.accession(),
                    options.bridges(),
                    new RepoGrpcSurfaceWiring.ProfileSpec(bounded, external)));
            this.archiveGrpcService = wiredSurface.archiveGrpcService();
            this.v2Archive = wiredSurface.archive();
            this.archiveRepository = wiredSurface.archiveRepository();
            this.v2Sink = wiredSurface.sink();
            this.services = wiredSurface.services();
        } catch (RuntimeException | Error failure) {
            lifecycle.rollbackStartup(failure, owned);
            throw failure;
        }
    }

    /**
     * Admits the message types of descriptors co-mounted modules contributed so typed
     * {@code Any} content of those types resolves at admission instead of refusing.
     *
     * @param contributed the contributed file descriptors
     * @return this instance, for chaining
     */
    public RepoServices withAdmittedSchemas(List<Descriptors.FileDescriptor> contributed) {
        mounts.admitContributed(contributed);
        return this;
    }

    /**
     * Admits typed {@code Any} content whose message a named gRPC server defines, read over
     * server reflection at admission; this host owns and closes {@code reflected}.
     *
     * @param reflected the open reflection sources
     * @return this instance, for chaining
     */
    public RepoServices withReflectedSchemas(ReflectedSchemas reflected) {
        mounts.bindReflectedSchemas(reflected, owned);
        return this;
    }

    /**
     * Mounts the concept schemes that validate bound {@code ConceptRef} tags at save and
     * expand {@code DocumentFilter.concept} in list and link resolution calls.
     *
     * @param conceptSchemes the mounted schemes
     * @return this instance, for chaining
     */
    public RepoServices withConceptSchemes(ConceptSchemeMounts conceptSchemes) {
        mounts.mountConceptSchemes(conceptSchemes);
        return this;
    }

    /**
     * Mounts the bounded renderer capabilities exposed through {@code RepositorySinkService}
     * for capability discovery and conversion before repository publication.
     *
     * @param renderers the enabled renderer capabilities and options descriptors
     * @return this instance, for chaining
     */
    public RepoServices withRenderers(RepositorySinkRenderers renderers) {
        mounts.mountRenderers(renderers);
        return this;
    }

    /**
     * Loads the standard bounded {@code Save as...} renderer providers enabled on standalone
     * and platform repository hosts.
     *
     * @return the enabled {@link RepositorySinkRenderers}
     */
    public static RepositorySinkRenderers defaultSaveAsRenderers() {
        return RepoSchemaMounts.defaultSaveAsRenderers();
    }

    /**
     * Loads and validates {@code ConceptScheme} definitions from files or directories.
     *
     * @param paths paths to concept scheme files or directories
     * @return the validated {@link ConceptSchemeMounts}
     */
    public static ConceptSchemeMounts loadConceptSchemes(List<Path> paths) {
        return ConceptSchemeFiles.load(paths);
    }

    /**
     * Binds scoped callers to the accounts and ACL identities {@code resolver} names across
     * the document, drive, and archive services.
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
     * supplies, re-read on each bound call.
     *
     * @param source the current identity expansion
     * @return this instance, for chaining
     */
    public RepoServices withIdentityExpansion(Supplier<CallerIdentityExpansion> source) {
        callerBindings.expandIdentities(source);
        return this;
    }

    RepoServices withSinkLeaseConfig(RepositorySink.LeaseConfig leaseConfig) {
        mounts.useSinkLeaseConfig(leaseConfig);
        return this;
    }

    Channel privateDocumentChannel(ServerServiceDefinition documents) {
        return transports.openPrivateDocumentChannel(documents, owned);
    }

    /**
     * Wires every component the services need, in boot order.
     *
     * @param config the resolved service configuration
     * @return the wired service set, ready to serve over either transport
     */
    public static RepoServices build(RepoServiceConfig config) {
        return new RepoServices(config);
    }

    /**
     * Builds the hosted services with external-system bindings and external publication
     * administration and read surfaces wired in alongside the document and archive services.
     *
     * @param config the resolved service configuration
     * @param externalConfig the external publication host configuration
     * @param profiles the durable service-profile repository binding saves resolve against
     * @param credentials the host-owned outbound credential resolver
     * @param configStore the config-lane store bindings mirror to, or {@code null} when absent
     * @return the wired service set, ready to serve over either transport
     */
    public static RepoServices buildWithExternalPublications(
            RepoServiceConfig config,
            ExternalPublicationHostConfig externalConfig,
            ServiceProfileRepository profiles,
            ProfileCredentialResolver credentials,
            ConfigDocumentStore configStore) {
        var spec = new RepoExternalPublications.Spec(
                externalConfig, profiles, credentials, configStore);
        return new RepoServices(
                Objects.requireNonNull(config),
                new BuildOptions(BridgeEngine.standard(), BlobStores.discover(), null, null, spec));
    }

    /** Bounded archive profile with the same supervisor identity rules as a hosted build. */
    public static RepoServices buildBoundedArchiveHosted(
            RepoServiceConfig config,
            BoundedArchiveOptions options,
            ReaderHostOptions host) {
        return new RepoServices(
                Objects.requireNonNull(config),
                BridgeEngine.standard(),
                BlobStores.discover(),
                Objects.requireNonNull(options).profile(),
                Objects.requireNonNull(host));
    }

    /**
     * Builds managed archives with explicit bounded Redis storage and shared input admission.
     * Supports local archive operations and {@link #startBoundedArchiveNetty}; general
     * document, bridge, and streaming upload surfaces are unavailable in this profile.
     *
     * @param config the service configuration
     * @param options bounded archive byte and concurrency caps
     * @return the bounded archive service set
     */
    public static RepoServices buildBoundedArchive(
            RepoServiceConfig config,
            BoundedArchiveOptions options) {
        return new RepoServices(
                Objects.requireNonNull(config),
                BridgeEngine.standard(),
                BlobStores.discover(),
                Objects.requireNonNull(options).profile());
    }

    /**
     * Builds the service set with an explicit bridge engine.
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
        lifecycle.requireOpen();
        lifecycle.startIfManaged(this::close);
        return archiveRepository;
    }

    /**
     * The v2 {@link DocumentArchive} projection over this composition's parts-based store.
     *
     * @return the document archive projection
     */
    public DocumentArchive documentArchive() {
        lifecycle.requireOpen();
        lifecycle.requireFullProfile();
        return v2Archive;
    }

    /**
     * The explicit {@link RepositorySink} wired over this composition's parts-based archive,
     * durable sink job store, and caller bindings.
     *
     * @return the repository sink
     */
    public RepositorySink repositorySink() {
        lifecycle.requireOpen();
        lifecycle.requireFullProfile();
        return v2Sink;
    }

    /** Identified mutations require qualified storage and running recovery. */
    public ArchiveMutationRepository archiveMutationRepository() {
        lifecycle.requireOpen();
        lifecycle.requireManagedStorage();
        startLifecycle();
        return archiveRepository;
    }

    /**
     * The parts-based v2 store as saves run over it: catalog, per-account drive resolution,
     * and schema admission.
     */
    public record V2Composition(
            PostgresCatalog catalog,
            DocumentSaves.Drives drives,
            DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits,
            DocumentSchemas schemas) {
    }

    /**
     * Returns the catalog, drives, and schema admission of this composition for hosts writing
     * directly through {@link DocumentSaves} over the same store.
     *
     * @return the v2 store composition
     */
    public V2Composition v2Composition() {
        lifecycle.requireOpen();
        lifecycle.requireFullProfile();
        return new V2Composition(
                catalog, v2Drives, v2Resolver, v2Limits, DocumentSchemas.compiled());
    }

    /** Drive operations sharing this composition's storage lifetime. */
    public DriveRepository driveRepository() {
        lifecycle.requireOpen();
        return driveSpine.driveOperations();
    }

    /** Host read byte budget shared by verified v2 document reads and streamed rendition reads. */
    ReadByteBudget readBudget() {
        lifecycle.requireOpen();
        return readBudget;
    }

    /**
     * The wired gRPC services for hosts registering them on their own server builder.
     *
     * @return the service implementations, unmodifiable
     */
    public List<BindableService> services() {
        lifecycle.requireOpen();
        lifecycle.requireFullProfile();
        lifecycle.startIfManaged(this::close);
        return services;
    }

    /**
     * Starts all services on an in-process server (same-JVM embedding).
     *
     * @param name the in-process transport name
     * @return the started server (also closed by {@link #close()})
     */
    public synchronized Server startInProcess(String name) {
        return startInProcess(name, null, null);
    }

    /** Same credential boundary as Netty, including scoped credential resolution. */
    public synchronized Server startInProcess(String name, String apiToken, CallerResolver resolver) {
        lifecycle.requireOpen();
        return transports.startInProcess(name, apiToken, resolver, this::services, this::close);
    }

    /**
     * Starts all services on a Netty TCP server with a required operator credential and
     * optional policy {@link CallerResolver}.
     *
     * @param port the listen port (0 = ephemeral)
     * @param apiToken nonblank operator credential
     * @param resolver resolves a policy-named credential to its principal; requires a token
     * @return the started server (also closed by {@link #close()})
     */
    public synchronized Server startNetty(int port, String apiToken, CallerResolver resolver) {
        lifecycle.requireOpen();
        return transports.startNetty(port, apiToken, resolver, this::services, this::close);
    }

    /**
     * Starts the bounded archive-only Netty listener with a required nonblank operator token.
     *
     * @param port listen port (0 = ephemeral)
     * @param apiToken nonblank operator credential
     * @return the started server (also closed by {@link #close()})
     */
    public synchronized Server startBoundedArchiveNetty(int port, String apiToken) {
        lifecycle.requireOpen();
        return transports.startBoundedArchiveNetty(
                new RepoTransportBindings.BoundedNettySpec(
                        port,
                        apiToken,
                        lifecycle.archiveIngress(),
                        lifecycle.archiveAdmission(),
                        callerBindings),
                new RepoTransportBindings.BoundedArchiveEndpoints(archiveGrpcService, v2Archive),
                this::startLifecycle,
                this::close);
    }

    /**
     * Starts the streaming HTTP upload and console server with a required operator credential.
     *
     * @param port the listen port (0 = ephemeral)
     * @param apiToken nonblank operator credential
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     * @return the started HTTP server (also closed by {@link #close()})
     */
    public synchronized UploadHttpServer startHttp(
            int port,
            String apiToken,
            RepositoryConsole console) {
        return startHttp(port, apiToken, console, Map.of());
    }

    /**
     * {@link #startHttp(int, String, RepositoryConsole)} plus extra HTTP context routes.
     *
     * @param port the listen port (0 = ephemeral)
     * @param apiToken nonblank operator credential
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     * @param routes extra context routes
     * @return the started HTTP server (also closed by {@link #close()})
     */
    public synchronized UploadHttpServer startHttp(
            int port,
            String apiToken,
            RepositoryConsole console,
            Map<String, HttpHandler> routes) {
        lifecycle.requireOpen();
        lifecycle.requireFullProfile();
        return transports.startHttpOperatorOnly(
                new RepoTransportBindings.HttpUploadSpec(port, apiToken, console, routes, null),
                new RepoTransportBindings.HttpHostTargets(
                        v2Uploads, v2Archive, services, callerBindings),
                () -> lifecycle.startIfManaged(this::close),
                this::close);
    }

    /**
     * {@link #startHttp(int, String, RepositoryConsole, Map)} plus the Connect gateway at
     * {@link UploadHttpServer#CONNECT_PATH} resolving callers via {@code requestCallers}.
     *
     * @param port the listen port (0 = ephemeral)
     * @param apiToken nonblank operator credential
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     * @param routes extra context routes
     * @param requestCallers resolves the caller of every Connect and upload request
     * @return the started HTTP server (also closed by {@link #close()})
     */
    public synchronized UploadHttpServer startHttp(
            int port,
            String apiToken,
            RepositoryConsole console,
            Map<String, HttpHandler> routes,
            RequestCallerResolver requestCallers) {
        lifecycle.requireOpen();
        lifecycle.requireFullProfile();
        return transports.startHttpWithConnect(
                new RepoTransportBindings.HttpUploadSpec(
                        port, apiToken, console, routes, requestCallers),
                new RepoTransportBindings.HttpHostTargets(
                        v2Uploads, v2Archive, services, callerBindings),
                () -> lifecycle.startIfManaged(this::close),
                this::close);
    }

    /**
     * Builds the HTTP port request caller resolver checking bearer credentials first and
     * OIDC console sessions second when configured.
     *
     * @param apiToken the operator credential
     * @param credentialStores resolves non-operator credentials, or {@code null}
     * @param sessions the console session store, or empty when sign-in is not configured
     * @return the composed {@link RequestCallerResolver}
     */
    public static RequestCallerResolver requestCallers(
            String apiToken,
            CallerResolver credentialStores,
            Optional<OidcConsoleSessions> sessions) {
        return RepoTransportBindings.requestCallers(apiToken, credentialStores, sessions);
    }

    /**
     * Builds the console sign-in route map over {@code sessions}, or a 503 handler when absent.
     *
     * @param sessions the session store, or empty when sign-in is not configured
     * @return the route map mounted at {@link ConsoleSignInHandler#PATH}
     */
    public Map<String, HttpHandler> consoleSignInRoutes(Optional<OidcConsoleSessions> sessions) {
        return RepoTransportBindings.consoleSignInRoutes(sessions, callerBindings);
    }

    /**
     * Idempotently ensures the configured seed account's {@code intake} and {@code pipeline}
     * drives exist; no-op when {@code DOCUMENT_PLATFORM_SEED_ACCOUNT_ID} is unset.
     */
    public void seedAccountDrives() {
        driveSpine.seedAccountDrives(config.seedAccountId());
    }

    /**
     * Starts the background lifecycle loops for the wired profile, including the v2 outbox
     * relay when Kafka eventing is configured.
     */
    public synchronized void startLifecycle() {
        lifecycle.start(this::close);
    }

    /** Stops lifecycle workers and transports before releasing providers, messaging clients, and the ledger. */
    @Override
    public synchronized void close() {
        close(RepoLifecycleCoordinator.DEFAULT_CLOSE_TIMEOUT);
    }

    synchronized void close(Duration timeout) {
        lifecycle.close(timeout, transports, owned);
    }

    DriveLedger driveLedger() {
        return driveSpine.driveLedger();
    }

    BlobStore blobStore() {
        return driveSpine.blobStore();
    }

    DataSource ledgerDataSource() {
        return driveSpine.dataSource();
    }
}
