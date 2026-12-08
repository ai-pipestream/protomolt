package ai.protomolt.proto.platform;

import ai.protomolt.proto.acquire.jdbc.JdbcPullModule;
import ai.protomolt.proto.acquire.s3.S3PullModule;
import ai.protomolt.proto.authz.AccessPolicies;
import ai.protomolt.proto.authz.AccessPolicy;
import ai.protomolt.proto.authz.AccessPolicyCallers;
import ai.protomolt.proto.authz.AccountBindingPolicies;
import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.authz.CallerResolver;
import ai.protomolt.proto.authz.OidcCallerResolver;
import ai.protomolt.proto.authz.jdbc.CallerStoreConfig;
import ai.protomolt.proto.authz.jdbc.JdbcCallerResolver;
import ai.protomolt.proto.composer.Channels;
import ai.protomolt.proto.composer.Composer;
import ai.protomolt.proto.composer.ServiceModule;
import ai.protomolt.proto.config.DistributedConfig;
import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.intake.service.IntakeModule;
import ai.protomolt.proto.intake.service.IntakeServiceConfig;
import ai.protomolt.proto.intake.service.identity.ApiKeyIdentityResolver;
import ai.protomolt.proto.jobs.service.JobsModule;
import ai.protomolt.proto.jobs.service.WorkflowRunsConfig;
import ai.protomolt.proto.metric.MetricBackend;
import ai.protomolt.proto.metric.iceberg.IcebergMetricExecutor;
import ai.protomolt.proto.metric.iceberg.IcebergRollupSink;
import ai.protomolt.proto.metric.iceberg.IcebergRollupSubjects;
import ai.protomolt.proto.metric.lucene.MetricServiceModule;
import ai.protomolt.proto.metric.spi.MetricSubjectResolver;
import ai.protomolt.proto.metric.spi.RollupSink;
import ai.protomolt.proto.parse.playground.PlaygroundModule;
import ai.protomolt.proto.parse.service.ParseModule;
import ai.protomolt.proto.parse.service.RoutingRules;
import ai.protomolt.proto.parse.text.TextParserModule;
import ai.protomolt.proto.parse.text.TextParserService;
import ai.protomolt.proto.registry.service.SchemaRegistryServerConfig;
import ai.protomolt.proto.repo.service.ExternalPublicationHostConfig;
import ai.protomolt.proto.repo.service.RepoServiceModule;
import ai.protomolt.proto.schema.registry.git.service.RegistryModule;
import ai.protomolt.proto.screening.Screener;
import ai.protomolt.proto.search.console.SearchConsoleModule;
import ai.protomolt.proto.search.index.spi.ChunkingPolicy;
import ai.protomolt.proto.search.service.IndexSnapshots;
import ai.protomolt.proto.search.service.RepoDocumentMapping;
import ai.protomolt.proto.search.service.SearchServiceModule;
import ai.protomolt.proto.search.snapshot.s3.S3SnapshotStore;
import ai.protomolt.proto.types.ScreeningConfig;
import io.grpc.Metadata;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import org.apache.iceberg.catalog.Catalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * The document platform in one JVM: role selection over the {@link Composer}. The default is
 * the full one-container preset; setting {@code PROTOMOLT_ROLES} boots the same binary as a
 * specialized node (a repo node, a search node, a connector node), with absent roles reached
 * remotely through {@code PROTOMOLT_<ROLE>_TARGET}. This class maps the
 * {@code DOCUMENT_PLATFORM_*} configuration onto module configs for the selected roles, boots
 * the node, and (when the registry is local) publishes the fleet document model.
 */
public final class DocumentPlatform implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(DocumentPlatform.class);

    /** The registry subject the fleet document model publishes under. */
    public static final String DOCUMENT_SUBJECT = "ai/protomolt/proto/parse/document/v1/document.proto";

    /** The registry subject the routing contract publishes under. */
    public static final String ROUTING_SUBJECT = "ai/protomolt/proto/parse/v1/routing.proto";

    /** The registry subject the validation dialect publishes under. */
    public static final String VALIDATE_SUBJECT = "ai/protomolt/proto/validate/v1/validate.proto";

    /** The registry subject the access-policy contract publishes under. */
    public static final String ACCESS_POLICY_SUBJECT = "ai/protomolt/proto/authz/v1/access_policy.proto";

    /** The registry subject the canonical range types publish under. */
    public static final String RANGES_SUBJECT = "ai/protomolt/proto/types/v1/ranges.proto";

    /** The config subject the parse role's routing rules read: {@value}. */
    public static final String PARSE_ROUTING_CONFIG_SUBJECT = "parse-routing";

    private final Composer.Node node;
    private final RepoServiceModule repo;
    final ParseModule parse;
    final RegistryModule registry;
    private final IntakeModule intake;
    private final PlaygroundModule playground;
    private final SearchServiceModule search;
    private final MetricServiceModule metrics;
    private final SearchConsoleModule searchConsole;
    private final S3Client snapshotClient;
    private final Catalog metricsCatalog;
    private final PlatformLakeSupport.LocalLakeRollupSink defaultRollupLake;
    private final DistributedConfig distributedConfig;
    final SwappableTaxonomyCatalog taxonomies;
    final SwappablePostalCodes postalCodes;
    final SwappableScreening screening;
    final String screeningMountName;
    private final ScheduledExecutorService configRefresher;
    final String apiToken;
    final SwappableCallers callers;
    private final JdbcCallerResolver jdbcCallers;
    private final CallerResolver callerResolver;
    final AtomicReference<AccessPolicy> accessPolicy = new AtomicReference<>();

    private record AuthState(
            String apiToken,
            Path accessPolicyFile,
            SwappableCallers callers,
            JdbcCallerResolver jdbcCallers,
            CallerResolver callerResolver) {
    }

    private record MetricsMount(
            MetricsIcebergConfig lakeConfig,
            Catalog catalog,
            PlatformLakeSupport.LocalLakeRollupSink defaultRollupLake,
            MetricServiceModule module) {
    }

    private DocumentPlatform(DocumentPlatformConfig config, ApiKeyIdentityResolver resolver)
            throws IOException {
        if (config.mounts(IntakeModule.ROLE) && resolver == null) {
            throw new IllegalArgumentException(
                    "resolver is required: this node mounts the intake service");
        }
        AuthState auth = initializeAuth(config, accessPolicy);
        this.apiToken = auth.apiToken();
        this.callers = auth.callers();
        this.jdbcCallers = auth.jdbcCallers();
        this.callerResolver = auth.callerResolver();

        OutboundChannelPolicy outboundPolicy = OutboundAllowedCidrs.policy(
                config.environment().get(OutboundAllowedCidrs.ENVIRONMENT_VARIABLE),
                OutboundAllowedCidrs.ENVIRONMENT_VARIABLE);
        this.repo = buildRepoModule(config);
        this.registry = config.mounts(RegistryModule.ROLE)
                ? new RegistryModule(
                        config.registryGit(),
                        SchemaRegistryServerConfig.defaults()
                                .withPort(config.registryPort())
                                .withApiToken(apiToken),
                        callerResolver,
                        outboundPolicy)
                : null;
        this.parse = buildParseModule(config);
        JobsModule jobs = buildJobsModule(config, outboundPolicy);
        this.intake = config.mounts(IntakeModule.ROLE)
                ? new IntakeModule(new IntakeModule.Config(
                        config.intakeGrpcPort(), -1,
                        IntakeServiceConfig.DEFAULT_MAX_PAYLOAD_BYTES, resolver))
                : null;
        this.playground = config.mounts(PlaygroundModule.ROLE)
                ? new PlaygroundModule(
                        config.playgroundPort(), PlaygroundModule.DEFAULT_PARSER_ROLE)
                : null;

        SearchSnapshotConfig snapshotConfig = config.mounts(SearchServiceModule.ROLE)
                ? SearchSnapshotConfig.fromEnvironment(config.environment())
                : null;
        this.snapshotClient = snapshotConfig == null
                ? null
                : PlatformLakeSupport.snapshotClient(snapshotConfig);
        List<String> taxonomyNames =
                PlatformEnvironment.taxonomiesFromEnvironment(config.environment());
        this.taxonomies = taxonomyNames.isEmpty() ? null : new SwappableTaxonomyCatalog();
        this.screeningMountName =
                PlatformEnvironment.screeningFromEnvironment(config.environment());
        this.screening = screeningMountName == null ? null : new SwappableScreening();
        this.postalCodes = PlatformEnvironment.postalCodesFromEnvironment(config.environment())
                ? new SwappablePostalCodes() : null;
        this.search = buildSearchModule(config, snapshotConfig);

        MetricsMount metricsMount = buildMetricsMount(config);
        this.metricsCatalog = metricsMount.catalog();
        this.defaultRollupLake = metricsMount.defaultRollupLake();
        this.metrics = metricsMount.module();
        this.searchConsole = buildSearchConsoleModule(config);

        Composer.Builder composer = buildComposer(config, jobs);
        long configRefreshSeconds =
                PlatformEnvironment.configRefreshSeconds(config.environment());
        this.node = composer.build().boot(config.roles());
        try {
            if (registry != null) {
                PlatformBootstrapSupport.publishDocumentModel(registry, apiToken);
            }
            PlatformBootstrapSupport.ConfigLane lane = PlatformBootstrapSupport.startConfigLane(
                    this, config, taxonomyNames, configRefreshSeconds);
            this.distributedConfig = lane.distributedConfig();
            this.configRefresher = lane.refresher();
        } catch (RuntimeException | IOException e) {
            node.close();
            throw e;
        }
        logSurfaces(config, snapshotConfig, metricsMount.lakeConfig(),
                auth.accessPolicyFile(), configRefreshSeconds);
    }

    private static AuthState initializeAuth(
            DocumentPlatformConfig config, AtomicReference<AccessPolicy> accessPolicy) {
        String apiToken = PlatformEnvironment.apiTokenFromEnvironment(config.environment());
        Path accessPolicyFile =
                PlatformEnvironment.accessPolicyFromEnvironment(config.environment());
        if (accessPolicyFile != null && apiToken == null) {
            throw new IllegalArgumentException(DocumentPlatformConfig.ENV_ACCESS_POLICY
                    + " is set but the operator token is not: an access policy"
                    + " requires " + DocumentPlatformConfig.ENV_API_TOKEN);
        }
        SwappableCallers callers = apiToken == null ? null : new SwappableCallers();
        if (accessPolicyFile != null) {
            try {
                AccessPolicy bootPolicy = AccessPolicies.load(accessPolicyFile);
                callers.swap(new AccessPolicyCallers(bootPolicy));
                accessPolicy.set(bootPolicy);
                LOG.info("access policy mounted from {}", accessPolicyFile);
            } catch (IOException e) {
                throw new IllegalStateException("failed to read the access policy at "
                        + accessPolicyFile + ": " + e.getMessage(), e);
            }
        }
        OidcCallerResolver oidcCallers =
                OidcCallerResolver.fromEnvironmentMap(config.environment());
        JdbcCallerResolver jdbcCallers = config.environment()
                .getOrDefault(CallerStoreConfig.ENV_JDBC_URL, "").isBlank()
                ? null
                : new JdbcCallerResolver(CallerStoreConfig.fromEnvironmentMap(config.environment()));
        if ((oidcCallers != null || jdbcCallers != null) && apiToken == null) {
            if (jdbcCallers != null) {
                jdbcCallers.close();
            }
            throw new IllegalArgumentException("an external caller store is configured"
                    + " but the operator token is not: "
                    + OidcCallerResolver.ENV_INTROSPECTION_URL + " and "
                    + CallerStoreConfig.ENV_JDBC_URL + " require "
                    + DocumentPlatformConfig.ENV_API_TOKEN);
        }
        List<CallerResolver> chain = new ArrayList<>();
        if (callers != null) {
            chain.add(callers);
        }
        if (oidcCallers != null) {
            chain.add(oidcCallers);
            LOG.info("OIDC caller store mounted at {}",
                    config.environment().get(OidcCallerResolver.ENV_INTROSPECTION_URL));
        }
        if (jdbcCallers != null) {
            chain.add(jdbcCallers);
            LOG.info("JDBC caller store mounted");
        }
        CallerResolver resolver = chain.isEmpty() ? null
                : chain.size() == 1 ? chain.getFirst() : CallerResolver.chain(chain);
        return new AuthState(apiToken, accessPolicyFile, callers, jdbcCallers, resolver);
    }

    private RepoServiceModule buildRepoModule(DocumentPlatformConfig config) {
        if (!config.mounts(RepoServiceModule.ROLE)) {
            return null;
        }
        Optional<AccountBindingResolver> accountBindings =
                AccountBindingPolicies.fromEnvironment(config.environment());
        if (accountBindings.isPresent() && callerResolver == null) {
            throw new IllegalArgumentException(AccountBindingPolicies.ENV_ACCOUNT_BINDINGS
                    + " is set but no caller store is: account bindings need "
                    + DocumentPlatformConfig.ENV_ACCESS_POLICY + ", "
                    + OidcCallerResolver.ENV_INTROSPECTION_URL + " or "
                    + CallerStoreConfig.ENV_JDBC_URL);
        }
        Path externalProfiles = null;
        if (ExternalPublicationHostConfig.fromEnvironment(config.environment()).isPresent()) {
            if (!config.mounts(RegistryModule.ROLE)) {
                throw new IllegalArgumentException("External publication requires the registry role");
            }
            Path registryPath = config.registryGit().toAbsolutePath().normalize();
            externalProfiles = registryPath.resolveSibling(
                    registryPath.getFileName() + ".external-profiles");
        }
        return new RepoServiceModule(config.repo(), callerResolver,
                accountBindings.orElseGet(AccountBindingResolver::none), externalProfiles);
    }

    private static ParseModule buildParseModule(DocumentPlatformConfig config) {
        if (!config.mounts(ParseModule.ROLE)) {
            return null;
        }
        RoutingRules rules = config.rulesJson() != null
                ? RoutingRules.fromJson(config.rulesJson())
                : PlatformBootstrapSupport.defaultRules();
        return new ParseModule(new ParseModule.Config(
                rules,
                config.profilesDir() != null
                        ? Map.of()
                        : Map.of(TextParserService.PARSER_NAME, TextParserModule.ROLE),
                config.profilesDir() != null ? Path.of(config.profilesDir()) : null,
                config.profileEndpoint(),
                config.parseDeadlineSeconds(),
                config.parseGrpcPort()));
    }

    private static JobsModule buildJobsModule(
            DocumentPlatformConfig config, OutboundChannelPolicy outboundPolicy) {
        if (!config.mounts(JobsModule.ROLE)) {
            return null;
        }
        return new JobsModule(config.jobs(), new WorkflowRunsConfig(
                "document-platform",
                config.workerCount(),
                WorkflowRunsConfig.DEFAULT_LEASE_DURATION,
                WorkflowRunsConfig.DEFAULT_POLL_INTERVAL,
                WorkflowRunsConfig.DEFAULT_BACKOFF_BASE_SECONDS,
                WorkflowRunsConfig.DEFAULT_MAX_ATTEMPTS,
                WorkflowRunsConfig.DEFAULT_MAX_CONCURRENT_PER_TARGET,
                null,
                WorkflowRunsConfig.DEFAULT_EVENTS_TOPIC,
                null,
                null),
                outboundPolicy,
                null);
    }

    private SearchServiceModule buildSearchModule(
            DocumentPlatformConfig config, SearchSnapshotConfig snapshotConfig) {
        if (!config.mounts(SearchServiceModule.ROLE)) {
            return null;
        }
        boolean searchReadOnly = PlatformEnvironment.searchReadOnly(config.environment());
        long searchRefreshSeconds = PlatformEnvironment.searchRefreshSeconds(config.environment());
        if (searchRefreshSeconds > 0 && !searchReadOnly) {
            throw new IllegalArgumentException(
                    DocumentPlatformConfig.ENV_SEARCH_REFRESH_SECONDS
                            + " is set but this node is a writer: refresh is the"
                            + " reader's pull, so set "
                            + DocumentPlatformConfig.ENV_SEARCH_READ_ONLY
                            + "=true or unset the interval");
        }
        return new SearchServiceModule(new SearchServiceModule.Config(
                config.searchGrpcPort(),
                config.searchIndexDir(),
                Map.of(RepoDocumentMapping.SUBJECT,
                        RepoDocumentMapping.served(PlatformBootstrapSupport.defaultChunkingPolicy())),
                snapshotConfig == null
                        ? null
                        : new IndexSnapshots(new S3SnapshotStore(
                                snapshotClient, snapshotConfig.bucket(), snapshotConfig.prefix()),
                                searchReadOnly),
                searchReadOnly,
                searchRefreshSeconds,
                taxonomies,
                screening,
                postalCodes)
                .secured(apiToken, callerResolver)
                .vectorizing(PlatformEnvironment.vectorizationFromEnvironment(config.environment())));
    }

    private MetricsMount buildMetricsMount(DocumentPlatformConfig config) {
        if (!config.mounts(MetricServiceModule.ROLE)) {
            return new MetricsMount(null, null, null, null);
        }
        MetricsIcebergConfig lakeConfig =
                MetricsIcebergConfig.fromEnvironment(config.environment());
        Catalog catalog = lakeConfig == null
                ? null
                : PlatformLakeSupport.metricsCatalog(lakeConfig);
        PlatformLakeSupport.LocalLakeRollupSink localLake = lakeConfig == null
                ? new PlatformLakeSupport.LocalLakeRollupSink(
                        Path.of(PlatformEnvironment.metricsLakeDir(config.environment())))
                : null;
        RollupSink rollupSink = lakeConfig != null
                ? new IcebergRollupSink(catalog, lakeConfig.namespace())
                : localLake;
        MetricSubjectResolver rollupSubjects = lakeConfig != null
                ? new IcebergRollupSubjects(catalog, lakeConfig.namespace())
                : localLake == null ? null : localLake.resolver();
        MetricServiceModule module = new MetricServiceModule(new MetricServiceModule.Config(
                config.metricsGrpcPort(),
                Map.of(RepoDocumentMapping.SUBJECT, new MetricServiceModule.Subject(
                        RepoDocumentMetrics.mapping(),
                        RepoDocumentMapping.mapping(),
                        lakeConfig == null
                                ? Map.of()
                                : Map.of(MetricBackend.METRIC_BACKEND_ICEBERG,
                                        new IcebergMetricExecutor(PlatformLakeSupport.lakeTables(
                                                catalog, lakeConfig.namespace()))))),
                rollupSink,
                rollupSubjects)
                .secured(apiToken, callerResolver)
                .withMetricAccess(apiToken == null ? null : accessPolicy::get));
        return new MetricsMount(lakeConfig, catalog, localLake, module);
    }

    private SearchConsoleModule buildSearchConsoleModule(DocumentPlatformConfig config) {
        if (!config.mounts(SearchConsoleModule.ROLE)) {
            return null;
        }
        SearchConsoleModule.Config consoleConfig =
                new SearchConsoleModule.Config(config.searchConsolePort(), actionsBaseUrl(config));
        return new SearchConsoleModule(
                apiToken == null ? consoleConfig : consoleConfig.secured(callerResolver));
    }

    private Composer.Builder buildComposer(DocumentPlatformConfig config, JobsModule jobs) {
        Composer.Builder composer = Composer.emptyBuilder()
                .environment(config.environment())
                .remoteOpener(target -> {
                    NettyChannelBuilder builder =
                            NettyChannelBuilder.forTarget(target).usePlaintext();
                    if (apiToken != null) {
                        Metadata identity = new Metadata();
                        identity.put(Metadata.Key.of("api_token",
                                Metadata.ASCII_STRING_MARSHALLER), apiToken);
                        builder.intercept(MetadataUtils.newAttachHeadersInterceptor(identity));
                    }
                    return builder.build();
                });
        List<ServiceModule> selected = new ArrayList<>();
        for (ServiceModule module : new ServiceModule[] {
                repo, registry, parse, jobs, intake, playground, search, metrics, searchConsole}) {
            if (module != null) {
                selected.add(module);
            }
        }
        if (config.mounts(TextParserModule.ROLE)) {
            selected.add(new TextParserModule());
        }
        if (config.mounts(S3PullModule.ROLE)) {
            selected.add(new S3PullModule(S3PullModule.Config.fromEnvironment(config.environment())));
        }
        if (config.mounts(JdbcPullModule.ROLE)) {
            selected.add(new JdbcPullModule(
                    JdbcPullModule.Config.fromEnvironment(config.environment())));
        }
        for (ServiceModule module : selected) {
            composer.module(module);
        }
        return composer;
    }

    private void logSurfaces(
            DocumentPlatformConfig config,
            SearchSnapshotConfig snapshotConfig,
            MetricsIcebergConfig lakeConfig,
            Path accessPolicyFile,
            long configRefreshSeconds) {
        List<String> surfaces = new ArrayList<>();
        if (repo != null) {
            surfaces.add("repo gRPC " + repo.grpcPort());
        }
        if (intake != null) {
            surfaces.add("intake gRPC " + intake.grpcPort());
        }
        if (parse != null) {
            surfaces.add("parse gRPC " + parse.grpcPort());
        }
        if (search != null) {
            surfaces.add("search gRPC " + search.grpcPort());
        }
        if (snapshotConfig != null) {
            surfaces.add("search snapshots s3://" + snapshotConfig.bucket()
                    + "/" + snapshotConfig.prefix());
        }
        if (metrics != null) {
            surfaces.add("metrics gRPC " + metrics.grpcPort());
        }
        if (lakeConfig != null) {
            surfaces.add("metrics lake " + lakeConfig.catalogUri()
                    + " namespace " + lakeConfig.namespace());
        } else if (defaultRollupLake != null) {
            surfaces.add("metrics rollups land in the local lake "
                    + PlatformEnvironment.metricsLakeDir(config.environment())
                    + " (created on first rebuild)");
        }
        if (registry != null) {
            surfaces.add("registry http " + registry.httpPort());
        }
        if (distributedConfig != null) {
            surfaces.add("distributed config every " + configRefreshSeconds + "s");
        }
        if (playground != null) {
            surfaces.add("playground http " + playground.port());
        }
        if (searchConsole != null) {
            surfaces.add("search console http " + searchConsole.port());
        }
        if (apiToken != null) {
            surfaces.add(accessPolicyFile != null
                    ? "operator token + access policy"
                    : "operator token");
        }
        LOG.info("document platform up as roles {}: {}",
                config.roles(), String.join(", ", surfaces));
    }

    private Supplier<String> actionsBaseUrl(DocumentPlatformConfig config) {
        if (registry != null) {
            return () -> "http://127.0.0.1:" + registry.httpPort() + "/protomolt/actions";
        }
        String remote = PlatformEnvironment.actionsUrl(config.environment());
        return () -> remote;
    }

    /**
     * Builds and starts the platform.
     *
     * @param config the platform configuration
     * @param resolver the intake key store; required exactly when the role
     *        list mounts the intake service, ignored otherwise
     * @return the running platform
     * @throws IOException when a server fails to bind
     */
    public static DocumentPlatform start(DocumentPlatformConfig config, ApiKeyIdentityResolver resolver)
            throws IOException {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        return new DocumentPlatform(config, resolver);
    }

    /** The parse role's currently live routing rules (tests and probes). */
    RoutingRules parseRoutingRules() {
        return mounted(parse, ParseModule.ROLE).currentRules();
    }

    /** The bound intake gRPC port. */
    public int intakePort() {
        return mounted(intake, IntakeModule.ROLE).grpcPort();
    }

    /** The bound coordinator gRPC port. */
    public int parsePort() {
        return mounted(parse, ParseModule.ROLE).grpcPort();
    }

    /** The bound repo gRPC port. */
    public int repoPort() {
        return mounted(repo, RepoServiceModule.ROLE).grpcPort();
    }

    /** The bound registry HTTP port. */
    public int registryPort() {
        return mounted(registry, RegistryModule.ROLE).httpPort();
    }

    /** The bound playground HTTP port. */
    public int playgroundPort() {
        return mounted(playground, PlaygroundModule.ROLE).port();
    }

    /** The bound search service gRPC port. */
    public int searchPort() {
        return mounted(search, SearchServiceModule.ROLE).grpcPort();
    }

    /** The bound metric service gRPC port. */
    public int metricsPort() {
        return mounted(metrics, MetricServiceModule.ROLE).grpcPort();
    }

    /** The bound search console HTTP port. */
    public int searchConsolePort() {
        return mounted(searchConsole, SearchConsoleModule.ROLE).port();
    }

    private static <T> T mounted(T module, String role) {
        if (module == null) {
            throw new IllegalStateException("role '" + role + "' is not mounted on this node");
        }
        return module;
    }

    /** The in-process name repo-service answers on inside this JVM. */
    public String repoInProcessName() {
        return node.context().channels().targetOf(RepoServiceModule.ROLE)
                .substring(Channels.IN_PROCESS_PREFIX.length());
    }

    @Override
    public void close() {
        node.close();
        if (snapshotClient != null) {
            snapshotClient.close();
        }
        if (metricsCatalog instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Exception e) {
                LOG.warn("closing the metrics lake catalog failed", e);
            }
        }
        if (defaultRollupLake != null) {
            defaultRollupLake.close();
        }
        if (configRefresher != null) {
            configRefresher.shutdownNow();
        }
        if (distributedConfig != null) {
            distributedConfig.close();
        }
        if (jdbcCallers != null) {
            jdbcCallers.close();
        }
    }

    static Screener mountScreener(ScreeningConfig config) {
        return PlatformBootstrapSupport.mountScreener(config);
    }

    static ChunkingPolicy defaultChunkingPolicy(String selected) {
        return PlatformBootstrapSupport.defaultChunkingPolicy(selected);
    }
}
