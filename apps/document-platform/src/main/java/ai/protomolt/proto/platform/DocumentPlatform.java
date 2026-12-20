package ai.protomolt.proto.platform;

import ai.protomolt.proto.composer.Channels;
import ai.protomolt.proto.composer.Composer;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.intake.service.IntakeModule;
import ai.protomolt.proto.intake.service.identity.ApiKeyIdentityResolver;
import ai.protomolt.proto.jobs.service.JobsModule;
import ai.protomolt.proto.metric.lucene.MetricServiceModule;
import ai.protomolt.proto.parse.playground.PlaygroundModule;
import ai.protomolt.proto.parse.service.ParseModule;
import ai.protomolt.proto.parse.service.RoutingRules;
import ai.protomolt.proto.repo.service.RepoServiceModule;
import ai.protomolt.proto.schema.registry.git.service.RegistryModule;
import ai.protomolt.proto.screening.Screener;
import ai.protomolt.proto.search.console.SearchConsoleModule;
import ai.protomolt.proto.search.index.spi.ChunkingPolicy;
import ai.protomolt.proto.search.service.SearchServiceModule;
import ai.protomolt.proto.types.ScreeningConfig;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The document platform in one JVM: role selection over the
 * {@link Composer}. The default is the full one-container preset; setting
 * {@code PROTOMOLT_ROLES} boots the same binary as a specialized node (a
 * repo node, a search node, a connector node), with absent roles reached
 * remotely through {@code PROTOMOLT_<ROLE>_TARGET}. This class maps
 * {@code DOCUMENT_PLATFORM_*} configuration onto module configs for the
 * selected roles, boots the node, and (when the registry is local)
 * publishes the fleet document model. One binary, many roles: a different
 * role list is a different node, never a different program.
 */
public final class DocumentPlatform implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(DocumentPlatform.class);

    /** The registry subject the fleet document model publishes under. */
    public static final String DOCUMENT_SUBJECT =
            "ai/protomolt/proto/parse/document/v1/document.proto";

    /** The registry subject the routing contract publishes under. */
    public static final String ROUTING_SUBJECT =
            "ai/protomolt/proto/parse/v1/routing.proto";

    /** The registry subject the validation dialect publishes under. */
    public static final String VALIDATE_SUBJECT =
            "ai/protomolt/proto/validate/v1/validate.proto";

    /** The registry subject the access-policy contract publishes under. */
    public static final String ACCESS_POLICY_SUBJECT =
            "ai/protomolt/proto/authz/v1/access_policy.proto";

    /** The registry subject the canonical range types publish under. */
    public static final String RANGES_SUBJECT =
            "ai/protomolt/proto/types/v1/ranges.proto";

    /** The config subject the parse role's routing rules read: {@value}. */
    public static final String PARSE_ROUTING_CONFIG_SUBJECT = "parse-routing";

    private final Composer.Node node;
    private final RepoServiceModule repo;
    private final ParseModule parse;
    private final RegistryModule registry;
    private final IntakeModule intake;
    private final PlaygroundModule playground;
    private final SearchConsoleModule searchConsole;
    private final PlatformSecurity security;
    private final PlatformSearch search;
    private final PlatformMetrics metrics;
    private final PlatformConfigLane configLane;

    private DocumentPlatform(DocumentPlatformConfig config, ApiKeyIdentityResolver resolver)
            throws IOException {
        if (config.mounts(IntakeModule.ROLE) && resolver == null) {
            throw new IllegalArgumentException(
                    "resolver is required: this node mounts the intake service");
        }
        this.security = PlatformSecurity.fromConfig(config);
        Composer.Builder composer = Composer.emptyBuilder()
                .environment(config.environment())
                .remoteOpener(security.remoteOpener());

        OutboundChannelPolicy outboundPolicy = PlatformRoleModules.outboundPolicy(config);
        this.repo = PlatformRoleModules.repoModule(config, security);
        this.registry = PlatformRoleModules.registryModule(config, security, outboundPolicy);
        this.parse = PlatformRoleModules.parseModule(config);
        JobsModule jobs = PlatformRoleModules.jobsModule(config, outboundPolicy);
        this.intake = PlatformRoleModules.intakeModule(config, resolver);
        this.playground = PlatformRoleModules.playgroundModule(config);
        this.search = PlatformSearch.assembleSearch(config, security);
        this.metrics = PlatformMetrics.assemble(config, security);
        this.searchConsole = PlatformSearch.assembleConsole(config, security, registry);

        PlatformRoleModules.registerSelected(
                composer,
                config,
                Arrays.asList(
                        repo, registry, parse, jobs, intake, playground,
                        search.module(), metrics.module(), searchConsole));

        long configRefreshSeconds =
                PlatformEnvironment.configRefreshSeconds(config.environment());
        this.node = composer.build().boot(config.roles());
        try {
            if (registry != null) {
                PlatformConfigLane.publishDocumentModel(registry, security.apiToken());
            }
            this.configLane = PlatformConfigLane.start(
                    config,
                    configRefreshSeconds,
                    security,
                    new PlatformConfigLane.Targets(registry, parse, search.mounts()), outboundPolicy);
        } catch (RuntimeException | IOException e) {
            node.close();
            throw e;
        }
        logStartupSurfaces(config);
    }

    private void logStartupSurfaces(DocumentPlatformConfig config) {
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
        search.appendSurfaces(surfaces);
        metrics.appendSurfaces(config, surfaces);
        if (registry != null) {
            surfaces.add("registry http " + registry.httpPort());
        }
        configLane.appendSurface(surfaces);
        if (playground != null) {
            surfaces.add("playground http " + playground.port());
        }
        if (searchConsole != null) {
            surfaces.add("search console http " + searchConsole.port());
        }
        security.appendSurface(surfaces);
        LOG.info("document platform up as roles {}: {}",
                config.roles(), String.join(", ", surfaces));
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
    public static DocumentPlatform start(
            DocumentPlatformConfig config, ApiKeyIdentityResolver resolver)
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

    /** Builds the mounted screener from an applied config document. */
    static Screener mountScreener(ScreeningConfig config) {
        return PlatformConfigLane.mountScreener(config);
    }

    /** Resolves the default chunking policy for an explicit provider selection. */
    static ChunkingPolicy defaultChunkingPolicy(String selected) {
        return PlatformSearch.defaultChunkingPolicy(selected);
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
        return mounted(search.module(), SearchServiceModule.ROLE).grpcPort();
    }

    /** The bound metric service gRPC port. */
    public int metricsPort() {
        return mounted(metrics.module(), MetricServiceModule.ROLE).grpcPort();
    }

    /** The bound search console HTTP port. */
    public int searchConsolePort() {
        return mounted(searchConsole, SearchConsoleModule.ROLE).port();
    }

    private static <T> T mounted(T module, String role) {
        if (module == null) {
            throw new IllegalStateException(
                    "role '" + role + "' is not mounted on this node");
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
        // The node closes first so the search module commits its final
        // snapshot while the S3 client is still open and the metric service
        // stops serving before its catalog closes.
        node.close();
        search.close();
        metrics.close();
        configLane.close();
        security.close();
    }
}
