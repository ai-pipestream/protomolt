package ai.protomolt.proto.platform;

import ai.protomolt.proto.acquire.jdbc.JdbcPullModule;
import ai.protomolt.proto.acquire.s3.S3PullModule;
import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.composer.Composer;
import ai.protomolt.proto.composer.ServiceModule;
import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.workspace.ProfileTlsConfigs;
import ai.protomolt.proto.grpc.workspace.ProfileTlsResolver;
import ai.protomolt.proto.intake.service.IntakeModule;
import ai.protomolt.proto.intake.service.IntakeServiceConfig;
import ai.protomolt.proto.intake.service.identity.ApiKeyIdentityResolver;
import ai.protomolt.proto.jobs.service.JobsModule;
import ai.protomolt.proto.jobs.service.WorkflowRunsConfig;
import ai.protomolt.proto.parse.playground.PlaygroundModule;
import ai.protomolt.proto.parse.service.ParseModule;
import ai.protomolt.proto.parse.service.RoutingRules;
import ai.protomolt.proto.parse.text.TextParserModule;
import ai.protomolt.proto.parse.text.TextParserService;
import ai.protomolt.proto.parse.v1.RoutingRule;
import ai.protomolt.proto.registry.service.SchemaRegistryServerConfig;
import ai.protomolt.proto.repo.service.ExternalPublicationHostConfig;
import ai.protomolt.proto.repo.service.RepoServiceModule;
import ai.protomolt.proto.schema.registry.git.service.RegistryModule;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Factory helpers for core role modules ({@link RepoServiceModule},
 * {@link RegistryModule}, {@link ParseModule}, {@link JobsModule},
 * {@link IntakeModule}, {@link PlaygroundModule}) and composer module
 * registration on a {@link DocumentPlatform} node.
 */
final class PlatformRoleModules {

    private static final String WORKFLOW_WORKER_ID = "document-platform";
    private static final String EXTERNAL_PROFILES_SUFFIX = ".external-profiles";
    private static final String DEFAULT_TEXT_RULE_ID = "default-text";
    private static final String DEFAULT_TEXT_RULE_WHEN =
            "mime_type == 'text/plain' || mime_type == 'text/markdown'";

    private PlatformRoleModules() {
    }

    /** Builds the repo service module when the {@code repo} role is mounted. */
    static RepoServiceModule repoModule(
            DocumentPlatformConfig config, PlatformSecurity security) {
        Optional<AccountBindingResolver> accountBindings = security.repoAccountBindings(config);
        if (!config.mounts(RepoServiceModule.ROLE)) {
            return null;
        }
        Path externalProfiles = null;
        if (ExternalPublicationHostConfig.fromEnvironment(config.environment()).isPresent()) {
            if (!config.mounts(RegistryModule.ROLE)) {
                throw new IllegalArgumentException("External publication requires the registry role");
            }
            Path registryPath = config.registryGit().toAbsolutePath().normalize();
            externalProfiles = registryPath.resolveSibling(
                    registryPath.getFileName() + EXTERNAL_PROFILES_SUFFIX);
        }
        return new RepoServiceModule(
                config.repo(),
                security.callerResolver(),
                accountBindings.orElseGet(AccountBindingResolver::none),
                externalProfiles);
    }

    /** Resolves the shared outbound channel and HTTP policy from node environment settings. */
    static OutboundChannelPolicy outboundPolicy(DocumentPlatformConfig config) {
        return OutboundAllowedCidrs.policy(
                config.environment().get(OutboundAllowedCidrs.ENVIRONMENT_VARIABLE),
                OutboundAllowedCidrs.ENVIRONMENT_VARIABLE);
    }

    /** Builds the git-backed schema registry module when the {@code registry} role is mounted. */
    static RegistryModule registryModule(
            DocumentPlatformConfig config,
            PlatformSecurity security,
            OutboundChannelPolicy outboundPolicy) {
        if (!config.mounts(RegistryModule.ROLE)) {
            return null;
        }
        return new RegistryModule(
                config.registryGit(),
                SchemaRegistryServerConfig.defaults()
                        .withPort(config.registryPort())
                        .withApiToken(security.apiToken()),
                security.callerResolver(),
                outboundPolicy);
    }

    /**
     * Builds the parsing coordinator module when the {@code parse} role is
     * mounted, wiring either the service-profile directory for remote parser
     * discovery or the co-mounted reference text parser role.
     */
    static ParseModule parseModule(DocumentPlatformConfig config) {
        if (!config.mounts(ParseModule.ROLE)) {
            return null;
        }
        RoutingRules rules = config.rulesJson() != null
                ? RoutingRules.fromJson(config.rulesJson())
                : defaultRules();
        Map<String, String> embeddedParsers = config.profilesDir() != null
                ? Map.of()
                : Map.of(TextParserService.PARSER_NAME, TextParserModule.ROLE);
        Path profilesPath = config.profilesDir() != null ? Path.of(config.profilesDir()) : null;
        Path tlsConfigFile = config.profileTlsConfig();
        ProfileTlsResolver tlsResolver = null;
        if (tlsConfigFile != null) {
            try {
                tlsResolver = ProfileTlsConfigs.loadResolver(tlsConfigFile);
            } catch (IOException | IllegalArgumentException e) {
                throw new IllegalArgumentException(
                        "could not read " + DocumentPlatformConfig.ENV_PROFILE_TLS_CONFIG
                                + " at " + tlsConfigFile + ": " + e.getMessage(),
                        e);
            }
        }
        return new ParseModule(
                new ParseModule.Config(
                        rules,
                        embeddedParsers,
                        profilesPath,
                        config.profileEndpoint(),
                        config.parseDeadlineSeconds(),
                        config.parseGrpcPort()),
                tlsResolver);
    }

    /** Default routing rules directing plain text and Markdown to the reference text parser. */
    static RoutingRules defaultRules() {
        return RoutingRules.of(List.of(RoutingRule.newBuilder()
                .setRuleId(DEFAULT_TEXT_RULE_ID)
                .setWhen(DEFAULT_TEXT_RULE_WHEN)
                .setParserName(TextParserService.PARSER_NAME)
                .setPriority(1)
                .build()));
    }

    /**
     * Builds the workflow runs worker module when the {@code jobs} role is
     * mounted. Outbound step targets are stored workflow data rather than
     * operator topology, so the worker enforces {@link OutboundAllowedCidrs}
     * on remote targets while co-mounted in-process roles bypass network dial.
     */
    static JobsModule jobsModule(
            DocumentPlatformConfig config, OutboundChannelPolicy outboundPolicy) {
        if (!config.mounts(JobsModule.ROLE)) {
            return null;
        }
        WorkflowRunsConfig runsConfig = new WorkflowRunsConfig(
                WORKFLOW_WORKER_ID,
                config.workerCount(),
                WorkflowRunsConfig.DEFAULT_LEASE_DURATION,
                WorkflowRunsConfig.DEFAULT_POLL_INTERVAL,
                WorkflowRunsConfig.DEFAULT_BACKOFF_BASE_SECONDS,
                WorkflowRunsConfig.DEFAULT_MAX_ATTEMPTS,
                WorkflowRunsConfig.DEFAULT_MAX_CONCURRENT_PER_TARGET,
                null,
                WorkflowRunsConfig.DEFAULT_EVENTS_TOPIC,
                null,
                null);
        return new JobsModule(
                config.jobs(),
                runsConfig,
                outboundPolicy,
                null);
    }

    /** Builds the authenticated intake module when the {@code intake} role is mounted. */
    static IntakeModule intakeModule(
            DocumentPlatformConfig config, ApiKeyIdentityResolver resolver) {
        if (!config.mounts(IntakeModule.ROLE)) {
            return null;
        }
        return new IntakeModule(new IntakeModule.Config(
                config.intakeGrpcPort(),
                -1,
                IntakeServiceConfig.DEFAULT_MAX_PAYLOAD_BYTES,
                resolver));
    }

    /** Builds the streaming parser playground module when the {@code playground} role is mounted. */
    static PlaygroundModule playgroundModule(DocumentPlatformConfig config) {
        if (!config.mounts(PlaygroundModule.ROLE)) {
            return null;
        }
        return new PlaygroundModule(
                config.playgroundPort(), PlaygroundModule.DEFAULT_PARSER_ROLE);
    }

    /**
     * Registers all non-null core modules plus any mounted embedded parser and
     * acquire connector modules onto the composer in canonical mount order.
     */
    static void registerSelected(
            Composer.Builder composer,
            DocumentPlatformConfig config,
            List<ServiceModule> coreModules) {
        for (ServiceModule module : coreModules) {
            if (module != null) {
                composer.module(module);
            }
        }
        if (config.mounts(TextParserModule.ROLE)) {
            composer.module(new TextParserModule());
        }
        if (config.mounts(S3PullModule.ROLE)) {
            composer.module(new S3PullModule(
                    S3PullModule.Config.fromEnvironment(config.environment())));
        }
        if (config.mounts(JdbcPullModule.ROLE)) {
            composer.module(new JdbcPullModule(
                    JdbcPullModule.Config.fromEnvironment(config.environment())));
        }
    }
}
