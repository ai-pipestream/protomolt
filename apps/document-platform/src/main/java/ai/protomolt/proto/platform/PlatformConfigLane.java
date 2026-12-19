package ai.protomolt.proto.platform;

import ai.protomolt.proto.authz.AccessPolicy;
import ai.protomolt.proto.config.AccessPolicyMounts;
import ai.protomolt.proto.config.ConfigSource;
import ai.protomolt.proto.config.DistributedConfig;
import ai.protomolt.proto.config.PostalCodeMounts;
import ai.protomolt.proto.config.TaxonomyMounts;
import ai.protomolt.proto.config.kafka.KafkaConfigSource;
import ai.protomolt.proto.config.registry.RegistryConfigSource;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.parse.service.ParseModule;
import ai.protomolt.proto.parse.service.RoutingRules;
import ai.protomolt.proto.parse.v1.RoutingConfig;
import ai.protomolt.proto.schema.confluent.ConfluentSchemaPublisher;
import ai.protomolt.proto.schema.registry.git.service.RegistryModule;
import ai.protomolt.proto.screening.OpenNlpScreeningEngine;
import ai.protomolt.proto.screening.Screener;
import ai.protomolt.proto.sources.ProtoSourceSet;
import ai.protomolt.proto.sources.publish.PublishOptions;
import ai.protomolt.proto.types.ScreeningConfig;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Post-boot schema publication and distributed configuration lane wiring for
 * a {@link DocumentPlatform} node.
 *
 * <p>When a co-mounted schema registry is active, the fleet document model and
 * supporting contracts publish idempotently over the registry's HTTP wire API
 * before config subscriptions perform their initial pull.
 */
final class PlatformConfigLane implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(PlatformConfigLane.class);
    private static final String CO_MOUNTED_LOOPBACK_HOST = "127.0.0.1";
    private static final String CO_MOUNTED_LOOPBACK_CIDR = "127.0.0.1/32";
    private static final String LOOPBACK_HTTP_PREFIX = "http://127.0.0.1:";
    private static final String REGISTRY_CONFIG_PATH = "/protomolt";
    private static final String SCHEMA_SOURCE_LABEL = "platform";
    private static final String SCREENING_SUBJECT_PREFIX = "screening:";
    private static final String FILE_REF_PREFIX = "file:";
    private static final String REFRESH_THREAD_NAME = "platform-config-refresh";

    /** Mounted role targets that consume distributed config updates. */
    record Targets(
            RegistryModule registry,
            ParseModule parse,
            PlatformSearch.Mounts searchMounts) {
    }

    private final DistributedConfig distributedConfig;
    private final ScheduledExecutorService configRefresher;
    private final long refreshSeconds;

    private PlatformConfigLane(
            DistributedConfig distributedConfig,
            ScheduledExecutorService configRefresher,
            long refreshSeconds) {
        this.distributedConfig = distributedConfig;
        this.configRefresher = configRefresher;
        this.refreshSeconds = refreshSeconds;
    }

    /**
     * Publishes the fleet document model and config contracts from the
     * classpath through the co-mounted registry's Confluent-compatible HTTP
     * API. Registration is idempotent when schemas are unchanged.
     */
    static void publishDocumentModel(RegistryModule registry, String apiToken)
            throws IOException {
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add(DocumentPlatform.DOCUMENT_SUBJECT,
                        classpathProto(DocumentPlatform.DOCUMENT_SUBJECT),
                        SCHEMA_SOURCE_LABEL)
                .add(DocumentPlatform.VALIDATE_SUBJECT,
                        classpathProto(DocumentPlatform.VALIDATE_SUBJECT),
                        SCHEMA_SOURCE_LABEL)
                .add(DocumentPlatform.RANGES_SUBJECT,
                        classpathProto(DocumentPlatform.RANGES_SUBJECT),
                        SCHEMA_SOURCE_LABEL)
                .add(DocumentPlatform.ROUTING_SUBJECT,
                        classpathProto(DocumentPlatform.ROUTING_SUBJECT),
                        SCHEMA_SOURCE_LABEL)
                .add(DocumentPlatform.ACCESS_POLICY_SUBJECT,
                        classpathProto(DocumentPlatform.ACCESS_POLICY_SUBJECT),
                        SCHEMA_SOURCE_LABEL)
                .build();
        int port = registry.httpPort();
        OutboundChannelPolicy coMountedPolicy = OutboundChannelPolicy.builder()
                .allowCidr(CO_MOUNTED_LOOPBACK_CIDR)
                .allowedHosts(Set.of(CO_MOUNTED_LOOPBACK_HOST))
                .allowedPorts(Set.of(port))
                .allowTls(false)
                .build();
        try (ConfluentSchemaPublisher publisher = new ConfluentSchemaPublisher(
                URI.create(LOOPBACK_HTTP_PREFIX + port), apiToken, coMountedPolicy)) {
            publisher.publish(sources, PublishOptions.defaults()).throwIfFailed();
        } catch (Exception e) {
            throw new IllegalStateException("publishing the document model failed", e);
        }
        LOG.info("registry serves {} ({} subject(s) total)",
                DocumentPlatform.DOCUMENT_SUBJECT, registry.store().subjects().size());
    }

    private static String classpathProto(String path) throws IOException {
        try (InputStream in = DocumentPlatform.class.getClassLoader()
                .getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException(
                        "the contract is not on the classpath at " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    /**
     * Validates config-lane prerequisites, wires subscriptions, executes the
     * synchronous boot pull, and starts the single-threaded periodic refresh
     * schedule when {@code refreshSeconds} is positive.
     */
    static PlatformConfigLane start(
            DocumentPlatformConfig config,
            long refreshSeconds,
            PlatformSecurity security,
            Targets targets,
            OutboundChannelPolicy outboundPolicy) {
        PlatformSearch.Mounts mounts = targets.searchMounts();
        validateMountsRequireRefresh(mounts, refreshSeconds);
        if (refreshSeconds <= 0) {
            return new PlatformConfigLane(null, null, 0L);
        }
        validateHasConsumer(targets.parse(), mounts, security);
        ConfigSource configSource = buildConfigSource(
                config, targets.registry(), security.apiToken(), outboundPolicy);
        DistributedConfig distributedConfig = DistributedConfig.over(configSource);
        subscribeConsumers(distributedConfig, targets.parse(), mounts, security);
        distributedConfig.refresh();
        ScheduledExecutorService refresher = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name(REFRESH_THREAD_NAME).daemon().factory());
        refresher.scheduleWithFixedDelay(
                distributedConfig::refresh, refreshSeconds, refreshSeconds, TimeUnit.SECONDS);
        return new PlatformConfigLane(distributedConfig, refresher, refreshSeconds);
    }

    private static void validateMountsRequireRefresh(
            PlatformSearch.Mounts mounts, long refreshSeconds) {
        if (refreshSeconds > 0) {
            return;
        }
        if (mounts.taxonomies() != null) {
            throw new IllegalArgumentException(
                    DocumentPlatformConfig.ENV_TAXONOMIES + " is set but the config"
                            + " lane is off: taxonomy mounts arrive as config"
                            + " documents, so set "
                            + DocumentPlatformConfig.ENV_CONFIG_REFRESH_SECONDS
                            + " or unset the taxonomies");
        }
        if (mounts.screening() != null) {
            throw new IllegalArgumentException(
                    DocumentPlatformConfig.ENV_SCREENING + " is set but the config"
                            + " lane is off: screening mounts arrive as config"
                            + " documents, so set "
                            + DocumentPlatformConfig.ENV_CONFIG_REFRESH_SECONDS
                            + " or unset the screening mount");
        }
        if (mounts.postalCodes() != null) {
            throw new IllegalArgumentException(
                    DocumentPlatformConfig.ENV_POSTAL_CODES + " is set but the config"
                            + " lane is off: the postal-code pack arrives as a config"
                            + " document, so set "
                            + DocumentPlatformConfig.ENV_CONFIG_REFRESH_SECONDS
                            + " or unset it");
        }
    }

    private static void validateHasConsumer(
            ParseModule parse, PlatformSearch.Mounts mounts, PlatformSecurity security) {
        if (parse == null
                && mounts.taxonomies() == null
                && mounts.screening() == null
                && mounts.postalCodes() == null
                && security.callers() == null) {
            throw new IllegalArgumentException(
                    DocumentPlatformConfig.ENV_CONFIG_REFRESH_SECONDS
                            + " is set but this node mounts no config consumer:"
                            + " the config lane serves the parse role's routing"
                            + " rules, the taxonomy and screening mounts, and"
                            + " the access policy, so mount 'parse', set "
                            + DocumentPlatformConfig.ENV_TAXONOMIES + ", "
                            + DocumentPlatformConfig.ENV_SCREENING + ", or "
                            + DocumentPlatformConfig.ENV_API_TOKEN
                            + ", or unset the interval");
        }
    }

    private static ConfigSource buildConfigSource(
            DocumentPlatformConfig config, RegistryModule registry, String apiToken,
            OutboundChannelPolicy outboundPolicy) {
        KafkaConfigSource.Config kafka =
                PlatformEnvironment.kafkaConfigFamily(config.environment());
        if (kafka != null) {
            return new KafkaConfigSource(kafka);
        }
        String configUrl = PlatformEnvironment.configUrl(config.environment());
        if (configUrl.isEmpty()) {
            if (registry == null) {
                throw new IllegalArgumentException(
                        DocumentPlatformConfig.ENV_CONFIG_REFRESH_SECONDS
                                + " is set but this node has no registry to"
                                + " pull from: mount 'registry', set "
                                + DocumentPlatformConfig.ENV_CONFIG_URL
                                + ", or set the "
                                + DocumentPlatformConfig.ENV_CONFIG_KAFKA_BOOTSTRAP_SERVERS
                                + " family");
            }
            configUrl = LOOPBACK_HTTP_PREFIX + registry.httpPort() + REGISTRY_CONFIG_PATH;
        }
        return new RegistryConfigSource(configUrl, apiToken, outboundPolicy);
    }

    private static void subscribeConsumers(
            DistributedConfig distributedConfig,
            ParseModule parse,
            PlatformSearch.Mounts mounts,
            PlatformSecurity security) {
        if (parse != null) {
            distributedConfig.subscribe(
                    DocumentPlatform.PARSE_ROUTING_CONFIG_SUBJECT,
                    RoutingConfig.getDefaultInstance())
                    .onChange((document, version) -> {
                        parse.swapRules(RoutingRules.of(document.getRulesList()));
                        LOG.info("parse routing rules applied from config '{}' version {}"
                                + " ({} rule(s))",
                                DocumentPlatform.PARSE_ROUTING_CONFIG_SUBJECT,
                                version,
                                document.getRulesCount());
                    });
        }
        if (mounts.taxonomies() != null) {
            mounts.taxonomies().swap(
                    TaxonomyMounts.follow(distributedConfig, mounts.taxonomyNames()));
            LOG.info("taxonomy mounts following {}", mounts.taxonomyNames());
        }
        if (mounts.postalCodes() != null) {
            mounts.postalCodes().swap(PostalCodeMounts.follow(distributedConfig));
            LOG.info("postal-code pack following '{}'", PostalCodeMounts.SUBJECT);
        }
        if (mounts.screening() != null) {
            String subject = SCREENING_SUBJECT_PREFIX + mounts.screeningMountName();
            distributedConfig.subscribe(subject, ScreeningConfig.getDefaultInstance())
                    .onChange((document, version) -> {
                        mounts.screening().swap(mountScreener(document));
                        LOG.info("screening mount applied from config '{}' version {}"
                                + " (class '{}', policy {})",
                                subject,
                                version,
                                document.getSensitivityClass(),
                                document.getPolicy());
                    });
            LOG.info("screening mount following '{}'", subject);
        }
        if (security.callers() != null) {
            distributedConfig.subscribe(
                    AccessPolicyMounts.SUBJECT, AccessPolicy.getDefaultInstance())
                    .onChange((policy, version) -> {
                        security.applyAccessPolicy(policy);
                        LOG.info("access policy applied from config '{}' version {}"
                                + " ({} principal(s))",
                                AccessPolicyMounts.SUBJECT,
                                version,
                                policy.getPrincipalsCount());
                    });
        }
    }

    /**
     * Loads a mounted {@link Screener} from an applied {@link ScreeningConfig}
     * document. Only {@code file:<path>} model references resolve directly on
     * the host; unresolvable references throw so the config lane retains the
     * existing mount or fail-closed absence.
     */
    static Screener mountScreener(ScreeningConfig config) {
        String ref = config.getModelRef();
        if (!ref.startsWith(FILE_REF_PREFIX)) {
            throw new IllegalArgumentException("screening model_ref must be a file:"
                    + " reference in this slice, got '" + ref + "'");
        }
        Path path = Path.of(ref.substring(FILE_REF_PREFIX.length()));
        try (InputStream model = Files.newInputStream(path)) {
            return new Screener(OpenNlpScreeningEngine.load(model), config);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read the screening model at " + path, e);
        }
    }

    /** Appends the distributed config refresh schedule to the startup summary when active. */
    void appendSurface(List<String> surfaces) {
        if (distributedConfig != null) {
            surfaces.add("distributed config every " + refreshSeconds + "s");
        }
    }

    @Override
    public void close() {
        if (configRefresher != null) {
            configRefresher.shutdownNow();
        }
        if (distributedConfig != null) {
            distributedConfig.close();
        }
    }
}
