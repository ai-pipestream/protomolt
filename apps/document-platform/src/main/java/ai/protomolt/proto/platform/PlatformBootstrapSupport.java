package ai.protomolt.proto.platform;

import ai.protomolt.proto.authz.AccessPolicy;
import ai.protomolt.proto.authz.AccessPolicyCallers;
import ai.protomolt.proto.config.AccessPolicyMounts;
import ai.protomolt.proto.config.ConfigSource;
import ai.protomolt.proto.config.DistributedConfig;
import ai.protomolt.proto.config.PostalCodeMounts;
import ai.protomolt.proto.config.TaxonomyMounts;
import ai.protomolt.proto.config.kafka.KafkaConfigSource;
import ai.protomolt.proto.config.registry.RegistryConfigSource;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.parse.service.RoutingRules;
import ai.protomolt.proto.parse.text.TextParserService;
import ai.protomolt.proto.parse.v1.RoutingConfig;
import ai.protomolt.proto.parse.v1.RoutingRule;
import ai.protomolt.proto.schema.confluent.ConfluentSchemaPublisher;
import ai.protomolt.proto.schema.registry.git.service.RegistryModule;
import ai.protomolt.proto.screening.OpenNlpScreeningEngine;
import ai.protomolt.proto.screening.Screener;
import ai.protomolt.proto.search.chunk.SentencePackedChunker;
import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.embedding.EmbeddingProviders;
import ai.protomolt.proto.search.embedding.model2vec.Model2VecEmbeddingProvider;
import ai.protomolt.proto.search.index.spi.ChunkingPolicy;
import ai.protomolt.proto.search.index.spi.VectorSimilarity;
import ai.protomolt.proto.sources.ProtoSourceSet;
import ai.protomolt.proto.sources.publish.PublishOptions;
import ai.protomolt.proto.types.ScreeningConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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

/**
 * Package-private bootstrap helpers for {@link DocumentPlatform}: fleet document model
 * publication to the co-mounted registry, distributed config lane wiring, screening model
 * loading, and default routing and chunking policies.
 */
final class PlatformBootstrapSupport {

    private static final Logger LOG = LoggerFactory.getLogger(PlatformBootstrapSupport.class);

    private PlatformBootstrapSupport() {
    }

    record ConfigLane(DistributedConfig distributedConfig, ScheduledExecutorService refresher) {
    }

    static void publishDocumentModel(RegistryModule registry, String apiToken) throws IOException {
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add(DocumentPlatform.DOCUMENT_SUBJECT,
                        classpathProto(DocumentPlatform.DOCUMENT_SUBJECT), "platform")
                .add(DocumentPlatform.VALIDATE_SUBJECT,
                        classpathProto(DocumentPlatform.VALIDATE_SUBJECT), "platform")
                .add(DocumentPlatform.RANGES_SUBJECT,
                        classpathProto(DocumentPlatform.RANGES_SUBJECT), "platform")
                .add(DocumentPlatform.ROUTING_SUBJECT,
                        classpathProto(DocumentPlatform.ROUTING_SUBJECT), "platform")
                .add(DocumentPlatform.ACCESS_POLICY_SUBJECT,
                        classpathProto(DocumentPlatform.ACCESS_POLICY_SUBJECT), "platform")
                .build();
        int port = registry.httpPort();
        OutboundChannelPolicy coMountedPolicy = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .allowedHosts(Set.of("127.0.0.1"))
                .allowedPorts(Set.of(port))
                .allowTls(false)
                .build();
        try (ConfluentSchemaPublisher publisher = new ConfluentSchemaPublisher(
                URI.create("http://127.0.0.1:" + port), apiToken, coMountedPolicy)) {
            publisher.publish(sources, PublishOptions.defaults()).throwIfFailed();
        } catch (Exception e) {
            throw new IllegalStateException("publishing the document model failed", e);
        }
        LOG.info("registry serves {} ({} subject(s) total)", DocumentPlatform.DOCUMENT_SUBJECT,
                registry.store().subjects().size());
    }

    private static String classpathProto(String path) throws IOException {
        try (InputStream in = DocumentPlatform.class.getClassLoader().getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("the contract is not on the classpath at " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    static ConfigLane startConfigLane(
            DocumentPlatform platform,
            DocumentPlatformConfig config,
            List<String> taxonomyNames,
            long configRefreshSeconds) {
        validateConfigLane(platform, configRefreshSeconds);
        if (configRefreshSeconds <= 0) {
            return new ConfigLane(null, null);
        }
        ConfigSource configSource = resolveConfigSource(platform, config);
        DistributedConfig distributed = DistributedConfig.over(configSource);
        registerSubscriptions(platform, taxonomyNames, distributed);
        distributed.refresh();
        ScheduledExecutorService refresher = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("platform-config-refresh").daemon().factory());
        refresher.scheduleWithFixedDelay(distributed::refresh,
                configRefreshSeconds, configRefreshSeconds, TimeUnit.SECONDS);
        return new ConfigLane(distributed, refresher);
    }

    private static void validateConfigLane(DocumentPlatform platform, long configRefreshSeconds) {
        if (platform.taxonomies != null && configRefreshSeconds <= 0) {
            throw new IllegalArgumentException(
                    DocumentPlatformConfig.ENV_TAXONOMIES + " is set but the config"
                            + " lane is off: taxonomy mounts arrive as config"
                            + " documents, so set "
                            + DocumentPlatformConfig.ENV_CONFIG_REFRESH_SECONDS
                            + " or unset the taxonomies");
        }
        if (platform.screening != null && configRefreshSeconds <= 0) {
            throw new IllegalArgumentException(
                    DocumentPlatformConfig.ENV_SCREENING + " is set but the config"
                            + " lane is off: screening mounts arrive as config"
                            + " documents, so set "
                            + DocumentPlatformConfig.ENV_CONFIG_REFRESH_SECONDS
                            + " or unset the screening mount");
        }
        if (platform.postalCodes != null && configRefreshSeconds <= 0) {
            throw new IllegalArgumentException(
                    DocumentPlatformConfig.ENV_POSTAL_CODES + " is set but the config"
                            + " lane is off: the postal-code pack arrives as a config"
                            + " document, so set "
                            + DocumentPlatformConfig.ENV_CONFIG_REFRESH_SECONDS
                            + " or unset it");
        }
        if (configRefreshSeconds > 0
                && platform.parse == null && platform.taxonomies == null && platform.screening == null
                && platform.postalCodes == null && platform.callers == null) {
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

    private static ConfigSource resolveConfigSource(
            DocumentPlatform platform, DocumentPlatformConfig config) {
        KafkaConfigSource.Config kafka =
                PlatformEnvironment.kafkaConfigFamily(config.environment());
        if (kafka != null) {
            return new KafkaConfigSource(kafka);
        }
        String configUrl = PlatformEnvironment.configUrl(config.environment());
        if (configUrl.isEmpty()) {
            if (platform.registry == null) {
                throw new IllegalArgumentException(
                        DocumentPlatformConfig.ENV_CONFIG_REFRESH_SECONDS
                                + " is set but this node has no registry to"
                                + " pull from: mount 'registry', set "
                                + DocumentPlatformConfig.ENV_CONFIG_URL
                                + ", or set the "
                                + DocumentPlatformConfig.ENV_CONFIG_KAFKA_BOOTSTRAP_SERVERS
                                + " family");
            }
            configUrl = "http://127.0.0.1:" + platform.registry.httpPort() + "/protomolt";
        }
        return new RegistryConfigSource(configUrl, platform.apiToken);
    }

    private static void registerSubscriptions(
            DocumentPlatform platform, List<String> taxonomyNames, DistributedConfig distributed) {
        if (platform.parse != null) {
            distributed.subscribe(DocumentPlatform.PARSE_ROUTING_CONFIG_SUBJECT,
                            RoutingConfig.getDefaultInstance())
                    .onChange((document, version) -> {
                        platform.parse.swapRules(RoutingRules.of(document.getRulesList()));
                        LOG.info("parse routing rules applied from config '{}' version {}"
                                + " ({} rule(s))", DocumentPlatform.PARSE_ROUTING_CONFIG_SUBJECT,
                                version, document.getRulesCount());
                    });
        }
        if (platform.taxonomies != null) {
            platform.taxonomies.swap(TaxonomyMounts.follow(distributed, taxonomyNames));
            LOG.info("taxonomy mounts following {}", taxonomyNames);
        }
        if (platform.postalCodes != null) {
            platform.postalCodes.swap(PostalCodeMounts.follow(distributed));
            LOG.info("postal-code pack following '{}'", PostalCodeMounts.SUBJECT);
        }
        if (platform.screening != null) {
            String subject = "screening:" + platform.screeningMountName;
            distributed.subscribe(subject, ScreeningConfig.getDefaultInstance())
                    .onChange((document, version) -> {
                        platform.screening.swap(mountScreener(document));
                        LOG.info("screening mount applied from config '{}'"
                                + " version {} (class '{}', policy {})", subject,
                                version, document.getSensitivityClass(), document.getPolicy());
                    });
            LOG.info("screening mount following '{}'", subject);
        }
        if (platform.callers != null) {
            distributed.subscribe(AccessPolicyMounts.SUBJECT, AccessPolicy.getDefaultInstance())
                    .onChange((policy, version) -> {
                        platform.callers.swap(new AccessPolicyCallers(policy));
                        platform.accessPolicy.set(policy);
                        LOG.info("access policy applied from config '{}'"
                                + " version {} ({} principal(s))", AccessPolicyMounts.SUBJECT,
                                version, policy.getPrincipalsCount());
                    });
        }
    }

    static Screener mountScreener(ScreeningConfig config) {
        String ref = config.getModelRef();
        if (!ref.startsWith("file:")) {
            throw new IllegalArgumentException("screening model_ref must be a file:"
                    + " reference in this slice, got '" + ref + "'");
        }
        Path path = Path.of(ref.substring("file:".length()));
        try (InputStream model = Files.newInputStream(path)) {
            return new Screener(OpenNlpScreeningEngine.load(model), config);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read the screening model at " + path, e);
        }
    }

    static ChunkingPolicy defaultChunkingPolicy() {
        return defaultChunkingPolicy(
                System.getenv(DocumentPlatformConfig.ENV_SEARCH_EMBEDDING_PROVIDER));
    }

    static ChunkingPolicy defaultChunkingPolicy(String selected) {
        if (selected != null && (selected.isBlank() || !selected.equals(selected.strip()))) {
            throw new IllegalArgumentException(DocumentPlatformConfig.ENV_SEARCH_EMBEDDING_PROVIDER
                    + " must be a nonblank installed provider identity without surrounding whitespace");
        }
        boolean configured =
                System.getProperty(Model2VecEmbeddingProvider.PATH_PROPERTY) != null
                        || System.getenv(Model2VecEmbeddingProvider.PATH_ENVIRONMENT_VARIABLE) != null;
        if (selected == null && !configured) {
            LOG.info("search: no Model2Vec model configured; the repo-document subject"
                    + " serves the lexical lane only (set {} to activate vectors)",
                    Model2VecEmbeddingProvider.PATH_ENVIRONMENT_VARIABLE);
            return null;
        }
        String providerId = selected == null ? Model2VecEmbeddingProvider.PROVIDER_ID : selected;
        int dims;
        try (EmbeddingProvider provider = EmbeddingProviders.byId(providerId)) {
            dims = provider.dimension();
        }
        return new ChunkingPolicy(
                new ChunkingPolicy.ChunkingSpec(
                        SentencePackedChunker.STRATEGY, SentencePackedChunker.STRATEGY_VERSION,
                        120, 16, 20, 200, SentencePackedChunker.BOUNDARY),
                new ChunkingPolicy.EmbeddingSpec(providerId, dims, VectorSimilarity.COSINE, true),
                "", true);
    }

    static RoutingRules defaultRules() {
        return RoutingRules.of(List.of(RoutingRule.newBuilder()
                .setRuleId("default-text")
                .setWhen("mime_type == 'text/plain' || mime_type == 'text/markdown'")
                .setParserName(TextParserService.PARSER_NAME)
                .setPriority(1)
                .build()));
    }
}
