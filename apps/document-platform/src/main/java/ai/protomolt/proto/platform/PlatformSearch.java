package ai.protomolt.proto.platform;

import ai.protomolt.proto.schema.registry.git.service.RegistryModule;
import ai.protomolt.proto.search.chunk.SentencePackedChunker;
import ai.protomolt.proto.search.console.SearchConsoleModule;
import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.embedding.EmbeddingProviders;
import ai.protomolt.proto.search.embedding.model2vec.Model2VecEmbeddingProvider;
import ai.protomolt.proto.search.index.spi.ChunkingPolicy;
import ai.protomolt.proto.search.index.spi.VectorSimilarity;
import ai.protomolt.proto.search.service.IndexSnapshots;
import ai.protomolt.proto.search.service.RepoDocumentMapping;
import ai.protomolt.proto.search.service.SearchServiceModule;
import ai.protomolt.proto.search.snapshot.s3.S3SnapshotStore;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;

/**
 * Search service, S3 snapshot store, swappable document gates, default
 * chunking policy, and search console assembly for a {@link DocumentPlatform}
 * node.
 */
final class PlatformSearch implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(PlatformSearch.class);
    private static final String LOOPBACK_ACTIONS_PREFIX = "http://127.0.0.1:";
    private static final String LOOPBACK_ACTIONS_PATH = "/protomolt/actions";
    private static final int DEFAULT_TARGET_TOKENS = 120;
    private static final int DEFAULT_OVERLAP_TOKENS = 16;
    private static final int DEFAULT_MIN_TOKENS = 20;
    private static final int DEFAULT_MAX_TOKENS = 200;

    /**
     * Swappable search gates constructed prior to composer boot and populated
     * from the distributed config lane once the node is running.
     */
    record Mounts(
            List<String> taxonomyNames,
            SwappableTaxonomyCatalog taxonomies,
            String screeningMountName,
            SwappableScreening screening,
            SwappablePostalCodes postalCodes) {
    }

    private final SearchServiceModule module;
    private final SearchSnapshotConfig snapshotConfig;
    private final S3Client snapshotClient;
    private final Mounts mounts;

    private PlatformSearch(
            SearchServiceModule module,
            SearchSnapshotConfig snapshotConfig,
            S3Client snapshotClient,
            Mounts mounts) {
        this.module = module;
        this.snapshotConfig = snapshotConfig;
        this.snapshotClient = snapshotClient;
        this.mounts = mounts;
    }

    /**
     * Assembles the swappable search gates, optional S3 snapshot client, and
     * {@link SearchServiceModule} when the {@code search} role is mounted.
     */
    static PlatformSearch assembleSearch(
            DocumentPlatformConfig config, PlatformSecurity security) {
        boolean mounted = config.mounts(SearchServiceModule.ROLE);
        SearchSnapshotConfig snapshotConfig = mounted
                ? SearchSnapshotConfig.fromEnvironment(config.environment())
                : null;
        boolean searchReadOnly = mounted
                && PlatformEnvironment.searchReadOnly(config.environment());
        long searchRefreshSeconds = mounted
                ? PlatformEnvironment.searchRefreshSeconds(config.environment())
                : 0L;
        if (searchRefreshSeconds > 0 && !searchReadOnly) {
            throw new IllegalArgumentException(
                    DocumentPlatformConfig.ENV_SEARCH_REFRESH_SECONDS
                            + " is set but this node is a writer: refresh is the"
                            + " reader's pull, so set "
                            + DocumentPlatformConfig.ENV_SEARCH_READ_ONLY
                            + "=true or unset the interval");
        }
        S3Client snapshotClient = snapshotConfig == null ? null : snapshotClient(snapshotConfig);
        Mounts mounts = createMounts(config);
        IndexSnapshots snapshots = snapshotConfig == null
                ? null
                : new IndexSnapshots(
                        new S3SnapshotStore(
                                snapshotClient, snapshotConfig.bucket(), snapshotConfig.prefix()),
                        searchReadOnly);
        SearchServiceModule module = mounted
                ? new SearchServiceModule(new SearchServiceModule.Config(
                        config.searchGrpcPort(),
                        config.searchIndexDir(),
                        Map.of(RepoDocumentMapping.SUBJECT,
                                RepoDocumentMapping.served(defaultChunkingPolicy())),
                        snapshots,
                        searchReadOnly,
                        searchRefreshSeconds,
                        mounts.taxonomies(),
                        mounts.screening(),
                        mounts.postalCodes())
                        .secured(security.apiToken(), security.callerResolver())
                        .vectorizing(PlatformEnvironment.vectorizationFromEnvironment(
                                config.environment())))
                : null;
        return new PlatformSearch(module, snapshotConfig, snapshotClient, mounts);
    }

    private static Mounts createMounts(DocumentPlatformConfig config) {
        List<String> taxonomyNames =
                PlatformEnvironment.taxonomiesFromEnvironment(config.environment());
        SwappableTaxonomyCatalog taxonomies =
                taxonomyNames.isEmpty() ? null : new SwappableTaxonomyCatalog();
        String screeningMountName =
                PlatformEnvironment.screeningFromEnvironment(config.environment());
        SwappableScreening screening =
                screeningMountName == null ? null : new SwappableScreening();
        SwappablePostalCodes postalCodes =
                PlatformEnvironment.postalCodesFromEnvironment(config.environment())
                        ? new SwappablePostalCodes()
                        : null;
        return new Mounts(
                taxonomyNames, taxonomies, screeningMountName, screening, postalCodes);
    }

    /**
     * Assembles the browser search console when the {@code search-console}
     * role is mounted, securing logins with the swappable caller resolver on
     * guarded nodes.
     */
    static SearchConsoleModule assembleConsole(
            DocumentPlatformConfig config,
            PlatformSecurity security,
            RegistryModule registry) {
        if (!config.mounts(SearchConsoleModule.ROLE)) {
            return null;
        }
        SearchConsoleModule.Config consoleConfig = new SearchConsoleModule.Config(
                config.searchConsolePort(), actionsBaseUrl(config, registry));
        return new SearchConsoleModule(
                security.apiToken() == null
                        ? consoleConfig
                        : consoleConfig.secured(security.callerResolver()));
    }

    /**
     * Resolves the operations panel's actions route: the co-mounted registry
     * when present on this node, or {@code DOCUMENT_PLATFORM_ACTIONS_URL}
     * otherwise (empty disables the panel).
     */
    private static Supplier<String> actionsBaseUrl(
            DocumentPlatformConfig config, RegistryModule registry) {
        if (registry != null) {
            return () -> LOOPBACK_ACTIONS_PREFIX + registry.httpPort() + LOOPBACK_ACTIONS_PATH;
        }
        String remote = PlatformEnvironment.actionsUrl(config.environment());
        return () -> remote;
    }

    /** Builds the S3 client backing the search snapshot store. */
    private static S3Client snapshotClient(SearchSnapshotConfig config) {
        S3ClientBuilder builder = S3Client.builder()
                .region(Region.of(config.region()))
                .httpClientBuilder(UrlConnectionHttpClient.builder());
        if (!config.endpoint().isEmpty()) {
            builder = builder.endpointOverride(URI.create(config.endpoint()))
                    .forcePathStyle(true);
        }
        if (!config.accessKey().isEmpty()) {
            builder = builder.credentialsProvider(StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(config.accessKey(), config.secretKey())));
        }
        return builder.build();
    }

    /**
     * Resolves the default chunking policy from the process embedding provider
     * selection or the configured Model2Vec model, returning {@code null} for
     * lexical-only operation when neither is configured.
     */
    private static ChunkingPolicy defaultChunkingPolicy() {
        return defaultChunkingPolicy(
                System.getenv(DocumentPlatformConfig.ENV_SEARCH_EMBEDDING_PROVIDER));
    }

    /**
     * Resolves the default chunking policy for an explicit provider selection,
     * falling back to the Model2Vec preset when {@code selected} is null and
     * a Model2Vec model path is configured.
     */
    static ChunkingPolicy defaultChunkingPolicy(String selected) {
        if (selected != null && (selected.isBlank() || !selected.equals(selected.strip()))) {
            throw new IllegalArgumentException(DocumentPlatformConfig.ENV_SEARCH_EMBEDDING_PROVIDER
                    + " must be a nonblank installed provider identity without surrounding whitespace");
        }
        boolean configured =
                System.getProperty(Model2VecEmbeddingProvider.PATH_PROPERTY) != null
                        || System.getenv(
                                Model2VecEmbeddingProvider.PATH_ENVIRONMENT_VARIABLE) != null;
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
                        SentencePackedChunker.STRATEGY,
                        SentencePackedChunker.STRATEGY_VERSION,
                        DEFAULT_TARGET_TOKENS,
                        DEFAULT_OVERLAP_TOKENS,
                        DEFAULT_MIN_TOKENS,
                        DEFAULT_MAX_TOKENS,
                        SentencePackedChunker.BOUNDARY),
                new ChunkingPolicy.EmbeddingSpec(
                        providerId, dims, VectorSimilarity.COSINE, true),
                "",
                true);
    }

    SearchServiceModule module() {
        return module;
    }

    Mounts mounts() {
        return mounts;
    }

    /** Appends search service and snapshot store descriptions to the startup summary. */
    void appendSurfaces(List<String> surfaces) {
        if (module != null) {
            surfaces.add("search gRPC " + module.grpcPort());
        }
        if (snapshotConfig != null) {
            surfaces.add("search snapshots s3://" + snapshotConfig.bucket()
                    + "/" + snapshotConfig.prefix());
        }
    }

    @Override
    public void close() {
        if (snapshotClient != null) {
            snapshotClient.close();
        }
    }
}
