package ai.protomolt.proto.platform;

import ai.protomolt.proto.iceberg.LocalFileIO;
import ai.protomolt.proto.iceberg.s3.S3Catalogs;
import ai.protomolt.proto.metric.MetricBackend;
import ai.protomolt.proto.metric.iceberg.IcebergMetricExecutor;
import ai.protomolt.proto.metric.iceberg.IcebergRollupSink;
import ai.protomolt.proto.metric.iceberg.IcebergRollupSubjects;
import ai.protomolt.proto.metric.lucene.MetricServiceModule;
import ai.protomolt.proto.metric.spi.MetricRefusal;
import ai.protomolt.proto.metric.spi.MetricSubjectResolver;
import ai.protomolt.proto.metric.spi.RollupSink;
import ai.protomolt.proto.search.service.RepoDocumentMapping;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.rest.RESTCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Metric service, optional Iceberg lake query backend, and rollup sink
 * assembly for a {@link DocumentPlatform} node.
 *
 * <p>When the {@code DOCUMENT_PLATFORM_METRICS_ICEBERG_*} family is set, both
 * the Iceberg query executor and rollup sink run against that catalog. When
 * unset, rebuilt rollups land in a lazy {@link LocalLakeRollupSink} without
 * mounting the Iceberg query backend so unset-backend metric queries continue
 * executing on Lucene.
 */
final class PlatformMetrics implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(PlatformMetrics.class);
    private static final String TRUE_VALUE = "true";

    private final MetricServiceModule module;
    private final MetricsIcebergConfig lakeConfig;
    private final Catalog catalog;
    private final LocalLakeRollupSink defaultRollupLake;

    private PlatformMetrics(
            MetricServiceModule module,
            MetricsIcebergConfig lakeConfig,
            Catalog catalog,
            LocalLakeRollupSink defaultRollupLake) {
        this.module = module;
        this.lakeConfig = lakeConfig;
        this.catalog = catalog;
        this.defaultRollupLake = defaultRollupLake;
    }

    /**
     * Assembles the metric role's catalog, rollup sink, and
     * {@link MetricServiceModule} when the {@code metric} role is mounted.
     */
    static PlatformMetrics assemble(
            DocumentPlatformConfig config, PlatformSecurity security) {
        boolean mounted = config.mounts(MetricServiceModule.ROLE);
        MetricsIcebergConfig lakeConfig = mounted
                ? MetricsIcebergConfig.fromEnvironment(config.environment())
                : null;
        Catalog catalog = lakeConfig == null ? null : metricsCatalog(lakeConfig);
        LocalLakeRollupSink defaultRollupLake = mounted && lakeConfig == null
                ? new LocalLakeRollupSink(
                        Path.of(PlatformEnvironment.metricsLakeDir(config.environment())))
                : null;
        RollupSink rollupSink = lakeConfig != null
                ? new IcebergRollupSink(catalog, lakeConfig.namespace())
                : defaultRollupLake;
        MetricSubjectResolver rollupSubjects = lakeConfig != null
                ? new IcebergRollupSubjects(catalog, lakeConfig.namespace())
                : defaultRollupLake == null ? null : defaultRollupLake.resolver();
        MetricServiceModule module = mounted
                ? new MetricServiceModule(new MetricServiceModule.Config(
                        config.metricsGrpcPort(),
                        Map.of(RepoDocumentMapping.SUBJECT, new MetricServiceModule.Subject(
                                RepoDocumentMetrics.mapping(),
                                RepoDocumentMapping.mapping(),
                                lakeConfig == null
                                        ? Map.of()
                                        : Map.of(MetricBackend.METRIC_BACKEND_ICEBERG,
                                                new IcebergMetricExecutor(lakeTables(
                                                        catalog, lakeConfig.namespace()))))),
                        rollupSink,
                        rollupSubjects)
                        .secured(security.apiToken(), security.callerResolver())
                        .withMetricAccess(security.metricAccessSupplier()))
                : null;
        return new PlatformMetrics(module, lakeConfig, catalog, defaultRollupLake);
    }

    /**
     * Initializes the Iceberg catalog for the metrics lake backend: the URI
     * scheme selects JDBC or REST, and non-S3 configurations use
     * {@link LocalFileIO} so DuckDB reads local Parquet paths directly without
     * Hadoop dependencies.
     */
    private static Catalog metricsCatalog(MetricsIcebergConfig config) {
        Map<String, String> properties = new HashMap<>();
        properties.put(CatalogProperties.URI, config.catalogUri());
        if (config.s3()) {
            properties.putAll(S3Catalogs.awsRegion(config.s3Region()));
            if (!config.s3Endpoint().isEmpty()) {
                properties.put(S3FileIOProperties.ENDPOINT, config.s3Endpoint());
                properties.put(S3FileIOProperties.PATH_STYLE_ACCESS, TRUE_VALUE);
            }
            if (!config.s3AccessKey().isEmpty()) {
                properties.put(S3FileIOProperties.ACCESS_KEY_ID, config.s3AccessKey());
                properties.put(S3FileIOProperties.SECRET_ACCESS_KEY, config.s3SecretKey());
            }
        } else {
            properties.put(CatalogProperties.FILE_IO_IMPL, LocalFileIO.class.getName());
        }
        if (!config.warehouse().isEmpty()) {
            properties.put(CatalogProperties.WAREHOUSE_LOCATION, config.warehouse());
        }
        Catalog catalog = config.jdbc() ? new JdbcCatalog() : new RESTCatalog();
        catalog.initialize(MetricsIcebergConfig.CATALOG_NAME, properties);
        return catalog;
    }

    /**
     * Resolves each metric subject to the lake table of the same name on
     * every query so reads observe snapshots written after node boot while
     * missing tables fail closed with {@link MetricRefusal#MISSING_TABLE}.
     */
    private static IcebergMetricExecutor.SubjectTables lakeTables(
            Catalog catalog, String namespace) {
        return subject -> {
            TableIdentifier identifier = TableIdentifier.of(namespace, subject);
            try {
                return catalog.loadTable(identifier);
            } catch (NoSuchTableException e) {
                throw new MetricRefusal(
                        MetricRefusal.MISSING_TABLE,
                        "the lake has no table '" + identifier + "' for subject '"
                                + subject + "': the Iceberg sink writes it",
                        List.of());
            }
        };
    }

    MetricServiceModule module() {
        return module;
    }

    /** Appends metric service and lake storage descriptions to the startup summary. */
    void appendSurfaces(DocumentPlatformConfig config, List<String> surfaces) {
        if (module != null) {
            surfaces.add("metrics gRPC " + module.grpcPort());
        }
        if (lakeConfig != null) {
            surfaces.add("metrics lake " + lakeConfig.catalogUri()
                    + " namespace " + lakeConfig.namespace());
        } else if (defaultRollupLake != null) {
            surfaces.add("metrics rollups land in the local lake "
                    + PlatformEnvironment.metricsLakeDir(config.environment())
                    + " (created on first rebuild)");
        }
    }

    @Override
    public void close() {
        if (catalog instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Exception e) {
                LOG.warn("closing the metrics lake catalog failed", e);
            }
        }
        if (defaultRollupLake != null) {
            defaultRollupLake.close();
        }
    }
}
