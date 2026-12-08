package ai.protomolt.proto.platform;

import ai.protomolt.proto.iceberg.LocalFileIO;
import ai.protomolt.proto.iceberg.s3.S3Catalogs;
import ai.protomolt.proto.metric.MetricRow;
import ai.protomolt.proto.metric.iceberg.IcebergMetricExecutor;
import ai.protomolt.proto.metric.iceberg.IcebergRollupSink;
import ai.protomolt.proto.metric.iceberg.IcebergRollupSubjects;
import ai.protomolt.proto.metric.spi.MetricRefusal;
import ai.protomolt.proto.metric.spi.MetricSubjectResolver;
import ai.protomolt.proto.metric.spi.RollupSink;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.rest.RESTCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Package-private Iceberg metrics lake and S3 snapshot client builders for
 * {@link DocumentPlatform}.
 */
final class PlatformLakeSupport {

    private static final Logger LOG = LoggerFactory.getLogger(PlatformLakeSupport.class);

    private PlatformLakeSupport() {
    }

    /**
     * Lazy local lake rollup sink (sqlite catalog, Parquet data, {@link LocalFileIO}) created on
     * first rebuild when no external Iceberg catalog family is configured.
     */
    static final class LocalLakeRollupSink implements RollupSink {

        private final ReentrantLock lock = new ReentrantLock();
        private final Path dir;
        private JdbcCatalog catalog;
        private RollupSink delegate;
        private IcebergRollupSubjects subjects;

        LocalLakeRollupSink(Path dir) {
            this.dir = dir;
        }

        @Override
        public Written replace(String sourceSubject, String table,
                               List<String> dimensions, List<MeasureColumn> measures,
                               List<MetricRow> rows) {
            lock.lock();
            try {
                initialize(true);
                return delegate.replace(sourceSubject, table, dimensions, measures, rows);
            } finally {
                lock.unlock();
            }
        }

        MetricSubjectResolver resolver() {
            return subject -> {
                IcebergRollupSubjects resolved;
                lock.lock();
                try {
                    if (subjects == null) {
                        if (!Files.exists(dir.resolve("catalog.db"))) {
                            return null;
                        }
                        initialize(false);
                    }
                    resolved = subjects;
                } finally {
                    lock.unlock();
                }
                return resolved.resolve(subject);
            };
        }

        private void initialize(boolean create) {
            if (delegate != null) {
                return;
            }
            if (create) {
                try {
                    Files.createDirectories(dir);
                } catch (IOException e) {
                    throw new IllegalStateException("cannot create the default metrics"
                            + " lake at " + dir + ": set "
                            + DocumentPlatformConfig.ENV_METRICS_LAKE_DIR
                            + " to a writable directory, or the "
                            + MetricsIcebergConfig.ENV_CATALOG_URI + " family", e);
                }
            }
            JdbcCatalog jdbc = new JdbcCatalog();
            jdbc.initialize(MetricsIcebergConfig.CATALOG_NAME, Map.of(
                    CatalogProperties.URI,
                    "jdbc:sqlite:" + dir.resolve("catalog.db"),
                    CatalogProperties.WAREHOUSE_LOCATION, dir.toString(),
                    CatalogProperties.FILE_IO_IMPL, LocalFileIO.class.getName()));
            try {
                Namespace namespace = Namespace.of(MetricsIcebergConfig.DEFAULT_NAMESPACE);
                if (!jdbc.namespaceExists(namespace)) {
                    jdbc.createNamespace(namespace);
                }
                catalog = jdbc;
                delegate = new IcebergRollupSink(jdbc, MetricsIcebergConfig.DEFAULT_NAMESPACE);
                subjects = new IcebergRollupSubjects(jdbc, MetricsIcebergConfig.DEFAULT_NAMESPACE);
            } catch (RuntimeException | Error e) {
                try {
                    jdbc.close();
                } catch (Exception cleanup) {
                    e.addSuppressed(cleanup);
                }
                throw e;
            }
        }

        void close() {
            lock.lock();
            try {
                if (catalog != null) {
                    try {
                        catalog.close();
                    } catch (Exception e) {
                        LOG.warn("closing the default metrics lake failed", e);
                    }
                }
            } finally {
                lock.unlock();
            }
        }
    }

    static Catalog metricsCatalog(MetricsIcebergConfig config) {
        Map<String, String> properties = new HashMap<>();
        properties.put(CatalogProperties.URI, config.catalogUri());
        if (config.s3()) {
            properties.putAll(S3Catalogs.awsRegion(config.s3Region()));
            if (!config.s3Endpoint().isEmpty()) {
                properties.put(S3FileIOProperties.ENDPOINT, config.s3Endpoint());
                properties.put(S3FileIOProperties.PATH_STYLE_ACCESS, "true");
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

    static IcebergMetricExecutor.SubjectTables lakeTables(Catalog catalog, String namespace) {
        return subject -> {
            TableIdentifier identifier = TableIdentifier.of(namespace, subject);
            try {
                return catalog.loadTable(identifier);
            } catch (NoSuchTableException e) {
                throw new MetricRefusal(MetricRefusal.MISSING_TABLE,
                        "the lake has no table '" + identifier + "' for subject '"
                                + subject + "': the Iceberg sink writes it",
                        List.of());
            }
        };
    }

    static S3Client snapshotClient(SearchSnapshotConfig config) {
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
}
