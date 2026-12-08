package ai.protomolt.proto.platform;

import ai.protomolt.proto.iceberg.LocalFileIO;
import ai.protomolt.proto.metric.MetricRow;
import ai.protomolt.proto.metric.iceberg.IcebergRollupSink;
import ai.protomolt.proto.metric.iceberg.IcebergRollupSubjects;
import ai.protomolt.proto.metric.spi.MetricSubjectResolver;
import ai.protomolt.proto.metric.spi.RollupSink;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The rollup sink's default home when no external Iceberg catalog family is
 * set: a local lake (SQLite catalog, Parquet data, {@link LocalFileIO})
 * created lazily on the first rebuild so a node that never rebuilds a rollup
 * never touches the directory. Each rollup remains a lake table of
 * protobuf-schema Parquet that external query engines can scan directly.
 */
final class LocalLakeRollupSink implements RollupSink, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(LocalLakeRollupSink.class);
    private static final String CATALOG_DB_FILE = "catalog.db";
    private static final String SQLITE_URI_PREFIX = "jdbc:sqlite:";

    private final ReentrantLock lock = new ReentrantLock();
    private final Path dir;
    private JdbcCatalog catalog;
    private RollupSink delegate;
    private IcebergRollupSubjects subjects;

    LocalLakeRollupSink(Path dir) {
        this.dir = dir;
    }

    @Override
    public Written replace(
            String sourceSubject,
            String table,
            List<String> dimensions,
            List<MeasureColumn> measures,
            List<MetricRow> rows) {
        lock.lock();
        try {
            initialize(true);
            return delegate.replace(sourceSubject, table, dimensions, measures, rows);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Exposes rollup tables in this lake as queryable metric subjects.
     * Resolution initializes lazily from an existing catalog file only: a lake
     * that was never written has no rollups to resolve, and a read must not
     * create the directory or catalog.
     */
    MetricSubjectResolver resolver() {
        return subject -> {
            IcebergRollupSubjects resolved;
            lock.lock();
            try {
                if (subjects == null) {
                    if (!Files.exists(dir.resolve(CATALOG_DB_FILE))) {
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
                CatalogProperties.URI, SQLITE_URI_PREFIX + dir.resolve(CATALOG_DB_FILE),
                CatalogProperties.WAREHOUSE_LOCATION, dir.toString(),
                CatalogProperties.FILE_IO_IMPL, LocalFileIO.class.getName()));
        try {
            Namespace namespace = Namespace.of(MetricsIcebergConfig.DEFAULT_NAMESPACE);
            // This lake is the platform's own local storage, so its namespace is
            // created automatically when absent.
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

    @Override
    public void close() {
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
