package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.blob.spi.BlobStore;
import ai.protomolt.proto.repo.blob.spi.BlobStores;
import ai.protomolt.proto.repo.container.ledger.DriveLedger;
import ai.protomolt.proto.repo.container.ledger.DriveRecord;
import ai.protomolt.proto.repo.container.ledger.LedgerDatabase;
import ai.protomolt.proto.repo.container.ledger.Tx;
import ai.protomolt.proto.repo.engine.DriveOperations;
import ai.protomolt.proto.repo.engine.DriveProvisioner;
import ai.protomolt.proto.repo.spi.DriveRepository;
import ai.protomolt.proto.repo.v1.DriveType;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Assembles the ledger database, reader-host registration, primary blob store, pooled
 * per-drive backing resolution, drive ledger, and drive provisioner for a {@link RepoServices}
 * host in fail-fast boot order.
 */
final class RepoDriveSpine {

    private static final Logger LOG = LoggerFactory.getLogger(RepoServices.class);
    private static final String S3_PROVIDER_ID = "s3";
    private static final String SEED_INTAKE_DRIVE = "intake";
    private static final String SEED_PIPELINE_DRIVE = "pipeline";

    private final LedgerDatabase database;
    private final DriveBackingPool pool;
    private final DriveLedger driveLedger;
    private final BlobStore blobStore;
    private final DriveProvisioner driveProvisioner;
    private final DriveRepository driveOperations;

    private RepoDriveSpine(
            LedgerDatabase database,
            DriveBackingPool pool,
            DriveLedger driveLedger,
            BlobStore blobStore,
            DriveProvisioner driveProvisioner) {
        this.database = database;
        this.pool = pool;
        this.driveLedger = driveLedger;
        this.blobStore = blobStore;
        this.driveProvisioner = driveProvisioner;
        this.driveOperations = new DriveOperations(driveLedger, driveProvisioner);
    }

    /**
     * Configuration and ownership dependencies required to open the ledger and drive storage spine.
     *
     * @param config resolved repository service configuration
     * @param providers discovered or injected blob-store providers
     * @param bounded whether the host runs under the bounded archive profile
     * @param readerHost supervisor reader-host identity, or {@code null} when standalone
     * @param owned host resource registry taking close ownership of the database and backing pool
     */
    record OpenSpec(
            RepoServiceConfig config,
            BlobStores providers,
            boolean bounded,
            ReaderHostOptions readerHost,
            OwnedResources owned) {
    }

    /**
     * Opens the ledger database, registers any reader-host execution and reader incarnation
     * with {@code lifecycle}, opens the blob-store backing pool, and wires drive provisioning.
     *
     * @param spec storage and ownership specification
     * @param lifecycle host lifecycle coordinator tracking reader registration for fencing
     * @return the opened {@link RepoDriveSpine}
     */
    static RepoDriveSpine open(OpenSpec spec, RepoLifecycleCoordinator lifecycle) {
        RepoServiceConfig config = spec.config();
        OwnedResources owned = spec.owned();
        LedgerDatabase database = owned.add(new LedgerDatabase(config.ledger()));
        Tx tx = new Tx(database.entityManagerFactory());
        lifecycle.registerReaderHost(tx);
        String selectedDriveProvider = config.hasS3Backing()
                ? S3_PROVIDER_ID
                : config.redisCompatibleProvider();
        RepoStorageWiring.Wired storage = RepoStorageWiring.wire(
                config, spec.providers(), spec.bounded(), owned, tx, spec.readerHost());
        lifecycle.bindReaderIncarnation(storage.readerIncarnation());
        DriveBackingPool pool = owned.add(new DriveBackingPool(
                config, spec.providers(), storage, spec.bounded(), System::getenv));
        Consumer<DriveRecord> driveGate = record -> pool.requireStorable(record, pool.resolve(record));
        DriveLedger driveLedger = new DriveLedger(tx, pool::resolve);
        DriveProvisioner driveProvisioner = new DriveProvisioner(
                driveLedger,
                config.defaultBucketBase(),
                config.s3Region(),
                selectedDriveProvider,
                driveGate,
                record -> pool.resolve(record).namespaces());
        return new RepoDriveSpine(
                database, pool, driveLedger, storage.blobStore(), driveProvisioner);
    }

    /**
     * Idempotently ensures the configured seed account's {@code intake} and {@code pipeline}
     * drives exist when {@code accountId} is non-null.
     *
     * @param accountId configured seed account identifier, or {@code null} when disabled
     */
    void seedAccountDrives(String accountId) {
        if (accountId == null) {
            return;
        }
        DriveRecord intake = driveProvisioner.ensureDrive(
                accountId, SEED_INTAKE_DRIVE, DriveType.DRIVE_TYPE_INTAKE);
        DriveRecord pipeline = driveProvisioner.ensureDrive(
                accountId, SEED_PIPELINE_DRIVE, DriveType.DRIVE_TYPE_PIPELINE);
        LOG.info("Seed account '{}' drives ready: intake (id={}), pipeline (id={})",
                accountId, intake.driveId, pipeline.driveId);
    }

    DataSource dataSource() {
        return database.dataSource();
    }

    DriveBackingPool pool() {
        return pool;
    }

    DriveLedger driveLedger() {
        return driveLedger;
    }

    BlobStore blobStore() {
        return blobStore;
    }

    DriveRepository driveOperations() {
        return driveOperations;
    }
}
