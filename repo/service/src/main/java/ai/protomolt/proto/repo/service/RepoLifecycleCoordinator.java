package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.accession.OutboxRelay;
import ai.protomolt.proto.repo.container.ledger.ReaderHostExecutions;
import ai.protomolt.proto.repo.container.ledger.SqlTimeouts;
import ai.protomolt.proto.repo.container.ledger.Tx;
import ai.protomolt.proto.repo.engine.ArchiveGetAdmission;
import ai.protomolt.proto.repo.engine.ArchivePutAdmission;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Coordinates bounded archive admission gates, managed reader-host and reader-incarnation
 * fencing, background outbox-relay workers, startup rollback, and retryable two-phase
 * drain and resource release for a {@link RepoServices} composition.
 */
final class RepoLifecycleCoordinator {

    private static final Logger LOG = LoggerFactory.getLogger(RepoServices.class);

    static final Duration DEFAULT_CLOSE_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration STARTUP_FENCE_TIMEOUT = Duration.ofSeconds(5);
    private static final long READER_HOST_FENCE_CAP_MS = 5000L;
    private static final long ERROR_RETRY_SLEEP_MS = 1000L;
    private static final int RELAY_BATCH_SIZE = 100;

    private final RepoServiceConfig config;
    private final ReaderHostOptions readerHost;
    private final boolean managedStorageQualified;
    private final ArchivePutAdmission archiveAdmission;
    private final ArchiveGetAdmission archiveReadAdmission;
    private final UnaryRequestAdmission archiveIngress;
    private final List<Thread> lifecycleThreads = new CopyOnWriteArrayList<>();

    private Tx tx;
    private Tx registeredHostTx;
    private UUID readerIncarnation;
    private OutboxRelay outboxRelay;
    private boolean readerHostFenced;
    private boolean readerIncarnationFenced;
    private boolean readerIncarnationQuiesced;
    private boolean lifecycleStarted;
    private volatile boolean lifecycleClosed;

    /**
     * Validates reader-host prerequisites and opens bounded archive admission gates when
     * {@code bounded} is configured.
     *
     * @param config service configuration
     * @param bounded bounded archive profile, or {@code null} for the full profile
     * @param readerHost supervisor reader-host identity, or {@code null} when standalone
     */
    RepoLifecycleCoordinator(
            RepoServiceConfig config,
            BoundedArchiveProfile bounded,
            ReaderHostOptions readerHost) {
        if (readerHost != null && !config.managedStorage().retentionQualified()) {
            throw new IllegalArgumentException("Host-bound readers require qualified managed storage");
        }
        this.config = config;
        this.readerHost = readerHost;
        this.managedStorageQualified = config.managedStorage().retentionQualified();
        this.archiveAdmission = bounded == null ? null : bounded.openAdmission(config);
        this.archiveReadAdmission = bounded == null
                ? null
                : new ArchiveGetAdmission(bounded.readLimits(), bounded.budget(), bounded.maxActive());
        this.archiveIngress = bounded == null
                ? null
                : new UnaryRequestAdmission(
                        bounded.budget(),
                        bounded.limits().maxRequestBytes(),
                        bounded.maxActive(),
                        BoundedArchiveMethods.UNARY,
                        BoundedArchiveMethods.readResponseLimits(bounded.readLimits().maxResponseBytes()));
    }

    /**
     * Enforces that full-profile managed storage pairs an S3 backing store with lifecycle recovery.
     *
     * @param bounded bounded archive profile, or {@code null} for the full profile
     */
    void validateManagedStorageConfig(BoundedArchiveProfile bounded) {
        if (bounded == null && managedStorageQualified
                && (!config.lifecycleEnabled() || !config.hasS3Backing())) {
            throw new IllegalArgumentException(
                    "Managed storage requires an S3 backing store and enabled lifecycle recovery");
        }
    }

    /**
     * Records the ledger transaction runner and registers the supervisor reader-host execution
     * row before opening managed storage handles.
     *
     * @param ledgerTx ledger transaction helper
     */
    void registerReaderHost(Tx ledgerTx) {
        this.tx = Objects.requireNonNull(ledgerTx, "ledgerTx");
        if (readerHost != null) {
            ReaderHostExecutions.register(
                    ledgerTx,
                    readerHost.execution(),
                    readerHost.hostIdentity(),
                    readerHost.bootIdentity());
            this.registeredHostTx = ledgerTx;
        }
    }

    /**
     * Records the registered reader incarnation UUID produced during storage wiring.
     *
     * @param incarnation active reader incarnation, or {@code null} when unqualified
     */
    void bindReaderIncarnation(UUID incarnation) {
        this.readerIncarnation = incarnation;
    }

    /**
     * Attaches the parts-based v2 Kafka outbox relay driven by {@link #start(Runnable)}.
     *
     * @param relay outbox relay, or {@code null} when eventing or full profile is disabled
     */
    void bindOutboxRelay(OutboxRelay relay) {
        this.outboxRelay = relay;
    }

    /**
     * Rolls back admissions, registered reader incarnations, reader-host rows, and owned
     * resources when host construction aborts partway through startup.
     *
     * @param failure primary startup exception or error
     * @param owned host resource registry to close last
     */
    void rollbackStartup(Throwable failure, OwnedResources owned) {
        closeAdmissions();
        if (readerIncarnation != null && registeredHostTx != null) {
            try {
                fenceReaderIncarnation(registeredHostTx, readerIncarnation);
                attestReaderQuiescence(registeredHostTx, readerIncarnation);
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (registeredHostTx != null) {
            try {
                fenceReaderHost(registeredHostTx, STARTUP_FENCE_TIMEOUT);
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        try {
            owned.close();
        } catch (RuntimeException | Error cleanup) {
            failure.addSuppressed(cleanup);
        }
    }

    /**
     * Starts background lifecycle loops when storage is retention-qualified.
     *
     * @param closeHost callback closing the host if worker startup fails
     */
    void startIfManaged(Runnable closeHost) {
        if (managedStorageQualified) {
            start(closeHost);
        }
    }

    /**
     * Starts background lifecycle workers idempotently, closing the host if worker creation fails.
     *
     * @param closeHost callback closing the host if worker startup fails
     */
    void start(Runnable closeHost) {
        requireOpen();
        if (lifecycleStarted) {
            return;
        }
        if (!config.lifecycleEnabled()) {
            LOG.info("repo lifecycle loops disabled ({})",
                    RepoServiceConfig.ENV_LIFECYCLE_ENABLED + "=false");
            return;
        }
        try {
            if (outboxRelay != null) {
                startLifecycleThread("repo-v2-outbox-relay", () -> {
                    try {
                        int relayed = outboxRelay.relayOnce(RELAY_BATCH_SIZE);
                        if (relayed == 0) {
                            sleep(config.purgeIntervalMs());
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            LOG.info("repo lifecycle loops started (purge interval {} ms, sweep interval {} ms)",
                    config.purgeIntervalMs(), config.sweepIntervalMs());
            lifecycleStarted = true;
        } catch (RuntimeException | Error failure) {
            try {
                closeHost.run();
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /**
     * Closes admissions, fences the reader incarnation, stops background workers, drains
     * bounded requests, shuts down transports, attests reader quiescence, fences the reader
     * host, and releases owned resources; retains shared resources on timeout for safe retry.
     *
     * @param timeout positive drain and shutdown budget
     * @param transports active HTTP and gRPC transport registry
     * @param owned owned database, storage, and channel resources
     */
    void close(Duration timeout, RepoTransportBindings transports, OwnedResources owned) {
        Objects.requireNonNull(timeout);
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("Shutdown timeout must be positive");
        }
        lifecycleClosed = true;
        closeAdmissions();
        if (readerIncarnation != null && !readerIncarnationFenced) {
            fenceReaderIncarnation(tx, readerIncarnation);
            readerIncarnationFenced = true;
        }
        LifecycleShutdown.stopBeforeRelease(
                lifecycleThreads,
                timeout,
                () -> releaseAfterWorkersStop(timeout, transports, owned));
    }

    boolean managedStorageQualified() {
        return managedStorageQualified;
    }

    UnaryRequestAdmission archiveIngress() {
        return archiveIngress;
    }

    ArchivePutAdmission archiveAdmission() {
        return archiveAdmission;
    }

    void requireOpen() {
        if (lifecycleClosed) {
            throw new IllegalStateException("repository services are closed");
        }
    }

    void requireFullProfile() {
        if (archiveAdmission != null) {
            throw new UnsupportedOperationException(
                    "General transport admission and document operations are unavailable in the bounded archive profile");
        }
    }

    void requireManagedStorage() {
        if (!managedStorageQualified) {
            throw new IllegalStateException("Managed archive storage is not configured");
        }
    }

    private void closeAdmissions() {
        if (archiveIngress != null) {
            archiveIngress.close();
        }
        if (archiveAdmission != null) {
            archiveAdmission.close();
        }
        if (archiveReadAdmission != null) {
            archiveReadAdmission.close();
        }
    }

    private void releaseAfterWorkersStop(
            Duration timeout, RepoTransportBindings transports, OwnedResources owned) {
        long started = System.nanoTime();
        // Bounded admission is closed; keep transports alive until accepted calls finish.
        if (archiveIngress != null) {
            awaitArchiveIdle(timeout);
        }
        ShutdownBarrier.releaseAfter(transports.activeTransports(), () -> {
            awaitArchiveIdle(timeout);
            if (readerIncarnation != null && !readerIncarnationQuiesced) {
                attestReaderQuiescence(tx, readerIncarnation);
                readerIncarnationQuiesced = true;
            }
            if (readerHost != null && !readerHostFenced) {
                fenceReaderHost(tx, timeout.minusNanos(System.nanoTime() - started));
                readerHostFenced = true;
            }
            lifecycleThreads.clear();
            transports.clear();
            owned.close();
        });
        LOG.info("repo-service stopped");
    }

    private void startLifecycleThread(String name, Runnable iteration) {
        Thread thread = Thread.ofVirtual().name(name).start(() -> {
            while (!lifecycleClosed) {
                try {
                    iteration.run();
                } catch (RuntimeException e) {
                    LOG.warn("{} iteration failed (loop continues): {}", name, e.getMessage(), e);
                    sleep(ERROR_RETRY_SLEEP_MS);
                }
            }
        });
        lifecycleThreads.add(thread);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void fenceReaderIncarnation(Tx transaction, UUID incarnation) {
        transaction.inTransaction(em -> {
            if (!Boolean.TRUE.equals(em.createNativeQuery("SELECT fence_repository_reader(:id)")
                    .setParameter("id", incarnation)
                    .getSingleResult())) {
                throw new IllegalStateException("Reader fence was not acknowledged");
            }
        });
    }

    private static void attestReaderQuiescence(Tx transaction, UUID incarnation) {
        transaction.inTransaction(em -> {
            if (!Boolean.TRUE.equals(em.createNativeQuery("SELECT attest_local_reader_quiescence(:id)")
                    .setParameter("id", incarnation)
                    .getSingleResult())) {
                throw new IllegalStateException("Reader quiescence was not acknowledged");
            }
        });
    }

    private void fenceReaderHost(Tx transaction, Duration remaining) {
        long milliseconds = Math.min(READER_HOST_FENCE_CAP_MS, remaining.toMillis());
        if (milliseconds < 1) {
            throw new IllegalStateException(
                    "Reader host fence deadline expired; shared resources retained");
        }
        var limit = Duration.ofMillis(milliseconds);
        var bounded = transaction.withTimeouts(new SqlTimeouts(limit, limit));
        ReaderHostExecutions.fence(bounded, readerHost.execution());
    }

    private void awaitArchiveIdle(Duration timeout) {
        String phase = "Archive RPC";
        try {
            if (archiveIngress != null && !archiveIngress.awaitIdle(timeout)) {
                throw new RepositoryDrainTimeoutException(
                        RepositoryDrainTimeoutException.Phase.ARCHIVE_RPC,
                        "Archive RPCs still active; shared resources retained");
            }
            phase = "Archive put";
            if (archiveAdmission != null && !archiveAdmission.awaitIdle(timeout)) {
                throw new RepositoryDrainTimeoutException(
                        RepositoryDrainTimeoutException.Phase.ARCHIVE_PUT,
                        "Archive puts still active; shared resources retained");
            }
            phase = "Archive reader";
            if (archiveReadAdmission != null && !archiveReadAdmission.awaitIdle(timeout)) {
                throw new RepositoryDrainTimeoutException(
                        RepositoryDrainTimeoutException.Phase.ARCHIVE_READ,
                        "Archive response construction still active; shared resources retained");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    phase + " drain interrupted; shared resources retained", interrupted);
        }
    }
}
