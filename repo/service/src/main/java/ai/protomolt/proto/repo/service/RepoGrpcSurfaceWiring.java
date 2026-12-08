package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.asset.bridge.BridgeEngine;
import ai.protomolt.proto.repo.accession.AccessionGrpcService;
import ai.protomolt.proto.repo.accession.ExternalRecordAuthority;
import ai.protomolt.proto.repo.archive.ArchiveBindings;
import ai.protomolt.proto.repo.archive.DocumentArchive;
import ai.protomolt.proto.repo.archive.DocumentArchiveGrpcService;
import ai.protomolt.proto.repo.archive.DocumentArchiveMutationGrpcService;
import ai.protomolt.proto.repo.archive.RenditionReads;
import ai.protomolt.proto.repo.archive.RenditionUploads;
import ai.protomolt.proto.repo.archive.RepositorySink;
import ai.protomolt.proto.repo.archive.RepositorySinkGrpcService;
import ai.protomolt.proto.repo.catalog.PostgresCatalog;
import ai.protomolt.proto.repo.container.ledger.DriveLedger;
import ai.protomolt.proto.repo.engine.ArchivePutAdmission;
import ai.protomolt.proto.repo.spi.DriveRepository;
import io.grpc.BindableService;
import io.grpc.Channel;
import io.grpc.ServerInterceptors;
import io.grpc.ServerInterceptor;
import io.grpc.ServerServiceDefinition;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.sql.DataSource;

/**
 * Wires the archive projection, repository sink, drive service, and optional external
 * publication service over the parts-based v2 {@link AccessionGrpcService} using private
 * zero-copy in-process channels with caller handoff and step-save rebinding interceptors.
 */
final class RepoGrpcSurfaceWiring {

    private static final String ARCHIVE_DATASOURCE_ID = "ds-archive";
    private static final String DEFAULT_DRIVE_ALIAS = "default";
    private static final String INTAKE_DRIVE_NAME = "intake";

    private RepoGrpcSurfaceWiring() {
    }

    /**
     * Storage and channel ownership primitives needed to assemble the gRPC service set.
     *
     * @param owned host resource registry taking close ownership of created services
     * @param privateChannelFactory opens private in-process channels bound to this host
     * @param dataSource ledger data source backing durable repository sink jobs
     * @param driveLedger drive ledger resolving archive drive existence checks
     * @param driveOperations drive provisioning and lookup repository for {@link DriveGrpcService}
     */
    record HostSpine(
            OwnedResources owned,
            Function<ServerServiceDefinition, Channel> privateChannelFactory,
            DataSource dataSource,
            DriveLedger driveLedger,
            DriveRepository driveOperations) {
    }

    /**
     * Caller binding, step-grant rebinding, schema mounts, and bounded put admission.
     *
     * @param callerBindings shared caller account-binding registry
     * @param stepSave step-grant rebinding interceptor supplier
     * @param catalog catalog supplier for step-grant and sink authorization checks
     * @param mounts live renderer and lease configuration mounts
     * @param archiveAdmission bounded archive put admission, or {@code null} on full profile
     */
    record AuthAndMounts(
            RepoCallerBindings callerBindings,
            RepoStepSaveRebinding stepSave,
            Supplier<PostgresCatalog> catalog,
            RepoSchemaMounts mounts,
            ArchivePutAdmission archiveAdmission) {
    }

    /**
     * Profile-specific composition options controlling bounded-archive restrictions and
     * external publication registration.
     *
     * @param bounded bounded archive profile, or {@code null} for the full repository profile
     * @param external external publication wiring spec, or {@code null} when disabled
     */
    record ProfileSpec(
            BoundedArchiveProfile bounded,
            RepoExternalPublications.Spec external) {
    }

    /**
     * Complete input specification for wiring the repository gRPC surface.
     *
     * @param spine storage and private-channel infrastructure
     * @param auth caller authorization, step rebinding, and live mounts
     * @param accession parts-based v2 document service implementation
     * @param bridges asset bridge execution engine
     * @param profile bounded-archive and external-publication profile flags
     */
    record Spec(
            HostSpine spine,
            AuthAndMounts auth,
            AccessionGrpcService accession,
            BridgeEngine bridges,
            ProfileSpec profile) {
    }

    /**
     * Assembled gRPC services and domain projections shared across transports.
     *
     * @param archiveGrpcService bound archive read/write gRPC service implementation
     * @param archive parts-based archive projection
     * @param archiveRepository in-JVM archive repository adapter
     * @param sink durable repository sink, or {@code null} in the bounded archive profile
     * @param services unmodifiable list of gRPC services exposed by the full profile
     */
    record Wired(
            DocumentArchiveGrpcService archiveGrpcService,
            DocumentArchive archive,
            DocumentArchiveRepository archiveRepository,
            RepositorySink sink,
            List<BindableService> services) {
    }

    /**
     * Assembles the gRPC service surface and internal document channels for the configured profile.
     *
     * @param spec complete surface wiring specification
     * @return the wired gRPC services and domain handles
     */
    static Wired wire(Spec spec) {
        HostSpine spine = spec.spine();
        AuthAndMounts auth = spec.auth();
        BoundedArchiveProfile bounded = spec.profile().bounded();
        ServerInterceptor stepSaveInterceptor = auth.stepSave().interceptor();
        ServerServiceDefinition documents = ServerInterceptors.intercept(
                spec.accession(), stepSaveInterceptor, ArchiveCallerHandoff.serverInterceptor());
        Channel internalChannel = spine.privateChannelFactory().apply(documents);
        Channel interceptedChannel = ArchiveCallerHandoff.interceptChannel(internalChannel);
        Channel bindingsChannel = ArchiveCallerHandoff.interceptBindingsChannel(
                internalChannel, auth.callerBindings());
        ArchiveBindings archiveBindings = ArchiveBindings.overDocuments(
                bindingsChannel,
                ARCHIVE_DATASOURCE_ID,
                (acct, drive) -> driveExistsForArchive(spine.driveLedger(), acct, drive));
        long maxUnaryGetBytes = bounded == null
                ? DocumentArchive.DEFAULT_MAX_UNARY_GET_BYTES
                : bounded.readLimits().maxResponseBytes();
        var archiveService = new DocumentArchiveGrpcService(
                interceptedChannel, archiveBindings, Clock.systemUTC(), maxUnaryGetBytes, spec.bridges());
        DocumentArchive archive = archiveService.archive();
        var archiveRepository = new DocumentArchiveRepository(
                archive,
                new RenditionUploads(archive, interceptedChannel),
                new RenditionReads(archive),
                auth.archiveAdmission(),
                bounded != null);
        ServerInterceptor archiveInterceptor = DocumentArchiveRepository.archiveInterceptor(
                auth.callerBindings(), auth.archiveAdmission(), bounded != null);
        var configuredServices = new ArrayList<BindableService>();
        configuredServices.add(() -> ServerInterceptors.intercept(archiveService, archiveInterceptor));
        RepositorySink builtSink = null;
        if (bounded == null) {
            builtSink = appendFullProfileServices(
                    spec,
                    new ArchiveContext(documents, interceptedChannel, archive),
                    archiveInterceptor,
                    configuredServices);
        }
        return new Wired(
                archiveService,
                archive,
                archiveRepository,
                builtSink,
                List.copyOf(configuredServices));
    }

    private record ArchiveContext(
            ServerServiceDefinition documents,
            Channel interceptedChannel,
            DocumentArchive archive) {
    }

    private static boolean driveExistsForArchive(DriveLedger driveLedger, String accountId, String driveName) {
        return driveLedger.findByName(accountId, driveName).isPresent()
                || (DEFAULT_DRIVE_ALIAS.equals(driveName)
                        && driveLedger.findByName(accountId, INTAKE_DRIVE_NAME).isPresent());
    }

    private static RepositorySink appendFullProfileServices(
            Spec spec,
            ArchiveContext archiveCtx,
            ServerInterceptor archiveInterceptor,
            List<BindableService> configuredServices) {
        HostSpine spine = spec.spine();
        AuthAndMounts auth = spec.auth();
        DocumentArchive archive = archiveCtx.archive();
        var sinkJobStore = new JdbcRepositorySinkJobStore(spine.dataSource());
        var sinkAuth = new RepoSinkAuthorization(auth.callerBindings(), auth.catalog());
        RepositorySink builtSink = spine.owned().add(new RepositorySink(
                archive,
                new RenditionUploads(archive, archiveCtx.interceptedChannel()),
                new RenditionReads(archive),
                auth.mounts()::sinkRenderers,
                sinkJobStore,
                sinkAuth,
                auth.mounts()::sinkLeaseConfig,
                Clock.systemUTC()));
        configuredServices.add(new DriveGrpcService(spine.driveOperations(), auth.callerBindings()));
        configuredServices.add(() -> ServerInterceptors.intercept(
                spec.accession(), auth.stepSave().interceptor(), ArchiveCallerHandoff.serverInterceptor()));
        var mutationGrpc = new DocumentArchiveMutationGrpcService(archive);
        configuredServices.add(() -> ServerInterceptors.intercept(mutationGrpc, archiveInterceptor));
        var sinkGrpc = new RepositorySinkGrpcService(builtSink);
        configuredServices.add(() -> ServerInterceptors.intercept(sinkGrpc, sinkAuth.serverInterceptor()));
        configuredServices.add(RepositoryAdminGrpcService.bindableService(
                auth.catalog(), auth.callerBindings()));
        RepoExternalPublications.Spec external = spec.profile().external();
        if (external != null) {
            Channel externalDocuments = spine.privateChannelFactory().apply(
                    ServerInterceptors.intercept(archiveCtx.documents(), new ExternalRecordAuthority()));
            configuredServices.add(RepoExternalPublications.bindableService(
                    external,
                    ArchiveCallerHandoff.interceptChannel(externalDocuments),
                    auth.callerBindings()));
        }
        return builtSink;
    }
}
