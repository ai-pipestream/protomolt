package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.admin.v1.RepositoryAdminServiceGrpc;
import ai.protomolt.proto.repo.archive.v1.ArchiveServiceGrpc;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationServiceGrpc;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import io.grpc.MethodDescriptor;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * The procedures the repository host exposes to the console through the Connect gateway:
 * exactly the calls the console's screens make, and nothing else. Every other method of the
 * seven services stays reachable over gRPC and answers {@code unimplemented} at
 * {@code /connect}. When optional {@code ExternalPublicationService} is not configured on a
 * host, its procedures stay unmounted at {@code /connect} and answer {@code unimplemented}
 * there as well. A screen that needs a new call adds it here, and the pinning test fails
 * until the list matches.
 */
public final class ConsoleProcedures {

    private static final Set<String> OPTIONAL_SERVICES =
            Set.of(ExternalPublicationServiceGrpc.SERVICE_NAME);

    /** The exposed procedures, as {@code package.Service/Method}. */
    public static final Set<String> ALL = Set.of(
            DocumentServiceGrpc.getListDocumentsMethod().getFullMethodName(),
            DocumentServiceGrpc.getGetManifestMethod().getFullMethodName(),
            DocumentServiceGrpc.getGetDocumentMethod().getFullMethodName(),
            DocumentServiceGrpc.getListRevisionsMethod().getFullMethodName(),
            DocumentServiceGrpc.getReadDocumentMethod().getFullMethodName(),
            DocumentServiceGrpc.getGetSchemaDescriptorMethod().getFullMethodName(),
            DocumentServiceGrpc.getReadBlobMethod().getFullMethodName(),
            DocumentServiceGrpc.getGetOperationOutcomeMethod().getFullMethodName(),
            DocumentServiceGrpc.getDeleteDocumentMethod().getFullMethodName(),
            DocumentServiceGrpc.getListLinksMethod().getFullMethodName(),
            DocumentServiceGrpc.getResolveLinkMethod().getFullMethodName(),
            DocumentServiceGrpc.getListBacklinksMethod().getFullMethodName(),
            DriveServiceGrpc.getListDrivesMethod().getFullMethodName(),
            ArchiveMutationServiceGrpc.getArchiveMutationMethod().getFullMethodName(),
            ArchiveMutationServiceGrpc.getGetArchiveMutationMethod().getFullMethodName(),
            ArchiveServiceGrpc.getListArchivesMethod().getFullMethodName(),
            ArchiveServiceGrpc.getGetArchiveMethod().getFullMethodName(),
            ArchiveServiceGrpc.getGetArchiveStatsMethod().getFullMethodName(),
            ArchiveServiceGrpc.getListEntriesMethod().getFullMethodName(),
            ArchiveServiceGrpc.getGetEntryManifestMethod().getFullMethodName(),
            ArchiveServiceGrpc.getListVersionsMethod().getFullMethodName(),
            ArchiveServiceGrpc.getReadRenditionMethod().getFullMethodName(),
            RepositorySinkServiceGrpc.getListSaveAsCapabilitiesMethod().getFullMethodName(),
            RepositorySinkServiceGrpc.getPublishRepositorySinkMethod().getFullMethodName(),
            RepositorySinkServiceGrpc.getGetRepositorySinkJobMethod().getFullMethodName(),
            RepositorySinkServiceGrpc.getCancelRepositorySinkJobMethod().getFullMethodName(),
            RepositorySinkServiceGrpc.getListRenditionProvenanceMethod().getFullMethodName(),
            RepositoryAdminServiceGrpc.getListWriterGrantsMethod().getFullMethodName(),
            RepositoryAdminServiceGrpc.getInstallWriterGrantMethod().getFullMethodName(),
            RepositoryAdminServiceGrpc.getRevokeWriterGrantMethod().getFullMethodName(),
            RepositoryAdminServiceGrpc.getListWriterCredentialsMethod().getFullMethodName(),
            RepositoryAdminServiceGrpc.getRegisterWriterCredentialMethod().getFullMethodName(),
            RepositoryAdminServiceGrpc.getRotateWriterCredentialMethod().getFullMethodName(),
            RepositoryAdminServiceGrpc.getRevokeWriterCredentialMethod().getFullMethodName(),
            RepositoryAdminServiceGrpc.getListRecentOperationOutcomesMethod().getFullMethodName(),
            RepositoryAdminServiceGrpc.getGetOutboxSummaryMethod().getFullMethodName(),
            ExternalPublicationServiceGrpc.getListExternalBindingsMethod().getFullMethodName(),
            ExternalPublicationServiceGrpc.getGetExternalPublicationLedgerMethod().getFullMethodName());

    private ConsoleProcedures() {
    }

    /**
     * Returns the procedures in {@link #ALL} whose service is mounted in {@code services},
     * omitting only optional services when unconfigured so {@code ConnectGateway} still fails
     * fast if any required service method is missing.
     *
     * @param services registered gRPC service definitions for this host
     * @return immutable procedure set to expose on {@code /connect}
     * @throws IllegalStateException if a required procedure has no mounted method, preserving
     *         the startup failure {@code ConnectGateway} raised when it received {@link #ALL}
     *         directly
     */
    static Set<String> mountedIn(List<ServerServiceDefinition> services) {
        Objects.requireNonNull(services, "services");
        Set<String> mountedNames = new HashSet<>();
        Set<String> mountedProcedures = new HashSet<>();
        for (ServerServiceDefinition service : services) {
            Objects.requireNonNull(service, "service");
            mountedNames.add(service.getServiceDescriptor().getName());
            for (ServerMethodDefinition<?, ?> method : service.getMethods()) {
                mountedProcedures.add(method.getMethodDescriptor().getFullMethodName());
            }
        }
        Set<String> exposed = new HashSet<>();
        for (String procedure : ALL) {
            String serviceName = MethodDescriptor.extractFullServiceName(procedure);
            if (serviceName != null
                    && OPTIONAL_SERVICES.contains(serviceName)
                    && !mountedNames.contains(serviceName)) {
                continue;
            }
            if (!mountedProcedures.contains(procedure)) {
                throw new IllegalStateException("required console procedure is not mounted: " + procedure);
            }
            exposed.add(procedure);
        }
        return Set.copyOf(exposed);
    }
}
