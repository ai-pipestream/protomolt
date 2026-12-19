package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.admin.v1.RepositoryAdminServiceGrpc;
import ai.protomolt.proto.repo.archive.v1.ArchiveServiceGrpc;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationServiceGrpc;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import io.grpc.MethodDescriptor;
import io.grpc.ServerServiceDefinition;
import io.grpc.ServiceDescriptor;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pins the procedures the console reaches through the Connect gateway. A change to the list
 * is a change to what a browser can call, so it is spelled out here in full.
 */
class ConsoleProceduresTest {

    @Test
    void theConsoleReachesExactlyTheseProcedures() {
        assertThat(ConsoleProcedures.ALL).containsExactlyInAnyOrder(
                "ai.protomolt.proto.repo.v2.DocumentService/ListDocuments",
                "ai.protomolt.proto.repo.v2.DocumentService/GetManifest",
                "ai.protomolt.proto.repo.v2.DocumentService/GetDocument",
                "ai.protomolt.proto.repo.v2.DocumentService/ListRevisions",
                "ai.protomolt.proto.repo.v2.DocumentService/ReadDocument",
                "ai.protomolt.proto.repo.v2.DocumentService/GetSchemaDescriptor",
                "ai.protomolt.proto.repo.v2.DocumentService/ReadBlob",
                "ai.protomolt.proto.repo.v2.DocumentService/GetOperationOutcome",
                "ai.protomolt.proto.repo.v2.DocumentService/DeleteDocument",
                "ai.protomolt.proto.repo.v2.DocumentService/ListLinks",
                "ai.protomolt.proto.repo.v2.DocumentService/ResolveLink",
                "ai.protomolt.proto.repo.v2.DocumentService/ListBacklinks",
                "ai.protomolt.proto.repo.v1.DriveService/ListDrives",
                "ai.protomolt.proto.repo.archive.v1.ArchiveMutationService/ArchiveMutation",
                "ai.protomolt.proto.repo.archive.v1.ArchiveMutationService/GetArchiveMutation",
                "ai.protomolt.proto.repo.archive.v1.ArchiveService/ListArchives",
                "ai.protomolt.proto.repo.archive.v1.ArchiveService/GetArchive",
                "ai.protomolt.proto.repo.archive.v1.ArchiveService/GetArchiveStats",
                "ai.protomolt.proto.repo.archive.v1.ArchiveService/ListEntries",
                "ai.protomolt.proto.repo.archive.v1.ArchiveService/GetEntryManifest",
                "ai.protomolt.proto.repo.archive.v1.ArchiveService/ListVersions",
                "ai.protomolt.proto.repo.archive.v1.ArchiveService/ReadRendition",
                "ai.protomolt.proto.repo.sink.v1.RepositorySinkService/ListSaveAsCapabilities",
                "ai.protomolt.proto.repo.sink.v1.RepositorySinkService/PublishRepositorySink",
                "ai.protomolt.proto.repo.sink.v1.RepositorySinkService/GetRepositorySinkJob",
                "ai.protomolt.proto.repo.sink.v1.RepositorySinkService/CancelRepositorySinkJob",
                "ai.protomolt.proto.repo.sink.v1.RepositorySinkService/ListRenditionProvenance",
                "ai.protomolt.proto.repo.admin.v1.RepositoryAdminService/ListWriterGrants",
                "ai.protomolt.proto.repo.admin.v1.RepositoryAdminService/InstallWriterGrant",
                "ai.protomolt.proto.repo.admin.v1.RepositoryAdminService/RevokeWriterGrant",
                "ai.protomolt.proto.repo.admin.v1.RepositoryAdminService/ListWriterCredentials",
                "ai.protomolt.proto.repo.admin.v1.RepositoryAdminService/RegisterWriterCredential",
                "ai.protomolt.proto.repo.admin.v1.RepositoryAdminService/RotateWriterCredential",
                "ai.protomolt.proto.repo.admin.v1.RepositoryAdminService/RevokeWriterCredential",
                "ai.protomolt.proto.repo.admin.v1.RepositoryAdminService/ListRecentOperationOutcomes",
                "ai.protomolt.proto.repo.admin.v1.RepositoryAdminService/GetOutboxSummary",
                "ai.protomolt.proto.repo.external.v1.ExternalPublicationService/ListExternalBindings",
                "ai.protomolt.proto.repo.external.v1.ExternalPublicationService/GetExternalPublicationLedger");
    }

    @Test
    void everyProcedureIsAUnaryOrServerStreamingMethodTheGatewayCanServe() {
        Map<String, MethodDescriptor.MethodType> types = new HashMap<>();
        for (ServiceDescriptor service : List.of(DocumentServiceGrpc.getServiceDescriptor(),
                DriveServiceGrpc.getServiceDescriptor(), ArchiveServiceGrpc.getServiceDescriptor(),
                ArchiveMutationServiceGrpc.getServiceDescriptor(),
                RepositorySinkServiceGrpc.getServiceDescriptor(),
                RepositoryAdminServiceGrpc.getServiceDescriptor(),
                ExternalPublicationServiceGrpc.getServiceDescriptor())) {
            for (MethodDescriptor<?, ?> method : service.getMethods()) {
                types.put(method.getFullMethodName(), method.getType());
            }
        }
        for (String procedure : ConsoleProcedures.ALL) {
            assertThat(types.get(procedure)).as(procedure)
                    .isIn(MethodDescriptor.MethodType.UNARY, MethodDescriptor.MethodType.SERVER_STREAMING);
        }
    }

    @Test
    void mountedInOmitsOptionalExternalPublicationOnlyWhenUnmountedAndKeepsRequiredProcedures() {
        List<ServerServiceDefinition> required = List.of(
                new DocumentServiceGrpc.DocumentServiceImplBase() {}.bindService(),
                new DriveServiceGrpc.DriveServiceImplBase() {}.bindService(),
                new ArchiveServiceGrpc.ArchiveServiceImplBase() {}.bindService(),
                new ArchiveMutationServiceGrpc.ArchiveMutationServiceImplBase() {}.bindService(),
                new RepositorySinkServiceGrpc.RepositorySinkServiceImplBase() {}.bindService(),
                new RepositoryAdminServiceGrpc.RepositoryAdminServiceImplBase() {}.bindService());

        Set<String> withoutExternal = ConsoleProcedures.mountedIn(required);
        assertThat(withoutExternal)
                .doesNotContain(
                        "ai.protomolt.proto.repo.external.v1.ExternalPublicationService/ListExternalBindings",
                        "ai.protomolt.proto.repo.external.v1.ExternalPublicationService/GetExternalPublicationLedger")
                .hasSize(ConsoleProcedures.ALL.size() - 2);

        var withExternal = new ArrayList<>(required);
        withExternal.add(
                new ExternalPublicationServiceGrpc.ExternalPublicationServiceImplBase() {}.bindService());
        assertThat(ConsoleProcedures.mountedIn(withExternal)).isEqualTo(ConsoleProcedures.ALL);
    }

    @Test
    void mountedInFailsFastWhenARequiredServiceIsNotMounted() {
        assertThatThrownBy(() -> ConsoleProcedures.mountedIn(List.of()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("required console procedure is not mounted");
    }
}
