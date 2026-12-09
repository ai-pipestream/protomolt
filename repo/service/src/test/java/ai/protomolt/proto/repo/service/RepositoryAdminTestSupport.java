package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.authz.AccessPolicy;
import ai.protomolt.proto.authz.AccessPolicyCallers;
import ai.protomolt.proto.authz.AccountBinding;
import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.authz.AccountBindings;
import ai.protomolt.proto.authz.AclIdentity;
import ai.protomolt.proto.authz.AuthenticatedCaller;
import ai.protomolt.proto.authz.AuthenticatedCallerResolver;
import ai.protomolt.proto.authz.CallerResolver;
import ai.protomolt.proto.authz.CredentialBinding;
import ai.protomolt.proto.authz.IntakeWriterScope;
import ai.protomolt.proto.authz.Principal;
import ai.protomolt.proto.authz.RequestCallerResolver;
import ai.protomolt.proto.http.connect.ConnectGateway;
import ai.protomolt.proto.repo.admin.v1.GetOutboxSummaryRequest;
import ai.protomolt.proto.repo.admin.v1.InstallWriterGrantRequest;
import ai.protomolt.proto.repo.admin.v1.IntakeGrantScope;
import ai.protomolt.proto.repo.admin.v1.ListRecentOperationOutcomesRequest;
import ai.protomolt.proto.repo.admin.v1.ListWriterCredentialsRequest;
import ai.protomolt.proto.repo.admin.v1.ListWriterGrantsRequest;
import ai.protomolt.proto.repo.admin.v1.RegisterWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RepositoryAdminServiceGrpc;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterGrantRequest;
import ai.protomolt.proto.repo.admin.v1.RotateWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.WriterCredentialRef;
import ai.protomolt.proto.repo.admin.v1.WriterGrantSpec;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.semantic.v1.EmbeddingSetKey;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.CreateDriveRequest;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveType;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.WriteAction;
import com.google.protobuf.Message;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.AbstractStub;
import io.grpc.stub.MetadataUtils;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;

/**
 * Shared booted-host wiring, Connect client helpers, and sample request builders for
 * {@link RepositoryAdminServiceIT}.
 */
final class RepositoryAdminTestSupport {

    static final String OPERATOR = "synthetic-repo-admin-operator-token";
    static final String ADMIN_A = "synthetic-repo-admin-a-token";
    static final String READER_A = "synthetic-repo-reader-a-token";
    static final String WRITER_A = "synthetic-repo-writer-a-token";
    static final String UNBOUND = "synthetic-repo-unbound-token";
    static final String M2M_GEN1 = "synthetic-repo-m2m-gen1-token";
    static final String M2M_GEN2 = "synthetic-repo-m2m-gen2-token";

    static final String ACCOUNT_A = "admin-it-account-a";
    static final String ACCOUNT_B = "admin-it-account-b";
    static final String ACCOUNT_C = "admin-it-account-c";
    static final String ACCOUNT_OUTCOMES = "admin-it-outcomes";
    static final String ACCOUNT_OUTBOX = "admin-it-outbox";
    static final String ISSUER_A = "issuer-admin-it-a";
    static final String ISSUER_B = "issuer-admin-it-b";
    static final String DATASOURCE = "ds-admin-it";
    static final String ADMIN_UPN = "admin-a@example.com";

    static final UUID CRED_LOW = UUID.fromString("00000000-0000-0000-0000-000000000010");
    static final UUID CRED_MID = UUID.fromString("7fffffff-ffff-ffff-ffff-ffffffffffff");
    static final UUID CRED_HIGH = UUID.fromString("80000000-0000-0000-0000-000000000001");

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private RepositoryAdminTestSupport() {}

    record StorageEndpoints(
            LedgerConfig ledger,
            String s3Endpoint,
            String s3Region,
            String s3AccessKey,
            String s3SecretKey) {}

    record RunningHost(RepoServices services, ManagedChannel channel, String httpBase)
            implements AutoCloseable {
        @Override
        public void close() {
            channel.shutdownNow();
            services.close();
        }
    }

    static RunningHost startHost(StorageEndpoints storage) {
        RepoServiceConfig config = new RepoServiceConfig(
                0,
                storage.ledger(),
                storage.s3Endpoint(),
                storage.s3Region(),
                storage.s3AccessKey(),
                storage.s3SecretKey(),
                "it-repo-admin",
                0,
                null,
                null,
                0,
                0L)
                .withManagedStorage(new ManagedStoragePolicy("admin-it-original", "admin-it-realm", true));

        CallerResolver callers = buildCallers();
        AccountBindings bindings = buildAccountBindings();
        RepoServices services = RepoServices.build(config)
                .withAdmittedSchemas(List.of(EmbeddingSetKey.getDescriptor().getFile()))
                .withAccountBindings(AccountBindingResolver.of(bindings));
        int grpcPort = services.startNetty(0, OPERATOR, callers).getPort();
        ManagedChannel channel =
                NettyChannelBuilder.forAddress("localhost", grpcPort).usePlaintext().build();
        RequestCallerResolver httpCallers =
                RepoServices.requestCallers(OPERATOR, callers, Optional.empty());
        UploadHttpServer http = services.startHttp(
                0, OPERATOR, RepositoryConsole.notConfigured(), Map.of(), httpCallers);
        String httpBase = "http://127.0.0.1:" + http.port();

        var drives = as(OPERATOR, DriveServiceGrpc.newBlockingStub(channel));
        for (String account : List.of(ACCOUNT_A, ACCOUNT_B, ACCOUNT_OUTCOMES, ACCOUNT_OUTBOX)) {
            drives.createDrive(CreateDriveRequest.newBuilder()
                    .setName("intake")
                    .setAccountId(account)
                    .setDriveType(DriveType.DRIVE_TYPE_INTAKE)
                    .build());
        }
        return new RunningHost(services, channel, httpBase);
    }

    private static CallerResolver buildCallers() {
        AccessPolicy policy = AccessPolicy.newBuilder()
                .addPrincipals(principal("admin-a", ADMIN_A))
                .addPrincipals(principal("reader-a", READER_A))
                .addPrincipals(principal("writer-a", WRITER_A))
                .addPrincipals(principal("unbound-user", UNBOUND))
                .build();
        AuthenticatedCallerResolver m2mResolver = credential -> switch (credential) {
            case M2M_GEN1 -> Optional.of(new AuthenticatedCaller(
                    Caller.scoped("m2m-connector", Set.of()),
                    Optional.of(new CredentialBinding(ISSUER_A, CRED_LOW, 1L))));
            case M2M_GEN2 -> Optional.of(new AuthenticatedCaller(
                    Caller.scoped("m2m-connector", Set.of()),
                    Optional.of(new CredentialBinding(ISSUER_A, CRED_LOW, 2L))));
            default -> Optional.empty();
        };
        return CallerResolver.chain(List.of(new AccessPolicyCallers(policy), m2mResolver));
    }

    private static AccountBindings buildAccountBindings() {
        return AccountBindings.newBuilder()
                .addBindings(AccountBinding.newBuilder()
                        .setPrincipal("admin-a")
                        .addAccountIds(ACCOUNT_A)
                        .addAccountIds(ACCOUNT_B)
                        .addAccountIds(ACCOUNT_OUTCOMES)
                        .addAccountIds(ACCOUNT_OUTBOX)
                        .addAdminAccountIds(ACCOUNT_A)
                        .addAdminAccountIds(ACCOUNT_OUTCOMES)
                        .addAdminAccountIds(ACCOUNT_OUTBOX)
                        .addAdminCredentialIssuers(ISSUER_A)
                        .addAclIdentities(AclIdentity.newBuilder()
                                .setIdentityType("user-principal-name")
                                .setIdentity(ADMIN_UPN))
                        .addIntakeWriters(IntakeWriterScope.newBuilder()
                                .setAccountId(ACCOUNT_A)
                                .setDatasourceId(DATASOURCE))
                        .addIntakeWriters(IntakeWriterScope.newBuilder()
                                .setAccountId(ACCOUNT_OUTCOMES)
                                .setDatasourceId(DATASOURCE)))
                .addBindings(AccountBinding.newBuilder()
                        .setPrincipal("reader-a")
                        .addAccountIds(ACCOUNT_A))
                .addBindings(AccountBinding.newBuilder()
                        .setPrincipal("writer-a")
                        .addAccountIds(ACCOUNT_A)
                        .addIntakeWriters(IntakeWriterScope.newBuilder()
                                .setAccountId(ACCOUNT_A)
                                .setDatasourceId(DATASOURCE)))
                .addBindings(AccountBinding.newBuilder()
                        .setPrincipal("m2m-connector")
                        .addAccountIds(ACCOUNT_A))
                .build();
    }

    static Map<String, Message> sampleAdminRequests(String accountId, String issuer) {
        String sampleUuid = "00000000-0000-0000-0000-000000000099";
        Map<String, Message> map = new LinkedHashMap<>();
        map.put(RepositoryAdminServiceGrpc.getListWriterGrantsMethod().getFullMethodName(),
                ListWriterGrantsRequest.newBuilder().setAccountId(accountId).setPageSize(10).build());
        map.put(RepositoryAdminServiceGrpc.getInstallWriterGrantMethod().getFullMethodName(),
                InstallWriterGrantRequest.newBuilder()
                        .setGrant(intakeGrantSpec("probe-grant", accountId, issuer, UUID.fromString(sampleUuid)))
                        .build());
        map.put(RepositoryAdminServiceGrpc.getRevokeWriterGrantMethod().getFullMethodName(),
                RevokeWriterGrantRequest.newBuilder().setAccountId(accountId).setGrantId("probe-grant").build());
        map.put(RepositoryAdminServiceGrpc.getListWriterCredentialsMethod().getFullMethodName(),
                ListWriterCredentialsRequest.newBuilder().setIssuer(issuer).setPageSize(10).build());
        map.put(RepositoryAdminServiceGrpc.getRegisterWriterCredentialMethod().getFullMethodName(),
                RegisterWriterCredentialRequest.newBuilder()
                        .setIssuer(issuer).setCredentialId(sampleUuid).setPrincipal("probe").build());
        map.put(RepositoryAdminServiceGrpc.getRotateWriterCredentialMethod().getFullMethodName(),
                RotateWriterCredentialRequest.newBuilder().setIssuer(issuer).setCredentialId(sampleUuid).build());
        map.put(RepositoryAdminServiceGrpc.getRevokeWriterCredentialMethod().getFullMethodName(),
                RevokeWriterCredentialRequest.newBuilder().setIssuer(issuer).setCredentialId(sampleUuid).build());
        map.put(RepositoryAdminServiceGrpc.getListRecentOperationOutcomesMethod().getFullMethodName(),
                ListRecentOperationOutcomesRequest.newBuilder().setAccountId(accountId).setPageSize(10).build());
        map.put(RepositoryAdminServiceGrpc.getGetOutboxSummaryMethod().getFullMethodName(),
                GetOutboxSummaryRequest.newBuilder().setAccountId(accountId).build());
        return map;
    }

    static void assertAllAdminRpcsDeniedGrpc(
            RepositoryAdminServiceGrpc.RepositoryAdminServiceBlockingStub stub,
            Map<String, Message> procedures,
            String expectedMessage) {
        assertDeniedGrpc(() -> stub.listWriterGrants((ListWriterGrantsRequest) procedures.get(
                RepositoryAdminServiceGrpc.getListWriterGrantsMethod().getFullMethodName())), expectedMessage);
        assertDeniedGrpc(() -> stub.installWriterGrant((InstallWriterGrantRequest) procedures.get(
                RepositoryAdminServiceGrpc.getInstallWriterGrantMethod().getFullMethodName())), expectedMessage);
        assertDeniedGrpc(() -> stub.revokeWriterGrant((RevokeWriterGrantRequest) procedures.get(
                RepositoryAdminServiceGrpc.getRevokeWriterGrantMethod().getFullMethodName())), expectedMessage);
        assertDeniedGrpc(() -> stub.listWriterCredentials((ListWriterCredentialsRequest) procedures.get(
                RepositoryAdminServiceGrpc.getListWriterCredentialsMethod().getFullMethodName())), expectedMessage);
        assertDeniedGrpc(() -> stub.registerWriterCredential((RegisterWriterCredentialRequest) procedures.get(
                RepositoryAdminServiceGrpc.getRegisterWriterCredentialMethod().getFullMethodName())), expectedMessage);
        assertDeniedGrpc(() -> stub.rotateWriterCredential((RotateWriterCredentialRequest) procedures.get(
                RepositoryAdminServiceGrpc.getRotateWriterCredentialMethod().getFullMethodName())), expectedMessage);
        assertDeniedGrpc(() -> stub.revokeWriterCredential((RevokeWriterCredentialRequest) procedures.get(
                RepositoryAdminServiceGrpc.getRevokeWriterCredentialMethod().getFullMethodName())), expectedMessage);
        assertDeniedGrpc(() -> stub.listRecentOperationOutcomes((ListRecentOperationOutcomesRequest) procedures.get(
                RepositoryAdminServiceGrpc.getListRecentOperationOutcomesMethod().getFullMethodName())), expectedMessage);
        assertDeniedGrpc(() -> stub.getOutboxSummary((GetOutboxSummaryRequest) procedures.get(
                RepositoryAdminServiceGrpc.getGetOutboxSummaryMethod().getFullMethodName())), expectedMessage);
    }

    static WriterGrantSpec intakeGrantSpec(
            String grantId, String accountId, String issuer, UUID credentialId) {
        return WriterGrantSpec.newBuilder()
                .setGrantId(grantId)
                .setAccountId(accountId)
                .setCredential(WriterCredentialRef.newBuilder()
                        .setIssuer(issuer)
                        .setCredentialId(credentialId.toString()))
                .setIntake(IntakeGrantScope.newBuilder().setDatasourceId(DATASOURCE))
                .setAllowCreate(true)
                .build();
    }

    static Document baseDocument(String accountId, String docId) {
        return Document.newBuilder()
                .setDocId(docId)
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(accountId)
                        .setDatasourceId(DATASOURCE)
                        .setSecurity(DocumentSecurity.newBuilder()
                                .addPermissions(AccessRule.newBuilder()
                                        .setIdentityType("user-principal-name")
                                        .setIdentity(ADMIN_UPN)
                                        .setAccess(Access.ACCESS_READ))))
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle("Title " + docId)
                        .setBody("Body of " + docId))
                .build();
    }

    static SaveDocumentRequest validCreateRequest(
            String accountId, String docId, String operationId) {
        NodeAddress address = NodeAddress.newBuilder()
                .setAccountId(accountId)
                .setGraphId("intake:" + accountId)
                .setGraphAddressId(DATASOURCE)
                .setDocId(docId)
                .build();
        return SaveDocumentRequest.newBuilder()
                .setOperationId(operationId)
                .setTarget(DocumentTarget.newBuilder().setAddress(address))
                .setExpected(ExpectedRevision.newBuilder().setNone(true))
                .setDocument(baseDocument(accountId, docId))
                .addWrites(PartWrite.newBuilder()
                        .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .setAction(WriteAction.WRITE_ACTION_PUT))
                .setOwner(SaveOwner.newBuilder()
                        .setIntake(IntakeOrigin.newBuilder().setDatasourceId(DATASOURCE)))
                .build();
    }

    static <S extends AbstractStub<S>> S as(String credential, S stub) {
        Metadata headers = new Metadata();
        headers.put(Metadata.Key.of("api_token", Metadata.ASCII_STRING_MARSHALLER), credential);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    static HttpResponse<byte[]> connectPost(
            String httpBase, String bearerToken, String procedure, Message request) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(
                URI.create(httpBase + ConnectGateway.PATH + "/" + procedure))
                .header("Content-Type", ConnectGateway.UNARY_CONTENT_TYPE)
                .header("Connect-Protocol-Version", "1")
                .POST(HttpRequest.BodyPublishers.ofByteArray(request.toByteArray()));
        if (bearerToken != null) {
            builder.header("Authorization", "Bearer " + bearerToken);
        }
        return HTTP.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    static String bodyText(HttpResponse<byte[]> response) {
        return new String(response.body(), StandardCharsets.UTF_8);
    }

    static void assertGrpcCode(ThrowingCallable call, Status.Code expected) {
        assertThatThrownBy(call).isInstanceOfSatisfying(
                StatusRuntimeException.class,
                failure -> assertThat(failure.getStatus().getCode()).isEqualTo(expected));
    }

    static void assertDeniedGrpc(ThrowingCallable call, String expectedMessage) {
        assertThatThrownBy(call).isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
            assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
            assertThat(failure.getStatus().getDescription()).isEqualTo(expectedMessage);
        });
    }

    private static Principal principal(String name, String credential) {
        return Principal.newBuilder()
                .setName(name)
                .addCredentialSha256(AccessPolicyCallers.sha256Hex(credential))
                .addScopes("search-query")
                .build();
    }
}
