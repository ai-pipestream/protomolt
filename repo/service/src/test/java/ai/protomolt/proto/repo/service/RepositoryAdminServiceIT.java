package ai.protomolt.proto.repo.service;

import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.ACCOUNT_A;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.ACCOUNT_B;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.ACCOUNT_C;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.ACCOUNT_OUTBOX;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.ACCOUNT_OUTCOMES;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.ADMIN_A;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.CRED_HIGH;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.CRED_LOW;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.CRED_MID;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.ISSUER_A;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.ISSUER_B;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.M2M_GEN1;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.M2M_GEN2;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.OPERATOR;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.READER_A;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.UNBOUND;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.WRITER_A;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.as;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.assertAllAdminRpcsDeniedGrpc;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.assertGrpcCode;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.baseDocument;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.bodyText;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.connectPost;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.intakeGrantSpec;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.sampleAdminRequests;
import static ai.protomolt.proto.repo.service.RepositoryAdminTestSupport.validCreateRequest;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.repo.admin.v1.GetOutboxSummaryRequest;
import ai.protomolt.proto.repo.admin.v1.GetOutboxSummaryResponse;
import ai.protomolt.proto.repo.admin.v1.InstallWriterGrantRequest;
import ai.protomolt.proto.repo.admin.v1.InstallWriterGrantResponse;
import ai.protomolt.proto.repo.admin.v1.ListedOperationOutcome;
import ai.protomolt.proto.repo.admin.v1.ListedWriterCredential;
import ai.protomolt.proto.repo.admin.v1.ListRecentOperationOutcomesRequest;
import ai.protomolt.proto.repo.admin.v1.ListRecentOperationOutcomesResponse;
import ai.protomolt.proto.repo.admin.v1.ListWriterCredentialsRequest;
import ai.protomolt.proto.repo.admin.v1.ListWriterCredentialsResponse;
import ai.protomolt.proto.repo.admin.v1.ListWriterGrantsRequest;
import ai.protomolt.proto.repo.admin.v1.ListWriterGrantsResponse;
import ai.protomolt.proto.repo.admin.v1.OperationOutcomeFilter;
import ai.protomolt.proto.repo.admin.v1.RegisterWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RegisterWriterCredentialResponse;
import ai.protomolt.proto.repo.admin.v1.RepositoryAdminServiceGrpc;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterCredentialResponse;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterGrantRequest;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterGrantResponse;
import ai.protomolt.proto.repo.admin.v1.RotateWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RotateWriterCredentialResponse;
import ai.protomolt.proto.repo.admin.v1.StepGrantScope;
import ai.protomolt.proto.repo.admin.v1.WriterCredentialRef;
import ai.protomolt.proto.repo.admin.v1.WriterGrantSpec;
import ai.protomolt.proto.repo.catalog.CatalogRecords;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.semantic.v1.EmbeddingSetKey;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeRequest;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeResponse;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.RejectionReason;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.UnchangedPolicy;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * End-to-end verification of {@code RepositoryAdminService} over both Netty gRPC and the HTTP
 * Connect gateway against real PostgreSQL and LocalStack S3 storage.
 */
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class RepositoryAdminServiceIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");

    @Container
    static final LocalStackContainer LOCALSTACK =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
                    .withServices("s3");

    private static RepositoryAdminTestSupport.RunningHost host;

    @BeforeAll
    static void boot() {
        host = RepositoryAdminTestSupport.startHost(
                new RepositoryAdminTestSupport.StorageEndpoints(
                        new LedgerConfig(
                                POSTGRES.getJdbcUrl(),
                                POSTGRES.getUsername(),
                                POSTGRES.getPassword()),
                        LOCALSTACK.getEndpoint().toString(),
                        LOCALSTACK.getRegion(),
                        LOCALSTACK.getAccessKey(),
                        LOCALSTACK.getSecretKey()));
    }

    @AfterAll
    static void tearDown() {
        if (host != null) {
            host.close();
        }
    }

    @Test
    @Order(1)
    void unauthenticatedCallersAreRejectedOverGrpcAndConnect() throws Exception {
        var anonymous = RepositoryAdminServiceGrpc.newBlockingStub(host.channel());
        var req = GetOutboxSummaryRequest.newBuilder().setAccountId(ACCOUNT_A).build();
        assertGrpcCode(() -> anonymous.getOutboxSummary(req), Status.Code.UNAUTHENTICATED);
        assertGrpcCode(
                () -> as("unknown-bearer-token", anonymous).getOutboxSummary(req),
                Status.Code.UNAUTHENTICATED);

        String proc = RepositoryAdminServiceGrpc.getGetOutboxSummaryMethod().getFullMethodName();
        HttpResponse<byte[]> missingAuth = connectPost(host.httpBase(), null, proc, req);
        assertThat(missingAuth.statusCode()).isEqualTo(401);
        assertThat(bodyText(missingAuth)).contains("\"code\":\"unauthenticated\"");

        HttpResponse<byte[]> badAuth = connectPost(host.httpBase(), "unknown-bearer-token", proc, req);
        assertThat(badAuth.statusCode()).isEqualTo(401);
        assertThat(bodyText(badAuth)).contains("\"code\":\"unauthenticated\"");
    }

    @Test
    @Order(2)
    void nonAdministrativeCallersAreDeniedOnEveryAdminRpcOverGrpcAndConnect() throws Exception {
        Map<String, Message> procedures = sampleAdminRequests(ACCOUNT_A, ISSUER_A);
        Map<String, String> expectedReasons = Map.of(
                UNBOUND, RepositoryAdminAuthorizer.UNBOUND_ACCOUNT_MESSAGE,
                READER_A, RepositoryAdminAuthorizer.ADMIN_AUTHORITY_REQUIRED_MESSAGE,
                WRITER_A, RepositoryAdminAuthorizer.ADMIN_AUTHORITY_REQUIRED_MESSAGE,
                M2M_GEN1, RepositoryAdminAuthorizer.WRITER_CREDENTIAL_DENIED_MESSAGE);

        for (var callerEntry : expectedReasons.entrySet()) {
            String token = callerEntry.getKey();
            String expectedMessage = callerEntry.getValue();
            var stub = as(token, RepositoryAdminServiceGrpc.newBlockingStub(host.channel()));
            assertAllAdminRpcsDeniedGrpc(stub, procedures, expectedMessage);

            for (var procEntry : procedures.entrySet()) {
                HttpResponse<byte[]> resp =
                        connectPost(host.httpBase(), token, procEntry.getKey(), procEntry.getValue());
                assertThat(resp.statusCode()).as(procEntry.getKey()).isEqualTo(403);
                assertThat(bodyText(resp))
                        .as(procEntry.getKey())
                        .contains("\"code\":\"permission_denied\"", expectedMessage);
            }
        }
    }

    @Test
    @Order(3)
    void crossAccountAndCrossIssuerBoundariesAreEnforcedOverGrpcAndConnect() throws Exception {
        var operatorAdmin = as(OPERATOR, RepositoryAdminServiceGrpc.newBlockingStub(host.channel()));
        UUID issuerBCred = UUID.fromString("00000000-0000-0000-0000-0000000000b1");
        operatorAdmin.registerWriterCredential(RegisterWriterCredentialRequest.newBuilder()
                .setIssuer(ISSUER_B)
                .setCredentialId(issuerBCred.toString())
                .setPrincipal("issuer-b-writer")
                .build());
        operatorAdmin.installWriterGrant(InstallWriterGrantRequest.newBuilder()
                .setGrant(intakeGrantSpec("grant-in-b", ACCOUNT_B, ISSUER_B, issuerBCred))
                .build());

        var adminA = as(ADMIN_A, RepositoryAdminServiceGrpc.newBlockingStub(host.channel()));
        for (String forbiddenAccount : List.of(ACCOUNT_B, ACCOUNT_C)) {
            assertGrpcCode(() -> adminA.listWriterGrants(
                    ListWriterGrantsRequest.newBuilder().setAccountId(forbiddenAccount).build()),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(() -> adminA.installWriterGrant(InstallWriterGrantRequest.newBuilder()
                    .setGrant(intakeGrantSpec("forbid-g", forbiddenAccount, ISSUER_A, CRED_LOW))
                    .build()), Status.Code.PERMISSION_DENIED);
            assertGrpcCode(() -> adminA.revokeWriterGrant(RevokeWriterGrantRequest.newBuilder()
                    .setAccountId(forbiddenAccount).setGrantId("grant-in-b").build()),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(() -> adminA.listRecentOperationOutcomes(
                    ListRecentOperationOutcomesRequest.newBuilder().setAccountId(forbiddenAccount).build()),
                    Status.Code.PERMISSION_DENIED);
            assertGrpcCode(() -> adminA.getOutboxSummary(
                    GetOutboxSummaryRequest.newBuilder().setAccountId(forbiddenAccount).build()),
                    Status.Code.PERMISSION_DENIED);

            for (var entry : sampleAdminRequests(forbiddenAccount, ISSUER_B).entrySet()) {
                HttpResponse<byte[]> denied =
                        connectPost(host.httpBase(), ADMIN_A, entry.getKey(), entry.getValue());
                assertThat(denied.statusCode()).as(entry.getKey()).isEqualTo(403);
                assertThat(bodyText(denied)).contains("\"code\":\"permission_denied\"");
            }
        }

        ListWriterGrantsResponse bGrants = operatorAdmin.listWriterGrants(
                ListWriterGrantsRequest.newBuilder().setAccountId(ACCOUNT_B).build());
        assertThat(bGrants.getGrantsList())
                .singleElement()
                .satisfies(g -> {
                    assertThat(g.getGrant().getGrantId()).isEqualTo("grant-in-b");
                    assertThat(g.getRevoked()).isFalse();
                });
    }

    @Test
    @Order(4)
    void writerCredentialRegistrationPaginationAndRevocationWorkOverGrpcAndConnect() throws Exception {
        var adminGrpc = as(ADMIN_A, RepositoryAdminServiceGrpc.newBlockingStub(host.channel()));
        RegisterWriterCredentialResponse regLow = adminGrpc.registerWriterCredential(
                RegisterWriterCredentialRequest.newBuilder()
                        .setIssuer(ISSUER_A)
                        .setCredentialId(CRED_LOW.toString())
                        .setPrincipal("m2m-connector")
                        .build());
        assertThat(regLow.getCredential().getGeneration()).isEqualTo(1L);
        assertThat(regLow.getCredential().getRevoked()).isFalse();

        HttpResponse<byte[]> regHighHttp = connectPost(
                host.httpBase(),
                ADMIN_A,
                RepositoryAdminServiceGrpc.getRegisterWriterCredentialMethod().getFullMethodName(),
                RegisterWriterCredentialRequest.newBuilder()
                        .setIssuer(ISSUER_A)
                        .setCredentialId(CRED_HIGH.toString())
                        .setPrincipal("high-bit-writer")
                        .build());
        assertThat(regHighHttp.statusCode()).isEqualTo(200);
        assertThat(RegisterWriterCredentialResponse.parseFrom(regHighHttp.body())
                .getCredential().getCredentialId()).isEqualTo(CRED_HIGH.toString());

        adminGrpc.registerWriterCredential(RegisterWriterCredentialRequest.newBuilder()
                .setIssuer(ISSUER_A)
                .setCredentialId(CRED_MID.toString())
                .setPrincipal("mid-bit-writer")
                .build());

        assertGrpcCode(() -> adminGrpc.registerWriterCredential(
                RegisterWriterCredentialRequest.newBuilder()
                        .setIssuer(ISSUER_A)
                        .setCredentialId(CRED_LOW.toString())
                        .setPrincipal("m2m-connector")
                        .build()), Status.Code.ALREADY_EXISTS);
        HttpResponse<byte[]> dupHttp = connectPost(
                host.httpBase(),
                ADMIN_A,
                RepositoryAdminServiceGrpc.getRegisterWriterCredentialMethod().getFullMethodName(),
                RegisterWriterCredentialRequest.newBuilder()
                        .setIssuer(ISSUER_A)
                        .setCredentialId(CRED_LOW.toString())
                        .setPrincipal("m2m-connector")
                        .build());
        assertThat(dupHttp.statusCode()).isEqualTo(409);

        List<String> listedCredIds = new ArrayList<>();
        String credToken = "";
        do {
            HttpResponse<byte[]> pageResp = connectPost(
                    host.httpBase(),
                    ADMIN_A,
                    RepositoryAdminServiceGrpc.getListWriterCredentialsMethod().getFullMethodName(),
                    ListWriterCredentialsRequest.newBuilder()
                            .setIssuer(ISSUER_A)
                            .setPageSize(2)
                            .setPageToken(credToken)
                            .build());
            assertThat(pageResp.statusCode()).isEqualTo(200);
            ListWriterCredentialsResponse page = ListWriterCredentialsResponse.parseFrom(pageResp.body());
            page.getCredentialsList().forEach(c -> listedCredIds.add(c.getCredentialId()));
            credToken = page.getNextPageToken();
        } while (!credToken.isEmpty());
        assertThat(listedCredIds).containsExactly(
                CRED_LOW.toString(), CRED_MID.toString(), CRED_HIGH.toString());

        RevokeWriterCredentialResponse revokedHigh = adminGrpc.revokeWriterCredential(
                RevokeWriterCredentialRequest.newBuilder()
                        .setIssuer(ISSUER_A)
                        .setCredentialId(CRED_HIGH.toString())
                        .build());
        assertThat(revokedHigh.getCredential().getRevoked()).isTrue();
        assertGrpcCode(() -> adminGrpc.rotateWriterCredential(
                RotateWriterCredentialRequest.newBuilder()
                        .setIssuer(ISSUER_A)
                        .setCredentialId(CRED_HIGH.toString())
                        .build()), Status.Code.FAILED_PRECONDITION);
        assertGrpcCode(() -> adminGrpc.revokeWriterCredential(
                RevokeWriterCredentialRequest.newBuilder()
                        .setIssuer(ISSUER_A)
                        .setCredentialId("00000000-0000-0000-0000-000000000999")
                        .build()), Status.Code.NOT_FOUND);
    }

    @Test
    @Order(5)
    void writerGrantsPaginationRotationAndLiveSaveRevocationWorkEndToEnd() throws Exception {
        var adminGrpc = as(ADMIN_A, RepositoryAdminServiceGrpc.newBlockingStub(host.channel()));
        InstallWriterGrantResponse installedIntake = adminGrpc.installWriterGrant(
                InstallWriterGrantRequest.newBuilder()
                        .setGrant(intakeGrantSpec("grant-1-intake", ACCOUNT_A, ISSUER_A, CRED_LOW))
                        .build());
        assertThat(installedIntake.getGrant().getSnapshotSha256()).hasSize(64);
        assertThat(installedIntake.getGrant().getRevoked()).isFalse();

        WriterGrantSpec stepGrant = WriterGrantSpec.newBuilder()
                .setGrantId("grant-2-step")
                .setAccountId(ACCOUNT_A)
                .setCredential(WriterCredentialRef.newBuilder()
                        .setIssuer(ISSUER_A)
                        .setCredentialId(CRED_MID.toString()))
                .setStep(StepGrantScope.newBuilder().setModuleId("chunker").setNodeId("stage-1"))
                .setAllowCreate(false)
                .addOpaqueTypeUrls("type.googleapis.com/example.StepOpaquePayload")
                .build();
        HttpResponse<byte[]> stepHttp = connectPost(
                host.httpBase(),
                ADMIN_A,
                RepositoryAdminServiceGrpc.getInstallWriterGrantMethod().getFullMethodName(),
                InstallWriterGrantRequest.newBuilder().setGrant(stepGrant).build());
        assertThat(stepHttp.statusCode()).isEqualTo(200);
        assertThat(InstallWriterGrantResponse.parseFrom(stepHttp.body())
                .getGrant().getGrant().getOpaqueTypeUrlsList())
                .containsExactly("type.googleapis.com/example.StepOpaquePayload");

        adminGrpc.installWriterGrant(InstallWriterGrantRequest.newBuilder()
                .setGrant(intakeGrantSpec("grant-3-extra", ACCOUNT_A, ISSUER_A, CRED_MID))
                .build());
        assertGrpcCode(() -> adminGrpc.installWriterGrant(InstallWriterGrantRequest.newBuilder()
                .setGrant(intakeGrantSpec("grant-1-intake", ACCOUNT_A, ISSUER_A, CRED_LOW))
                .build()), Status.Code.ALREADY_EXISTS);

        List<String> allGrantIds = new ArrayList<>();
        String grantToken = "";
        int grantPages = 0;
        do {
            ListWriterGrantsResponse page;
            if (grantPages % 2 == 0) {
                page = adminGrpc.listWriterGrants(ListWriterGrantsRequest.newBuilder()
                        .setAccountId(ACCOUNT_A)
                        .setPageSize(2)
                        .setPageToken(grantToken)
                        .build());
            } else {
                HttpResponse<byte[]> pageHttp = connectPost(
                        host.httpBase(),
                        ADMIN_A,
                        RepositoryAdminServiceGrpc.getListWriterGrantsMethod().getFullMethodName(),
                        ListWriterGrantsRequest.newBuilder()
                                .setAccountId(ACCOUNT_A)
                                .setPageSize(2)
                                .setPageToken(grantToken)
                                .build());
                assertThat(pageHttp.statusCode()).isEqualTo(200);
                page = ListWriterGrantsResponse.parseFrom(pageHttp.body());
            }
            page.getGrantsList().forEach(g -> allGrantIds.add(g.getGrant().getGrantId()));
            grantToken = page.getNextPageToken();
            grantPages++;
        } while (!grantToken.isEmpty());
        assertThat(grantPages).isEqualTo(3);
        assertThat(allGrantIds).hasSize(5).isSorted();
        assertThat(allGrantIds.subList(2, 5))
                .containsExactly("grant-1-intake", "grant-2-step", "grant-3-extra");

        var m2mGen1Docs = as(M2M_GEN1, DocumentServiceGrpc.newBlockingStub(host.channel()));
        var m2mGen2Docs = as(M2M_GEN2, DocumentServiceGrpc.newBlockingStub(host.channel()));
        assertThat(m2mGen1Docs.saveDocument(validCreateRequest(ACCOUNT_A, "m2m-doc-1", "op-m2m-1"))
                .getAccession().getRevision()).isEqualTo(1L);

        HttpResponse<byte[]> rotateHttp = connectPost(
                host.httpBase(),
                ADMIN_A,
                RepositoryAdminServiceGrpc.getRotateWriterCredentialMethod().getFullMethodName(),
                RotateWriterCredentialRequest.newBuilder()
                        .setIssuer(ISSUER_A)
                        .setCredentialId(CRED_LOW.toString())
                        .build());
        assertThat(rotateHttp.statusCode()).isEqualTo(200);
        assertThat(RotateWriterCredentialResponse.parseFrom(rotateHttp.body())
                .getCredential().getGeneration()).isEqualTo(2L);

        assertGrpcCode(
                () -> m2mGen1Docs.saveDocument(validCreateRequest(ACCOUNT_A, "m2m-stale", "op-m2m-stale")),
                Status.Code.PERMISSION_DENIED);
        assertThat(m2mGen2Docs.saveDocument(validCreateRequest(ACCOUNT_A, "m2m-doc-2", "op-m2m-2"))
                .getAccession().getRevision()).isEqualTo(1L);

        HttpResponse<byte[]> revokeGrantHttp = connectPost(
                host.httpBase(),
                ADMIN_A,
                RepositoryAdminServiceGrpc.getRevokeWriterGrantMethod().getFullMethodName(),
                RevokeWriterGrantRequest.newBuilder()
                        .setAccountId(ACCOUNT_A)
                        .setGrantId("grant-1-intake")
                        .build());
        assertThat(revokeGrantHttp.statusCode()).isEqualTo(200);
        assertThat(RevokeWriterGrantResponse.parseFrom(revokeGrantHttp.body())
                .getGrant().getRevoked()).isTrue();
        assertGrpcCode(
                () -> m2mGen2Docs.saveDocument(validCreateRequest(ACCOUNT_A, "m2m-revoked", "op-m2m-rev")),
                Status.Code.PERMISSION_DENIED);
        assertGrpcCode(() -> adminGrpc.revokeWriterGrant(
                RevokeWriterGrantRequest.newBuilder()
                        .setAccountId(ACCOUNT_A)
                        .setGrantId("nonexistent-grant")
                        .build()), Status.Code.NOT_FOUND);
    }

    @Test
    @Order(6)
    void recentOperationOutcomesSupportFilteringSeekPaginationAndInspectorDrillDown() throws Exception {
        var operatorDocs = as(OPERATOR, DocumentServiceGrpc.newBlockingStub(host.channel()));
        SaveDocumentRequest createDoc =
                validCreateRequest(ACCOUNT_OUTCOMES, "outcome-doc-1", "op-out-1-commit");
        operatorDocs.saveDocument(createDoc);

        SaveDocumentRequest unchangedDoc = createDoc.toBuilder()
                .setOperationId("op-out-2-unchanged")
                .setExpected(ExpectedRevision.newBuilder().setRevision(1L))
                .setUnchanged(UnchangedPolicy.UNCHANGED_POLICY_RECORD_OUTCOME)
                .build();
        assertThat(operatorDocs.saveDocument(unchangedDoc).getUnchanged()).isTrue();

        SaveDocumentRequest invalidSchemaValue = validCreateRequest(
                ACCOUNT_OUTCOMES, "outcome-doc-invalid", "op-out-3-validation")
                .toBuilder()
                .setDocument(baseDocument(ACCOUNT_OUTCOMES, "outcome-doc-invalid").toBuilder()
                        .setStructuredData(Any.pack(EmbeddingSetKey.newBuilder()
                                .setSegmentationId("seg-only")
                                .build())))
                .build();
        assertGrpcCode(() -> operatorDocs.saveDocument(invalidSchemaValue), Status.Code.INVALID_ARGUMENT);

        SaveDocumentRequest missingSchema = validCreateRequest(
                ACCOUNT_OUTCOMES, "outcome-doc-unregistered", "op-out-4-schema")
                .toBuilder()
                .setDocument(baseDocument(ACCOUNT_OUTCOMES, "outcome-doc-unregistered").toBuilder()
                        .setStructuredData(Any.newBuilder()
                                .setTypeUrl("type.googleapis.com/example.UnmountedAdminItPayload")
                                .setValue(ByteString.copyFromUtf8("payload"))))
                .build();
        assertGrpcCode(() -> operatorDocs.saveDocument(missingSchema), Status.Code.FAILED_PRECONDITION);

        List<ListedOperationOutcome> allOutcomes = new ArrayList<>();
        String pageToken = "";
        do {
            HttpResponse<byte[]> resp = connectPost(
                    host.httpBase(),
                    ADMIN_A,
                    RepositoryAdminServiceGrpc.getListRecentOperationOutcomesMethod().getFullMethodName(),
                    ListRecentOperationOutcomesRequest.newBuilder()
                            .setAccountId(ACCOUNT_OUTCOMES)
                            .setFilter(OperationOutcomeFilter.OPERATION_OUTCOME_FILTER_ALL)
                            .setPageSize(2)
                            .setPageToken(pageToken)
                            .build());
            assertThat(resp.statusCode()).as(bodyText(resp)).isEqualTo(200);
            ListRecentOperationOutcomesResponse page =
                    ListRecentOperationOutcomesResponse.parseFrom(resp.body());
            allOutcomes.addAll(page.getOutcomesList());
            pageToken = page.getNextPageToken();
        } while (!pageToken.isEmpty());

        assertThat(allOutcomes)
                .extracting(ListedOperationOutcome::getOperationId)
                .containsExactly(
                        "op-out-4-schema",
                        "op-out-3-validation",
                        "op-out-2-unchanged",
                        "op-out-1-commit");

        var adminGrpc = as(ADMIN_A, RepositoryAdminServiceGrpc.newBlockingStub(host.channel()));
        ListRecentOperationOutcomesResponse rejected = adminGrpc.listRecentOperationOutcomes(
                ListRecentOperationOutcomesRequest.newBuilder()
                        .setAccountId(ACCOUNT_OUTCOMES)
                        .setFilter(OperationOutcomeFilter.OPERATION_OUTCOME_FILTER_REJECTED)
                        .build());
        assertThat(rejected.getOutcomesList())
                .extracting(o -> o.getOutcome().getRejection().getReason())
                .containsExactly(
                        RejectionReason.REJECTION_REASON_SCHEMA_MISSING,
                        RejectionReason.REJECTION_REASON_VALIDATION_FAILED);
        assertThat(rejected.getOutcomes(1).getOutcome().getRejection().getViolationsList()).isNotEmpty();
        assertThat(rejected.getOutcomes(0).getTargetCreate()).isTrue();
        assertThat(rejected.getOutcomes(0).getTargetAddress().getDocId())
                .isEqualTo("outcome-doc-unregistered");

        ListRecentOperationOutcomesResponse succeeded = adminGrpc.listRecentOperationOutcomes(
                ListRecentOperationOutcomesRequest.newBuilder()
                        .setAccountId(ACCOUNT_OUTCOMES)
                        .setFilter(OperationOutcomeFilter.OPERATION_OUTCOME_FILTER_SUCCEEDED)
                        .build());
        assertThat(succeeded.getOutcomesList())
                .extracting(o -> o.getOutcome().getResultCase())
                .containsExactly(
                        RecordedOutcome.ResultCase.UNCHANGED,
                        RecordedOutcome.ResultCase.ACCESSION);

        ListedOperationOutcome listedCommit = succeeded.getOutcomes(1);
        HttpResponse<byte[]> drillDown = connectPost(
                host.httpBase(),
                ADMIN_A,
                DocumentServiceGrpc.getGetOperationOutcomeMethod().getFullMethodName(),
                GetOperationOutcomeRequest.newBuilder()
                        .setAccountId(ACCOUNT_OUTCOMES)
                        .setOperationId(listedCommit.getOperationId())
                        .build());
        assertThat(drillDown.statusCode()).as(bodyText(drillDown)).isEqualTo(200);
        assertThat(GetOperationOutcomeResponse.parseFrom(drillDown.body()).getCommitted())
                .isEqualTo(listedCommit.getOutcome());
    }

    @Test
    @Order(7)
    void outboxSummaryTracksPendingEventsAndRelayCompletionOverGrpcAndConnect() throws Exception {
        var adminGrpc = as(ADMIN_A, RepositoryAdminServiceGrpc.newBlockingStub(host.channel()));
        GetOutboxSummaryResponse empty = adminGrpc.getOutboxSummary(
                GetOutboxSummaryRequest.newBuilder().setAccountId(ACCOUNT_OUTBOX).build());
        assertThat(empty.getPendingCount()).isZero();
        assertThat(empty.hasOldestPendingAt()).isFalse();
        assertThat(empty.getRelayLag().getSeconds()).isZero();

        var operatorDocs = as(OPERATOR, DocumentServiceGrpc.newBlockingStub(host.channel()));
        operatorDocs.saveDocument(validCreateRequest(ACCOUNT_OUTBOX, "outbox-doc-1", "op-outbox-1"));
        operatorDocs.saveDocument(validCreateRequest(ACCOUNT_OUTBOX, "outbox-doc-2", "op-outbox-2"));

        HttpResponse<byte[]> pendingHttp = connectPost(
                host.httpBase(),
                ADMIN_A,
                RepositoryAdminServiceGrpc.getGetOutboxSummaryMethod().getFullMethodName(),
                GetOutboxSummaryRequest.newBuilder().setAccountId(ACCOUNT_OUTBOX).build());
        assertThat(pendingHttp.statusCode()).isEqualTo(200);
        GetOutboxSummaryResponse pending = GetOutboxSummaryResponse.parseFrom(pendingHttp.body());
        assertThat(pending.getAccountId()).isEqualTo(ACCOUNT_OUTBOX);
        assertThat(pending.getPendingCount()).isEqualTo(2L);
        assertThat(pending.hasOldestPendingAt()).isTrue();
        assertThat(pending.hasObservedAt()).isTrue();
        assertThat(pending.getRelayLag().getSeconds()).isGreaterThanOrEqualTo(0L);

        var catalog = host.services().v2Composition().catalog();
        List<String> accountEventIds = catalog.pendingEvents(100).stream()
                .filter(ev -> ACCOUNT_OUTBOX.equals(ev.event().getAddress().getAccountId()))
                .map(CatalogRecords.OutboxEvent::eventId)
                .toList();
        assertThat(accountEventIds).hasSize(2);
        assertThat(catalog.markRelayed(accountEventIds)).isEqualTo(2);

        GetOutboxSummaryResponse drained = adminGrpc.getOutboxSummary(
                GetOutboxSummaryRequest.newBuilder().setAccountId(ACCOUNT_OUTBOX).build());
        assertThat(drained.getPendingCount()).isZero();
        assertThat(drained.hasOldestPendingAt()).isFalse();
    }

    @Test
    @Order(8)
    void malformedRequestsTamperedCursorsAndSecretProbesAreRejectedCleanly() throws Exception {
        var adminGrpc = as(ADMIN_A, RepositoryAdminServiceGrpc.newBlockingStub(host.channel()));
        assertGrpcCode(() -> adminGrpc.listWriterGrants(
                ListWriterGrantsRequest.newBuilder().setAccountId(ACCOUNT_A).setPageSize(1001).build()),
                Status.Code.INVALID_ARGUMENT);
        assertGrpcCode(() -> adminGrpc.registerWriterCredential(
                RegisterWriterCredentialRequest.newBuilder()
                        .setIssuer(ISSUER_A)
                        .setCredentialId("not-a-uuid")
                        .setPrincipal("svc")
                        .build()), Status.Code.INVALID_ARGUMENT);
        assertGrpcCode(() -> adminGrpc.installWriterGrant(
                InstallWriterGrantRequest.newBuilder()
                        .setGrant(intakeGrantSpec("bad-intake-opaque", ACCOUNT_A, ISSUER_A, CRED_LOW)
                                .toBuilder()
                                .addOpaqueTypeUrls("type.googleapis.com/example.Disallowed"))
                        .build()), Status.Code.INVALID_ARGUMENT);

        assertGrpcCode(() -> adminGrpc.listWriterGrants(
                ListWriterGrantsRequest.newBuilder()
                        .setAccountId(ACCOUNT_A)
                        .setPageToken("not!valid!base64")
                        .build()), Status.Code.INVALID_ARGUMENT);
        String crossAccountGrantCursor =
                RepositoryAdminSupport.encodeGrantCursor(ACCOUNT_OUTCOMES, "g1");
        assertGrpcCode(() -> adminGrpc.listWriterGrants(
                ListWriterGrantsRequest.newBuilder()
                        .setAccountId(ACCOUNT_A)
                        .setPageToken(crossAccountGrantCursor)
                        .build()), Status.Code.INVALID_ARGUMENT);
        String allFilterCursor = RepositoryAdminSupport.encodeOutcomeCursor(
                ACCOUNT_OUTCOMES,
                OperationOutcomeFilter.OPERATION_OUTCOME_FILTER_ALL_VALUE,
                new CatalogRecords.OutcomeCursor(Instant.parse("2026-04-18T00:00:00Z"), "op-1"));
        HttpResponse<byte[]> mismatchedFilter = connectPost(
                host.httpBase(),
                ADMIN_A,
                RepositoryAdminServiceGrpc.getListRecentOperationOutcomesMethod().getFullMethodName(),
                ListRecentOperationOutcomesRequest.newBuilder()
                        .setAccountId(ACCOUNT_OUTCOMES)
                        .setFilter(OperationOutcomeFilter.OPERATION_OUTCOME_FILTER_REJECTED)
                        .setPageToken(allFilterCursor)
                        .build());
        assertThat(mismatchedFilter.statusCode()).isEqualTo(400);

        List<String> credFields = ListedWriterCredential.getDescriptor().getFields().stream()
                .map(Descriptors.FieldDescriptor::getName)
                .toList();
        assertThat(credFields)
                .containsExactly("issuer", "credential_id", "generation", "principal", "revoked");

        String secretProbe = "super-secret-probe-token-98765";
        RegisterWriterCredentialRequest accidentalBearer = RegisterWriterCredentialRequest.newBuilder()
                .setIssuer(ISSUER_A)
                .setCredentialId(CRED_LOW.toString())
                .setPrincipal("Bearer " + secretProbe)
                .build();
        assertThatThrownBy(() -> adminGrpc.registerWriterCredential(accidentalBearer))
                .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                    assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                    assertThat(failure.getMessage()).doesNotContain(secretProbe);
                });
        HttpResponse<byte[]> connectSecretProbe = connectPost(
                host.httpBase(),
                ADMIN_A,
                RepositoryAdminServiceGrpc.getRegisterWriterCredentialMethod().getFullMethodName(),
                accidentalBearer);
        assertThat(connectSecretProbe.statusCode()).isEqualTo(400);
        assertThat(bodyText(connectSecretProbe)).doesNotContain(secretProbe);
    }
}
