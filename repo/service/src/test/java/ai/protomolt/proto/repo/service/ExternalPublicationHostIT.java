package ai.protomolt.proto.repo.service;

import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.as;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.assertCode;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.assertCursorHidesUnreadableIdentities;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.assertDenied;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.collectPaginatedLinks;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.policyPrincipal;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.saveRequest;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.seedConfirmedLedger;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.seedRetiredLedger;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.seedSourceDocument;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.sourceAddress;
import static ai.protomolt.proto.repo.service.ExternalPublicationTestFixtures.userRule;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.authz.AccessPolicy;
import ai.protomolt.proto.authz.AccessPolicyCallers;
import ai.protomolt.proto.authz.AccountBinding;
import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.authz.AccountBindings;
import ai.protomolt.proto.authz.AclIdentity;
import ai.protomolt.proto.authz.IntakeWriterScope;
import ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver;
import ai.protomolt.proto.http.connect.ConnectGateway;
import ai.protomolt.proto.repo.accession.external.ExternalPublicationSchemas;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.blob.s3.LocalStackTestImages;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.external.v1.ExternalBindingLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.external.v1.GetExternalBindingRequest;
import ai.protomolt.proto.repo.external.v1.GetExternalPublicationLedgerRequest;
import ai.protomolt.proto.repo.external.v1.GetExternalPublicationLedgerResponse;
import ai.protomolt.proto.repo.external.v1.GetExternalPublicationOperationRequest;
import ai.protomolt.proto.repo.external.v1.ListActiveExternalLinksRequest;
import ai.protomolt.proto.repo.external.v1.ListExternalBindingsRequest;
import ai.protomolt.proto.repo.external.v1.ListExternalBindingsResponse;
import ai.protomolt.proto.repo.external.v1.RetireExternalBindingRequest;
import ai.protomolt.proto.repo.external.v1.SaveExternalBindingRequest;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.CreateDriveRequest;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveType;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.Principal;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentsRequest;
import ai.protomolt.proto.repo.v2.StreamedBody;
import ai.protomolt.proto.repo.v2.StreamedPart;
import ai.protomolt.proto.repo.v2.UploadDocumentRequest;
import ai.protomolt.proto.repo.v2.UploadHeader;
import com.google.protobuf.Message;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Booted-host integration tests for {@code ExternalPublicationService} over the Netty TCP
 * listener with production authentication, scoped {@code AccountBindings}, {@code bindingWriters}
 * enforcement, per-document {@code DocumentSecurity} READ ACLs, bounded pagination, and
 * {@code ValidatingServerInterceptor}.
 */
@Testcontainers
class ExternalPublicationHostIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");

    @Container
    static final LocalStackContainer LOCALSTACK =
            LocalStackTestImages.s3Container();

    private static final String OPERATOR = "synthetic-operator-token";
    private static final String ALICE_TOKEN = "synthetic-alice-token";
    private static final String BOB_TOKEN = "synthetic-bob-token";
    private static final String MALLORY_TOKEN = "synthetic-mallory-token";
    private static final String CAROL_TOKEN = "synthetic-carol-token";
    private static final String ACCOUNT_A = "acct-external-a";
    private static final String ACCOUNT_LINKS = "acct-external-links";
    private static final String ACCOUNT_CONNECT = "acct-external-connect";
    private static final String ACCOUNT_B = "acct-external-b";
    private static final String DRIVE = "ext-drive";
    private static final String BINDINGS_DS = "ds-external-bindings";
    private static final String PUBLICATIONS_DS = "ds-external-publications";
    private static final String SOURCE_DS = "ds-sources";
    private static final String ALICE_EMAIL = "alice@example.com";
    private static final String BOB_EMAIL = "bob@example.com";
    static final ExternalPublicationTestFixtures.CountingProfiles PROFILES =
            new ExternalPublicationTestFixtures.CountingProfiles();
    static final AtomicInteger CREDENTIAL_PROBES = new AtomicInteger();

    static RepoServices services;
    static ManagedChannel channel;
    static String httpBase;
    static final HttpClient HTTP = HttpClient.newHttpClient();
    static ExternalPublicationHostConfig hostConfig;
    static AccessPolicy accessPolicy;
    static AccountBindings accountBindings;
    static ProfileCredentialResolver credentialResolver;

    @BeforeAll
    static void boot() {
        RepoServiceConfig config = new RepoServiceConfig(
                0,
                new LedgerConfig(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                        POSTGRES.getPassword()),
                LOCALSTACK.getEndpoint().toString(),
                LOCALSTACK.getRegion(),
                LOCALSTACK.getAccessKey(),
                LOCALSTACK.getSecretKey(),
                "it-external",
                0,
                null, null, 0, 0L);
        hostConfig = new ExternalPublicationHostConfig(
                DRIVE,
                BINDINGS_DS,
                PUBLICATIONS_DS,
                Set.of(Principal.newBuilder()
                        .setIdentityType("user")
                        .setIdentity(ALICE_EMAIL)
                        .build()),
                "unsigned");
        credentialResolver = (profile, endpoint) -> {
            CREDENTIAL_PROBES.incrementAndGet();
            Metadata headers = new Metadata();
            headers.put(
                    Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER),
                    "Bearer test-provider-credential");
            return headers;
        };
        accessPolicy = AccessPolicy.newBuilder()
                .addPrincipals(policyPrincipal("alice", ALICE_TOKEN))
                .addPrincipals(policyPrincipal("bob", BOB_TOKEN))
                .addPrincipals(policyPrincipal("mallory", MALLORY_TOKEN))
                .addPrincipals(policyPrincipal("carol", CAROL_TOKEN))
                .build();
        accountBindings = AccountBindings.newBuilder()
                .addBindings(AccountBinding.newBuilder()
                        .setPrincipal("alice")
                        .addAccountIds(ACCOUNT_A)
                        .addAccountIds(ACCOUNT_LINKS)
                        .addAccountIds(ACCOUNT_CONNECT)
                        .addAclIdentities(AclIdentity.newBuilder()
                                .setIdentityType("user")
                                .setIdentity(ALICE_EMAIL))
                        .addIntakeWriters(IntakeWriterScope.newBuilder()
                                .setAccountId(ACCOUNT_A)
                                .setDatasourceId(BINDINGS_DS)
                                .setAllowCreate(true))
                        .addIntakeWriters(IntakeWriterScope.newBuilder()
                                .setAccountId(ACCOUNT_LINKS)
                                .setDatasourceId(BINDINGS_DS)
                                .setAllowCreate(true))
                        .addIntakeWriters(IntakeWriterScope.newBuilder()
                                .setAccountId(ACCOUNT_CONNECT)
                                .setDatasourceId(BINDINGS_DS)
                                .setAllowCreate(true)))
                // bob is in ACCOUNT_A and ACCOUNT_LINKS and even holds an intake grant on
                // BINDINGS_DS, but is NOT in hostConfig.bindingWriters().
                .addBindings(AccountBinding.newBuilder()
                        .setPrincipal("bob")
                        .addAccountIds(ACCOUNT_A)
                        .addAccountIds(ACCOUNT_LINKS)
                        .addAccountIds(ACCOUNT_CONNECT)
                        .addAclIdentities(AclIdentity.newBuilder()
                                .setIdentityType("user")
                                .setIdentity(BOB_EMAIL))
                        .addIntakeWriters(IntakeWriterScope.newBuilder()
                                .setAccountId(ACCOUNT_A)
                                .setDatasourceId(BINDINGS_DS)
                                .setAllowCreate(true))
                        .addIntakeWriters(IntakeWriterScope.newBuilder()
                                .setAccountId(ACCOUNT_LINKS)
                                .setDatasourceId(BINDINGS_DS)
                                .setAllowCreate(true)))
                .addBindings(AccountBinding.newBuilder()
                        .setPrincipal("mallory")
                        .addAccountIds(ACCOUNT_B))
                .build();
        services = RepoServices.buildWithExternalPublications(
                        config, hostConfig, PROFILES, credentialResolver, null)
                .withAccountBindings(AccountBindingResolver.of(accountBindings));
        var callers = new AccessPolicyCallers(accessPolicy);
        int port = services.startNetty(0, OPERATOR, callers).getPort();
        UploadHttpServer http = services.startHttp(
                0,
                OPERATOR,
                RepositoryConsole.notConfigured(),
                Map.of(),
                RepoServices.requestCallers(OPERATOR, callers, Optional.empty()));
        httpBase = "http://127.0.0.1:" + http.port();
        channel = NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();

        var operatorDrives = as(OPERATOR, DriveServiceGrpc.newBlockingStub(channel));
        for (String account : List.of(ACCOUNT_A, ACCOUNT_LINKS, ACCOUNT_CONNECT, ACCOUNT_B)) {
            operatorDrives.createDrive(CreateDriveRequest.newBuilder()
                    .setName(DRIVE)
                    .setAccountId(account)
                    .setDriveType(DriveType.DRIVE_TYPE_CUSTOM)
                    .build());
        }
    }

    @AfterAll
    static void tearDown() {
        if (channel != null) {
            channel.shutdownNow();
        }
        if (services != null) {
            services.close();
        }
    }

    @Test
    void publicDocumentMutationsCannotOccupyReservedGraphs() throws Exception {
        var bob = as(BOB_TOKEN, DocumentServiceGrpc.newBlockingStub(channel));
        var operator = as(OPERATOR, DocumentServiceGrpc.newBlockingStub(channel));
        var streams = as(BOB_TOKEN, DocumentServiceGrpc.newBlockingV2Stub(channel))
                .withDeadlineAfter(15, java.util.concurrent.TimeUnit.SECONDS);
        var security = DocumentSecurity.newBuilder()
                .addPermissions(userRule(BOB_EMAIL, Access.ACCESS_READ))
                .addPermissions(userRule(BOB_EMAIL, Access.ACCESS_WRITE)).build();
        seedSourceDocument(bob, DRIVE, BINDINGS_DS, sourceAddress(ACCOUNT_A, "ordinary"), security);
        for (String graph : List.of("external-bindings:", "external-publications:")) {
            var target = sourceAddress(ACCOUNT_A, "reserved").toBuilder()
                    .setGraphId(graph + ACCOUNT_A).build();
            var save = ExternalPublicationTestFixtures.sourceSave(
                    DRIVE, BINDINGS_DS, target, security);
            String denied = "Reserved external records require the external publication service";
            assertDenied(() -> bob.saveDocument(save), denied);
            assertDenied(() -> bob.deleteDocument(DeleteDocumentRequest.newBuilder()
                    .setAddress(target).setOperationId("delete-reserved")
                    .setExpected(ExpectedRevision.newBuilder().setRevision(1)).build()), denied);
            assertDenied(() -> bob.purgeDocument(PurgeDocumentRequest.newBuilder()
                    .setAddress(target).setPurgeId("purge-reserved").setReason("test").build()), denied);
            assertDenied(() -> operator.saveDocument(save), denied);

            var batch = streams.saveDocuments();
            batch.write(SaveDocumentsRequest.newBuilder().setRequestId("one").setSave(save).build());
            batch.halfClose();
            assertThat(batch.read().getError().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED.value());
            assertThat(batch.read()).isNull();

            var upload = streams.uploadDocument();
            upload.write(UploadDocumentRequest.newBuilder().setHeader(UploadHeader.newBuilder()
                    .setSave(save).setEncodedPart(StreamedPart.newBuilder().setSelector(save.getWrites(0).getSelector()))
                    .setStreamed(StreamedBody.getDefaultInstance())).build());
            upload.halfClose();
            assertThatThrownBy(upload::read).satisfies(failure ->
                    assertThat(Status.fromThrowable(failure).getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));
        }
    }

    @Test
    void v2CompositionResolverIncludesExternalPublicationSchemas() {
        var resolver = services.v2Composition().resolver();
        var root = ai.protomolt.proto.repo.v1.DocumentSchemaRootLocator.getDefaultInstance();
        assertThat(resolver.select(new DocumentSchemaAdmission.Selection(
                0, root, ExternalPublicationSchemas.EXTERNAL_SYSTEM_BINDING_TYPE_URL,
                List.of(), "0".repeat(64), 0L))).isNotNull();
        assertThat(resolver.select(new DocumentSchemaAdmission.Selection(
                1, root, ExternalPublicationSchemas.EXTERNAL_PUBLICATION_LEDGER_TYPE_URL,
                List.of(), "0".repeat(64), 0L))).isNotNull();
    }

    @Test
    void unauthenticatedUnboundAndCrossAccountCallersAreRefusedWithHouseMessages() {
        var unauthenticated = ExternalPublicationServiceGrpc.newBlockingStub(channel);
        assertCode(() -> unauthenticated.listExternalBindings(
                ListExternalBindingsRequest.newBuilder().setAccountId(ACCOUNT_A).build()),
                Status.Code.UNAUTHENTICATED);
        assertCode(() -> as("unknown-token", unauthenticated).listExternalBindings(
                ListExternalBindingsRequest.newBuilder().setAccountId(ACCOUNT_A).build()),
                Status.Code.UNAUTHENTICATED);

        var carol = as(CAROL_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(channel));
        assertDenied(() -> carol.saveExternalBinding(saveRequest(ACCOUNT_A, "b-carol", "op-c", "ns")),
                "The caller is bound to no account");
        assertDenied(() -> carol.listExternalBindings(
                ListExternalBindingsRequest.newBuilder().setAccountId(ACCOUNT_A).build()),
                "The caller is bound to no account");
        assertDenied(() -> carol.getExternalPublicationLedger(
                GetExternalPublicationLedgerRequest.newBuilder()
                        .setSource(sourceAddress(ACCOUNT_A, "doc-1"))
                        .setBindingId("rust-search")
                        .build()),
                "The caller is bound to no account");

        var mallory = as(MALLORY_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(channel));
        String wrongAccount = "The caller is not bound to account '" + ACCOUNT_A + "'";
        assertDenied(() -> mallory.saveExternalBinding(saveRequest(ACCOUNT_A, "b-mal", "op-m", "ns")),
                wrongAccount);
        assertDenied(() -> mallory.getExternalBinding(GetExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT_A).setBindingId("rust-search").build()), wrongAccount);
        assertDenied(() -> mallory.listExternalBindings(
                ListExternalBindingsRequest.newBuilder().setAccountId(ACCOUNT_A).build()), wrongAccount);
        assertDenied(() -> mallory.getExternalPublicationLedger(
                GetExternalPublicationLedgerRequest.newBuilder()
                        .setSource(sourceAddress(ACCOUNT_A, "doc-1"))
                        .setBindingId("rust-search")
                        .build()), wrongAccount);
        assertDenied(() -> mallory.getExternalPublicationOperation(
                GetExternalPublicationOperationRequest.newBuilder()
                        .setSource(sourceAddress(ACCOUNT_A, "doc-1"))
                        .setBindingId("rust-search")
                        .setOperationId("op-1")
                        .build()), wrongAccount);
        assertDenied(() -> mallory.listActiveExternalLinks(
                ListActiveExternalLinksRequest.newBuilder()
                        .setAccountId(ACCOUNT_A)
                        .setBindingId("rust-search")
                        .build()), wrongAccount);
    }

    @Test
    void scopedBindingWriterSavesRotatesPaginatesAndRetiresWhileNonWriterCannotProbeOrWrite() {
        var alice = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(channel));
        var bob = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(channel));

        PROFILES.lookups.set(0);
        CREDENTIAL_PROBES.set(0);
        assertDenied(() -> bob.saveExternalBinding(
                saveRequest(ACCOUNT_A, "binding-alpha", "op-bob-rev1", "ns-bob")),
                "The caller is not authorized to modify external bindings");
        assertThat(PROFILES.lookups.get()).isZero();
        assertThat(CREDENTIAL_PROBES.get()).isZero();
        assertCode(() -> bob.getExternalBinding(GetExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT_A).setBindingId("binding-alpha").build()),
                Status.Code.NOT_FOUND);

        var saved = alice.saveExternalBinding(
                saveRequest(ACCOUNT_A, "binding-alpha", "op-alice-1", "ns-alpha"));
        assertThat(saved.getBinding().getBindingRevision()).isEqualTo(1L);
        assertThat(saved.getBinding().getLifecycle())
                .isEqualTo(ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_ACTIVE);
        assertThat(saved.getBinding().getEndpointSummary().getHost()).isEqualTo("search.example.com");
        assertThat(saved.getBinding().getEndpointSummary().getPort()).isEqualTo(443);
        assertThat(PROFILES.lookups.get()).isPositive();
        assertThat(CREDENTIAL_PROBES.get()).isPositive();

        var rotated = alice.saveExternalBinding(
                saveRequest(ACCOUNT_A, "binding-alpha", "op-alice-2", "ns-beta"));
        assertThat(rotated.getBinding().getBindingRevision()).isEqualTo(2L);
        assertThat(rotated.getBinding().getNamespace()).isEqualTo("ns-beta");

        alice.saveExternalBinding(saveRequest(ACCOUNT_A, "binding-bravo", "op-alice-b", "ns-b"));
        alice.saveExternalBinding(saveRequest(ACCOUNT_A, "binding-charlie", "op-alice-c", "ns-c"));

        assertThat(bob.getExternalBinding(GetExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT_A).setBindingId("binding-alpha").build())
                .getBinding().getBindingRevision()).isEqualTo(2L);
        assertThat(bob.getExternalBinding(GetExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT_A).setBindingId("binding-alpha").setBindingRevision(1L).build())
                .getBinding().getNamespace()).isEqualTo("ns-alpha");

        var firstPage = bob.listExternalBindings(ListExternalBindingsRequest.newBuilder()
                .setAccountId(ACCOUNT_A).setPageSize(2).build());
        assertThat(firstPage.getBindingsList()).hasSize(2);
        assertThat(firstPage.getNextPageToken()).isNotEmpty();
        var secondPage = bob.listExternalBindings(ListExternalBindingsRequest.newBuilder()
                .setAccountId(ACCOUNT_A).setPageSize(2)
                .setPageToken(firstPage.getNextPageToken()).build());
        assertThat(secondPage.getBindingsList()).hasSize(1);
        assertThat(secondPage.getNextPageToken()).isEmpty();
        List<String> allBindingIds = new ArrayList<>();
        firstPage.getBindingsList().forEach(b -> allBindingIds.add(b.getBindingId()));
        secondPage.getBindingsList().forEach(b -> allBindingIds.add(b.getBindingId()));
        assertThat(allBindingIds).containsExactly("binding-alpha", "binding-bravo", "binding-charlie");

        assertCode(() -> bob.listExternalBindings(ListExternalBindingsRequest.newBuilder()
                .setAccountId(ACCOUNT_A).setPageToken("not-a-valid-token").build()),
                Status.Code.INVALID_ARGUMENT);

        PROFILES.lookups.set(0);
        CREDENTIAL_PROBES.set(0);
        assertDenied(() -> bob.saveExternalBinding(
                saveRequest(ACCOUNT_A, "binding-alpha", "op-bob-rot", "ns-bob")),
                "The caller is not authorized to modify external bindings");
        assertDenied(() -> bob.retireExternalBinding(RetireExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT_A)
                .setOperationId("op-bob-retire")
                .setBindingId("binding-alpha")
                .setReason("unauthorized")
                .build()),
                "The caller is not authorized to modify external bindings");
        assertThat(PROFILES.lookups.get()).isZero();
        assertThat(CREDENTIAL_PROBES.get()).isZero();

        var retired = alice.retireExternalBinding(RetireExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT_A)
                .setOperationId("op-alice-retire")
                .setBindingId("binding-alpha")
                .setReason("provider decommissioned")
                .build());
        assertThat(retired.getBinding().getLifecycle())
                .isEqualTo(ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_RETIRED);
        assertThat(retired.getBinding().getBindingRevision()).isEqualTo(3L);
    }

    @Test
    void bindingCursorRoundTripsForMultibyteAccount() {
        String account = "界".repeat(128);
        var drives = as(OPERATOR, DriveServiceGrpc.newBlockingStub(channel));
        drives.createDrive(CreateDriveRequest.newBuilder()
                .setName(DRIVE).setAccountId(account).setDriveType(DriveType.DRIVE_TYPE_CUSTOM).build());
        var bindings = as(OPERATOR, ExternalPublicationServiceGrpc.newBlockingStub(channel));
        bindings.saveExternalBinding(saveRequest(account, "alpha", "op-long-a", "ns"));
        bindings.saveExternalBinding(saveRequest(account, "bravo", "op-long-b", "ns"));

        var request = ListExternalBindingsRequest.newBuilder().setAccountId(account).setPageSize(1);
        var first = bindings.listExternalBindings(request.build());
        assertThat(first.getBindingsList()).extracting(ExternalSystemBinding::getBindingId)
                .containsExactly("alpha");
        assertThat(first.getNextPageToken()).isNotEmpty();
        var second = bindings.listExternalBindings(request.setPageToken(first.getNextPageToken()).build());
        assertThat(second.getBindingsList()).extracting(ExternalSystemBinding::getBindingId)
                .containsExactly("bravo");
        assertThat(second.getNextPageToken()).isEmpty();
    }

    @Test
    void ledgerOperationAndActiveLinkReadsEnforcePerDocumentReadAclAndBoundedCursorPagination() {
        var alice = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(channel));
        var bob = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(channel));
        var operatorDocs = as(OPERATOR, DocumentServiceGrpc.newBlockingStub(channel));

        ExternalSystemBinding snapshot = alice.saveExternalBinding(
                saveRequest(ACCOUNT_LINKS, "links-binding", "op-links-bind", "ns-links"))
                .getBinding();

        NodeAddress sharedOne = sourceAddress(ACCOUNT_LINKS, "doc-1-shared");
        NodeAddress alicePrivate = sourceAddress(ACCOUNT_LINKS, "doc-2-private");
        NodeAddress sharedTwo = sourceAddress(ACCOUNT_LINKS, "doc-3-shared");

        DocumentSecurity bothRead = bothReadSecurity();
        DocumentSecurity aliceOnly = aliceOnlySecurity();

        seedSourceDocument(operatorDocs, DRIVE, SOURCE_DS, sharedOne, bothRead);
        seedSourceDocument(operatorDocs, DRIVE, SOURCE_DS, alicePrivate, aliceOnly);
        seedSourceDocument(operatorDocs, DRIVE, SOURCE_DS, sharedTwo, bothRead);

        var ledgerDocs = privateLedgerDocuments();

        // Seed alicePrivate's ledger with bothRead on the ledger itself while the live source
        // document restricts READ to Alice, proving live source ACL checks run as the caller.
        seedConfirmedLedger(ledgerDocs, DRIVE, PUBLICATIONS_DS, sharedOne, snapshot, "op-pub-1", bothRead);
        seedConfirmedLedger(ledgerDocs, DRIVE, PUBLICATIONS_DS, alicePrivate, snapshot, "op-pub-priv", bothRead);
        seedConfirmedLedger(ledgerDocs, DRIVE, PUBLICATIONS_DS, sharedTwo, snapshot, "op-pub-3", bothRead);

        var aliceLedger = alice.getExternalPublicationLedger(
                GetExternalPublicationLedgerRequest.newBuilder()
                        .setSource(alicePrivate)
                        .setBindingId("links-binding")
                        .build());
        assertThat(aliceLedger.hasCurrentLink()).isTrue();
        assertThat(aliceLedger.getCurrentLink().getSourceAddress()).isEqualTo(alicePrivate);
        assertThat(alice.getExternalPublicationOperation(
                GetExternalPublicationOperationRequest.newBuilder()
                        .setSource(alicePrivate)
                        .setBindingId("links-binding")
                        .setOperationId("op-pub-priv")
                        .build()).getOperation().getOperationId()).isEqualTo("op-pub-priv");

        assertCode(() -> bob.getExternalPublicationLedger(
                GetExternalPublicationLedgerRequest.newBuilder()
                        .setSource(alicePrivate)
                        .setBindingId("links-binding")
                        .build()),
                Status.Code.PERMISSION_DENIED);
        assertCode(() -> bob.getExternalPublicationOperation(
                GetExternalPublicationOperationRequest.newBuilder()
                        .setSource(alicePrivate)
                        .setBindingId("links-binding")
                        .setOperationId("op-pub-priv")
                        .build()),
                Status.Code.PERMISSION_DENIED);

        assertThat(collectPaginatedLinks(alice, ACCOUNT_LINKS, "links-binding", 1))
                .containsExactlyInAnyOrder(sharedOne, alicePrivate, sharedTwo);
        assertThat(collectPaginatedLinks(bob, ACCOUNT_LINKS, "links-binding", 1))
                .containsExactlyInAnyOrder(sharedOne, sharedTwo);

        var firstBobPage = bob.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                .setAccountId(ACCOUNT_LINKS).setBindingId("links-binding").setPageSize(1).build());
        assertCode(() -> bob.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                .setAccountId(ACCOUNT_LINKS)
                .setBindingId("other-binding")
                .setPageSize(1)
                .setPageToken(firstBobPage.getNextPageToken())
                .build()), Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void validatingServerInterceptorRejectsInvalidRequestsBeforeServiceExecution() {
        var alice = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(channel));
        SaveExternalBindingRequest valid = saveRequest(ACCOUNT_A, "valid-id", "op-v", "ns-v");
        assertCode(() -> alice.saveExternalBinding(
                valid.toBuilder().putLabels("../invalid-key", "v").build()),
                Status.Code.INVALID_ARGUMENT);
        assertCode(() -> alice.saveExternalBinding(
                valid.toBuilder().setNamespace("   ").build()),
                Status.Code.INVALID_ARGUMENT);
        assertCode(() -> alice.saveExternalBinding(
                valid.toBuilder().clearServiceEndpointId().build()),
                Status.Code.INVALID_ARGUMENT);
        assertCode(() -> alice.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                .setAccountId(ACCOUNT_A).setBindingId("links-binding").setPageSize(201).build()),
                Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void connectGatewayExposesOnlyConsoleExternalPublicationReadRpcsAndEnforcesCallerAcls() throws Exception {
        var aliceGrpc = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(channel));
        var operatorDocs = as(OPERATOR, DocumentServiceGrpc.newBlockingStub(channel));
        ExternalSystemBinding binding = aliceGrpc.saveExternalBinding(
                saveRequest(ACCOUNT_CONNECT, "connect-ext-binding", "op-connect-ext-b", "ns-connect"))
                .getBinding();
        NodeAddress sharedDoc = sourceAddress(ACCOUNT_CONNECT, "connect-doc-shared");
        NodeAddress privateDoc = sourceAddress(ACCOUNT_CONNECT, "connect-doc-private");
        DocumentSecurity bothRead = DocumentSecurity.newBuilder()
                .addPermissions(userRule(ALICE_EMAIL, Access.ACCESS_READ))
                .addPermissions(userRule(ALICE_EMAIL, Access.ACCESS_WRITE))
                .addPermissions(userRule(BOB_EMAIL, Access.ACCESS_READ))
                .build();
        DocumentSecurity aliceOnly = DocumentSecurity.newBuilder()
                .addPermissions(userRule(ALICE_EMAIL, Access.ACCESS_READ))
                .addPermissions(userRule(ALICE_EMAIL, Access.ACCESS_WRITE))
                .build();
        seedSourceDocument(operatorDocs, DRIVE, SOURCE_DS, sharedDoc, bothRead);
        seedSourceDocument(operatorDocs, DRIVE, SOURCE_DS, privateDoc, aliceOnly);
        var documents = services.services().stream().map(io.grpc.BindableService::bindService)
                .filter(service -> service.getServiceDescriptor().getName().equals(DocumentServiceGrpc.SERVICE_NAME))
                .findFirst().orElseThrow();
        var ledgerDocs = DocumentServiceGrpc.newBlockingStub(services.privateDocumentChannel(
                io.grpc.ServerInterceptors.intercept(documents,
                        new ai.protomolt.proto.repo.accession.ExternalRecordAuthority())));
        seedConfirmedLedger(ledgerDocs, DRIVE, PUBLICATIONS_DS, sharedDoc, binding, "op-c-shared", bothRead);
        seedConfirmedLedger(ledgerDocs, DRIVE, PUBLICATIONS_DS, privateDoc, binding, "op-c-priv", bothRead);

        String listBindingsProc = ExternalPublicationServiceGrpc.getListExternalBindingsMethod().getFullMethodName();
        String getLedgerProc = ExternalPublicationServiceGrpc.getGetExternalPublicationLedgerMethod().getFullMethodName();

        HttpResponse<byte[]> listed = connectUnary(BOB_TOKEN, listBindingsProc,
                ListExternalBindingsRequest.newBuilder().setAccountId(ACCOUNT_CONNECT).setPageSize(50).build());
        assertThat(listed.statusCode()).isEqualTo(200);
        assertThat(ListExternalBindingsResponse.parseFrom(listed.body()).getBindingsList())
                .extracting(ExternalSystemBinding::getBindingId)
                .contains("connect-ext-binding");

        HttpResponse<byte[]> sharedLedger = connectUnary(BOB_TOKEN, getLedgerProc,
                GetExternalPublicationLedgerRequest.newBuilder()
                        .setSource(sharedDoc).setBindingId("connect-ext-binding").build());
        assertThat(sharedLedger.statusCode()).isEqualTo(200);
        assertThat(GetExternalPublicationLedgerResponse.parseFrom(sharedLedger.body())
                .getCurrentLink().getExternalObjectId()).isEqualTo("ext:connect-doc-shared");

        HttpResponse<byte[]> deniedLedger = connectUnary(BOB_TOKEN, getLedgerProc,
                GetExternalPublicationLedgerRequest.newBuilder()
                        .setSource(privateDoc).setBindingId("connect-ext-binding").build());
        assertThat(deniedLedger.statusCode()).isEqualTo(403);
        assertThat(new String(deniedLedger.body(), StandardCharsets.UTF_8))
                .contains("\"code\":\"permission_denied\"");

        HttpResponse<byte[]> unboundCaller = connectUnary(CAROL_TOKEN, listBindingsProc,
                ListExternalBindingsRequest.newBuilder().setAccountId(ACCOUNT_CONNECT).build());
        assertThat(unboundCaller.statusCode()).isEqualTo(403);
        assertThat(new String(unboundCaller.body(), StandardCharsets.UTF_8))
                .contains("bound to no account");

        // Derive the unexposed set from the service descriptor so an RPC added later is
        // covered without editing this list; pin the mutators so the set is never vacuous.
        List<String> unexposedProcedures = ExternalPublicationServiceGrpc.getServiceDescriptor().getMethods()
                .stream()
                .map(io.grpc.MethodDescriptor::getFullMethodName)
                .filter(procedure -> !ConsoleProcedures.ALL.contains(procedure))
                .sorted()
                .toList();
        assertThat(unexposedProcedures).contains(
                ExternalPublicationServiceGrpc.getSaveExternalBindingMethod().getFullMethodName(),
                ExternalPublicationServiceGrpc.getRetireExternalBindingMethod().getFullMethodName(),
                ExternalPublicationServiceGrpc.getPublishExternalDocumentMethod().getFullMethodName(),
                ExternalPublicationServiceGrpc.getDeleteExternalPublicationMethod().getFullMethodName(),
                ExternalPublicationServiceGrpc.getReconcileExternalPublicationMethod().getFullMethodName());
        assertThat(unexposedProcedures).doesNotContain(listBindingsProc, getLedgerProc);
        for (String unexposed : unexposedProcedures) {
            HttpResponse<byte[]> refused = connectUnary(OPERATOR, unexposed,
                    ListExternalBindingsRequest.getDefaultInstance());
            assertThat(refused.statusCode()).as(unexposed).isEqualTo(404);
            assertThat(new String(refused.body(), StandardCharsets.UTF_8))
                    .contains("\"code\":\"unimplemented\"", unexposed);
        }
    }

    private static HttpResponse<byte[]> connectUnary(
            String credential, String procedure, Message request) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(
                        URI.create(httpBase + ConnectGateway.PATH + "/" + procedure))
                .header("Content-Type", ConnectGateway.UNARY_CONTENT_TYPE)
                .header("Connect-Protocol-Version", "1")
                .POST(HttpRequest.BodyPublishers.ofByteArray(request.toByteArray()));
        if (credential != null) {
            builder.header("Authorization", "Bearer " + credential);
        }
        return HTTP.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    @Test
    void sparseRetiredLedgersBoundBackendCallsPerPageAndTraverseCompletely() throws Exception {
        var alice = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(channel));
        var operatorDocs = as(OPERATOR, DocumentServiceGrpc.newBlockingStub(channel));
        var ledgerDocs = privateLedgerDocuments();
        DocumentSecurity bothRead = bothReadSecurity();
        ExternalSystemBinding sparseBinding = alice.saveExternalBinding(
                saveRequest(ACCOUNT_LINKS, "sparse-binding", "op-sparse-bind", "ns-sparse"))
                .getBinding();
        List<NodeAddress> expectedActive = new ArrayList<>();
        for (int i = 0; i < 160; i++) {
            NodeAddress src = sourceAddress(ACCOUNT_LINKS, String.format("sparse-src-%04d", i));
            if (i == 75 || i == 159) {
                seedSourceDocument(operatorDocs, DRIVE, SOURCE_DS, src, bothRead);
                seedConfirmedLedger(ledgerDocs, DRIVE, PUBLICATIONS_DS, src, sparseBinding,
                        "op-sparse-act-" + i, bothRead);
                expectedActive.add(src);
            } else {
                seedRetiredLedger(ledgerDocs, DRIVE, PUBLICATIONS_DS, src, sparseBinding,
                        "op-sparse-ret-" + i, bothRead);
            }
        }
        try (var surface = instrumentedSurface()) {
            var bob = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(surface.channel));
            List<NodeAddress> found = new ArrayList<>();
            String token = "";
            int pages = 0;
            int emptyPages = 0;
            int totalGets = 0;
            do {
                surface.counter.reset();
                var page = bob.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                        .setAccountId(ACCOUNT_LINKS).setBindingId("sparse-binding")
                        .setPageSize(1).setPageToken(token).build());
                pages++;
                totalGets += surface.counter.getDocument.get();
                assertThat(surface.counter.listDocuments.get()).isEqualTo(1);
                assertThat(surface.counter.getDocument.get()).isLessThanOrEqualTo(64);
                assertThat(surface.counter.listRevisions.get()).isLessThanOrEqualTo(1);
                if (page.getLinksCount() == 0 && !page.getNextPageToken().isEmpty()) {
                    emptyPages++;
                }
                page.getLinksList().forEach(l -> found.add(l.getSourceAddress()));
                token = page.getNextPageToken();
            } while (!token.isEmpty());
            assertThat(emptyPages).isPositive();
            assertThat(pages).isGreaterThanOrEqualTo(3);
            assertThat(totalGets).isEqualTo(160);
            assertThat(found).containsExactlyInAnyOrderElementsOf(expectedActive);
        }
    }

    @Test
    void unreadableActiveLedgersBoundBackendCallsSealCursorsAndEnforceScope() throws Exception {
        var alice = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(channel));
        var operatorDocs = as(OPERATOR, DocumentServiceGrpc.newBlockingStub(channel));
        var ledgerDocs = privateLedgerDocuments();
        DocumentSecurity bothRead = bothReadSecurity();
        DocumentSecurity aliceOnly = aliceOnlySecurity();
        ExternalSystemBinding binding = alice.saveExternalBinding(
                saveRequest(ACCOUNT_LINKS, "unreadable-binding", "op-unread-bind", "ns-unread"))
                .getBinding();
        List<NodeAddress> unreadableSources = new ArrayList<>();
        for (int i = 0; i < 150; i++) {
            NodeAddress secret = sourceAddress(
                    ACCOUNT_LINKS, String.format("classified-secret-src-%04d", i));
            unreadableSources.add(secret);
            seedSourceDocument(operatorDocs, DRIVE, SOURCE_DS, secret, aliceOnly);
            seedConfirmedLedger(ledgerDocs, DRIVE, PUBLICATIONS_DS, secret, binding,
                    "op-unread-" + i, bothRead);
        }
        try (var surface = instrumentedSurface()) {
            var bob = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(surface.channel));
            var instrumentedAlice = as(ALICE_TOKEN,
                    ExternalPublicationServiceGrpc.newBlockingStub(surface.channel));
            String token = "";
            int pages = 0;
            int totalGets = 0;
            int totalRevs = 0;
            String sampleCursor = null;
            do {
                surface.counter.reset();
                var page = bob.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                        .setAccountId(ACCOUNT_LINKS).setBindingId("unreadable-binding")
                        .setPageSize(1).setPageToken(token).build());
                pages++;
                totalGets += surface.counter.getDocument.get();
                totalRevs += surface.counter.listRevisions.get();
                assertThat(page.getLinksList()).isEmpty();
                assertThat(surface.counter.listDocuments.get()).isEqualTo(1);
                assertThat(surface.counter.getDocument.get()).isLessThanOrEqualTo(64);
                assertThat(surface.counter.listRevisions.get()).isLessThanOrEqualTo(64);
                token = page.getNextPageToken();
                if (!token.isEmpty()) {
                    sampleCursor = token;
                    assertCursorHidesUnreadableIdentities(token, unreadableSources);
                }
            } while (!token.isEmpty());
            assertThat(pages).isEqualTo(3);
            assertThat(totalGets).isEqualTo(150);
            assertThat(totalRevs).isEqualTo(150);
            String replay = sampleCursor;
            assertCode(() -> bob.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                    .setAccountId(ACCOUNT_LINKS).setBindingId("links-binding")
                    .setPageSize(1).setPageToken(replay).build()), Status.Code.INVALID_ARGUMENT);
            assertCode(() -> bob.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                    .setAccountId(ACCOUNT_A).setBindingId("unreadable-binding")
                    .setPageSize(1).setPageToken(replay).build()), Status.Code.INVALID_ARGUMENT);
            assertCode(() -> bob.listExternalBindings(ListExternalBindingsRequest.newBuilder()
                    .setAccountId(ACCOUNT_LINKS).setPageSize(1)
                    .setPageToken(replay).build()), Status.Code.INVALID_ARGUMENT);
            assertThat(collectPaginatedLinks(
                    instrumentedAlice, ACCOUNT_LINKS, "unreadable-binding", 50))
                    .containsExactlyInAnyOrderElementsOf(unreadableSources);
        }

        // Cross-replica pagination: a second host instance sharing PROTOMOLT_EXTERNAL_CURSOR_KEY
        // resumes tokens minted by the first instance, while a rotated key fails with a distinct
        // INVALID_ARGUMENT message instructing the client to restart from an empty page_token.
        String sharedHexKey = "ab".repeat(32);
        var replicaAConfig = hostConfig.withCursorKey(
                ExternalPublicationHostConfig.parseCursorKey(sharedHexKey));
        var replicaBConfig = hostConfig.withCursorKey(
                ExternalPublicationHostConfig.parseCursorKey(sharedHexKey));
        var rotatedConfig = hostConfig.withCursorKey(
                ExternalPublicationHostConfig.parseCursorKey("cd".repeat(32)));
        try (var replicaA = instrumentedSurface(replicaAConfig);
             var replicaB = instrumentedSurface(replicaBConfig);
             var rotated = instrumentedSurface(rotatedConfig)) {
            var aliceA = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(replicaA.channel));
            var aliceB = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(replicaB.channel));
            var aliceRot = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(rotated.channel));
            aliceA.saveExternalBinding(saveRequest(
                    ACCOUNT_LINKS, "shared-key-binding-2", "op-shared-bind-2", "ns-shared-2"));
            var linkP1 = aliceA.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                    .setAccountId(ACCOUNT_LINKS).setBindingId("unreadable-binding")
                    .setPageSize(50).build());
            assertThat(linkP1.getLinksCount()).isEqualTo(50);
            assertThat(linkP1.getNextPageToken()).isNotEmpty();

            var linkP2 = aliceB.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                    .setAccountId(ACCOUNT_LINKS).setBindingId("unreadable-binding")
                    .setPageSize(50).setPageToken(linkP1.getNextPageToken()).build());
            assertThat(linkP2.getLinksCount()).isEqualTo(50);
            var bindP1 = aliceA.listExternalBindings(
                    ListExternalBindingsRequest.newBuilder().setAccountId(ACCOUNT_LINKS).setPageSize(1).build());
            assertThat(bindP1.getNextPageToken()).isNotEmpty();
            var bindP2 = aliceB.listExternalBindings(ListExternalBindingsRequest.newBuilder()
                    .setAccountId(ACCOUNT_LINKS).setPageSize(1).setPageToken(bindP1.getNextPageToken()).build());
            assertThat(bindP2.getBindingsCount()).isEqualTo(1);
            assertThatThrownBy(() -> aliceRot.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                    .setAccountId(ACCOUNT_LINKS).setBindingId("unreadable-binding")
                    .setPageSize(50).setPageToken(linkP1.getNextPageToken()).build()))
                    .isInstanceOfSatisfying(StatusRuntimeException.class, err -> {
                        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                        assertThat(err.getStatus().getDescription()).contains("Expired or rotated page token");
                    });
        }
    }

    private static ExternalPublicationTestFixtures.InstrumentedExternalSurface instrumentedSurface()
            throws Exception {
        return instrumentedSurface(hostConfig);
    }

    private static ExternalPublicationTestFixtures.InstrumentedExternalSurface instrumentedSurface(
            ExternalPublicationHostConfig cfg) throws Exception {
        var spec = new RepoExternalPublications.Spec(cfg, PROFILES, credentialResolver, null);
        return new ExternalPublicationTestFixtures.InstrumentedExternalSurface(
                services, spec, accountBindings, OPERATOR, accessPolicy);
    }

    private static DocumentSecurity bothReadSecurity() {
        return DocumentSecurity.newBuilder()
                .addPermissions(userRule(ALICE_EMAIL, Access.ACCESS_READ))
                .addPermissions(userRule(ALICE_EMAIL, Access.ACCESS_WRITE))
                .addPermissions(userRule(BOB_EMAIL, Access.ACCESS_READ)).build();
    }

    private static DocumentSecurity aliceOnlySecurity() {
        return DocumentSecurity.newBuilder()
                .addPermissions(userRule(ALICE_EMAIL, Access.ACCESS_READ))
                .addPermissions(userRule(ALICE_EMAIL, Access.ACCESS_WRITE)).build();
    }

    private static DocumentServiceGrpc.DocumentServiceBlockingStub privateLedgerDocuments() {
        return ExternalPublicationTestFixtures.privateLedgerDocuments(services);
    }
}
