package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.authz.AccessPolicy;
import ai.protomolt.proto.authz.AccessPolicyCallers;
import ai.protomolt.proto.authz.AccountBinding;
import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.authz.AccountBindings;
import ai.protomolt.proto.authz.AclIdentity;
import ai.protomolt.proto.authz.IntakeWriterScope;
import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.HealthProbe;
import ai.protomolt.proto.grpc.profile.v1.MethodPolicy;
import ai.protomolt.proto.grpc.profile.v1.Operation;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workspace.EnvProfileCredentialResolver;
import ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver;
import ai.protomolt.proto.inference.spi.EnvCredentialResolver;
import ai.protomolt.proto.receipt.TrustSnapshot;
import ai.protomolt.proto.repo.accession.DocumentPurges;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationProviderServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.SaveExternalBindingRequest;
import ai.protomolt.proto.repo.spi.PurgeAuthorization;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.Principal;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.WriteAction;
import com.google.protobuf.Duration;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.AbstractStub;
import io.grpc.stub.MetadataUtils;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;

/** Shared host-boot and profile/document builders for {@link ExternalPublicationExecutionHostIT}. */
final class ExternalPublicationExecutionHarness implements AutoCloseable {

    static final String OPERATOR = "exec-it-operator-token";
    static final String ALICE_TOKEN = "exec-it-alice-token";
    static final String BOB_TOKEN = "exec-it-bob-token";
    static final String READER_TOKEN = "exec-it-reader-token";
    static final String MALLORY_TOKEN = "exec-it-mallory-token";
    static final String CAROL_TOKEN = "exec-it-carol-token";
    static final String PROVIDER_SECRET = "LIVE_PROVIDER_BEARER_SECRET_V1";

    static final String ACCOUNT_A = "acct-exec-a";
    static final String ACCOUNT_B = "acct-exec-b";
    static final String DRIVE = "ext-exec-drive";
    static final String BINDINGS_DS = "ds-exec-bindings";
    static final String PUBLICATIONS_DS = "ds-exec-publications";
    static final String SOURCE_DS = "ds-exec-sources";
    static final String ALICE_EMAIL = "alice@example.com";
    static final String BOB_EMAIL = "bob@example.com";
    static final String READER_EMAIL = "reader@example.com";
    private static final String FP = "ab".repeat(32);

    private static final OutboundChannelPolicy LOOPBACK_POLICY = OutboundAllowedCidrs.policy(
            "127.0.0.0/8,::1/128", OutboundAllowedCidrs.ENVIRONMENT_VARIABLE);

    record StorageBackend(LedgerConfig ledger, String s3Endpoint, String s3Region,
            String s3AccessKey, String s3SecretKey) {
    }

    record BindingDraft(
            String bindingId,
            String operationId,
            String profileId,
            String endpointId,
            String namespace) {
    }

    final StorageBackend storage;
    final LiveExternalProviderServer provider;
    final FileSystemServiceProfileRepository profileRepo;
    final ProfileCredentialResolver credentialResolver;
    final AccessPolicy accessPolicy;
    final AccountBindings accountBindings;

    ExternalPublicationExecutionHarness(StorageBackend storage) throws IOException {
        this.storage = storage;
        Path profileDir = Files.createTempDirectory("ext-exec-profiles");
        this.provider = LiveExternalProviderServer.startPlaintext(PROVIDER_SECRET);
        this.profileRepo = new FileSystemServiceProfileRepository(profileDir);
        profileRepo.save(providerProfile("search-profile-v1", "ingest", provider.port()));
        profileRepo.save(providerProfile("search-profile-v2", "ingest-v2", provider.port()));
        profileRepo.save(providerProfile("unreachable-profile", "down", 1));

        var allowed = new HashSet<EnvProfileCredentialResolver.Binding>();
        for (ServiceProfile p : profileRepo.list()) {
            for (ServiceEndpoint ep : p.getEndpointsList()) {
                allowed.add(new EnvProfileCredentialResolver.Binding(
                        p.getName(), ep.getName(), ep.getHost(), ep.getPort(),
                        ep.getTransport(), ep.getCredentialRef()));
            }
        }
        this.credentialResolver = new EnvProfileCredentialResolver(
                allowed,
                new EnvCredentialResolver(
                        key -> "SEARCH_BEARER_TOKEN".equals(key) ? PROVIDER_SECRET : null));

        this.accessPolicy = AccessPolicy.newBuilder()
                .addPrincipals(policyPrincipal("alice", ALICE_TOKEN))
                .addPrincipals(policyPrincipal("bob", BOB_TOKEN))
                .addPrincipals(policyPrincipal("reader", READER_TOKEN))
                .addPrincipals(policyPrincipal("mallory", MALLORY_TOKEN))
                .addPrincipals(policyPrincipal("carol", CAROL_TOKEN))
                .build();
        this.accountBindings = AccountBindings.newBuilder()
                .addBindings(writerBinding("alice", ACCOUNT_A, ALICE_EMAIL, true))
                .addBindings(writerBinding("bob", ACCOUNT_A, BOB_EMAIL, false))
                .addBindings(writerBinding("reader", ACCOUNT_A, READER_EMAIL, false))
                .addBindings(AccountBinding.newBuilder()
                        .setPrincipal("mallory")
                        .addAccountIds(ACCOUNT_B))
                .build();
    }

    BootedHost startSignedHost() {
        return startHost(signedHostConfig(provider.trustSnapshot));
    }

    BootedHost startUnsignedHost() {
        return startHost(unsignedHostConfig());
    }

    private BootedHost startHost(ExternalPublicationHostConfig extConfig) {
        RepoServiceConfig config = new RepoServiceConfig(
                0,
                storage.ledger(),
                storage.s3Endpoint(),
                storage.s3Region(),
                storage.s3AccessKey(),
                storage.s3SecretKey(),
                "it-ext-exec",
                0,
                null,
                null,
                0,
                0L);
        RepoServices built = RepoServices.buildWithExternalPublications(
                        config, extConfig, profileRepo, credentialResolver, null)
                .withAccountBindings(AccountBindingResolver.of(accountBindings));
        Server netty = built.startNetty(0, OPERATOR, new AccessPolicyCallers(accessPolicy));
        ManagedChannel ch = NettyChannelBuilder.forAddress("127.0.0.1", netty.getPort())
                .usePlaintext()
                .build();
        return new BootedHost(built, netty, ch);
    }

    static final class BootedHost implements AutoCloseable {
        final RepoServices services;
        final Server server;
        final ManagedChannel channel;

        BootedHost(RepoServices services, Server server, ManagedChannel channel) {
            this.services = services;
            this.server = server;
            this.channel = channel;
        }

        /**
         * Executes administrative source erasure over this host's catalog and drives, matching
         * {@code MultiDriveStorageIT}: the public listener denies direct user purges by default.
         */
        void purgeSourceAsAdmin(NodeAddress address, String purgeId, String reason) {
            var v2 = services.v2Composition();
            var purges = new DocumentPurges(
                    v2.catalog(),
                    v2.drives(),
                    (caller, tenant) -> new PurgeAuthorization.Decision(true, true),
                    Clock.systemUTC());
            var admin = new RepositoryCaller(
                    "purge-admin", false, Set.of(address.getAccountId()), Set.of());
            purges.purge(
                    admin,
                    PurgeDocumentRequest.newBuilder()
                            .setAddress(address)
                            .setPurgeId(purgeId)
                            .setReason(reason)
                            .build());
        }

        @Override
        public void close() {
            channel.shutdownNow();
            services.close();
        }
    }

    private static ExternalPublicationHostConfig signedHostConfig(TrustSnapshot snapshot) {
        return new ExternalPublicationHostConfig(
                DRIVE,
                BINDINGS_DS,
                PUBLICATIONS_DS,
                Set.of(Principal.newBuilder()
                        .setIdentityType("user")
                        .setIdentity(ALICE_EMAIL)
                        .build()),
                new ExternalPublicationHostConfig.RuntimeOptions(
                        ExternalPublicationHostConfig.VERIFIER_SIGNED,
                        Optional.of(snapshot),
                        LOOPBACK_POLICY));
    }

    private static ExternalPublicationHostConfig unsignedHostConfig() {
        return new ExternalPublicationHostConfig(
                DRIVE,
                BINDINGS_DS,
                PUBLICATIONS_DS,
                Set.of(Principal.newBuilder()
                        .setIdentityType("user")
                        .setIdentity(ALICE_EMAIL)
                        .build()),
                new ExternalPublicationHostConfig.RuntimeOptions(
                        ExternalPublicationHostConfig.VERIFIER_UNSIGNED,
                        Optional.empty(),
                        LOOPBACK_POLICY));
    }

    static SaveExternalBindingRequest bindingRequest(
            BindingDraft draft,
            ExternalRetentionPolicy retention,
            ExternalIdentityProof proof) {
        return SaveExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT_A)
                .setOperationId(draft.operationId())
                .setBindingId(draft.bindingId())
                .setProvider("managed-search")
                .setServiceProfileId(draft.profileId())
                .setServiceEndpointId(draft.endpointId())
                .setDataset("corpus-main")
                .setNamespace(draft.namespace())
                .setContractVersion("2026-01")
                .setRetentionPolicy(retention)
                .setRequiredIdentityProof(proof)
                .build();
    }

    static DocumentSecurity rwAndReadSecurity() {
        return DocumentSecurity.newBuilder()
                .addPermissions(userRule(BOB_EMAIL, Access.ACCESS_READ))
                .addPermissions(userRule(BOB_EMAIL, Access.ACCESS_WRITE))
                .addPermissions(userRule(ALICE_EMAIL, Access.ACCESS_READ))
                .addPermissions(userRule(ALICE_EMAIL, Access.ACCESS_WRITE))
                .addPermissions(userRule(READER_EMAIL, Access.ACCESS_READ))
                .build();
    }

    static void saveSourceRevision(
            DocumentServiceGrpc.DocumentServiceBlockingStub docs,
            NodeAddress address,
            long expectedRev,
            String title) {
        ExpectedRevision expected = expectedRev == 0L
                ? ExpectedRevision.newBuilder().setNone(true).build()
                : ExpectedRevision.newBuilder().setRevision(expectedRev).build();
        Document doc = Document.newBuilder()
                .setDocId(address.getDocId())
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(address.getAccountId())
                        .setDatasourceId(SOURCE_DS)
                        .setSecurity(rwAndReadSecurity()))
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle(title)
                        .setBody("content of " + title))
                .build();
        docs.saveDocument(SaveDocumentRequest.newBuilder()
                .setOperationId("save-" + address.getDocId() + "-after-" + expectedRev)
                .setTarget(DocumentTarget.newBuilder().setAddress(address))
                .setExpected(expected)
                .setDocument(doc)
                .addWrites(PartWrite.newBuilder()
                        .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .setAction(WriteAction.WRITE_ACTION_PUT))
                .setDrive(DRIVE)
                .setOwner(SaveOwner.newBuilder()
                        .setIntake(IntakeOrigin.newBuilder().setDatasourceId(SOURCE_DS)))
                .build());
    }

    static NodeAddress sourceAddress(String accountId, String docId) {
        return NodeAddress.newBuilder()
                .setAccountId(accountId)
                .setGraphId("intake:" + accountId)
                .setGraphAddressId(SOURCE_DS)
                .setDocId(docId)
                .build();
    }

    static <S extends AbstractStub<S>> S as(String token, S stub) {
        Metadata headers = new Metadata();
        headers.put(Metadata.Key.of("api_token", Metadata.ASCII_STRING_MARSHALLER), token);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    static void assertCode(ThrowingCallable call, Status.Code expected) {
        assertThatThrownBy(call)
                .satisfies(failure -> assertThat(Status.fromThrowable(failure).getCode())
                        .isEqualTo(expected));
    }

    private static ServiceProfile providerProfile(String name, String endpointName, int port) {
        return ServiceProfile.newBuilder()
                .setName(name)
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName(endpointName)
                        .setHost("localhost")
                        .setPort(port)
                        .setTransport(Transport.TRANSPORT_PLAINTEXT)
                        .setCredentialRef("env:SEARCH_BEARER_TOKEN"))
                .setSchemaSource(SchemaSource.newBuilder()
                        .setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                        .setSourceRef("registry://descriptors/" + name)
                        .setDescriptorFingerprint(FP)
                        .setDescriptorArtifactRef(FP))
                .setHealthProbe(HealthProbe.newBuilder()
                        .setMethod("grpc.health.v1.Health/Check")
                        .setService(ExternalPublicationProviderServiceGrpc.SERVICE_NAME)
                        .setTimeout(Duration.newBuilder().setSeconds(2))
                        .setEnabled(true))
                .addMethodPolicies(MethodPolicy.newBuilder()
                        .setMethod(ExternalPublicationProviderServiceGrpc.SERVICE_NAME
                                + "/ExecuteExternalOperation")
                        .addOperation(Operation.OPERATION_MUTATING)
                        .setDeadline(Duration.newBuilder().setSeconds(5)))
                .setDescription("Live external provider profile " + name)
                .build();
    }

    private static AccountBinding writerBinding(
            String principal, String accountId, String email, boolean includeBindingsDs) {
        AccountBinding.Builder b = AccountBinding.newBuilder()
                .setPrincipal(principal)
                .addAccountIds(accountId)
                .addAclIdentities(AclIdentity.newBuilder()
                        .setIdentityType("user")
                        .setIdentity(email))
                .addIntakeWriters(IntakeWriterScope.newBuilder()
                        .setAccountId(accountId)
                        .setDatasourceId(SOURCE_DS)
                        .setAllowCreate(true))
                .addIntakeWriters(IntakeWriterScope.newBuilder()
                        .setAccountId(accountId)
                        .setDatasourceId(PUBLICATIONS_DS)
                        .setAllowCreate(true));
        if (includeBindingsDs) {
            b.addIntakeWriters(IntakeWriterScope.newBuilder()
                    .setAccountId(accountId)
                    .setDatasourceId(BINDINGS_DS)
                    .setAllowCreate(true));
        }
        return b.build();
    }

    private static AccessRule userRule(String email, Access access) {
        return AccessRule.newBuilder()
                .setIdentityType("user")
                .setIdentity(email)
                .setAccess(access)
                .build();
    }

    private static ai.protomolt.proto.authz.Principal policyPrincipal(String name, String token) {
        return ai.protomolt.proto.authz.Principal.newBuilder()
                .setName(name)
                .addCredentialSha256(AccessPolicyCallers.sha256Hex(token))
                .addScopes("search-query")
                .build();
    }

    @Override
    public void close() {
        provider.close();
    }
}
