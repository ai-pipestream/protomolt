package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.composer.Composer;
import ai.protomolt.proto.composer.ComposerException;
import ai.protomolt.proto.composer.NodeContext;
import ai.protomolt.proto.composer.ServiceModule;
import ai.protomolt.proto.composer.ServiceMount;
import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.HealthProbe;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver;
import ai.protomolt.proto.registry.ConfigDocumentStore;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.SchemaRegistryStoreProvider;
import ai.protomolt.proto.registry.SchemaRegistryStores;
import ai.protomolt.proto.registry.StoredSchema;
import ai.protomolt.proto.registry.service.SchemaRegistryServerConfig;
import ai.protomolt.proto.repo.accession.external.ExternalPublicationCoordinates;
import ai.protomolt.proto.repo.accession.external.ExternalPublicationProtoSources;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationProviderServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.PublishExternalDocumentRequest;
import ai.protomolt.proto.repo.external.v1.SaveExternalBindingRequest;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.CreateDriveRequest;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveType;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.schema.registry.composer.SchemaRegistryModule;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.schema.registry.git.service.RegistryModule;
import com.google.protobuf.Duration;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.AbstractStub;
import io.grpc.stub.MetadataUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * {@link Composer} + {@link RepoServiceModule} integration tests covering {@code ("repo",
 * "registry")} role ordering, {@code PROTOMOLT_EXTERNAL_*} environment wiring, proto source
 * registration, config-lane binding mirroring across both {@link RegistryModule} and
 * {@link SchemaRegistryModule}, and fail-fast boot refusals when contributions are missing.
 */
@Testcontainers
class ExternalPublicationModuleIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");

    @Container
    static final LocalStackContainer LOCALSTACK =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
                    .withServices("s3");

    private static final String API_TOKEN = "module-it-operator-token";
    private static final String ACCOUNT = "acct-module-ext";
    private static final String DRIVE = "ext-module-drive";

    @Test
    void composerOrdersRegistryBeforeRepoAndMirrorsSavedBindingsIntoGitRegistryModule(
            @TempDir Path registryDir) {
        RepoServiceModule repoModule = new RepoServiceModule(repoConfig());
        RegistryModule registryModule = new RegistryModule(
                registryDir,
                new SchemaRegistryServerConfig(
                        "127.0.0.1", 0, "/health", "/protomolt",
                        SchemaRegistryServerConfig.DEFAULT_MAX_REQUEST_BYTES, API_TOKEN));
        ServiceModule externalDeps = externalDepsModule("ext-deps", true, true);

        // Request "repo" BEFORE "registry" (matching DocumentPlatformConfig.DEFAULT_ROLES)
        // to prove RepoServiceModule.requires() orders "registry" ahead of "repo".
        try (Composer.Node node = Composer.emptyBuilder()
                .module(externalDeps)
                .module(repoModule)
                .module(registryModule)
                .environment(externalEnvironment(Map.of()))
                .build()
                .boot(List.of("ext-deps", RepoServiceModule.ROLE, RegistryModule.ROLE))) {
            assertThat(node.context().channels().isLocal(RepoServiceModule.ROLE)).isTrue();
            assertThat(registryModule.store().subjects())
                    .contains(ExternalPublicationProtoSources.EXTERNAL_PUBLICATION_PROTO_RESOURCE);

            ManagedChannel channel = NettyChannelBuilder
                    .forAddress("127.0.0.1", repoModule.grpcPort())
                    .usePlaintext()
                    .build();
            try {
                asOperator(DriveServiceGrpc.newBlockingStub(channel)).createDrive(
                        CreateDriveRequest.newBuilder()
                                .setAccountId(ACCOUNT)
                                .setName(DRIVE)
                                .setDriveType(DriveType.DRIVE_TYPE_CUSTOM)
                                .build());
                var saved = asOperator(ExternalPublicationServiceGrpc.newBlockingStub(channel))
                        .saveExternalBinding(SaveExternalBindingRequest.newBuilder()
                                .setAccountId(ACCOUNT)
                                .setOperationId("op-mod-git-1")
                                .setBindingId("git-mirrored")
                                .setProvider("managed-search")
                                .setServiceProfileId("search-profile-v1")
                                .setServiceEndpointId("ingest")
                                .setDataset("corpus-main")
                                .setNamespace("ns-git")
                                .setContractVersion("2026-01")
                                .setRetentionPolicy(
                                        ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                                .setRequiredIdentityProof(
                                        ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT)
                                .build());
                assertThat(saved.getBinding().getBindingRevision()).isEqualTo(1L);
                assertThat(registryModule.store().config(
                        ExternalPublicationCoordinates.configRevisionDocumentName(
                                ACCOUNT, "git-mirrored", 1L)))
                        .isPresent();
            } finally {
                channel.shutdownNow();
            }
        }
    }

    @Test
    void composerResolvesSchemaRegistryModuleContributionsAndMirrorsBindings(
            @TempDir Path gitStoreDir) {
        GitSchemaRegistryStore backingStore =
                GitSchemaRegistryStore.builder().repositoryDir(gitStoreDir).build();
        SchemaRegistryStoreProvider provider = new SchemaRegistryStoreProvider() {
            @Override
            public String id() {
                return "test-git";
            }

            @Override
            public SchemaRegistryStore open(
                    Map<String, String> options, SchemaRegistryStore.WriteGate writeGate) {
                return backingStore;
            }
        };
        SchemaRegistryModule schemaRegistryModule = new SchemaRegistryModule(
                () -> SchemaRegistryStores.of(List.of(provider)));
        RepoServiceModule repoModule = new RepoServiceModule(repoConfig());
        ServiceModule externalDeps = externalDepsModule("ext-deps", true, true);
        Map<String, String> registryEnv = Map.of(
                "PROTOMOLT_REGISTRY_STORE", "test-git",
                "PROTOMOLT_REGISTRY_HOST", "127.0.0.1",
                "PROTOMOLT_REGISTRY_PORT", "0",
                "PROTOMOLT_REGISTRY_AUTH", "token",
                "PROTOMOLT_REGISTRY_TOKEN", API_TOKEN,
                "PROTOMOLT_REGISTRY_COMPATIBILITY", "none");

        try (Composer.Node node = Composer.emptyBuilder()
                .module(externalDeps)
                .module(repoModule)
                .module(schemaRegistryModule)
                .environment(externalEnvironment(registryEnv))
                .build()
                .boot(List.of("ext-deps", RepoServiceModule.ROLE, "registry"))) {
            assertThat(node.context().channels().isLocal(RepoServiceModule.ROLE)).isTrue();
            assertThat(backingStore.subjects())
                    .contains(ExternalPublicationProtoSources.EXTERNAL_PUBLICATION_PROTO_RESOURCE);
            ManagedChannel channel = NettyChannelBuilder
                    .forAddress("127.0.0.1", repoModule.grpcPort())
                    .usePlaintext()
                    .build();
            try {
                asOperator(DriveServiceGrpc.newBlockingStub(channel)).createDrive(
                        CreateDriveRequest.newBuilder()
                                .setAccountId(ACCOUNT + "-sr")
                                .setName(DRIVE)
                                .setDriveType(DriveType.DRIVE_TYPE_CUSTOM)
                                .build());
                asOperator(ExternalPublicationServiceGrpc.newBlockingStub(channel))
                        .saveExternalBinding(SaveExternalBindingRequest.newBuilder()
                                .setAccountId(ACCOUNT + "-sr")
                                .setOperationId("op-mod-sr-1")
                                .setBindingId("sr-mirrored")
                                .setProvider("managed-search")
                                .setServiceProfileId("search-profile-v1")
                                .setServiceEndpointId("ingest")
                                .setDataset("corpus-main")
                                .setNamespace("ns-sr")
                                .setContractVersion("2026-01")
                                .setRetentionPolicy(
                                        ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                                .setRequiredIdentityProof(
                                        ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT)
                                .build());
                assertThat(backingStore.config(
                        ExternalPublicationCoordinates.configRevisionDocumentName(
                                ACCOUNT + "-sr", "sr-mirrored", 1L)))
                        .isPresent();
            } finally {
                channel.shutdownNow();
            }
        }
    }

    @Test
    void missingRequiredContributionsFailBootNamingEachMissingType(@TempDir Path registryDir) {
        // 1. Missing ServiceProfileRepository
        assertBootFailsWith(
                List.of(externalDepsModule("ext-deps", false, true),
                        new RepoServiceModule(repoConfig())),
                List.of("ext-deps", RepoServiceModule.ROLE),
                "ServiceProfileRepository");

        // 2. Missing ProfileCredentialResolver
        assertBootFailsWith(
                List.of(externalDepsModule("ext-deps", true, false),
                        new RepoServiceModule(repoConfig())),
                List.of("ext-deps", RepoServiceModule.ROLE),
                "ProfileCredentialResolver");

        // 3. Missing SchemaRegistryStore
        assertBootFailsWith(
                List.of(externalDepsModule("ext-deps", true, true),
                        new RepoServiceModule(repoConfig())),
                List.of("ext-deps", RepoServiceModule.ROLE),
                "SchemaRegistryStore");

        // 4. SchemaRegistryStore mounted without ConfigDocumentStore
        ServiceModule schemaOnlyRegistry = new ServiceModule() {
            @Override
            public String role() {
                return "registry";
            }

            @Override
            public ServiceMount wire(NodeContext context) {
                GitSchemaRegistryStore delegate =
                        GitSchemaRegistryStore.builder().repositoryDir(registryDir).build();
                context.onClose(delegate);
                context.contributions().contribute(SchemaRegistryStore.class,
                        new SchemaOnlyStore(delegate));
                return new ServiceMount() {
                    @Override public void start() {}
                    @Override public void close() {}
                };
            }
        };
        assertBootFailsWith(
                List.of(externalDepsModule("ext-deps", true, true),
                        schemaOnlyRegistry,
                        new RepoServiceModule(repoConfig())),
                List.of("ext-deps", RepoServiceModule.ROLE, "registry"),
                "ConfigDocumentStore");
    }

    @Test
    void composerMountsProfilesAndSignedTrustSnapshotAndPublishesThroughLiveProvider(
            @TempDir Path tempDir) throws Exception {
        Path registryDir = tempDir.resolve("registry.git");
        Path profilesDir = tempDir.resolve("registry.git.external-profiles");
        Files.createDirectories(profilesDir);

        try (LiveExternalProviderServer provider =
                LiveExternalProviderServer.startPlaintext("module-provider-secret")) {
            new FileSystemServiceProfileRepository(profilesDir).save(
                    ServiceProfile.newBuilder()
                            .setName("module-live-profile")
                            .addEndpoints(ServiceEndpoint.newBuilder()
                                    .setName("ingest")
                                    .setHost("localhost")
                                    .setPort(provider.port())
                                    .setTransport(Transport.TRANSPORT_PLAINTEXT)
                                    .setCredentialRef("env:MODULE_EXT_SECRET"))
                            .setSchemaSource(SchemaSource.newBuilder()
                                    .setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                                    .setSourceRef("registry://descriptors/module-live-profile")
                                    .setDescriptorFingerprint("ab".repeat(32))
                                    .setDescriptorArtifactRef("ab".repeat(32)))
                            .setHealthProbe(HealthProbe.newBuilder()
                                    .setMethod("grpc.health.v1.Health/Check")
                                    .setService(
                                            ExternalPublicationProviderServiceGrpc.SERVICE_NAME)
                                    .setTimeout(Duration.newBuilder().setSeconds(2))
                                    .setEnabled(true))
                            .setDescription("Module IT live provider")
                            .build());

            Path trustFile = tempDir.resolve("trust.binpb");
            Files.write(trustFile, provider.trustSnapshot.toByteArray());

            // 1. Signed mode without PROTOMOLT_EXTERNAL_TRUST_SNAPSHOT fails boot immediately.
            Map<String, String> missingTrustEnv = externalEnvironment(Map.of(
                    ExternalPublicationHostConfig.ENV_VERIFIER, "signed",
                    "MODULE_EXT_SECRET", "module-provider-secret"));
            Composer missingTrustComposer = Composer.emptyBuilder()
                    .module(new RepoServiceModule(
                            repoConfig(), null, AccountBindingResolver.none(), profilesDir))
                    .module(new RegistryModule(
                            registryDir,
                            new SchemaRegistryServerConfig(
                                    "127.0.0.1", 0, "/health", "/protomolt",
                                    SchemaRegistryServerConfig.DEFAULT_MAX_REQUEST_BYTES,
                                    API_TOKEN)))
                    .environment(missingTrustEnv)
                    .build();
            assertThatThrownBy(() -> missingTrustComposer.boot(
                            List.of(RepoServiceModule.ROLE, RegistryModule.ROLE)))
                    .isInstanceOf(ComposerException.class)
                    .hasStackTraceContaining(ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT);

            // 2. Signed mode with valid trust snapshot and loopback CIDR publishes end to end.
            RepoServiceModule repoModule = new RepoServiceModule(
                    repoConfig(), null, AccountBindingResolver.none(), profilesDir);
            RegistryModule registryModule = new RegistryModule(
                    registryDir,
                    new SchemaRegistryServerConfig(
                            "127.0.0.1", 0, "/health", "/protomolt",
                            SchemaRegistryServerConfig.DEFAULT_MAX_REQUEST_BYTES, API_TOKEN));
            Map<String, String> signedEnv = externalEnvironment(Map.of(
                    ExternalPublicationHostConfig.ENV_VERIFIER, "signed",
                    ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT, trustFile.toString(),
                    OutboundAllowedCidrs.ENVIRONMENT_VARIABLE, "127.0.0.0/8,::1/128",
                    "MODULE_EXT_SECRET", "module-provider-secret"));

            try (Composer.Node node = Composer.emptyBuilder()
                    .module(repoModule)
                    .module(registryModule)
                    .environment(signedEnv)
                    .build()
                    .boot(List.of(RepoServiceModule.ROLE, RegistryModule.ROLE))) {
                assertThat(node).isNotNull();
                ManagedChannel channel = NettyChannelBuilder
                        .forAddress("127.0.0.1", repoModule.grpcPort())
                        .usePlaintext()
                        .build();
                try {
                    String acct = ACCOUNT + "-signed";
                    asOperator(DriveServiceGrpc.newBlockingStub(channel)).createDrive(
                            CreateDriveRequest.newBuilder()
                                    .setAccountId(acct)
                                    .setName(DRIVE)
                                    .setDriveType(DriveType.DRIVE_TYPE_CUSTOM)
                                    .build());
                    var ext = asOperator(ExternalPublicationServiceGrpc.newBlockingStub(channel));
                    ext.saveExternalBinding(SaveExternalBindingRequest.newBuilder()
                            .setAccountId(acct)
                            .setOperationId("op-mod-signed-bind")
                            .setBindingId("signed-live")
                            .setProvider("managed-search")
                            .setServiceProfileId("module-live-profile")
                            .setServiceEndpointId("ingest")
                            .setDataset("corpus-main")
                            .setNamespace("ns-signed-mod")
                            .setContractVersion("2026-01")
                            .setRetentionPolicy(
                                    ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                            .setRequiredIdentityProof(
                                    ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT)
                            .build());
                    NodeAddress source = NodeAddress.newBuilder()
                            .setAccountId(acct)
                            .setGraphId("intake:" + acct)
                            .setGraphAddressId("ds-mod-src")
                            .setDocId("doc-mod-1")
                            .build();
                    ExternalPublicationTestFixtures.seedSourceDocument(
                            asOperator(DocumentServiceGrpc.newBlockingStub(channel)),
                            DRIVE,
                            "ds-mod-src",
                            source,
                            DocumentSecurity.newBuilder()
                                    .addPermissions(AccessRule.newBuilder()
                                            .setIdentityType("user")
                                            .setIdentity("alice@example.com")
                                            .setAccess(Access.ACCESS_READ))
                                    .addPermissions(AccessRule.newBuilder()
                                            .setIdentityType("user")
                                            .setIdentity("alice@example.com")
                                            .setAccess(Access.ACCESS_WRITE))
                                    .build());
                    var published = ext.publishExternalDocument(
                            PublishExternalDocumentRequest.newBuilder()
                                    .setOperationId("op-mod-signed-pub")
                                    .setSource(source)
                                    .setSourceRevision(1L)
                                    .setBindingId("signed-live")
                                    .setBindingRevision(1L)
                                    .setExternalObjectId("ext:doc-mod-1")
                                    .build());
                    assertThat(published.getOperation().getOutcome())
                            .isEqualTo(
                                    ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
                    assertThat(published.getCurrentLink()
                            .getConfirmationEvidence()
                            .hasSignedWorkRecordBytes()).isTrue();
                } finally {
                    channel.shutdownNow();
                }
            }
        }
    }

    private static void assertBootFailsWith(
            List<ServiceModule> modules, List<String> roles, String expectedMessageFragment) {
        Composer.Builder builder = Composer.emptyBuilder().environment(externalEnvironment(Map.of()));
        modules.forEach(builder::module);
        Composer composer = builder.build();
        assertThatThrownBy(() -> composer.boot(roles))
                .isInstanceOf(ComposerException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .hasStackTraceContaining(expectedMessageFragment);
    }

    private static RepoServiceConfig repoConfig() {
        return new RepoServiceConfig(
                0,
                new LedgerConfig(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                        POSTGRES.getPassword()),
                LOCALSTACK.getEndpoint().toString(),
                LOCALSTACK.getRegion(),
                LOCALSTACK.getAccessKey(),
                LOCALSTACK.getSecretKey(),
                "it-ext-module",
                0,
                null, null, 0, 0L);
    }

    private static Map<String, String> externalEnvironment(Map<String, String> extra) {
        Map<String, String> env = new HashMap<>();
        env.put("PROTOMOLT_API_TOKEN", API_TOKEN);
        env.put(ExternalPublicationHostConfig.ENV_DRIVE, DRIVE);
        env.put(ExternalPublicationHostConfig.ENV_BINDINGS_DATASOURCE_ID, "ds-mod-bindings");
        env.put(ExternalPublicationHostConfig.ENV_PUBLICATIONS_DATASOURCE_ID, "ds-mod-pubs");
        env.put(ExternalPublicationHostConfig.ENV_BINDING_WRITERS, "user:alice@example.com");
        env.put(ExternalPublicationHostConfig.ENV_VERIFIER, "unsigned");
        env.putAll(extra);
        return env;
    }

    private static ServiceModule externalDepsModule(
            String role, boolean includeProfiles, boolean includeCredentials) {
        return new ServiceModule() {
            @Override
            public String role() {
                return role;
            }

            @Override
            public ServiceMount wire(NodeContext context) {
                if (includeProfiles) {
                    context.contributions().contribute(
                            ServiceProfileRepository.class,
                            new ExternalPublicationTestFixtures.CountingProfiles());
                }
                if (includeCredentials) {
                    context.contributions().contribute(
                            ProfileCredentialResolver.class,
                            (profile, endpoint) -> new Metadata());
                }
                return new ServiceMount() {
                    @Override public void start() {}
                    @Override public void close() {}
                };
            }
        };
    }

    private static <S extends AbstractStub<S>> S asOperator(S stub) {
        Metadata headers = new Metadata();
        headers.put(Metadata.Key.of("api_token", Metadata.ASCII_STRING_MARSHALLER), API_TOKEN);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    /** Delegates {@link SchemaRegistryStore} without implementing {@link ConfigDocumentStore}. */
    private record SchemaOnlyStore(SchemaRegistryStore delegate) implements SchemaRegistryStore {
        @Override
        public List<String> subjects() {
            return delegate.subjects();
        }

        @Override
        public List<Integer> versions(String subject) {
            return delegate.versions(subject);
        }

        @Override
        public Optional<StoredSchema> version(String subject, int version) {
            return delegate.version(subject, version);
        }

        @Override
        public Optional<StoredSchema> latest(String subject) {
            return delegate.latest(subject);
        }

        @Override
        public Optional<StoredSchema> byGlobalId(int globalId) {
            return delegate.byGlobalId(globalId);
        }

        @Override
        public Optional<StoredSchema> findByContent(
                String subject, String schemaText, List<SchemaReference> references) {
            return delegate.findByContent(subject, schemaText, references);
        }

        @Override
        public StoredSchema register(
                String subject, String schemaText, List<SchemaReference> references) {
            return delegate.register(subject, schemaText, references);
        }

        @Override
        public Optional<String> compatibilityMode(String subject) {
            return delegate.compatibilityMode(subject);
        }

        @Override
        public void setCompatibilityMode(String subject, String mode) {
            delegate.setCompatibilityMode(subject, mode);
        }

        @Override
        public String globalCompatibilityMode() {
            return delegate.globalCompatibilityMode();
        }

        @Override
        public void setGlobalCompatibilityMode(String mode) {
            delegate.setGlobalCompatibilityMode(mode);
        }

        @Override
        public void close() {
            // Closed by context.onClose(delegate).
        }
    }
}
