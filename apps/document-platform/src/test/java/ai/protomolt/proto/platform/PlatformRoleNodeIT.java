package ai.protomolt.proto.platform;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.repo.accession.external.ExternalPublicationCoordinates;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.GetExternalBindingRequest;
import ai.protomolt.proto.repo.external.v1.SaveExternalBindingRequest;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.intake.service.identity.ApiKeyServerInterceptor;
import ai.protomolt.proto.intake.service.identity.InMemoryApiKeyIdentityResolver;
import ai.protomolt.proto.intake.service.identity.IntakeScope;
import ai.protomolt.proto.intake.v1.IngestDocumentRequest;
import ai.protomolt.proto.intake.v1.IngestDocumentResponse;
import ai.protomolt.proto.intake.v1.IntakeServiceGrpc;
import ai.protomolt.proto.intake.v1.RawPayload;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.service.RepoServiceConfig;
import ai.protomolt.proto.repo.v1.CreateDriveRequest;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveType;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.PartSelection;
import ai.protomolt.proto.repo.v2.PartSelector;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * The role-node deployment story at the PLATFORM level: the shipped binary
 * boots as specialized nodes purely by role list, exactly as
 * {@code PROTOMOLT_ROLES} does in a container. Node A is
 * {@code PROTOMOLT_ROLES=repo} (no jobs database, no registry, no search
 * config demanded); node B is {@code PROTOMOLT_ROLES=intake} reaching A
 * through {@code PROTOMOLT_REPO_TARGET}. A document ingested through B's
 * intake service is read back from A's store, and surfaces outside a node's role
 * list refuse by role name.
 */
@Testcontainers
class PlatformRoleNodeIT {

    static final String ACCOUNT = "acct-platform-rolenode";
    static final String API_KEY = "platform-role-node-key";
    /** Synthetic operator token: the repo node guards its listener, the intake node presents it. */
    static final String OPERATOR_TOKEN = "platform-role-node-operator-token";

    @Container
    static final PostgreSQLContainer REPO_DB = new PostgreSQLContainer("postgres:19-alpine");

    @Container
    static final LocalStackContainer LOCALSTACK =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
                    .withServices("s3");

    static DocumentPlatform repoNode;
    static DocumentPlatform intakeNode;
    static ManagedChannel repoChannel;
    static ManagedChannel intakeChannel;

    static DocumentPlatformConfig config(List<String> roles, RepoServiceConfig repo,
                                         Map<String, String> environment) {
        return new DocumentPlatformConfig(
                repo, null, null, 0, 0, 0, 0,
                null, null, null,
                60L, 1, 0, null, 0, 0,
                roles, environment);
    }

    @BeforeAll
    static void bootBothNodes() throws Exception {
        repoNode = DocumentPlatform.start(
                config(List.of("repo"),
                        new RepoServiceConfig(
                                0,
                                new LedgerConfig(REPO_DB.getJdbcUrl(),
                                        REPO_DB.getUsername(), REPO_DB.getPassword()),
                                LOCALSTACK.getEndpoint().toString(),
                                LOCALSTACK.getRegion(),
                                LOCALSTACK.getAccessKey(),
                                LOCALSTACK.getSecretKey(),
                                "platform-role-node-docs",
                                0,
                                null, null, 0, 0L),
                        Map.of(DocumentPlatformConfig.ENV_API_TOKEN, OPERATOR_TOKEN)),
                null);

        intakeNode = DocumentPlatform.start(
                config(List.of("intake"), null,
                        Map.of("PROTOMOLT_GRPC_ALLOWED_CIDRS", "127.0.0.1/32",
                                "PROTOMOLT_REPO_TARGET",
                                "127.0.0.1:" + repoNode.repoPort(),
                                DocumentPlatformConfig.ENV_API_TOKEN, OPERATOR_TOKEN)),
                new InMemoryApiKeyIdentityResolver()
                        .register(API_KEY, IntakeScope.unrestricted(ACCOUNT)));

        Metadata operator = new Metadata();
        operator.put(Metadata.Key.of("api_token", Metadata.ASCII_STRING_MARSHALLER), OPERATOR_TOKEN);
        repoChannel = NettyChannelBuilder.forAddress("127.0.0.1", repoNode.repoPort())
                .usePlaintext()
                .intercept(MetadataUtils.newAttachHeadersInterceptor(operator))
                .build();
        intakeChannel = NettyChannelBuilder.forAddress("127.0.0.1", intakeNode.intakePort())
                .usePlaintext().build();
    }

    @AfterAll
    static void shutdown() {
        if (intakeChannel != null) {
            intakeChannel.shutdownNow();
        }
        if (repoChannel != null) {
            repoChannel.shutdownNow();
        }
        if (intakeNode != null) {
            intakeNode.close();
        }
        if (repoNode != null) {
            repoNode.close();
        }
    }

    @Test
    void shippedHostPersistsAndMirrorsBindingsWithEndpointScopedCredentials(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path root) throws Exception {
        var registry = root.resolve("registry");
        var profiles = new FileSystemServiceProfileRepository(root.resolve("registry.external-profiles"));
        var profile = ServiceProfile.newBuilder().setName("search")
                .addEndpoints(ServiceEndpoint.newBuilder().setName("ingest")
                        .setHost("search.example.com").setPort(443).setTransport(Transport.TRANSPORT_TLS)
                        .setCredentialRef("env:SEARCH_TOKEN"))
                .setSchemaSource(SchemaSource.newBuilder().setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                        .setSourceRef("registry://search").setDescriptorArtifactRef("a".repeat(64))
                        .setDescriptorFingerprint("a".repeat(64)))
                .build();
        profiles.save(profile);
        var repo = new RepoServiceConfig(0,
                new LedgerConfig(REPO_DB.getJdbcUrl(), REPO_DB.getUsername(), REPO_DB.getPassword()),
                LOCALSTACK.getEndpoint().toString(), LOCALSTACK.getRegion(),
                LOCALSTACK.getAccessKey(), LOCALSTACK.getSecretKey(),
                "platform-role-node-docs", 0, null, null, 0, 0L);
        var env = Map.of(DocumentPlatformConfig.ENV_API_TOKEN, OPERATOR_TOKEN,
                "SEARCH_TOKEN", "synthetic-search-token",
                "PROTOMOLT_EXTERNAL_DRIVE", "bindings",
                "PROTOMOLT_EXTERNAL_BINDINGS_DATASOURCE_ID", "bindings-ds",
                "PROTOMOLT_EXTERNAL_PUBLICATIONS_DATASOURCE_ID", "ledger-ds",
                "PROTOMOLT_EXTERNAL_BINDING_WRITERS", "user:writer",
                "PROTOMOLT_EXTERNAL_VERIFIER", "unsigned");
        var config = new DocumentPlatformConfig(repo, null, registry, 0, 0, 0, 0,
                null, null, null, 60L, 1, 0, null, 0, 0, List.of("repo", "registry"), env);
        try (var node = DocumentPlatform.start(config, null)) {
            var headers = new Metadata();
            headers.put(Metadata.Key.of("api_token", Metadata.ASCII_STRING_MARSHALLER), OPERATOR_TOKEN);
            var channel = NettyChannelBuilder.forAddress("127.0.0.1", node.repoPort()).usePlaintext()
                    .intercept(MetadataUtils.newAttachHeadersInterceptor(headers)).build();
            try {
                DriveServiceGrpc.newBlockingStub(channel).createDrive(CreateDriveRequest.newBuilder()
                        .setAccountId("external").setName("bindings").setDriveType(DriveType.DRIVE_TYPE_CUSTOM)
                        .build());
                var external = ExternalPublicationServiceGrpc.newBlockingStub(channel);
                var save = SaveExternalBindingRequest.newBuilder()
                        .setAccountId("external").setOperationId("create-search").setBindingId("search")
                        .setProvider("managed-search").setServiceProfileId("search").setServiceEndpointId("ingest")
                        .setDataset("corpus").setNamespace("documents").setContractVersion("v1")
                        .setRetentionPolicy(ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                        .setRequiredIdentityProof(ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT);
                var saved = external.saveExternalBinding(save.build()).getBinding();
                assertThat(saved.getBindingRevision()).isEqualTo(1);
                assertThat(external.getExternalBinding(GetExternalBindingRequest.newBuilder()
                        .setAccountId("external").setBindingId("search").build()).getBinding()).isEqualTo(saved);

                var altered = profile.toBuilder();
                altered.getEndpointsBuilder(0).setHost("other.example.com");
                profiles.save(altered.build());
                assertThatThrownBy(() -> external.saveExternalBinding(
                        save.setOperationId("create-other").setBindingId("other").build()))
                        .satisfies(error -> assertThat(io.grpc.Status.fromThrowable(error).getCode())
                                .isEqualTo(io.grpc.Status.Code.FAILED_PRECONDITION));
            } finally {
                channel.shutdownNow();
            }
        }
        try (var store = GitSchemaRegistryStore.builder().repositoryDir(registry).build()) {
            assertThat(store.config(ExternalPublicationCoordinates.configRevisionDocumentName(
                    "external", "search", 1))).isPresent();
        }
    }

    @Test
    void theShippedBinaryRunsAsSpecializedNodesByRoleListAlone() {
        DriveServiceGrpc.newBlockingStub(repoChannel).createDrive(CreateDriveRequest.newBuilder()
                .setName("intake")
                .setAccountId(ACCOUNT)
                .setDriveType(DriveType.DRIVE_TYPE_INTAKE)
                .build());

        Metadata metadata = new Metadata();
        metadata.put(ApiKeyServerInterceptor.API_KEY, API_KEY);
        IngestDocumentResponse receipt = IntakeServiceGrpc.newBlockingStub(intakeChannel)
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata))
                .ingestDocument(IngestDocumentRequest.newBuilder()
                        .setRaw(RawPayload.newBuilder()
                                .setData(ByteString.copyFromUtf8(
                                        "Platform Role Node\n\nOne binary, many roles."))
                                .setFilename("platform-role-node.txt")
                                .setMimeType("text/plain"))
                        .setDatasourceId("ds-platform-role-node")
                        .build());
        assertThat(receipt.getDocId()).isNotBlank();

        Document stored = DocumentServiceGrpc.newBlockingStub(repoChannel)
                .getDocument(GetDocumentRequest.newBuilder()
                        .setAddress(receipt.getAddress())
                        .setSelection(PartSelection.newBuilder()
                                .addSelectors(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE)))
                        .build())
                .getDocument();
        assertThat(stored.getDocId()).isEqualTo(receipt.getDocId());
    }

    @Test
    void surfacesOutsideTheRoleListRefuseByRoleName() {
        assertThatThrownBy(intakeNode::repoPort)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'repo' is not mounted");
        assertThatThrownBy(repoNode::searchConsolePort)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'search-console' is not mounted");
        assertThatThrownBy(repoNode::metricsPort)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'metric' is not mounted");
    }

    @Test
    void configurationIsOnlyDemandedForSelectedRoles() {
        assertThatThrownBy(() -> config(List.of("bogus-role"), null, Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown role 'bogus-role'")
                .hasMessageContaining("known roles");
        assertThatThrownBy(() -> config(List.of("jobs"), null, Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("jobs config is required");
        assertThatThrownBy(() -> DocumentPlatform.start(
                config(List.of("intake"), null, Map.of()), null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("resolver is required");
        assertThatThrownBy(() -> config(List.of("metric"), null, Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("the metric role reads the search index in process");

        assertThat(DocumentPlatformConfig.rolesFromEnvironment(" repo, Search-Console "))
                .containsExactly("repo", "search-console");
        assertThat(DocumentPlatformConfig.rolesFromEnvironment(null))
                .isEqualTo(DocumentPlatformConfig.DEFAULT_ROLES);
    }
}
