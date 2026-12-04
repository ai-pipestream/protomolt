package ai.protomolt.proto.platform;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
