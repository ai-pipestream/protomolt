package ai.protomolt.proto.repo.service;

import static ai.protomolt.proto.repo.service.KafkaOutboxPublisherTest.accessioned;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.iggy.IggySchemaHeaders;
import ai.protomolt.proto.iggy.testing.IggyServerContainer;
import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import ai.protomolt.proto.repo.catalog.CatalogRecords;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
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
import ai.protomolt.proto.repo.v2.DocumentEvent;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.WriteAction;
import ai.protomolt.proto.validate.ValidationResult;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * End-to-end Testcontainers verification of {@link IggyOutboxPublisher},
 * {@link RepoOutboxWiring}, and {@link RepoServices} over PostgreSQL, LocalStack S3, and
 * a real {@code apache/iggy} server over native binary TCP
 * (opt-in with {@code PROTOMOLT_INTEGRATION_IGGY=true}).
 */
@Testcontainers
class IggyOutboxPublisherIT {

    private static final String DATASOURCE = "ds-iggy-1";

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");

    @Container
    static final LocalStackContainer LOCALSTACK =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
                    .withServices("s3");

    @Container
    static final IggyServerContainer IGGY = new IggyServerContainer();

    @Test
    void repoServicesRelaysSavedDocumentEventsNativelyToApacheIggyWithTypedSchemaHeaders()
            throws Exception {
        String stream = "repo-outbox-" + UUID.randomUUID();
        String topic = "doc-events-" + UUID.randomUUID();
        String account = "acct-" + UUID.randomUUID();

        RepoServiceConfig config = RepoServiceConfig.fromEnvironment(Map.ofEntries(
                Map.entry(LedgerConfig.ENV_JDBC_URL, POSTGRES.getJdbcUrl()),
                Map.entry(LedgerConfig.ENV_USERNAME, POSTGRES.getUsername()),
                Map.entry(LedgerConfig.ENV_PASSWORD, POSTGRES.getPassword()),
                Map.entry(RepoServiceConfig.ENV_S3_ENDPOINT, LOCALSTACK.getEndpoint().toString()),
                Map.entry(RepoServiceConfig.ENV_S3_REGION, LOCALSTACK.getRegion()),
                Map.entry(RepoServiceConfig.ENV_S3_ACCESS_KEY, LOCALSTACK.getAccessKey()),
                Map.entry(RepoServiceConfig.ENV_S3_SECRET_KEY, LOCALSTACK.getSecretKey()),
                Map.entry(RepoServiceConfig.ENV_DEFAULT_BUCKET_BASE, "it-iggy"),
                Map.entry(RepoServiceConfig.ENV_PURGE_INTERVAL_MS, "25"),
                Map.entry(RepoOutboxConfig.ENV_OUTBOX_TRANSPORT, "iggy"),
                Map.entry(RepoOutboxConfig.ENV_IGGY_HOST, IGGY.host()),
                Map.entry(RepoOutboxConfig.ENV_IGGY_PORT, Integer.toString(IGGY.tcpPort())),
                Map.entry(RepoOutboxConfig.ENV_IGGY_USERNAME, IGGY.username()),
                Map.entry(RepoOutboxConfig.ENV_IGGY_PASSWORD, IGGY.password()),
                Map.entry(RepoOutboxConfig.ENV_IGGY_STREAM, stream),
                Map.entry(RepoOutboxConfig.ENV_IGGY_TOPIC, topic)));

        NodeAddress addrA = address(account, "doc-a");
        NodeAddress addrB = address(account, "doc-b");

        try (RepoServices services = RepoServices.build(config)) {
            String serverName = "repo-iggy-it-" + UUID.randomUUID();
            services.startInProcess(serverName);
            services.startLifecycle();
            ManagedChannel channel =
                    InProcessChannelBuilder.forName(serverName).directExecutor().build();
            try {
                DriveServiceGrpc.newBlockingStub(channel).createDrive(
                        CreateDriveRequest.newBuilder()
                                .setName("intake")
                                .setAccountId(account)
                                .setDriveType(DriveType.DRIVE_TYPE_INTAKE)
                                .build());
                DocumentServiceGrpc.DocumentServiceBlockingStub docs =
                        DocumentServiceGrpc.newBlockingStub(channel);
                docs.saveDocument(saveRequest("op-a1", addrA, "First Document"));
                docs.saveDocument(saveRequest("op-b1", addrB, "Second Document"));
            } finally {
                channel.shutdownNow();
            }

            try (IggyTcpClient rawClient = IGGY.newLoggedInTcpClient()) {
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                PolledMessages polled = null;
                while (System.nanoTime() < deadline) {
                    PolledMessages candidate = rawClient.messages().pollMessages(
                            StreamId.of(stream),
                            TopicId.of(topic),
                            Optional.of(0L),
                            Consumer.of(1L),
                            PollingStrategy.first(),
                            10L,
                            false);
                    if (candidate.messages().size() >= 2) {
                        polled = candidate;
                        break;
                    }
                    Thread.sleep(50);
                }
                assertThat(polled).as("both DocumentEvent records arrive on Apache Iggy").isNotNull();
                assertThat(polled.messages()).hasSize(2);

                Message firstMsg = polled.messages().get(0);
                Message secondMsg = polled.messages().get(1);
                DocumentEvent eventA = DocumentEvent.parseFrom(firstMsg.payload());
                DocumentEvent eventB = DocumentEvent.parseFrom(secondMsg.payload());
                assertThat(firstMsg.payload()).isEqualTo(eventA.toByteArray());
                assertThat(secondMsg.payload()).isEqualTo(eventB.toByteArray());
                assertThat(eventA.getOperationId()).isEqualTo("op-a1");
                assertThat(eventA.getAddress()).isEqualTo(addrA);
                assertThat(eventA.getRevision()).isEqualTo(1L);
                assertThat(eventB.getOperationId()).isEqualTo("op-b1");
                assertThat(eventB.getAddress()).isEqualTo(addrB);
                assertThat(eventB.getRevision()).isEqualTo(1L);

                HeaderKey schemaKey = HeaderKey.fromString(IggySchemaHeaders.SCHEMA_HEADER_KEY);
                HeaderKey recordKey = HeaderKey.fromString(IggySchemaHeaders.RECORD_KEY_HEADER_KEY);
                for (Message msg : polled.messages()) {
                    HeaderValue rawSchema = msg.userHeaders().get(schemaKey);
                    assertThat(rawSchema).isNotNull();
                    assertThat(rawSchema.kind()).isEqualTo(HeaderKind.Raw);
                    IggySchemaHeader decoded = IggySchemaHeaders.decode(rawSchema.asRaw());
                    IggySchemaHeaders.verifyMatches(decoded, DocumentEvent.getDescriptor(), true);
                }
                assertThat(firstMsg.userHeaders().get(recordKey).asString())
                        .isEqualTo(CatalogRecords.eventKey(addrA));
                assertThat(secondMsg.userHeaders().get(recordKey).asString())
                        .isEqualTo(CatalogRecords.eventKey(addrB));
            }
        }
    }

    @Test
    void invalidDocumentEventIsRefusedBeforeReachingApacheIggyTopic() throws Exception {
        String stream = "repo-invalid-" + UUID.randomUUID();
        String topic = "doc-events-" + UUID.randomUUID();
        DocumentEvent kindless = accessioned("event-bad", "doc-bad").toBuilder().clearKind().build();
        DocumentEvent valid = accessioned(UUID.randomUUID().toString(), "doc-ok");

        try (IggyOutboxPublisher publisher =
                new IggyOutboxPublisher(IGGY.endpointConfig(stream), topic)) {
            assertThatThrownBy(() -> publisher.publish("key-bad", kindless))
                    .isInstanceOf(ValidationResult.ValidationException.class)
                    .hasMessageContaining("event-kind-required");
            publisher.publish("key-ok", valid);
        }

        try (IggyTcpClient rawClient = IGGY.newLoggedInTcpClient()) {
            PolledMessages polled = rawClient.messages().pollMessages(
                    StreamId.of(stream),
                    TopicId.of(topic),
                    Optional.of(0L),
                    Consumer.of(1L),
                    PollingStrategy.first(),
                    10L,
                    false);
            assertThat(polled.messages()).hasSize(1);
            assertThat(DocumentEvent.parseFrom(polled.messages().getFirst().payload()))
                    .isEqualTo(valid);
        }
    }

    private static NodeAddress address(String account, String docId) {
        return NodeAddress.newBuilder()
                .setAccountId(account)
                .setGraphId("intake:" + account)
                .setGraphAddressId(DATASOURCE)
                .setDocId(docId)
                .build();
    }

    private static SaveDocumentRequest saveRequest(
            String operationId, NodeAddress address, String title) {
        Document document = Document.newBuilder()
                .setDocId(address.getDocId())
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(address.getAccountId())
                        .setDatasourceId(DATASOURCE)
                        .setSecurity(DocumentSecurity.newBuilder()
                                .addPermissions(AccessRule.newBuilder()
                                        .setIdentityType("public")
                                        .setIdentity("public")
                                        .setAccess(Access.ACCESS_READ))))
                .setSearchMetadata(SearchMetadata.newBuilder().setTitle(title))
                .build();
        return SaveDocumentRequest.newBuilder()
                .setOperationId(operationId)
                .setTarget(DocumentTarget.newBuilder().setAddress(address))
                .setExpected(ExpectedRevision.newBuilder().setNone(true))
                .setDocument(document)
                .addWrites(PartWrite.newBuilder()
                        .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .setAction(WriteAction.WRITE_ACTION_PUT))
                .setOwner(SaveOwner.newBuilder()
                        .setIntake(IntakeOrigin.newBuilder().setDatasourceId(DATASOURCE)))
                .build();
    }
}
