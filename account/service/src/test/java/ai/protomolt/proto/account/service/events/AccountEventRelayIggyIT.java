package ai.protomolt.proto.account.service.events;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.account.service.AccountOutboxConfig;
import ai.protomolt.proto.account.service.AccountServiceConfig;
import ai.protomolt.proto.account.service.AccountServices;
import ai.protomolt.proto.account.service.store.AccountDatabase;
import ai.protomolt.proto.account.service.store.AccountRecord;
import ai.protomolt.proto.account.service.store.AccountStoreConfig;
import ai.protomolt.proto.account.v1.AccountEvent;
import ai.protomolt.proto.account.v1.AccountServiceGrpc;
import ai.protomolt.proto.account.v1.AccountStatus;
import ai.protomolt.proto.account.v1.CreateAccountRequest;
import ai.protomolt.proto.iggy.IggySchemaHeaders;
import ai.protomolt.proto.iggy.testing.IggyServerContainer;
import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import ai.protomolt.proto.repo.v1.CreateDriveRequest;
import ai.protomolt.proto.repo.v1.CreateDriveResponse;
import ai.protomolt.proto.repo.v1.Drive;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.Instant;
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
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Live Testcontainers verification of {@link AccountEventRelay},
 * {@link IggyAccountEventPublisher}, and {@link AccountServices} against PostgreSQL and
 * a real {@code apache/iggy} server over native binary TCP
 * (opt-in with {@code PROTOMOLT_INTEGRATION_IGGY=true}).
 */
@Testcontainers
class AccountEventRelayIggyIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");

    @Container
    static final IggyServerContainer IGGY = new IggyServerContainer();

    @Test
    void relayDrainsPendingAccountEventsToApacheIggyOverPublisherSeam() throws Exception {
        String stream = "acct-stream-" + UUID.randomUUID();
        String topic = "acct-events-" + UUID.randomUUID();
        String accountId = "acct-" + UUID.randomUUID();

        AccountStoreConfig storeConfig = new AccountStoreConfig(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        AccountEventRecord enqueued;
        try (AccountDatabase database = new AccountDatabase(storeConfig);
                IggyAccountEventPublisher publisher =
                        new IggyAccountEventPublisher(IGGY.endpointConfig(stream), topic)) {
            JdbcAccountEventOutbox outbox = new JdbcAccountEventOutbox(database);
            database.inTransaction(c -> {
                try {
                    c.createStatement().execute("DELETE FROM account_events_outbox");
                } catch (java.sql.SQLException e) {
                    throw new RuntimeException(e);
                }
                return null;
            });
            AccountRecord row = new AccountRecord();
            row.accountId = accountId;
            row.displayName = "Account " + accountId;
            row.status = AccountStatus.ACCOUNT_STATUS_ACTIVE;
            row.metadata = Map.of("tier", "gold");
            enqueued = AccountEventFactory.created(row, Instant.now());
            database.inTransaction(c -> {
                outbox.enqueue(c, enqueued);
                return null;
            });

            AccountEventRelay relay = new AccountEventRelay(outbox);
            assertThat(relay.relayOnce(publisher, 50)).isEqualTo(1);
            assertThat(outbox.findById(enqueued.eventId).orElseThrow().status)
                    .isEqualTo(AccountEventRecord.STATUS_PUBLISHED);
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
            Message wire = polled.messages().getFirst();
            assertThat(wire.payload()).isEqualTo(enqueued.payload);
            AccountEvent parsed = AccountEvent.parseFrom(wire.payload());
            assertThat(parsed.getEventId()).isEqualTo(enqueued.eventId.toString());
            assertThat(parsed.getCreated().getAccountId()).isEqualTo(accountId);
            assertThat(parsed.getCreated().getMetadataMap()).containsEntry("tier", "gold");

            HeaderValue schemaVal = wire.userHeaders()
                    .get(HeaderKey.fromString(IggySchemaHeaders.SCHEMA_HEADER_KEY));
            assertThat(schemaVal).isNotNull();
            assertThat(schemaVal.kind()).isEqualTo(HeaderKind.Raw);
            IggySchemaHeader header = IggySchemaHeaders.decode(schemaVal.asRaw());
            IggySchemaHeaders.verifyMatches(header, AccountEvent.getDescriptor(), true);
            assertThat(wire.userHeaders()
                            .get(HeaderKey.fromString(IggySchemaHeaders.RECORD_KEY_HEADER_KEY))
                            .asString())
                    .isEqualTo(accountId);
        }
    }

    @Test
    void accountServicesLifecycleRelaysCreatedAccountToApacheIggyEndToEnd() throws Exception {
        String repoServerName = "stub-repo-" + UUID.randomUUID();
        String acctServerName = "acct-srv-" + UUID.randomUUID();
        String stream = "acct-svc-stream-" + UUID.randomUUID();
        String topic = "acct-svc-events-" + UUID.randomUUID();
        String accountId = "acct-live-" + UUID.randomUUID();

        Server stubRepo = InProcessServerBuilder.forName(repoServerName)
                .directExecutor()
                .addService(new DriveServiceGrpc.DriveServiceImplBase() {
                    @Override
                    public void createDrive(
                            CreateDriveRequest request,
                            StreamObserver<CreateDriveResponse> responseObserver) {
                        responseObserver.onNext(CreateDriveResponse.newBuilder()
                                .setDrive(Drive.newBuilder()
                                        .setAccountId(request.getAccountId())
                                        .setName(request.getName())
                                        .build())
                                .build());
                        responseObserver.onCompleted();
                    }
                })
                .build()
                .start();
        try {
            AccountStoreConfig storeConfig = new AccountStoreConfig(
                    POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
            AccountServiceConfig config = new AccountServiceConfig(
                    0,
                    storeConfig,
                    "inprocess:" + repoServerName,
                    null,
                    AccountServiceConfig.DEFAULT_KAFKA_TOPIC,
                    null,
                    true,
                    25L,
                    AccountOutboxConfig.iggy(IGGY.endpointConfig(stream), topic));

            try (AccountServices services = AccountServices.build(config)) {
                services.startInProcess(acctServerName);
                services.startLifecycle();
                ManagedChannel ch = InProcessChannelBuilder.forName(acctServerName)
                        .directExecutor()
                        .build();
                try {
                    AccountServiceGrpc.newBlockingStub(ch).createAccount(
                            CreateAccountRequest.newBuilder()
                                    .setAccountId(accountId)
                                    .setDisplayName("Live Iggy Account")
                                    .build());
                } finally {
                    ch.shutdownNow();
                }

                // Wait for the background virtual-thread relay loop to publish to Apache Iggy.
                try (IggyTcpClient rawClient = IGGY.newLoggedInTcpClient()) {
                    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                    PolledMessages found = null;
                    while (System.nanoTime() < deadline) {
                        PolledMessages candidate = rawClient.messages().pollMessages(
                                StreamId.of(stream),
                                TopicId.of(topic),
                                Optional.of(0L),
                                Consumer.of(1L),
                                PollingStrategy.first(),
                                10L,
                                false);
                        if (!candidate.messages().isEmpty()) {
                            found = candidate;
                            break;
                        }
                        Thread.sleep(50);
                    }
                    assertThat(found).isNotNull();
                    AccountEvent event = AccountEvent.parseFrom(found.messages().getFirst().payload());
                    assertThat(event.getCreated().getAccountId()).isEqualTo(accountId);
                }
            }
        } finally {
            stubRepo.shutdownNow();
        }
    }
}
