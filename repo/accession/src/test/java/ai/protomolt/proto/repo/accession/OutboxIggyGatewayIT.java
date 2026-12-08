package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.kafka.wire.iggy.IggyKafkaGateway;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * {@link OutboxKafkaContract} on Apache Iggy through its Kafka gateway: the relay's
 * idempotent producer and the validating consumer speak Kafka to the gateway, and Iggy stores
 * the records. Opt-in with {@code PROTOMOLT_INTEGRATION_IGGY=true}
 * ({@code .forgejo/workflows/iggy-integration.yml}).
 */
@Testcontainers
class OutboxIggyGatewayIT extends OutboxKafkaContract {
    @Container static final IggyKafkaGateway IGGY = new IggyKafkaGateway();

    @Override String bootstrapServers() { return IGGY.bootstrapServers(); }
}
