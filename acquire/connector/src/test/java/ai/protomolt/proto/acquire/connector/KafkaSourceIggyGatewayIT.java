package ai.protomolt.proto.acquire.connector;

import ai.protomolt.proto.kafka.wire.iggy.IggyKafkaGateway;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.InMemorySchemaRegistryStore;
import ai.protomolt.proto.registry.service.SchemaRegistryServer;
import ai.protomolt.proto.registry.service.SchemaRegistryServerConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * {@link KafkaSourceLiveContract} on Apache Iggy through its Kafka gateway (#924). Iggy has no
 * schema registry, so the Confluent-format test registers against protomolt's own
 * {@link SchemaRegistryServer} over an in-memory store with the compatibility gate armed.
 * Opt-in with {@code PROTOMOLT_INTEGRATION_IGGY=true}.
 */
@Testcontainers
class KafkaSourceIggyGatewayIT extends KafkaSourceLiveContract {

    @Container
    static final IggyKafkaGateway IGGY = new IggyKafkaGateway();

    private static SchemaRegistryServer registry;

    @BeforeAll
    static void startRegistry() {
        registry = new SchemaRegistryServer(SchemaRegistryServerConfig.defaults().withHost("127.0.0.1").withPort(0),
                new InMemorySchemaRegistryStore(new CompatibilityWriteGate()));
        registry.start();
    }

    @AfterAll
    static void stopRegistry() {
        registry.close();
    }

    @Override
    String bootstrap() {
        return IGGY.bootstrapServers();
    }

    @Override
    String schemaRegistryUrl() {
        return "http://127.0.0.1:" + registry.actualPort();
    }
}
