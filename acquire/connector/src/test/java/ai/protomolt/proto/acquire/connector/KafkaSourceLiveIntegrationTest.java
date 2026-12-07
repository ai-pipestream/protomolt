package ai.protomolt.proto.acquire.connector;

import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

/** {@link KafkaSourceLiveContract} on Redpanda, with Redpanda's built-in schema registry. */
@Testcontainers
class KafkaSourceLiveIntegrationTest extends KafkaSourceLiveContract {

    // The module has no no-arg constructor and no default tag; this is the baseline
    // image its own test suite pins (also its minimum supported version).
    @Container
    static final RedpandaContainer KAFKA = new RedpandaContainer(
            DockerImageName.parse(System.getProperty(
                    "protomolt.test.redpanda.image",
                    "docker.redpanda.com/redpandadata/redpanda:v26.3.1")));

    @Override
    String bootstrap() {
        return KAFKA.getBootstrapServers();
    }

    @Override
    String schemaRegistryUrl() {
        return KAFKA.getSchemaRegistryAddress();
    }
}
