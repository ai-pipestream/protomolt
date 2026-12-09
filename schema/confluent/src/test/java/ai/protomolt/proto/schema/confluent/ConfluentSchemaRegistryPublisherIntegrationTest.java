package ai.protomolt.proto.schema.confluent;

import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Runs the Confluent publisher suite against a Testcontainers Redpanda, which serves the
 * Confluent Schema Registry API on 8081; Docker is required.
 */
@Testcontainers
class ConfluentSchemaRegistryPublisherIntegrationTest extends AbstractConfluentPublisherIntegrationTest {

    @Container
    static final RedpandaContainer REGISTRY = new RedpandaContainer(
            DockerImageName.parse(System.getProperty(
                    "protomolt.test.redpanda.image",
                    "docker.redpanda.com/redpandadata/redpanda:v26.3.2")))
            .waitingFor(Wait.forHttp("/subjects").forPort(8081).forStatusCode(200));

    @Override
    String registryBaseUrl() {
        return REGISTRY.getSchemaRegistryAddress();
    }
}
