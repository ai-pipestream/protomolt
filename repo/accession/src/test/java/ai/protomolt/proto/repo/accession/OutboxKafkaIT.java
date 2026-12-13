package ai.protomolt.proto.repo.accession;

import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

/** {@link OutboxKafkaContract} on a Redpanda broker. */
@Testcontainers
class OutboxKafkaIT extends OutboxKafkaContract {
    // Same baseline image as the service eventing lane (testcontainers' own pinned tag).
    @Container static final RedpandaContainer REDPANDA = new RedpandaContainer(
            DockerImageName.parse(System.getProperty(
                    "protomolt.test.redpanda.image",
                    "docker.redpanda.com/redpandadata/redpanda:v26.3.2")));

    @Override String bootstrapServers() { return REDPANDA.getBootstrapServers(); }
}
