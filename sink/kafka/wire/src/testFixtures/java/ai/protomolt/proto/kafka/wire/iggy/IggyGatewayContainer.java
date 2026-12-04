package ai.protomolt.proto.kafka.wire.iggy;

import com.github.dockerjava.api.command.InspectContainerResponse;
import java.nio.charset.StandardCharsets;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;

/**
 * The Kafka gateway container of {@link IggyKafkaGateway}. Once Docker has mapped the Kafka
 * port, it copies in the environment file the gateway's command waits for, naming the host and
 * mapped port the gateway advertises to clients.
 */
final class IggyGatewayContainer extends GenericContainer<IggyGatewayContainer> {

    private final int kafkaPort;
    private final String advertiseFile;

    IggyGatewayContainer(DockerImageName image, int kafkaPort, String advertiseFile) {
        super(image);
        this.kafkaPort = kafkaPort;
        this.advertiseFile = advertiseFile;
    }

    @Override
    protected void containerIsStarting(InspectContainerResponse containerInfo) {
        super.containerIsStarting(containerInfo);
        String advertise = "export IGGY_KAFKA_ADVERTISED_HOST=" + getHost() + "\n"
                + "export IGGY_KAFKA_ADVERTISED_PORT=" + getMappedPort(kafkaPort) + "\n";
        copyFileToContainer(Transferable.of(advertise.getBytes(StandardCharsets.UTF_8), 0644), advertiseFile);
    }
}
