package ai.protomolt.proto.kafka.wire.iggy;

import com.github.dockerjava.api.model.Capability;
import com.github.dockerjava.api.model.Ulimit;
import java.time.Duration;
import java.util.List;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.lifecycle.Startable;
import org.testcontainers.utility.DockerImageName;

/**
 * An Apache Iggy server with Iggy's Kafka gateway in front of it, for running protomolt's Kafka
 * suites against Iggy. Kafka clients reach the gateway at {@link #bootstrapServers()};
 * the gateway bridges Produce, Fetch, Metadata, topic admin and consumer-group coordination to
 * the server as its root user.
 *
 * <p>Both images come from the version catalog through the root build's system properties
 * {@code protomolt.test.iggy.server.image} and {@code protomolt.test.iggy.kafka.gateway.image}.
 * There is no fallback tag: a run outside Gradle without them fails at construction.</p>
 *
 * <p>The gateway must advertise the address a client on the host dials, which is the mapped
 * port and is known only after the container starts. Its command therefore waits for an
 * environment file that {@link IggyGatewayContainer#containerIsStarting} copies in once the port is
 * mapped, the same order Testcontainers' own Kafka module uses.</p>
 */
public final class IggyKafkaGateway implements Startable {

    /** Root password of the throwaway server; never reused outside this fixture. */
    private static final String ROOT_PASSWORD = "protomolt-iggy-it";
    private static final String SERVER_ALIAS = "iggy";
    private static final int SERVER_TCP_PORT = 8090;
    private static final int KAFKA_PORT = 9093;
    private static final int GATEWAY_HTTP_PORT = 9096;
    private static final String ADVERTISE_FILE = "/tmp/protomolt-advertise.env";

    private final Network network = Network.newNetwork();
    private final GenericContainer<?> server;
    private final IggyGatewayContainer gateway;

    public IggyKafkaGateway() {
        DockerImageName serverImage = DockerImageName.parse(requiredImage("protomolt.test.iggy.server.image"));
        DockerImageName gatewayImage =
                DockerImageName.parse(requiredImage("protomolt.test.iggy.kafka.gateway.image"));

        // The settings the gateway's own docker-compose.yml gives the server: SYS_NICE and an
        // unlimited memlock for its io_uring runtime, seccomp off so io_uring is not filtered,
        // and every listener on the wildcard address so the gateway can dial it by alias.
        server = new GenericContainer<>(serverImage)
                .withNetwork(network)
                .withNetworkAliases(SERVER_ALIAS)
                .withEnv("IGGY_ROOT_USERNAME", "iggy")
                .withEnv("IGGY_ROOT_PASSWORD", ROOT_PASSWORD)
                .withEnv("IGGY_NODE_ADVERTISED_ADDRESS", SERVER_ALIAS)
                .withEnv("IGGY_TCP_ADDRESS", "0.0.0.0:" + SERVER_TCP_PORT)
                .withEnv("IGGY_HTTP_ADDRESS", "0.0.0.0:3000")
                .withEnv("IGGY_QUIC_ADDRESS", "0.0.0.0:8080")
                .withEnv("IGGY_WEBSOCKET_ADDRESS", "0.0.0.0:8092")
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                        .withCapAdd(Capability.SYS_NICE)
                        .withSecurityOpts(List.of("seccomp=unconfined"))
                        .withUlimits(List.of(new Ulimit("memlock", -1L, -1L))))
                .waitingFor(Wait.forSuccessfulCommand("/usr/local/bin/iggy ping")
                        .withStartupTimeout(Duration.ofSeconds(120)));

        gateway = new IggyGatewayContainer(gatewayImage, KAFKA_PORT, ADVERTISE_FILE);
        gateway.withNetwork(network)
                .dependsOn(server)
                .withExposedPorts(KAFKA_PORT, GATEWAY_HTTP_PORT)
                .withEnv("IGGY_KAFKA_IGGY_ADDR", SERVER_ALIAS + ":" + SERVER_TCP_PORT)
                .withEnv("IGGY_KAFKA_IGGY_USERNAME", "iggy")
                .withEnv("IGGY_KAFKA_IGGY_PASSWORD", ROOT_PASSWORD)
                // The suites name fresh topics per test and some let the producer create them,
                // as a Kafka broker with auto-creation on would.
                .withEnv("IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED", "true")
                .withCommand("sh", "-c", "while [ ! -f " + ADVERTISE_FILE + " ]; do sleep 0.1; done; . "
                        + ADVERTISE_FILE + "; exec /iggy-gateway-kafka")
                // /ready answers once the gateway's bridge has logged in to the server.
                .waitingFor(Wait.forHttp("/ready").forPort(GATEWAY_HTTP_PORT)
                        .withStartupTimeout(Duration.ofSeconds(120)));
    }

    /** The {@code bootstrap.servers} value for Kafka clients on the host. */
    public String bootstrapServers() {
        return gateway.getHost() + ":" + gateway.getMappedPort(KAFKA_PORT);
    }

    @Override
    public void start() {
        gateway.start();
    }

    @Override
    public void stop() {
        try {
            gateway.stop();
        } finally {
            try {
                server.stop();
            } finally {
                network.close();
            }
        }
    }

    private static String requiredImage(String property) {
        String image = System.getProperty(property);
        if (image == null || image.isBlank()) {
            throw new IllegalStateException("system property " + property
                    + " is not set; run the suite through Gradle, which injects it from gradle/libs.versions.toml");
        }
        return image;
    }
}
