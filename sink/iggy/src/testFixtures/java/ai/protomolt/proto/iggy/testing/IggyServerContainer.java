package ai.protomolt.proto.iggy.testing;

import ai.protomolt.proto.iggy.IggyEndpointConfig;
import com.github.dockerjava.api.model.Capability;
import com.github.dockerjava.api.model.Ulimit;
import java.time.Duration;
import java.util.List;
import org.apache.iggy.Iggy;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.lifecycle.Startable;
import org.testcontainers.utility.DockerImageName;

/**
 * Throwaway Apache Iggy server container exposing its native binary TCP listener on
 * port {@code 8090} for integration suites gated by {@code PROTOMOLT_INTEGRATION_IGGY=true}.
 *
 * <p>Reads the pinned {@code protomolt.test.iggy.sdk.server.image} system property injected
 * from {@code gradle/libs.versions.toml}. Unlike {@code IggyKafkaGateway}, this fixture
 * starts only the Iggy server itself with no Kafka gateway in front of it.</p>
 */
public final class IggyServerContainer implements Startable {

    private static final String ROOT_USERNAME = "iggy";
    private static final String ROOT_PASSWORD = "protomolt-iggy-native-it";
    private static final int SERVER_TCP_PORT = 8090;

    private final GenericContainer<?> server;

    public IggyServerContainer() {
        DockerImageName serverImage =
                DockerImageName.parse(requiredImage("protomolt.test.iggy.sdk.server.image"));
        // Bind only the native binary TCP listener on the wildcard address; HTTP, QUIC, and
        // WebSocket remain on their 127.0.0.1 loopback defaults inside the container.
        server = new GenericContainer<>(serverImage)
                .withExposedPorts(SERVER_TCP_PORT)
                .withEnv("IGGY_ROOT_USERNAME", ROOT_USERNAME)
                .withEnv("IGGY_ROOT_PASSWORD", ROOT_PASSWORD)
                .withEnv("IGGY_NODE_ADVERTISED_ADDRESS", "127.0.0.1")
                .withEnv("IGGY_TCP_ADDRESS", "0.0.0.0:" + SERVER_TCP_PORT)
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                        .withCapAdd(Capability.SYS_NICE)
                        .withSecurityOpts(List.of("seccomp=unconfined"))
                        .withUlimits(List.of(new Ulimit("memlock", -1L, -1L))))
                .waitingFor(Wait.forSuccessfulCommand("/usr/local/bin/iggy ping")
                        .withStartupTimeout(Duration.ofSeconds(120)));
    }

    /** Hostname reachable by TCP clients on the test runner. */
    public String host() {
        return server.getHost();
    }

    /** Mapped native binary TCP port for Iggy SDK clients on the test runner. */
    public int tcpPort() {
        return server.getMappedPort(SERVER_TCP_PORT);
    }

    /** Root username configured on the throwaway server. */
    public String username() {
        return ROOT_USERNAME;
    }

    /** Root password configured on the throwaway server. */
    public String password() {
        return ROOT_PASSWORD;
    }

    /** Builds a plaintext {@link IggyEndpointConfig} targeting {@code stream} on this server. */
    public IggyEndpointConfig endpointConfig(String stream) {
        return IggyEndpointConfig.plaintext(host(), tcpPort(), ROOT_USERNAME, ROOT_PASSWORD, stream);
    }

    /** Opens and logs in a direct Apache Iggy Java SDK blocking TCP client for raw wire verification. */
    public IggyTcpClient newLoggedInTcpClient() {
        return Iggy.tcpClientBuilder()
                .blocking()
                .host(host())
                .port(tcpPort())
                .credentials(ROOT_USERNAME, ROOT_PASSWORD)
                .buildAndLogin();
    }

    @Override
    public void start() {
        server.start();
    }

    @Override
    public void stop() {
        server.stop();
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
