package ai.protomolt.proto.schema.confluent;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * Runs Apicurio Registry with the production profile. A successful response from
 * the native v3 system information endpoint signals that the registry is ready.
 */
final class ApicurioRegistryContainer extends GenericContainer<ApicurioRegistryContainer> {

    // The root build injects the catalog's apicurio-image version as a system property;
    // the literal is only the fallback for IDE runs outside Gradle.
    static final String IMAGE =
            System.getProperty("protomolt.test.apicurio.image", "apicurio/apicurio-registry:3.4.1");

    private static final int REGISTRY_PORT = 8080; // inside the container

    ApicurioRegistryContainer() {
        super(DockerImageName.parse(IMAGE));
        withExposedPorts(REGISTRY_PORT);
        withEnv("QUARKUS_PROFILE", "prod");
        waitingFor(Wait.forHttp("/apis/registry/v3/system/info").forPort(REGISTRY_PORT));
    }

    /** Base URL on the host; append {@code /apis/registry/v3} or {@code /apis/ccompat/v7}. */
    String getUrl() {
        return String.format("http://%s:%s", getHost(), getMappedPort(REGISTRY_PORT));
    }
}
