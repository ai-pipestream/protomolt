package ai.protomolt.proto.schema.confluent;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * Runs Apicurio Registry with the production profile. A successful response from
 * the native v3 system information endpoint signals that the registry is ready.
 */
final class ApicurioRegistryContainer extends GenericContainer<ApicurioRegistryContainer> {

    private static final int REGISTRY_PORT = 8080; // inside the container

    ApicurioRegistryContainer() {
        super(DockerImageName.parse(image()));
        withExposedPorts(REGISTRY_PORT);
        withEnv("QUARKUS_PROFILE", "prod");
        waitingFor(Wait.forHttp("/apis/registry/v3/system/info").forPort(REGISTRY_PORT));
    }

    /**
     * The image to boot, which the root build supplies from {@code apicurio-image} in the
     * version catalog. There is no fallback, so a run without it cannot test some other
     * registry; set the property by hand when running outside Gradle.
     */
    static String image() {
        String image = System.getProperty("protomolt.test.apicurio.image");
        if (image == null || image.isBlank()) {
            throw new IllegalStateException("system property protomolt.test.apicurio.image is not set; "
                    + "it is apicurio/apicurio-registry:<apicurio-image in gradle/libs.versions.toml>");
        }
        return image;
    }

    /** Base URL on the host; append {@code /apis/registry/v3} or {@code /apis/ccompat/v7}. */
    String getUrl() {
        return String.format("http://%s:%s", getHost(), getMappedPort(REGISTRY_PORT));
    }
}
