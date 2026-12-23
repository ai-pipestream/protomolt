package ai.protomolt.proto.search.index.qdrant;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

/** The Qdrant both live suites boot, with its gRPC port exposed. */
final class QdrantContainer extends GenericContainer<QdrantContainer> {

    private static final int GRPC_PORT = 6334; // inside the container

    QdrantContainer() {
        super(DockerImageName.parse(image()));
        withExposedPorts(GRPC_PORT);
    }

    /**
     * The image to boot, which the root build supplies from {@code qdrant-image} in the
     * version catalog. There is no fallback, so a run without it cannot test some other
     * Qdrant; set the property by hand when running outside Gradle.
     */
    static String image() {
        String image = System.getProperty("protomolt.test.qdrant.image");
        if (image == null || image.isBlank()) {
            throw new IllegalStateException("system property protomolt.test.qdrant.image is not set; "
                    + "it is qdrant/qdrant:<qdrant-image in gradle/libs.versions.toml>");
        }
        return image;
    }

    /** The gRPC port on the host. */
    int grpcPort() {
        return getMappedPort(GRPC_PORT);
    }
}
