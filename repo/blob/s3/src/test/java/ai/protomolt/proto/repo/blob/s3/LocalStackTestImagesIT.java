package ai.protomolt.proto.repo.blob.s3;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.testcontainers.utility.DockerImageName;

/** Constructing a LocalStack container discovers the Docker socket, even before startup. */
class LocalStackTestImagesIT {

    @Test
    void eachSuiteGetsItsOwnContainerWithOneStartupRetry() {
        try (var first = LocalStackTestImages.s3Container();
             var second = LocalStackTestImages.s3Container()) {
            assertThat(first).isNotSameAs(second);
            assertThat(first.getStartupAttempts()).isEqualTo(2);
            assertThat(second.getStartupAttempts()).isEqualTo(2);
        }
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void explicitMirrorPassesContainerValidationWithoutPullingAnImage() {
        String previous = System.getProperty(LocalStackTestImages.IMAGE_PROPERTY);
        try {
            System.setProperty(LocalStackTestImages.IMAGE_PROPERTY,
                    "registry.example.internal/localstack-mirror:custom-4");
            LocalStackTestImages.image().assertCompatibleWith(DockerImageName.parse("localstack/localstack"));
            try (var container = LocalStackTestImages.s3Container()) {
                assertThat(container.getStartupAttempts()).isEqualTo(2);
            }
        } finally {
            if (previous == null) {
                System.clearProperty(LocalStackTestImages.IMAGE_PROPERTY);
            } else {
                System.setProperty(LocalStackTestImages.IMAGE_PROPERTY, previous);
            }
        }
    }
}
