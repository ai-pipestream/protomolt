package ai.protomolt.proto.repo.blob.s3;

import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Creates an isolated S3 container for each integration suite. Gradle supplies the image
 * from the version catalog. IDE runs use the same Community release without credentials.
 */
public final class LocalStackTestImages {

    /**
     * System property injected unconditionally from {@code gradle/libs.versions.toml} so tests can
     * verify {@link #DEFAULT_IMAGE} stays aligned even when {@link #IMAGE_PROPERTY} is overridden.
     */
    static final String CATALOG_IMAGE_PROPERTY = "protomolt.test.localstack.catalogImage";

    /** System property injected by the root Gradle build to select the LocalStack image. */
    static final String IMAGE_PROPERTY = "protomolt.test.localstack.image";

    /** Fallback unauthenticated Community image used when {@link #IMAGE_PROPERTY} is unset. */
    static final String DEFAULT_IMAGE = "localstack/localstack:4.14.0";

    /** LocalStack service name enabled for S3 integration fixtures. */
    static final String S3_SERVICE = "s3";

    private LocalStackTestImages() {}

    /**
     * Resolves the configured LocalStack image reference string from {@link #IMAGE_PROPERTY} or
     * {@link #DEFAULT_IMAGE}.
     *
     * @return non-blank Docker image reference
     * @throws IllegalArgumentException if {@link #IMAGE_PROPERTY} is set to an empty or blank value
     */
    static String imageName() {
        return resolveImageName(System.getProperty(IMAGE_PROPERTY));
    }

    /**
     * Validates and normalizes an optional raw property value into a LocalStack Docker image
     * reference string.
     *
     * @param configuredProperty raw system property value, or {@code null} when unset
     * @return trimmed Docker image reference
     * @throws IllegalArgumentException if {@code configuredProperty} is non-null and blank
     */
    static String resolveImageName(String configuredProperty) {
        if (configuredProperty == null) {
            return DEFAULT_IMAGE;
        }
        String trimmed = configuredProperty.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException(IMAGE_PROPERTY + " must not be blank");
        }
        return trimmed;
    }

    /**
     * Resolves the configured LocalStack {@link DockerImageName} from {@link #IMAGE_PROPERTY} or
     * {@link #DEFAULT_IMAGE}.
     *
     * @return parsed Docker image reference
     * @throws IllegalArgumentException if {@link #IMAGE_PROPERTY} is set to an empty or blank value
     */
    static DockerImageName image() {
        // The explicit image property can point to a mirror under another repository name.
        return DockerImageName.parse(imageName()).asCompatibleSubstituteFor("localstack/localstack");
    }

    /**
     * Creates a new {@link LocalStackContainer} configured with the {@link #S3_SERVICE} service.
     *
     * @return S3-enabled LocalStack container using {@link #image()}
     */
    public static LocalStackContainer s3Container() {
        // Retry a failed container launch once, before JUnit runs any test or writes S3 data.
        return new LocalStackContainer(image()).withServices(S3_SERVICE).withStartupAttempts(2);
    }
}
