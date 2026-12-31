package ai.protomolt.proto.repo.blob.s3;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Unit tests verifying LocalStack S3 fixture image reference resolution, catalog alignment, custom
 * system property overrides, whitespace trimming, and blank override rejection in
 * {@link LocalStackTestImages}.
 */
class LocalStackTestImagesTest {

    private static final String CUSTOM_IMAGE_OVERRIDE =
            "registry.example.internal/localstack-mirror:custom-4";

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
    void unsetPropertyResolvesDefaultCommunityImage() {
        assertThat(LocalStackTestImages.resolveImageName(null))
                .isEqualTo(LocalStackTestImages.DEFAULT_IMAGE);
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void gradleInjectedSystemPropertyMatchesDefaultFallback() {
        String catalogInjected = System.getProperty(LocalStackTestImages.CATALOG_IMAGE_PROPERTY);
        if (catalogInjected != null) {
            assertThat(catalogInjected.trim()).isEqualTo(LocalStackTestImages.DEFAULT_IMAGE);
        }
        String activeProperty = System.getProperty(LocalStackTestImages.IMAGE_PROPERTY);
        String expectedActive =
                activeProperty != null ? activeProperty.trim() : LocalStackTestImages.DEFAULT_IMAGE;
        assertThat(LocalStackTestImages.imageName()).isEqualTo(expectedActive);
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void imageNameHonorsCustomSystemPropertyOverride() {
        String previous = System.getProperty(LocalStackTestImages.IMAGE_PROPERTY);
        try {
            System.setProperty(
                    LocalStackTestImages.IMAGE_PROPERTY, "  " + CUSTOM_IMAGE_OVERRIDE + "  ");
            assertThat(LocalStackTestImages.imageName()).isEqualTo(CUSTOM_IMAGE_OVERRIDE);
            assertThat(LocalStackTestImages.image().asCanonicalNameString())
                    .isEqualTo(CUSTOM_IMAGE_OVERRIDE);
        } finally {
            if (previous == null) {
                System.clearProperty(LocalStackTestImages.IMAGE_PROPERTY);
            } else {
                System.setProperty(LocalStackTestImages.IMAGE_PROPERTY, previous);
            }
        }
    }

    @Test
    void overridePropertyTrimsSurroundingWhitespace() {
        String customOverride = "  " + LocalStackTestImages.DEFAULT_IMAGE + "  ";
        assertThat(LocalStackTestImages.resolveImageName(customOverride))
                .isEqualTo(LocalStackTestImages.DEFAULT_IMAGE);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "\t\n"})
    void blankOverridePropertyFailsFast(String blankValue) {
        assertThatThrownBy(() -> LocalStackTestImages.resolveImageName(blankValue))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(LocalStackTestImages.IMAGE_PROPERTY);
    }
}
