package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Unit tests verifying LocalStack S3 fixture image reference resolution, system property trimming,
 * and blank override rejection in {@link LocalStackTestImages}.
 */
class LocalStackTestImagesTest {

    @Test
    void unsetPropertyResolvesDefaultCommunityImage() {
        assertThat(LocalStackTestImages.resolveImageName(null))
                .isEqualTo(LocalStackTestImages.DEFAULT_IMAGE);
    }

    @Test
    void gradleInjectedSystemPropertyMatchesDefaultFallback() {
        String injected = System.getProperty(LocalStackTestImages.IMAGE_PROPERTY);
        if (injected != null) {
            assertThat(injected.trim()).isEqualTo(LocalStackTestImages.DEFAULT_IMAGE);
        }
        assertThat(LocalStackTestImages.imageName())
                .isEqualTo(LocalStackTestImages.DEFAULT_IMAGE);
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
