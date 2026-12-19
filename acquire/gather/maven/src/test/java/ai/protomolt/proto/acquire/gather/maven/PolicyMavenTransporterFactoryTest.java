package ai.protomolt.proto.acquire.gather.maven;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class PolicyMavenTransporterFactoryTest {

    @Test
    void taskPathEscapesRejectsLiteralAndPercentEncodedParentSegments() {
        assertThat(PolicyMavenTransporterFactory.taskPathEscapes("com/example/policy-protos/1.0.0/policy-protos-1.0.0.jar"))
                .isFalse();
        assertThat(PolicyMavenTransporterFactory.taskPathEscapes("../com/example/other.jar")).isTrue();
        assertThat(PolicyMavenTransporterFactory.taskPathEscapes("%2e%2e/com/example/other.jar")).isTrue();
        assertThat(PolicyMavenTransporterFactory.taskPathEscapes("%2E%2e/com/example/other.jar")).isTrue();
        assertThat(PolicyMavenTransporterFactory.taskPathEscapes("com/%2e./other.jar")).isTrue();
        assertThat(PolicyMavenTransporterFactory.taskPathEscapes("%252e%252e/com/example/other.jar")).isFalse();
    }
}
