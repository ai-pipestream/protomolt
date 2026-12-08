package ai.protomolt.proto.agenthost;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HostBidRouterSidecarTest {

    @TempDir
    Path temporary;

    @Test
    void unreadableRoutingSidecarFailsClosed() throws Exception {
        Path state = temporary.resolve("host-state.json");
        Files.writeString(temporary.resolve("host-state.json.routing.json"), "{not-json");

        assertThatThrownBy(() -> new HostBidRouter(HostRoutingConfig.none(), state))
                .isInstanceOf(AgentHostException.class)
                .hasMessageContaining("routing state");
    }
}
