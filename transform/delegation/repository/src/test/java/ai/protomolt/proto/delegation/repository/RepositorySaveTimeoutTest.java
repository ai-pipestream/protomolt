package ai.protomolt.proto.delegation.repository;

import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.MethodDescriptor;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/** Another coordinator waits this long for a save under way, so it has to be the RPC deadline. */
class RepositorySaveTimeoutTest {

    @Test
    void aSaveCanBeUnderWayUntilTheDeadlineOfItsRpc() {
        Duration timeout = Duration.ofSeconds(7);
        var repository = new RepositoryServiceTranscriptRepository(
                DocumentServiceGrpc.newBlockingStub(new UnusedChannel()), "drive", "transcript",
                "env:TEST_KEY", reference -> {
                    throw new IllegalStateException("no key is needed");
                }, timeout);

        assertThat(repository.saveTimeout()).isEqualTo(timeout);
        assertThat(repository.freshForRecovery().saveTimeout()).isEqualTo(timeout);
    }

    private static final class UnusedChannel extends Channel {
        @Override
        public <Q, A> ClientCall<Q, A> newCall(MethodDescriptor<Q, A> method, CallOptions options) {
            throw new IllegalStateException("no call is expected");
        }

        @Override
        public String authority() {
            return "unused";
        }
    }
}
