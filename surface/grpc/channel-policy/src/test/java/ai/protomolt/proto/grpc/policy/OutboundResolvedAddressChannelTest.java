package ai.protomolt.proto.grpc.policy;

import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Policy channels over a real Netty transport, with the DNS answer under test control.
 *
 * <p>The server listens on 127.0.0.2, which each policy allows by an explicit /32 CIDR: it
 * stands in for an allowed public address, since a test cannot reach one. A canary socket on
 * 127.0.0.1, which no policy here allows, is never accepted from, so a connection attempt to it
 * stays queued and {@code accept()} reports it. Linux routes all of 127.0.0.0/8 to loopback;
 * macOS and Windows configure only 127.0.0.1, so the class runs on Linux, which CI uses.</p>
 */
@EnabledOnOs(value = OS.LINUX,
        disabledReason = "needs a second loopback address, 127.0.0.2, to stand for a public one")
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class OutboundResolvedAddressChannelTest {

    private static final String TARGET = "dns:///flip.example:443";

    private static final MethodDescriptor<byte[], byte[]> PING = MethodDescriptor
            .<byte[], byte[]>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName("test.Probe/Ping")
            .setRequestMarshaller(new Bytes())
            .setResponseMarshaller(new Bytes())
            .build();

    private Server server;
    private ServerSocketChannel canary;

    @BeforeEach
    void start() throws IOException {
        server = NettyServerBuilder.forAddress(new InetSocketAddress(loopback(2), 0))
                .addService(ServerServiceDefinition.builder("test.Probe")
                        .addMethod(PING, ServerCalls.asyncUnaryCall((request, observer) -> {
                            observer.onNext(new byte[] {42});
                            observer.onCompleted();
                        }))
                        .build())
                .build()
                .start();
        canary = ServerSocketChannel.open();
        canary.bind(new InetSocketAddress(loopback(1), 0));
        canary.configureBlocking(false);
    }

    @AfterEach
    void stop() throws InterruptedException, IOException {
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        canary.close();
    }

    @Test
    void aSecondResolutionToLoopbackIsRefusedBeforeAnyConnect() throws IOException {
        FakeDns dns = new FakeDns(serverAddress());
        ManagedChannel channel = open(dns);
        try {
            assertThat(ping(channel)).containsExactly(42);

            dns.answer(canaryAddress());
            // Leaving idle discards the resolver; the next call resolves through a new one.
            channel.enterIdle();
            assertRefusedByPolicy(() -> ping(channel));
            assertThat(dns.resolutions.get()).isGreaterThanOrEqualTo(2);
            assertThat(canary.accept()).as("connection to the refused address").isNull();
        } finally {
            channel.shutdownNow();
        }
    }

    @Test
    void aReResolutionAfterTheConnectionDropsIsRefusedBeforeAnyConnect()
            throws IOException, InterruptedException {
        FakeDns dns = new FakeDns(serverAddress());
        ManagedChannel channel = open(dns);
        try {
            assertThat(ping(channel)).containsExactly(42);

            dns.answer(canaryAddress());
            // Losing the connection makes gRPC refresh the same resolver.
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            StatusRuntimeException last = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (System.nanoTime() < deadline) {
                try {
                    ping(channel);
                } catch (StatusRuntimeException failure) {
                    last = failure;
                    String description = failure.getStatus().getDescription();
                    if (description != null && description.contains("outbound policy")) {
                        break;
                    }
                }
                Thread.sleep(50);
            }
            assertThat(last).isNotNull();
            assertPolicyRefusal(last);
            assertThat(canary.accept()).as("connection to the refused address").isNull();
        } finally {
            channel.shutdownNow();
        }
    }

    @Test
    void aHostWithMixedAnswersConnectsOnlyToTheAllowedAddress() throws IOException {
        // The refused address comes first, where pick-first would try it first.
        FakeDns dns = new FakeDns(canaryAddress(), serverAddress());
        ManagedChannel channel = open(dns);
        try {
            // The policy scheme changes how the name resolves, not the authority TLS and
            // the :authority header use.
            assertThat(channel.authority()).isEqualTo("flip.example:443");
            assertThat(ping(channel)).containsExactly(42);
            assertThat(canary.accept()).as("connection to the refused address").isNull();
        } finally {
            channel.shutdownNow();
        }
    }

    @Test
    void theRegistryDnsResolverIsCheckedTooForANameThatResolvesToLoopback() throws IOException {
        int port = ((InetSocketAddress) canary.getLocalAddress()).getPort();
        OutboundChannelPolicy policy = OutboundChannelPolicy.defaults();
        ManagedChannel channel = policy.open("localhost:" + port, false,
                target -> ManagedChannelBuilder.forTarget(target).usePlaintext().build());
        try {
            assertThatThrownBy(() -> ping(channel))
                    .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                        assertThat(failure.getStatus().getCode())
                                .isEqualTo(Status.Code.UNAVAILABLE);
                        assertThat(failure.getStatus().getDescription())
                                .contains("outbound policy refused every address resolved for"
                                        + " dns:///localhost:" + port)
                                .contains("loopback");
                    });
            assertThat(canary.accept()).as("connection to the refused address").isNull();
        } finally {
            channel.shutdownNow();
        }
    }

    private ManagedChannel open(FakeDns dns) {
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.2/32")
                .dnsResolver(dns)
                .build();
        return policy.open(TARGET, false,
                target -> ManagedChannelBuilder.forTarget(target).usePlaintext().build());
    }

    private InetSocketAddress serverAddress() {
        return new InetSocketAddress(loopback(2), server.getPort());
    }

    private InetSocketAddress canaryAddress() throws IOException {
        return new InetSocketAddress(loopback(1),
                ((InetSocketAddress) canary.getLocalAddress()).getPort());
    }

    private static void assertRefusedByPolicy(Runnable call) {
        assertThatThrownBy(call::run).isInstanceOfSatisfying(StatusRuntimeException.class,
                OutboundResolvedAddressChannelTest::assertPolicyRefusal);
    }

    private static void assertPolicyRefusal(StatusRuntimeException failure) {
        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(failure.getStatus().getDescription())
                .contains("outbound policy refused every address resolved for " + TARGET)
                .contains("(loopback)");
    }

    private static byte[] ping(ManagedChannel channel) {
        return ClientCalls.blockingUnaryCall(channel, PING,
                CallOptions.DEFAULT.withDeadlineAfter(5, TimeUnit.SECONDS), new byte[] {1});
    }

    private static InetAddress loopback(int last) {
        return InetAddress.ofLiteral("127.0.0." + last);
    }

    private static final class Bytes implements MethodDescriptor.Marshaller<byte[]> {
        @Override
        public InputStream stream(byte[] value) {
            return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(InputStream stream) {
            try {
                return stream.readAllBytes();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
