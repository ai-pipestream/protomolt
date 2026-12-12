package ai.protomolt.proto.grpc.policy;

import io.grpc.CallOptions;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import io.grpc.ProxyDetector;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboundChannelPolicyTest {

    /**
     * Admits every address class, so target parsing can be exercised on loopback and
     * unspecified literals; the address rule itself is covered by OutboundAddressPolicyTest.
     */
    private static final OutboundChannelPolicy EVERY_ADDRESS = OutboundChannelPolicy.builder()
            .allowCidr("0.0.0.0/0").allowCidr("::/0").build();

    @Test
    void parsesPlainDnsAndExplicitIpTargetsWithoutResolvingThem() {
        OutboundChannelPolicy policy = EVERY_ADDRESS;

        assertThat(policy.validateTarget("localhost:9090", false))
                .extracting(OutboundChannelPolicy.ValidatedTarget::scheme,
                        OutboundChannelPolicy.ValidatedTarget::host,
                        OutboundChannelPolicy.ValidatedTarget::port,
                        OutboundChannelPolicy.ValidatedTarget::canonicalTarget)
                .containsExactly("dns", "localhost", 9090, "dns:///localhost:9090");
        assertThat(policy.validateTarget("dns:///api.example:443", true).canonicalTarget())
                .isEqualTo("dns:///api.example:443");
        assertThat(policy.validateTarget("ipv4:127.0.0.1:50051", false).scheme())
                .isEqualTo("ipv4");
        assertThat(policy.validateTarget("[::1]:50051", false).canonicalTarget())
                .isEqualTo("dns:///[::1]:50051");
    }

    @Test
    void portsAcceptOnlyAsciiDecimalDigitsInRange() {
        for (String target : List.of("example.com:+443", "example.com:４４３", "example.com:٤٤٣")) {
            assertThatThrownBy(() -> EVERY_ADDRESS.validateTarget(target, true))
                    .as("invalid port in %s", target)
                    .isInstanceOf(OutboundChannelPolicyException.class)
                    .hasMessageContaining("port");
        }
        assertThat(EVERY_ADDRESS.validateTarget("example.com:1", true).port()).isEqualTo(1);
        assertThat(EVERY_ADDRESS.validateTarget("example.com:65535", true).port()).isEqualTo(65535);
    }

    @Test
    void ipLiteralSyntaxRejectsNonAsciiDigitsAndHexLetters() {
        for (String target : List.of("ipv4:１.２.３.４:443", "[１２::1]:443", "[Ａ::1]:443")) {
            assertThatThrownBy(() -> EVERY_ADDRESS.validateTarget(target, true))
                    .as("invalid IP literal in %s", target)
                    .isInstanceOf(OutboundChannelPolicyException.class)
                    .hasMessageContaining("target host is invalid");
        }
        assertThat(EVERY_ADDRESS.validateTarget("[A::f]:443", true).scheme()).isEqualTo("ipv6");
    }

    @Test
    void classifiesPlainIpLiteralsForSchemeAllowlists() {
        OutboundChannelPolicy ipv4Only = OutboundChannelPolicy.builder()
                .allowedSchemes(Set.of("ipv4")).allowCidr("127.0.0.0/8").build();
        assertThat(ipv4Only.validateTarget("127.0.0.1:50051", false).scheme())
                .isEqualTo("ipv4");
        assertThatThrownBy(() -> ipv4Only.validateTarget("localhost:50051", false))
                .isInstanceOf(OutboundChannelPolicyException.class);

        OutboundChannelPolicy ipv6Only = OutboundChannelPolicy.builder()
                .allowedSchemes(Set.of("ipv6")).allowCidr("::1/128").build();
        assertThat(ipv6Only.validateTarget("[::1]:50051", false).scheme())
                .isEqualTo("ipv6");
        assertThatThrownBy(() -> ipv6Only.validateTarget("127.0.0.1:50051", false))
                .isInstanceOf(OutboundChannelPolicyException.class);
    }

    @Test
    void rejectsResolverEscapeSyntaxAndMalformedHostsBeforeOpeningAnything() {
        OutboundChannelPolicy policy = OutboundChannelPolicy.defaults();

        assertThatThrownBy(() -> policy.validateTarget("http://example:443", true))
                .isInstanceOf(OutboundChannelPolicyException.class);
        assertThatThrownBy(() -> policy.validateTarget("dns:///other/path:443", true))
                .isInstanceOf(OutboundChannelPolicyException.class);
        assertThatThrownBy(() -> policy.validateTarget("example.invalid", false))
                .isInstanceOf(OutboundChannelPolicyException.class);
        assertThatThrownBy(() -> policy.validateTarget("127.0.0.1:0", false))
                .isInstanceOf(OutboundChannelPolicyException.class);
        assertThatThrownBy(() -> policy.validateTarget("ipv4:-1.2.3.4:50051", false))
                .isInstanceOf(OutboundChannelPolicyException.class);
        assertThatThrownBy(() -> policy.validateTarget("ipv4:+1.2.3.4:50051", false))
                .isInstanceOf(OutboundChannelPolicyException.class);
        assertThatThrownBy(() -> policy.validateTarget("ipv6:[::::]:50051", false))
                .isInstanceOf(OutboundChannelPolicyException.class);
        assertThatThrownBy(() -> policy.validateTarget("ipv6:[1:::2]:50051", false))
                .isInstanceOf(OutboundChannelPolicyException.class);
    }

    @Test
    void enforcesSchemeHostPortAndTransportAllowlists() {
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .allowedSchemes(Set.of("dns"))
                .allowedHosts(Set.of("*.example.com"))
                .allowedPorts(Set.of(443))
                .allowPlaintext(false)
                .allowTls(true)
                .build();

        assertThat(policy.validateTarget("dns:///api.example.com:443", true).host())
                .isEqualTo("api.example.com");
        assertThatThrownBy(() -> policy.validateTarget("dns:///example.com:443", true))
                .isInstanceOf(OutboundChannelPolicyException.class);
        assertThatThrownBy(() -> policy.validateTarget("dns:///api.example.com:80", true))
                .isInstanceOf(OutboundChannelPolicyException.class);
        assertThatThrownBy(() -> policy.validateTarget("dns:///api.example.com:443", false))
                .isInstanceOf(OutboundChannelPolicyException.class);
    }

    @Test
    void enforcesDeadlineAndActiveChannelBudget() {
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .maxDeadline(Duration.ofSeconds(2))
                .maxActiveChannels(1)
                .build();
        AtomicReference<String> seen = new AtomicReference<>();
        ManagedChannel first = policy.open("localhost:9090", false, target -> {
            seen.set(target);
            return InProcessChannelBuilder.forName("policy-test").build();
        });
        // The opener gets the validated host and port under the policy resolver's scheme.
        assertThat(seen.get()).startsWith("protomolt-outbound://").endsWith("/localhost:9090");
        assertThatThrownBy(() -> policy.open("localhost:9090", false,
                target -> InProcessChannelBuilder.forName("policy-test-2").build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("concurrency");
        assertThatThrownBy(() -> policy.validateDeadline(2_001))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("maximum");

        first.shutdownNow();
        ManagedChannel second = policy.open("localhost:9090", false,
                target -> InProcessChannelBuilder.forName("policy-test-3").build());
        second.shutdownNow();
    }

    @Test
    void failedOpenReleasesTheChannelLease() {
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .maxActiveChannels(1).build();
        assertThatThrownBy(() -> policy.open("localhost:9090", false,
                target -> { throw new IllegalStateException("factory failed"); }))
                .isInstanceOf(IllegalStateException.class);
        ManagedChannel channel = policy.open("localhost:9090", false,
                target -> InProcessChannelBuilder.forName("policy-test-4").build());
        channel.shutdownNow();
    }

    @Test
    void leasedChannelsDelegateOptionalManagedChannelOperations() {
        OutboundChannelPolicy policy = OutboundChannelPolicy.defaults();
        ManagedChannel channel = policy.open("localhost:9090", false,
                target -> InProcessChannelBuilder.forName("policy-test-5").build());
        try {
            assertThat(channel.getState(false)).isNotNull();
            channel.resetConnectBackoff();
            channel.enterIdle();
        } finally {
            channel.shutdownNow();
        }
    }

    @Test
    void validatesDnsLabelIpv4AndIpv6EdgeCases() {
        OutboundChannelPolicy policy = EVERY_ADDRESS;

        // Valid DNS label boundaries: 1-char, 63-char, and interior hyphens.
        assertThat(policy.validateTarget("a:443", true).host()).isEqualTo("a");
        String maxLabel = "a" + "b".repeat(61) + "9";
        assertThat(policy.validateTarget(maxLabel + ".example-1.com:443", true).host())
                .isEqualTo(maxLabel + ".example-1.com");

        // Invalid DNS labels: 64-char label, leading/trailing hyphen, empty labels, underscore, non-ASCII.
        for (String invalidDns : new String[] {
                "a".repeat(64) + ":443",
                "-bad.example:443",
                "bad-.example:443",
                "example.com.:443",
                ".example.com:443",
                "a..b.com:443",
                "a_b.example.com:443",
                "éxample.com:443"
        }) {
            assertThatThrownBy(() -> policy.validateTarget(invalidDns, true))
                    .as("invalid DNS target %s", invalidDns)
                    .isInstanceOf(OutboundChannelPolicyException.class);
        }

        // Valid IPv4 boundaries and looksLikeIpv4Literal classification.
        assertThat(policy.validateTarget("0.0.0.0:443", true).scheme()).isEqualTo("ipv4");
        assertThat(policy.validateTarget("255.255.255.255:443", true).scheme()).isEqualTo("ipv4");
        for (String sample : List.of("127.0.0.1", "0.0.0.0", "999.999.999.999")) {
            assertThat(OutboundTargetSyntax.looksLikeIpv4Literal(sample)).as(sample).isTrue();
        }
        for (String sample : List.of("1.2.3", "1.2.3.4.5", "1.2.3.", ".1.2.3", "1..2.3",
                "1.2.3.a", "١.٢.٣.٤", "")) {
            assertThat(OutboundTargetSyntax.looksLikeIpv4Literal(sample)).as(sample).isFalse();
        }
        for (String invalidIpv4 : new String[] {
                "ipv4:1.2.3:443",
                "ipv4:1.2.3.4.5:443",
                "ipv4:1.2.3.:443",
                "ipv4:.1.2.3:443",
                "ipv4:1..2.3:443",
                "ipv4:256.0.0.1:443",
                "ipv4:1.2.3.1000:443",
                "ipv4:1.2.3.4a:443"
        }) {
            assertThatThrownBy(() -> policy.validateTarget(invalidIpv4, true))
                    .as("invalid IPv4 target %s", invalidIpv4)
                    .isInstanceOf(OutboundChannelPolicyException.class);
        }

        // Valid and invalid IPv6 group boundaries.
        assertThat(policy.validateTarget("[2001:0db8:0000:0000:0000:ff00:0042:8329]:443", true).scheme())
                .isEqualTo("ipv6");
        assertThat(policy.validateTarget("[2001:db8::1]:443", true).scheme()).isEqualTo("ipv6");
        assertThat(policy.validateTarget("[::]:443", true).scheme()).isEqualTo("ipv6");
        assertThat(policy.validateTarget("[1::]:443", true).scheme()).isEqualTo("ipv6");
        for (String invalidIpv6 : new String[] {
                "[1:2:3:4:5:6:7]:443",
                "[1:2:3:4:5:6:7:8:9]:443",
                "[1:2:3:4:5:6:7::8]:443",
                "[1::2:]:443",
                "[:1::2]:443",
                "[12345::1]:443",
                "[1::g]:443"
        }) {
            assertThatThrownBy(() -> policy.validateTarget(invalidIpv6, true))
                    .as("invalid IPv6 target %s", invalidIpv6)
                    .isInstanceOf(OutboundChannelPolicyException.class);
        }
    }

    @Test
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void routesLiveNettyCallsThroughAnHttpConnectProxyOnlyWhenTheProxyCidrIsAllowed()
            throws Exception {
        MethodDescriptor<byte[], byte[]> ping = MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName("test.ProxyProbe/Ping")
                .setRequestMarshaller(new BytesMarshaller())
                .setResponseMarshaller(new BytesMarshaller())
                .build();
        InetAddress loopback = InetAddress.ofLiteral("127.0.0.1");
        Server backend = NettyServerBuilder.forAddress(new InetSocketAddress(loopback, 0))
                .addService(ServerServiceDefinition.builder("test.ProxyProbe")
                        .addMethod(ping, ServerCalls.asyncUnaryCall((request, observer) -> {
                            observer.onNext(new byte[] {99});
                            observer.onCompleted();
                        }))
                        .build())
                .build()
                .start();
        try (LocalHttpConnectProxy proxy = new LocalHttpConnectProxy(loopback, backend.getPort())) {
            InetSocketAddress proxyAddress = new InetSocketAddress(loopback, proxy.port());
            ProxyDetector proxyDetector = target -> target instanceof InetSocketAddress inet
                    ? HttpConnectProxiedSocketAddress.newBuilder()
                            .setProxyAddress(proxyAddress)
                            .setTargetAddress(inet)
                            .build()
                    : null;

            OutboundChannelPolicy refusedPolicy = OutboundChannelPolicy.builder()
                    .allowanceSetting("PROTOMOLT_GRPC_ALLOWED_CIDRS")
                    .build();
            ManagedChannel refusedChannel = refusedPolicy.open("service.example:443", false,
                    target -> ManagedChannelBuilder.forTarget(target)
                            .proxyDetector(proxyDetector)
                            .usePlaintext()
                            .build());
            try {
                assertThatThrownBy(() -> ClientCalls.blockingUnaryCall(
                        refusedChannel, ping,
                        CallOptions.DEFAULT.withDeadlineAfter(5, TimeUnit.SECONDS),
                        new byte[] {1}))
                        .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                            assertThat(failure.getStatus().getCode())
                                    .isEqualTo(Status.Code.UNAVAILABLE);
                            assertThat(failure.getStatus().getDescription())
                                    .contains("outbound policy refused every address resolved for"
                                            + " dns:///service.example:443 (proxy loopback)")
                                    .contains("PROTOMOLT_GRPC_ALLOWED_CIDRS");
                        });
                assertThat(proxy.connections.get()).isZero();
            } finally {
                refusedChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }

            OutboundChannelPolicy admittedPolicy = OutboundChannelPolicy.builder()
                    .allowCidr("127.0.0.1/32")
                    .allowanceSetting("PROTOMOLT_GRPC_ALLOWED_CIDRS")
                    .build();
            ManagedChannel admittedChannel = admittedPolicy.open("service.example:443", false,
                    target -> ManagedChannelBuilder.forTarget(target)
                            .proxyDetector(proxyDetector)
                            .usePlaintext()
                            .build());
            try {
                assertThat(admittedChannel.authority()).isEqualTo("service.example:443");
                byte[] reply = ClientCalls.blockingUnaryCall(
                        admittedChannel, ping,
                        CallOptions.DEFAULT.withDeadlineAfter(5, TimeUnit.SECONDS),
                        new byte[] {1});
                assertThat(reply).containsExactly(99);
                assertThat(proxy.connections.get()).isEqualTo(1);
                assertThat(proxy.requestLines)
                        .anyMatch(line -> line.startsWith("CONNECT service.example:443 HTTP/1."));
            } finally {
                admittedChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }

            // Even with the proxy CIDR allowed, a proxied target rewritten to an IMDS IP literal
            // fails closed before connecting to the proxy.
            ProxyDetector imdsDetector = target -> target instanceof InetSocketAddress
                    ? HttpConnectProxiedSocketAddress.newBuilder()
                            .setProxyAddress(proxyAddress)
                            .setTargetAddress(
                                    InetSocketAddress.createUnresolved("169.254.169.254", 80))
                            .build()
                    : null;
            ManagedChannel imdsChannel = admittedPolicy.open("service.example:443", false,
                    target -> ManagedChannelBuilder.forTarget(target)
                            .proxyDetector(imdsDetector)
                            .usePlaintext()
                            .build());
            try {
                assertThatThrownBy(() -> ClientCalls.blockingUnaryCall(
                        imdsChannel, ping,
                        CallOptions.DEFAULT.withDeadlineAfter(5, TimeUnit.SECONDS),
                        new byte[] {1}))
                        .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                            assertThat(failure.getStatus().getCode())
                                    .isEqualTo(Status.Code.UNAVAILABLE);
                            assertThat(failure.getStatus().getDescription())
                                    .contains("(target IP literal link-local)");
                        });
                assertThat(proxy.connections.get()).isEqualTo(1);
            } finally {
                imdsChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }

            // Even with 127.0.0.1/32 admitting the proxy, a proxied RFC 6761 *.localhost target
            // fails closed without ::1/128 because the proxy could resolve localhost to ::1.
            ProxyDetector localhostDetector = target -> target instanceof InetSocketAddress
                    ? HttpConnectProxiedSocketAddress.newBuilder()
                            .setProxyAddress(proxyAddress)
                            .setTargetAddress(
                                    InetSocketAddress.createUnresolved("api.LOCALHOST.", 443))
                            .build()
                    : null;
            ManagedChannel localhostRefused = admittedPolicy.open("service.example:443", false,
                    target -> ManagedChannelBuilder.forTarget(target)
                            .proxyDetector(localhostDetector)
                            .usePlaintext()
                            .build());
            try {
                assertThatThrownBy(() -> ClientCalls.blockingUnaryCall(
                        localhostRefused, ping,
                        CallOptions.DEFAULT.withDeadlineAfter(5, TimeUnit.SECONDS),
                        new byte[] {1}))
                        .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                            assertThat(failure.getStatus().getCode())
                                    .isEqualTo(Status.Code.UNAVAILABLE);
                            assertThat(failure.getStatus().getDescription())
                                    .contains("(proxied target loopback)");
                        });
                assertThat(proxy.connections.get()).isEqualTo(1);
            } finally {
                localhostRefused.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        } finally {
            backend.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static final class LocalHttpConnectProxy implements AutoCloseable {
        private final ServerSocket listener;
        private final InetAddress upstreamHost;
        private final int upstreamPort;
        private final List<Socket> openSockets = new CopyOnWriteArrayList<>();
        final AtomicInteger connections = new AtomicInteger();
        final List<String> requestLines = new CopyOnWriteArrayList<>();

        LocalHttpConnectProxy(InetAddress bindAddress, int upstreamPort) throws IOException {
            this.listener = new ServerSocket(0, 16, bindAddress);
            this.upstreamHost = bindAddress;
            this.upstreamPort = upstreamPort;
            Thread.ofVirtual().start(this::acceptLoop);
        }

        int port() {
            return listener.getLocalPort();
        }

        private void acceptLoop() {
            while (!listener.isClosed()) {
                try {
                    Socket client = listener.accept();
                    openSockets.add(client);
                    connections.incrementAndGet();
                    Thread.ofVirtual().start(() -> handleConnect(client));
                } catch (IOException ignored) {
                    return;
                }
            }
        }

        private void handleConnect(Socket client) {
            try {
                InputStream in = client.getInputStream();
                String headers = readHeaders(in);
                int lineEnd = headers.indexOf("\r\n");
                requestLines.add(lineEnd >= 0 ? headers.substring(0, lineEnd) : headers);
                Socket upstream = new Socket(upstreamHost, upstreamPort);
                openSockets.add(upstream);
                OutputStream out = client.getOutputStream();
                out.write("HTTP/1.1 200 Connection established\r\n\r\n"
                        .getBytes(StandardCharsets.US_ASCII));
                out.flush();
                Thread.ofVirtual().start(() -> relay(in, upstream));
                relay(upstream.getInputStream(), client);
            } catch (IOException ignored) {
                closeQuietly(client);
            }
        }

        private static String readHeaders(InputStream in) throws IOException {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            int matched = 0;
            byte[] end = "\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
            while (buffer.size() < 4096) {
                int next = in.read();
                if (next < 0) {
                    break;
                }
                buffer.write(next);
                matched = next == end[matched] ? matched + 1 : (next == end[0] ? 1 : 0);
                if (matched == end.length) {
                    break;
                }
            }
            return buffer.toString(StandardCharsets.US_ASCII);
        }

        private static void relay(InputStream from, Socket destination) {
            try (destination) {
                from.transferTo(destination.getOutputStream());
            } catch (IOException ignored) {
                // Tunnel closed by peer or test teardown.
            }
        }

        private static void closeQuietly(Socket socket) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // Already closed.
            }
        }

        @Override
        public void close() throws IOException {
            listener.close();
            for (Socket socket : openSockets) {
                closeQuietly(socket);
            }
        }
    }

    private static final class BytesMarshaller implements MethodDescriptor.Marshaller<byte[]> {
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
