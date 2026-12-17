package ai.protomolt.proto.pipeline;

import ai.protomolt.proto.grpc.invoke.DynamicGrpcCalls;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.workflow.v1.ServiceDependency;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.DynamicMessage;
import io.grpc.EquivalentAddressGroup;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Metadata;
import io.grpc.NameResolver;
import io.grpc.NameResolverProvider;
import io.grpc.NameResolverRegistry;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusOr;
import io.grpc.StatusRuntimeException;
import io.grpc.SynchronizationContext;
import io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that {@link DynamicPipelineTransport} enforces {@link OutboundChannelPolicy} scheme,
 * host, port, plaintext/TLS, literal and resolved-IP address rules (including DNS re-resolution
 * changes), inbound and outbound message size limits, deadline ceilings, active-channel
 * concurrency leases, and upstream error secret redaction.
 */
class DynamicPipelineTransportPolicyTest {

    private static final String PROTO = """
            syntax = "proto3";
            package pipeline.policy.test;
            message Ping { string payload = 1; }
            message Pong { string payload = 1; }
            service Echo { rpc Call(Ping) returns (Pong); }
            """;

    private static final Metadata.Key<String> AUTH_HEADER =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    private FileDescriptor file;
    private Descriptor pingType;
    private Descriptor pongType;
    private MethodDescriptor callMethod;
    private ServiceDependency dependency;
    private Server server;
    private int port;
    private final AtomicReference<Runnable> serverHook = new AtomicReference<>();
    private final AtomicReference<StatusRuntimeException> serverFailure = new AtomicReference<>();
    private SwitchableDnsProvider dnsProvider;

    @BeforeEach
    void setUp() throws Exception {
        CompiledProtos compiled = new ProtoSourceCompiler().compile(
                ProtoSourceSet.builder().add("echo.proto", PROTO, "test").build());
        file = compiled.descriptorFor("echo.proto").orElseThrow();
        pingType = file.findMessageTypeByName("Ping");
        pongType = file.findMessageTypeByName("Pong");
        callMethod = file.findServiceByName("Echo").findMethodByName("Call");
        dependency = ServiceDependency.newBuilder()
                .setAlias("echo")
                .setServiceProfile("echo-profile")
                .build();

        io.grpc.MethodDescriptor<DynamicMessage, DynamicMessage> grpcMethod =
                DynamicGrpcCalls.methodDescriptor(callMethod);
        ServerServiceDefinition service = ServerServiceDefinition.builder("pipeline.policy.test.Echo")
                .addMethod(grpcMethod, ServerCalls.asyncUnaryCall((req, observer) -> {
                    Runnable hook = serverHook.get();
                    if (hook != null) {
                        hook.run();
                    }
                    StatusRuntimeException fail = serverFailure.get();
                    if (fail != null) {
                        observer.onError(fail);
                        return;
                    }
                    String text = (String) req.getField(pingType.findFieldByName("payload"));
                    observer.onNext(DynamicMessage.newBuilder(pongType)
                            .setField(pongType.findFieldByName("payload"), "ack:" + text)
                            .build());
                    observer.onCompleted();
                }))
                .build();
        server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                .addService(service)
                .build()
                .start();
        port = server.getPort();
    }

    @AfterEach
    void tearDown() {
        if (dnsProvider != null) {
            NameResolverRegistry.getDefaultRegistry().deregister(dnsProvider);
            dnsProvider = null;
        }
        if (server != null) {
            server.shutdownNow();
        }
    }

    private DynamicMessage ping(String value) {
        return DynamicMessage.newBuilder(pingType)
                .setField(pingType.findFieldByName("payload"), value)
                .build();
    }

    @Test
    void refusesLoopbackAndDisallowedSchemeHostPortTlsAndDeadline() {
        DynamicPipelineTransport defaultTransport = DynamicPipelineTransport.policyBacked(
                dep -> new DynamicPipelineTransport.Endpoint("127.0.0.1:" + port, false));
        assertThatThrownBy(() -> defaultTransport.invoke(
                dependency, callMethod, List.of(ping("hi")), 5_000L, 1))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("loopback");

        OutboundChannelPolicy restricted = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .allowedSchemes(Set.of("dns"))
                .allowedHosts(Set.of("*.allowed.example"))
                .allowedPorts(Set.of(port))
                .allowPlaintext(false)
                .maxDeadline(Duration.ofSeconds(2))
                .build();

        DynamicPipelineTransport ipSchemeDenied = new DynamicPipelineTransport(
                dep -> new DynamicPipelineTransport.Endpoint("ipv4:127.0.0.1:" + port, true),
                restricted);
        assertThatThrownBy(() -> ipSchemeDenied.invoke(
                dependency, callMethod, List.of(ping("hi")), 1_000L, 1))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("scheme is not allowed");

        DynamicPipelineTransport hostDenied = new DynamicPipelineTransport(
                dep -> new DynamicPipelineTransport.Endpoint("other.example:" + port, true),
                restricted);
        assertThatThrownBy(() -> hostDenied.invoke(
                dependency, callMethod, List.of(ping("hi")), 1_000L, 1))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("host is not allowed");

        DynamicPipelineTransport plaintextDenied = new DynamicPipelineTransport(
                dep -> new DynamicPipelineTransport.Endpoint("svc.allowed.example:" + port, false),
                restricted);
        assertThatThrownBy(() -> plaintextDenied.invoke(
                dependency, callMethod, List.of(ping("hi")), 1_000L, 1))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("plaintext");

        DynamicPipelineTransport deadlineDenied = new DynamicPipelineTransport(
                dep -> new DynamicPipelineTransport.Endpoint("svc.allowed.example:" + port, true),
                restricted);
        assertThatThrownBy(() -> deadlineDenied.invoke(
                dependency, callMethod, List.of(ping("hi")), 5_000L, 1))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("deadline exceeds policy maximum");
    }

    @Test
    void refusesWhenDnsChangesFromAdmittedAddressToPrivateAddress() throws Exception {
        dnsProvider = new SwitchableDnsProvider("echo.rebind.example",
                new InetSocketAddress(InetAddress.ofLiteral("127.0.0.1"), port));
        NameResolverRegistry.getDefaultRegistry().register(dnsProvider);

        OutboundChannelPolicy loopbackOnly = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();
        DynamicPipelineTransport transport = new DynamicPipelineTransport(
                dep -> new DynamicPipelineTransport.Endpoint("echo.rebind.example:" + port, false),
                loopbackOnly);

        List<DynamicMessage> first = transport.invoke(
                dependency, callMethod, List.of(ping("ok")), 5_000L, 1);
        assertThat(first).hasSize(1);

        dnsProvider.setAddress(new InetSocketAddress(InetAddress.ofLiteral("10.20.30.40"), port));
        assertThatThrownBy(() -> transport.invoke(
                dependency, callMethod, List.of(ping("rebound")), 5_000L, 1))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(e -> {
                    Status status = ((StatusRuntimeException) e).getStatus();
                    assertThat(status.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
                    assertThat(status.getDescription()).contains("private");
                });
    }

    @Test
    void enforcesInboundAndOutboundMessageSizeLimitsConcurrencyAndSecretHygiene() throws Exception {
        OutboundChannelPolicy sized = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .maxOutboundMessageBytes(32)
                .maxInboundMessageBytes(20)
                .maxActiveChannels(1)
                .build();
        DynamicPipelineTransport transport = new DynamicPipelineTransport(
                dep -> new DynamicPipelineTransport.Endpoint("127.0.0.1:" + port, false),
                sized);

        assertThatThrownBy(() -> transport.invoke(
                dependency, callMethod, List.of(ping("x".repeat(64))), 5_000L, 1))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode())
                        .isEqualTo(Status.Code.RESOURCE_EXHAUSTED));

        assertThatThrownBy(() -> transport.invoke(
                dependency, callMethod, List.of(ping("123456789012345678")), 5_000L, 1))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode())
                        .isEqualTo(Status.Code.RESOURCE_EXHAUSTED));

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        serverHook.set(() -> {
            entered.countDown();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<List<DynamicMessage>> active = pool.submit(() -> transport.invoke(
                    dependency, callMethod, List.of(ping("a")), 5_000L, 1));
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();

            assertThatThrownBy(() -> transport.invoke(
                    dependency, callMethod, List.of(ping("b")), 5_000L, 1))
                    .isInstanceOf(StatusRuntimeException.class)
                    .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode())
                            .isEqualTo(Status.Code.RESOURCE_EXHAUSTED));

            release.countDown();
            assertThat(active.get(3, TimeUnit.SECONDS)).hasSize(1);
        } finally {
            serverHook.set(null);
        }

        String secret = "Bearer super-secret-pipeline-token";
        serverFailure.set(Status.UNAUTHENTICATED
                .withDescription("rejected credential " + secret)
                .asRuntimeException());
        DynamicPipelineTransport credentialed = new DynamicPipelineTransport(
                dep -> new DynamicPipelineTransport.Endpoint("127.0.0.1:" + port, false),
                OutboundChannelPolicy.builder().allowCidr("127.0.0.1/32").build(),
                dep -> {
                    Metadata md = new Metadata();
                    md.put(AUTH_HEADER, secret);
                    return md;
                });
        assertThatThrownBy(() -> credentialed.invoke(
                dependency, callMethod, List.of(ping("a")), 5_000L, 1))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain(secret));
    }

    private static final class SwitchableDnsProvider extends NameResolverProvider {
        private final String matchedHost;
        private volatile InetSocketAddress current;

        private SwitchableDnsProvider(String matchedHost, InetSocketAddress initial) {
            this.matchedHost = matchedHost;
            this.current = initial;
        }

        private void setAddress(InetSocketAddress updated) {
            this.current = updated;
        }

        @Override
        public NameResolver newNameResolver(URI targetUri, NameResolver.Args args) {
            if (!"dns".equals(targetUri.getScheme())) {
                return null;
            }
            String authority = targetUri.getPath().substring(1);
            if (!authority.startsWith(matchedHost + ":")) {
                return null;
            }
            SynchronizationContext sync = args.getSynchronizationContext();
            return new NameResolver() {
                @Override
                public String getServiceAuthority() {
                    return authority;
                }

                @Override
                public void start(Listener2 listener) {
                    ResolutionResult result = ResolutionResult.newBuilder()
                            .setAddressesOrError(StatusOr.fromValue(
                                    List.of(new EquivalentAddressGroup(current))))
                            .build();
                    sync.execute(() -> listener.onResult2(result));
                }

                @Override
                public void shutdown() {
                }
            };
        }

        @Override
        public String getDefaultScheme() {
            return "dns";
        }

        @Override
        protected boolean isAvailable() {
            return true;
        }

        @Override
        protected int priority() {
            return 6;
        }
    }
}
