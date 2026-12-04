package ai.protomolt.proto.grpc.policy;

import io.grpc.Attributes;
import io.grpc.ChannelLogger;
import io.grpc.EquivalentAddressGroup;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.NameResolver;
import io.grpc.NameResolverProvider;
import io.grpc.NameResolverRegistry;
import io.grpc.Status;
import io.grpc.StatusOr;
import io.grpc.SynchronizationContext;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The policy resolver on its own: every answer the DNS resolver delivers, first or re-resolved,
 * reaches gRPC only with the addresses the address rule admits.
 */
class OutboundNameResolverTest {

    private static final String TARGET = "dns:///flip.example:443";
    private static final Attributes.Key<String> ZONE = Attributes.Key.create("zone");

    private final List<String> logged = new CopyOnWriteArrayList<>();
    private final ChannelLogger logger = new ChannelLogger() {
        @Override
        public void log(ChannelLogLevel level, String message) {
            logged.add(level + " " + message);
        }

        @Override
        public void log(ChannelLogLevel level, String messageFormat, Object... args) {
            logged.add(level + " " + MessageFormat.format(messageFormat, args));
        }
    };

    @Test
    void aHostWithMixedAnswersKeepsOnlyTheAdmittedAddresses() {
        Scripted dns = new Scripted();
        Recording listener = start(dns, Set.of());
        Attributes zoned = Attributes.newBuilder().set(ZONE, "a").build();
        dns.emit(List.of(
                new EquivalentAddressGroup(List.of(address("8.8.8.8")), zoned),
                new EquivalentAddressGroup(address("10.0.0.1")),
                new EquivalentAddressGroup(List.of(address("127.0.0.1"),
                        address("2001:4860:4860::8888"))),
                new EquivalentAddressGroup(InetSocketAddress.createUnresolved("flip.example", 443)),
                new EquivalentAddressGroup(HttpConnectProxiedSocketAddress.newBuilder()
                        .setProxyAddress(address("8.8.4.4"))
                        .setTargetAddress(InetSocketAddress.createUnresolved("flip.example", 443))
                        .build())));

        List<EquivalentAddressGroup> admitted = listener.only().getAddressesOrError().getValue();
        assertThat(admitted).hasSize(2);
        assertThat(admitted.get(0).getAddresses()).containsExactly(address("8.8.8.8"));
        assertThat(admitted.get(0).getAttributes().get(ZONE)).isEqualTo("a");
        assertThat(admitted.get(1).getAddresses())
                .containsExactly(address("2001:4860:4860::8888"));
        assertThat(logged).containsExactly("WARNING outbound policy dropped 4 address(es) resolved"
                + " for " + TARGET + " (loopback, private, proxied, unresolved)");
    }

    @Test
    void anAnswerWithNoAdmittedAddressBecomesUnavailableNamingTargetAndClasses() {
        Scripted dns = new Scripted();
        Recording listener = start(dns, Set.of());
        dns.emit(List.of(new EquivalentAddressGroup(address("127.0.0.1")),
                new EquivalentAddressGroup(address("169.254.169.254"))));

        StatusOr<List<EquivalentAddressGroup>> refused = listener.only().getAddressesOrError();
        assertThat(refused.hasValue()).isFalse();
        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused.getStatus().getDescription())
                .isEqualTo("outbound policy refused every address resolved for " + TARGET
                        + " (link-local, loopback); no allowed outbound CIDR covers them")
                .doesNotContain("127.0.0.1").doesNotContain("169.254.169.254");
        assertThat(dns.lastStatus).isEqualTo(refused.getStatus());
    }

    @Test
    void anUnavailableAnswerNamesTheHostSettingThatAllowsARange() {
        Scripted dns = new Scripted();
        OutboundNameResolver resolver = new OutboundNameResolver(dns,
                new OutboundAddressRule(Set.of(), "PROTOMOLT_GRPC_ALLOWED_CIDRS"), TARGET, logger);
        Recording listener = new Recording();
        resolver.start(listener);
        dns.emit(List.of(new EquivalentAddressGroup(address("10.0.0.1"))));
        assertThat(listener.only().getAddressesOrError().getStatus().getDescription())
                .endsWith("(private); no allowed outbound CIDR covers them; allow a range with"
                        + " PROTOMOLT_GRPC_ALLOWED_CIDRS");
    }

    @Test
    void aProxiedAnswerIsRefusedWithoutPointingAtACidrThatCouldNotAdmitIt() {
        Scripted dns = new Scripted();
        OutboundNameResolver resolver = new OutboundNameResolver(dns,
                new OutboundAddressRule(Set.of(OutboundCidr.parse("0.0.0.0/0"),
                        OutboundCidr.parse("::/0")), "PROTOMOLT_GRPC_ALLOWED_CIDRS"),
                TARGET, logger);
        Recording listener = new Recording();
        resolver.start(listener);
        dns.emit(List.of(new EquivalentAddressGroup(HttpConnectProxiedSocketAddress.newBuilder()
                .setProxyAddress(address("8.8.4.4"))
                .setTargetAddress(InetSocketAddress.createUnresolved("flip.example", 443))
                .build())));

        StatusOr<List<EquivalentAddressGroup>> refused = listener.only().getAddressesOrError();
        assertThat(refused.hasValue()).isFalse();
        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused.getStatus().getDescription())
                .isEqualTo("outbound policy refused every address resolved for " + TARGET
                        + " (proxied); the policy checks only addresses it sees resolved, so no"
                        + " CIDR allows these; a proxied target needs a direct route");
    }

    @Test
    void anAnswerThatFlipsToLoopbackIsRefusedOnTheNextResolution() {
        Scripted dns = new Scripted();
        Recording listener = start(dns, Set.of());
        dns.emit(List.of(new EquivalentAddressGroup(address("203.0.113.10"))));
        dns.refresh();
        dns.emit(List.of(new EquivalentAddressGroup(address("127.0.0.1"))));

        assertThat(dns.refreshes).isEqualTo(1);
        assertThat(listener.results).hasSize(2);
        assertThat(listener.results.get(0).getAddressesOrError().getValue().getFirst()
                .getAddresses()).containsExactly(address("203.0.113.10"));
        StatusOr<List<EquivalentAddressGroup>> second =
                listener.results.get(1).getAddressesOrError();
        assertThat(second.hasValue()).isFalse();
        assertThat(second.getStatus().getDescription()).contains("(loopback)");
    }

    @Test
    void anAllowedCidrLetsItsAddressesThrough() {
        Scripted dns = new Scripted();
        Recording listener = start(dns, Set.of(OutboundCidr.parse("127.0.0.0/8")));
        List<EquivalentAddressGroup> answer = List.of(
                new EquivalentAddressGroup(address("127.0.0.1")));
        dns.emit(answer);
        assertThat(listener.only().getAddressesOrError().getValue()).isEqualTo(answer);
        assertThat(logged).isEmpty();
    }

    @Test
    void theOlderListenerPathIsFilteredTooAndErrorsPassThroughUnchanged() {
        Scripted dns = new Scripted();
        Recording listener = start(dns, Set.of());
        dns.emitWithoutStatus(List.of(new EquivalentAddressGroup(address("192.168.0.9")),
                new EquivalentAddressGroup(address("8.8.8.8"))));
        assertThat(listener.only().getAddressesOrError().getValue()).hasSize(1);

        NameResolver.ResolutionResult failed = NameResolver.ResolutionResult.newBuilder()
                .setAddressesOrError(StatusOr.fromStatus(
                        Status.UNAVAILABLE.withDescription("Unable to resolve host flip.example")))
                .build();
        dns.listener.onResult2(failed);
        assertThat(listener.results.getLast()).isSameAs(failed);

        Status error = Status.UNAVAILABLE.withDescription("resolver broke");
        dns.listener.onError(error);
        assertThat(listener.errors).containsExactly(error);
    }

    @Test
    void authorityRefreshAndShutdownAreTheDnsResolvers() {
        Scripted dns = new Scripted();
        OutboundNameResolver resolver = new OutboundNameResolver(dns,
                new OutboundAddressRule(Set.of()), TARGET, logger);
        assertThat(resolver.getServiceAuthority()).isEqualTo("flip.example:443");
        resolver.start(new Recording());
        resolver.refresh();
        resolver.shutdown();
        assertThat(dns.refreshes).isEqualTo(1);
        assertThat(dns.shutdown).isTrue();
    }

    @Test
    void theProviderIsRegisteredAndRoutesEachPolicyTargetThroughItsDnsResolver() {
        FakeDns dns = new FakeDns(address("8.8.8.8"));
        OutboundNameResolverProvider.Route route = new OutboundNameResolverProvider.Route(
                new OutboundAddressRule(Set.of(OutboundCidr.parse("10.0.0.0/8"))), dns);
        String target = OutboundNameResolverProvider.channelTarget(route, "dns:///[::1]:443");
        assertThat(target).startsWith("protomolt-outbound://route").endsWith("/%5B::1%5D:443");
        // Equal rules share a route; a different rule gets its own.
        OutboundNameResolverProvider.Route same = new OutboundNameResolverProvider.Route(
                new OutboundAddressRule(Set.of(OutboundCidr.parse("10.0.0.0/8"))), dns);
        assertThat(OutboundNameResolverProvider.channelTarget(same, "dns:///[::1]:443"))
                .isEqualTo(target);
        assertThat(OutboundNameResolverProvider.channelTarget(new OutboundNameResolverProvider
                .Route(new OutboundAddressRule(Set.of()), dns), "dns:///[::1]:443"))
                .isNotEqualTo(target);

        NameResolverProvider provider = NameResolverRegistry.getDefaultRegistry()
                .getProviderForScheme(OutboundNameResolverProvider.SCHEME);
        assertThat(provider).isInstanceOf(OutboundNameResolverProvider.class);
        assertThat(NameResolverRegistry.getDefaultRegistry().getDefaultScheme())
                .isNotEqualTo(OutboundNameResolverProvider.SCHEME);

        NameResolver resolver = provider.newNameResolver(URI.create(target), args());
        assertThat(resolver).isInstanceOf(OutboundNameResolver.class);
        assertThat(resolver.getServiceAuthority()).isEqualTo("[::1]:443");
        assertThat(dns.targets).hasSize(1);
        assertThat(dns.targets.getFirst().getScheme()).isEqualTo("dns");
        assertThat(dns.targets.getFirst().getPath()).isEqualTo("/[::1]:443");

        assertThat(provider.newNameResolver(URI.create("dns:///flip.example:443"), args()))
                .isNull();
        assertThatThrownBy(() -> provider.newNameResolver(
                URI.create("protomolt-outbound://unknown/flip.example:443"), args()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no outbound channel policy issued");
    }

    private Recording start(Scripted dns, Set<OutboundCidr> allowed) {
        OutboundNameResolver resolver = new OutboundNameResolver(dns,
                new OutboundAddressRule(allowed), TARGET, logger);
        Recording listener = new Recording();
        resolver.start(listener);
        return listener;
    }

    private NameResolver.Args args() {
        return NameResolver.Args.newBuilder()
                .setDefaultPort(443)
                .setProxyDetector(target -> null)
                .setSynchronizationContext(new SynchronizationContext((thread, error) -> {
                    throw new AssertionError(error);
                }))
                .setServiceConfigParser(new NameResolver.ServiceConfigParser() {
                    @Override
                    public NameResolver.ConfigOrError parseServiceConfig(Map<String, ?> raw) {
                        return NameResolver.ConfigOrError.fromConfig(raw);
                    }
                })
                .setChannelLogger(logger)
                .setNameResolverRegistry(new NameResolverRegistry())
                .build();
    }

    private static InetSocketAddress address(String literal) {
        return new InetSocketAddress(InetAddress.ofLiteral(literal), 443);
    }

    /** A DNS stand-in the test drives by hand. */
    private static final class Scripted extends NameResolver {
        Listener2 listener;
        int refreshes;
        boolean shutdown;
        Status lastStatus;

        void emit(List<EquivalentAddressGroup> groups) {
            lastStatus = listener.onResult2(ResolutionResult.newBuilder()
                    .setAddressesOrError(StatusOr.fromValue(groups)).build());
        }

        void emitWithoutStatus(List<EquivalentAddressGroup> groups) {
            listener.onResult(ResolutionResult.newBuilder()
                    .setAddressesOrError(StatusOr.fromValue(groups)).build());
        }

        @Override
        public String getServiceAuthority() {
            return "flip.example:443";
        }

        @Override
        public void start(Listener2 started) {
            listener = started;
        }

        @Override
        public void refresh() {
            refreshes++;
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }
    }

    /** Records what reaches gRPC; reports a refused answer back as the channel would. */
    private static final class Recording extends NameResolver.Listener2 {
        final List<NameResolver.ResolutionResult> results = new ArrayList<>();
        final List<Status> errors = new ArrayList<>();

        NameResolver.ResolutionResult only() {
            assertThat(results).hasSize(1);
            return results.getFirst();
        }

        @Override
        public void onResult(NameResolver.ResolutionResult resolutionResult) {
            results.add(resolutionResult);
        }

        @Override
        public Status onResult2(NameResolver.ResolutionResult resolutionResult) {
            results.add(resolutionResult);
            StatusOr<List<EquivalentAddressGroup>> addresses =
                    resolutionResult.getAddressesOrError();
            return addresses.hasValue() ? Status.OK : addresses.getStatus();
        }

        @Override
        public void onError(Status error) {
            errors.add(error);
        }
    }
}
