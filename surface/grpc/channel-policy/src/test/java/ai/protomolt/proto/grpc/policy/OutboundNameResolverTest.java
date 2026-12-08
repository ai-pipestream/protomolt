package ai.protomolt.proto.grpc.policy;

import io.grpc.Attributes;
import io.grpc.ChannelLogger;
import io.grpc.EquivalentAddressGroup;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.NameResolver;
import io.grpc.NameResolverProvider;
import io.grpc.NameResolverRegistry;
import io.grpc.ProxiedSocketAddress;
import io.grpc.Status;
import io.grpc.StatusOr;
import io.grpc.SynchronizationContext;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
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
        HttpConnectProxiedSocketAddress publicProxy = HttpConnectProxiedSocketAddress.newBuilder()
                .setProxyAddress(address("8.8.4.4"))
                .setTargetAddress(InetSocketAddress.createUnresolved("flip.example", 443))
                .build();
        dns.emit(List.of(
                new EquivalentAddressGroup(List.of(address("8.8.8.8")), zoned),
                new EquivalentAddressGroup(address("10.0.0.1")),
                new EquivalentAddressGroup(List.of(address("127.0.0.1"),
                        address("2001:4860:4860::8888"))),
                new EquivalentAddressGroup(InetSocketAddress.createUnresolved("flip.example", 443)),
                new EquivalentAddressGroup(new OpaqueProxiedAddress()),
                new EquivalentAddressGroup(publicProxy)));

        List<EquivalentAddressGroup> admitted = listener.only().getAddressesOrError().getValue();
        assertThat(admitted).hasSize(2);
        assertThat(admitted.get(0).getAddresses()).containsExactly(address("8.8.8.8"));
        assertThat(admitted.get(0).getAttributes().get(ZONE)).isEqualTo("a");
        assertThat(admitted.get(1).getAddresses())
                .containsExactly(address("2001:4860:4860::8888"));
        assertThat(logged).containsExactly("WARNING outbound policy dropped 5 address(es) resolved"
                + " for " + TARGET
                + " (loopback, private, proxied, proxy address not in allowed outbound CIDRs,"
                + " unresolved)");

        logged.clear();
        Scripted proxyOptInDns = new Scripted();
        Recording proxyOptIn = start(proxyOptInDns, Set.of(OutboundCidr.parse("8.8.4.4/32")));
        proxyOptInDns.emit(List.of(
                new EquivalentAddressGroup(List.of(address("8.8.8.8")), zoned),
                new EquivalentAddressGroup(publicProxy),
                new EquivalentAddressGroup(httpProxy("1.1.1.1", 3128, "flip.example", 443))));
        List<EquivalentAddressGroup> optInAdmitted =
                proxyOptIn.only().getAddressesOrError().getValue();
        assertThat(optInAdmitted).hasSize(2);
        assertThat(optInAdmitted.get(0).getAddresses()).containsExactly(address("8.8.8.8"));
        assertThat(optInAdmitted.get(1).getAddresses()).containsExactly(publicProxy);
        assertThat(logged).containsExactly("WARNING outbound policy dropped 1 address(es) resolved"
                + " for " + TARGET + " (proxy address not in allowed outbound CIDRs)");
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
        // gRPC's HttpConnectProxiedSocketAddress refuses an unresolved InetSocketAddress proxy at
        // construction; non-HttpConnect ProxiedSocketAddress types and non-IP proxy SocketAddress
        // endpoints reach the resolver and must still fail closed without a CIDR hint.
        assertThatThrownBy(() -> HttpConnectProxiedSocketAddress.newBuilder()
                .setProxyAddress(InetSocketAddress.createUnresolved("proxy.example", 3128))
                .setTargetAddress(InetSocketAddress.createUnresolved("flip.example", 443))
                .build())
                .isInstanceOf(IllegalStateException.class);

        OutboundAddressRule everyCidr = new OutboundAddressRule(
                Set.of(OutboundCidr.parse("0.0.0.0/0"), OutboundCidr.parse("::/0")),
                "PROTOMOLT_GRPC_ALLOWED_CIDRS");
        for (ProxiedSocketAddress uninspectable : List.of(
                new OpaqueProxiedAddress(),
                HttpConnectProxiedSocketAddress.newBuilder()
                        .setProxyAddress(new OpaqueSocketAddress())
                        .setTargetAddress(InetSocketAddress.createUnresolved("flip.example", 443))
                        .build())) {
            Scripted dns = new Scripted();
            OutboundNameResolver resolver = new OutboundNameResolver(dns, everyCidr, TARGET, logger);
            Recording listener = new Recording();
            resolver.start(listener);
            dns.emit(List.of(new EquivalentAddressGroup(uninspectable)));

            StatusOr<List<EquivalentAddressGroup>> refused = listener.only().getAddressesOrError();
            assertThat(refused.hasValue()).isFalse();
            assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
            assertThat(refused.getStatus().getDescription())
                    .isEqualTo("outbound policy refused every address resolved for " + TARGET
                            + " (proxied); the policy checks only resolved IP addresses and HTTP"
                            + " CONNECT proxies with resolved IP endpoints, so no CIDR allows these")
                    .doesNotContain("PROTOMOLT_GRPC_ALLOWED_CIDRS");
        }
    }

    @Test
    void anHttpConnectProxyWithAPublicEndpointIsRefusedByDefaultAndAdmittedWhenCoveredByCidr() {
        for (String publicProxyIp : List.of("8.8.4.4", "2001:4860:4860::8844")) {
            Scripted dns = new Scripted();
            OutboundNameResolver resolver = new OutboundNameResolver(dns,
                    new OutboundAddressRule(Set.of(), "PROTOMOLT_GRPC_ALLOWED_CIDRS"),
                    TARGET, logger);
            Recording listener = new Recording();
            resolver.start(listener);
            dns.emit(List.of(new EquivalentAddressGroup(
                    httpProxy(publicProxyIp, 3128, "flip.example", 443))));

            Status status = listener.only().getAddressesOrError().getStatus();
            assertThat(status.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
            assertThat(status.getDescription())
                    .isEqualTo("outbound policy refused every address resolved for " + TARGET
                            + " (proxy address not in allowed outbound CIDRs); no allowed outbound"
                            + " CIDR covers them; allow a range with PROTOMOLT_GRPC_ALLOWED_CIDRS")
                    .doesNotContain(publicProxyIp);
        }

        logged.clear();
        Scripted admittedDns = new Scripted();
        Recording admitted = start(admittedDns, Set.of(
                OutboundCidr.parse("8.8.4.4/32"),
                OutboundCidr.parse("2001:4860:4860::8844/128")));
        List<EquivalentAddressGroup> answer = List.of(
                new EquivalentAddressGroup(httpProxy("8.8.4.4", 3128, "flip.example", 443)),
                new EquivalentAddressGroup(httpProxy("2001:4860:4860::8844", 3128,
                        "api-1.example.com.", 443)));
        admittedDns.emit(answer);

        assertThat(admitted.only().getAddressesOrError().getValue()).isEqualTo(answer);
        assertThat(logged).isEmpty();
    }

    @Test
    void anAdmittedHttpConnectProxyRefusesLocalhostAndSubdomainLocalhostTargetsUnlessLoopbackCidrsAreAllowed()
            throws UnknownHostException {
        OutboundAddressRule publicProxyOnly = new OutboundAddressRule(
                Set.of(OutboundCidr.parse("8.8.4.4/32")), "PROTOMOLT_GRPC_ALLOWED_CIDRS");
        OutboundAddressRule proxyAndIpv4LoopbackOnly = new OutboundAddressRule(
                Set.of(OutboundCidr.parse("8.8.4.4/32"), OutboundCidr.parse("127.0.0.0/8")),
                "PROTOMOLT_GRPC_ALLOWED_CIDRS");
        OutboundAddressRule proxyAndIpv6LoopbackOnly = new OutboundAddressRule(
                Set.of(OutboundCidr.parse("8.8.4.4/32"), OutboundCidr.parse("::1/128")),
                "PROTOMOLT_GRPC_ALLOWED_CIDRS");

        for (OutboundAddressRule ruleWithoutFullLoopback : List.of(
                publicProxyOnly, proxyAndIpv4LoopbackOnly, proxyAndIpv6LoopbackOnly)) {
            for (String localhostVariant : List.of(
                    "localhost", "LOCALHOST.", "api.localhost", "api.LOCALHOST.",
                    "a.b.LocalHost")) {
                Scripted dns = new Scripted();
                OutboundNameResolver resolver = new OutboundNameResolver(
                        dns, ruleWithoutFullLoopback, TARGET, logger);
                Recording listener = new Recording();
                resolver.start(listener);
                dns.emit(List.of(new EquivalentAddressGroup(
                        httpProxy("8.8.4.4", 3128, localhostVariant, 443))));

                Status status = listener.only().getAddressesOrError().getStatus();
                assertThat(status.getCode()).as("target %s", localhostVariant)
                        .isEqualTo(Status.Code.UNAVAILABLE);
                assertThat(status.getDescription()).as("target %s", localhostVariant)
                        .isEqualTo("outbound policy refused every address resolved for " + TARGET
                                + " (proxied target loopback); no allowed outbound CIDR covers"
                                + " them; allow a range with PROTOMOLT_GRPC_ALLOWED_CIDRS");
            }
        }

        // Pre-resolved InetSocketAddress carrying a localhost host string paired with a public IP
        // is refused before Netty puts the host string on the CONNECT line.
        InetSocketAddress spoofedLocalhost = new InetSocketAddress(
                InetAddress.getByAddress("api.localhost", new byte[] {8, 8, 8, 8}), 443);
        Scripted spoofedDns = new Scripted();
        OutboundNameResolver spoofedResolver = new OutboundNameResolver(
                spoofedDns, publicProxyOnly, TARGET, logger);
        Recording spoofedListener = new Recording();
        spoofedResolver.start(spoofedListener);
        spoofedDns.emit(List.of(new EquivalentAddressGroup(
                HttpConnectProxiedSocketAddress.newBuilder()
                        .setProxyAddress(address("8.8.4.4"))
                        .setTargetAddress(spoofedLocalhost)
                        .build())));
        assertThat(spoofedListener.only().getAddressesOrError().getStatus().getDescription())
                .contains("(proxied target loopback)");

        // Non-RFC-6761 domains containing "localhost" as a label prefix/suffix or middle label
        // remain ordinary DNS names.
        Scripted nonLocalhostDns = new Scripted();
        Recording nonLocalhost = start(nonLocalhostDns, Set.of(OutboundCidr.parse("8.8.4.4/32")));
        List<EquivalentAddressGroup> ordinaryNames = List.of(
                new EquivalentAddressGroup(httpProxy("8.8.4.4", 3128, "mylocalhost", 443)),
                new EquivalentAddressGroup(
                        httpProxy("8.8.4.4", 3128, "localhost.example.com", 443)));
        nonLocalhostDns.emit(ordinaryNames);
        assertThat(nonLocalhost.only().getAddressesOrError().getValue()).isEqualTo(ordinaryNames);

        // Once both IPv4 and IPv6 loopback CIDRs are explicitly allowed alongside the proxy CIDR,
        // localhost and *.localhost targets are admitted.
        Scripted loopbackAllowedDns = new Scripted();
        Recording loopbackAllowed = start(loopbackAllowedDns, Set.of(
                OutboundCidr.parse("8.8.4.4/32"),
                OutboundCidr.parse("127.0.0.0/8"),
                OutboundCidr.parse("::1/128")));
        List<EquivalentAddressGroup> admittedLocalhost = List.of(
                new EquivalentAddressGroup(httpProxy("8.8.4.4", 3128, "localhost", 443)),
                new EquivalentAddressGroup(httpProxy("8.8.4.4", 3128, "api.LOCALHOST.", 443)));
        loopbackAllowedDns.emit(admittedLocalhost);
        assertThat(loopbackAllowed.only().getAddressesOrError().getValue())
                .isEqualTo(admittedLocalhost);
    }

    @Test
    void anHttpConnectProxyInASpecialUseRangeRequiresACidrCoveringTheProxy() {
        Map<String, String> refusedProxies = Map.of(
                "10.0.0.2", "proxy private",
                "127.0.0.1", "proxy loopback");
        refusedProxies.forEach((proxyIp, expectedClass) -> {
            Scripted dns = new Scripted();
            OutboundNameResolver resolver = new OutboundNameResolver(dns,
                    new OutboundAddressRule(Set.of(), "PROTOMOLT_GRPC_ALLOWED_CIDRS"),
                    TARGET, logger);
            Recording listener = new Recording();
            resolver.start(listener);
            dns.emit(List.of(new EquivalentAddressGroup(
                    httpProxy(proxyIp, 3128, "flip.example", 443))));

            Status status = listener.only().getAddressesOrError().getStatus();
            assertThat(status.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
            assertThat(status.getDescription())
                    .isEqualTo("outbound policy refused every address resolved for " + TARGET
                            + " (" + expectedClass + "); no allowed outbound CIDR covers them;"
                            + " allow a range with PROTOMOLT_GRPC_ALLOWED_CIDRS")
                    .doesNotContain(proxyIp);
        });

        Scripted admittedDns = new Scripted();
        Recording admitted = start(admittedDns,
                Set.of(OutboundCidr.parse("10.0.0.0/8"), OutboundCidr.parse("127.0.0.0/8")));
        List<EquivalentAddressGroup> answer = List.of(
                new EquivalentAddressGroup(httpProxy("10.0.0.2", 3128, "flip.example", 443)),
                new EquivalentAddressGroup(httpProxy("127.0.0.1", 8888, "flip.example", 443)));
        admittedDns.emit(answer);
        assertThat(admitted.only().getAddressesOrError().getValue()).isEqualTo(answer);
    }

    @Test
    void anAdmittedHttpConnectProxyStillChecksTargetIpLiteralsAgainstTheAddressRule() {
        // Proxy 127.0.0.1 is admitted, and ::/0 admits every native IPv6 address, yet special-use
        // IPv4 literals and IPv4-mapped IPv6 literals on the CONNECT target remain refused.
        OutboundAddressRule proxyAndIpv6Only = new OutboundAddressRule(
                Set.of(OutboundCidr.parse("127.0.0.1/32"), OutboundCidr.parse("::/0")),
                "PROTOMOLT_GRPC_ALLOWED_CIDRS");
        Map<String, String> refusedTargets = Map.of(
                "169.254.169.254", "target IP literal link-local",
                "10.0.0.1", "target IP literal private",
                "[::ffff:127.0.0.2]", "target IP literal loopback",
                "::ffff:10.0.0.1", "target IP literal private");
        refusedTargets.forEach((targetLiteral, expectedClass) -> {
            Scripted dns = new Scripted();
            OutboundNameResolver resolver = new OutboundNameResolver(
                    dns, proxyAndIpv6Only, TARGET, logger);
            Recording listener = new Recording();
            resolver.start(listener);
            dns.emit(List.of(new EquivalentAddressGroup(
                    httpProxy("127.0.0.1", 8888, targetLiteral, 443))));

            Status status = listener.only().getAddressesOrError().getStatus();
            assertThat(status.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
            assertThat(status.getDescription())
                    .isEqualTo("outbound policy refused every address resolved for " + TARGET
                            + " (" + expectedClass + "); no allowed outbound CIDR covers them;"
                            + " allow a range with PROTOMOLT_GRPC_ALLOWED_CIDRS");
        });

        // With an admitted public proxy, IPv6 loopback and NAT64 IMDS literals fail too.
        for (Map.Entry<String, String> ipv6Case : Map.of(
                "::1", "target IP literal loopback",
                "[::1]", "target IP literal loopback",
                "[64:ff9b::a9fe:a9fe]", "target IP literal link-local").entrySet()) {
            Scripted dns = new Scripted();
            Recording listener = start(dns, Set.of(OutboundCidr.parse("8.8.4.4/32")));
            dns.emit(List.of(new EquivalentAddressGroup(
                    httpProxy("8.8.4.4", 3128, ipv6Case.getKey(), 443))));
            assertThat(listener.only().getAddressesOrError().getStatus().getDescription())
                    .contains("(" + ipv6Case.getValue() + ")");
        }

        // Public target IP literals pass by default; special-use target literals pass once covered.
        Scripted allowedDns = new Scripted();
        Recording allowed = start(allowedDns, Set.of(
                OutboundCidr.parse("127.0.0.1/32"),
                OutboundCidr.parse("10.0.0.0/8"),
                OutboundCidr.parse("::1/128")));
        List<EquivalentAddressGroup> answer = List.of(
                new EquivalentAddressGroup(httpProxy("127.0.0.1", 8888, "8.8.8.8", 443)),
                new EquivalentAddressGroup(httpProxy("127.0.0.1", 8888,
                        "[2001:4860:4860::8888]", 443)),
                new EquivalentAddressGroup(httpProxy("127.0.0.1", 8888, "10.0.0.1", 443)),
                new EquivalentAddressGroup(httpProxy("127.0.0.1", 8888, "[::1]", 443)),
                new EquivalentAddressGroup(httpProxy("127.0.0.1", 8888,
                        "[::ffff:127.0.0.1]", 443)));
        allowedDns.emit(answer);
        assertThat(allowed.only().getAddressesOrError().getValue()).isEqualTo(answer);
    }

    @Test
    void anAdmittedHttpConnectProxyRefusesNonCanonicalIpShorthandsAndResolvedTargetViolations()
            throws UnknownHostException {
        OutboundAddressRule everyCidr = new OutboundAddressRule(
                Set.of(OutboundCidr.parse("0.0.0.0/0"), OutboundCidr.parse("::/0")),
                "PROTOMOLT_GRPC_ALLOWED_CIDRS");
        for (String ambiguous : List.of(
                "0177.0.0.1", "127.1", "2130706433", "0xa9fea9fe", "0xa9.0xfe.0xa9.0xfe",
                "fe80::1%eth0", "[fe80::1%eth0]", "[127.0.0.1]")) {
            Scripted dns = new Scripted();
            OutboundNameResolver resolver = new OutboundNameResolver(dns, everyCidr, TARGET, logger);
            Recording listener = new Recording();
            resolver.start(listener);
            dns.emit(List.of(new EquivalentAddressGroup(
                    httpProxy("8.8.4.4", 3128, ambiguous, 80))));

            Status status = listener.only().getAddressesOrError().getStatus();
            assertThat(status.getCode()).as("ambiguous host %s", ambiguous)
                    .isEqualTo(Status.Code.UNAVAILABLE);
            assertThat(status.getDescription()).as("ambiguous host %s", ambiguous)
                    .contains("(unresolved)")
                    .doesNotContain("PROTOMOLT_GRPC_ALLOWED_CIDRS");
        }

        // Pre-resolved target InetSocketAddress: checked on both getAddress() and getHostString().
        Scripted resolvedRefusedDns = new Scripted();
        Recording resolvedRefused = start(
                resolvedRefusedDns, Set.of(OutboundCidr.parse("8.8.4.4/32")));
        resolvedRefusedDns.emit(List.of(new EquivalentAddressGroup(
                HttpConnectProxiedSocketAddress.newBuilder()
                        .setProxyAddress(address("8.8.4.4"))
                        .setTargetAddress(address("10.0.0.1"))
                        .build())));
        assertThat(resolvedRefused.only().getAddressesOrError().getStatus().getDescription())
                .contains("(proxied target private)");

        // Spoofed host string on a resolved public InetAddress is caught before Netty sends CONNECT.
        InetSocketAddress spoofed = new InetSocketAddress(
                InetAddress.getByAddress("169.254.169.254", new byte[] {8, 8, 8, 8}), 80);
        Scripted spoofedDns = new Scripted();
        Recording spoofedListener = start(spoofedDns, Set.of(OutboundCidr.parse("8.8.4.4/32")));
        spoofedDns.emit(List.of(new EquivalentAddressGroup(
                HttpConnectProxiedSocketAddress.newBuilder()
                        .setProxyAddress(address("8.8.4.4"))
                        .setTargetAddress(spoofed)
                        .build())));
        assertThat(spoofedListener.only().getAddressesOrError().getStatus().getDescription())
                .contains("(target IP literal link-local)");

        // Resolved public target and CIDR-allowed resolved private target pass.
        Scripted resolvedAllowedDns = new Scripted();
        Recording resolvedAllowed = start(resolvedAllowedDns,
                Set.of(OutboundCidr.parse("8.8.4.4/32"), OutboundCidr.parse("10.0.0.0/8")));
        List<EquivalentAddressGroup> resolvedAnswer = List.of(
                new EquivalentAddressGroup(HttpConnectProxiedSocketAddress.newBuilder()
                        .setProxyAddress(address("8.8.4.4"))
                        .setTargetAddress(address("8.8.8.8"))
                        .build()),
                new EquivalentAddressGroup(HttpConnectProxiedSocketAddress.newBuilder()
                        .setProxyAddress(address("8.8.4.4"))
                        .setTargetAddress(address("10.0.0.1"))
                        .build()));
        resolvedAllowedDns.emit(resolvedAnswer);
        assertThat(resolvedAllowed.only().getAddressesOrError().getValue())
                .isEqualTo(resolvedAnswer);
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

    private static HttpConnectProxiedSocketAddress httpProxy(String proxyLiteral, int proxyPort,
                                                             String targetHost, int targetPort) {
        return HttpConnectProxiedSocketAddress.newBuilder()
                .setProxyAddress(new InetSocketAddress(InetAddress.ofLiteral(proxyLiteral), proxyPort))
                .setTargetAddress(InetSocketAddress.createUnresolved(targetHost, targetPort))
                .build();
    }

    private static final class OpaqueProxiedAddress extends ProxiedSocketAddress {
        @java.io.Serial
        private static final long serialVersionUID = 1L;
    }

    private static final class OpaqueSocketAddress extends SocketAddress {
        @java.io.Serial
        private static final long serialVersionUID = 1L;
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
