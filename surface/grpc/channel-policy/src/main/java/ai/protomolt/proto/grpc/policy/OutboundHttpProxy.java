package ai.protomolt.proto.grpc.policy;

import ai.protomolt.proto.formats.Hostnames;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.Socket;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

/**
 * Package-private HTTP {@code CONNECT} proxy selection, CIDR admission, and tunnel establishment
 * for {@link OutboundHttpClient}.
 *
 * <p>Applies the same fail-closed proxy policy as {@link OutboundNameResolver}: non-HTTP proxies
 * (such as SOCKS) and non-IP proxy addresses are refused unconditionally; every resolved IP of an
 * HTTP proxy endpoint must pass {@link OutboundAddressRule#refusedClass(InetAddress)} and be
 * explicitly covered by {@link OutboundAddressRule#isCoveredByAllowedCidr(InetAddress)} (even when
 * the proxy IP is public); IP-literal targets must pass the address rule; and RFC 6761
 * {@code localhost}/{@code *.localhost} target names require loopback CIDR coverage before DNS
 * resolution is delegated to the admitted proxy.</p>
 */
final class OutboundHttpProxy {

    private static final String PROXY_PREFIX = "proxy ";
    private static final String PROXY_NOT_IN_ALLOWED_CIDRS =
            "proxy address not in allowed outbound CIDRs";
    private static final String PROXIED_TARGET_PREFIX = "proxied target ";
    private static final String TARGET_IP_LITERAL_PREFIX = "target IP literal ";

    private OutboundHttpProxy() {
    }

    record Route(Proxy proxy, List<InetAddress> proxyAddresses, int proxyPort) {
        static Route direct() {
            return new Route(Proxy.NO_PROXY, List.of(), 0);
        }

        boolean proxied() {
            return proxy.type() != Proxy.Type.DIRECT;
        }
    }

    static Proxy selectProxy(URI uri, Proxy explicitProxy,
                             Supplier<ProxySelector> selectorSupplier) {
        if (explicitProxy != null) {
            return explicitProxy;
        }
        ProxySelector selector = selectorSupplier.get();
        if (selector == null) {
            return Proxy.NO_PROXY;
        }
        List<Proxy> selected = selector.select(uri);
        if (selected == null) {
            return Proxy.NO_PROXY;
        }
        for (Proxy candidate : selected) {
            if (candidate != null) {
                return candidate;
            }
        }
        return Proxy.NO_PROXY;
    }

    static Route resolveRoute(OutboundChannelPolicy.ValidatedTarget target,
                              Proxy selectedProxy,
                              OutboundChannelPolicy policy,
                              OutboundHttpClient.AddressResolver addressResolver)
            throws IOException {
        if (selectedProxy == null || selectedProxy.type() == Proxy.Type.DIRECT) {
            return Route.direct();
        }
        String targetLabel = OutboundHttpClient.formatHostPort(target.host(), target.port());
        if (selectedProxy.type() != Proxy.Type.HTTP) {
            throw new OutboundChannelPolicyException("outbound policy refused proxy for "
                    + targetLabel + " (proxied); " + OutboundNameResolver.NOT_CHECKABLE);
        }
        if (!(selectedProxy.address() instanceof InetSocketAddress proxyIsa)) {
            throw new OutboundChannelPolicyException("outbound policy refused proxy for "
                    + targetLabel + " (non-IP); " + OutboundNameResolver.NOT_CHECKABLE);
        }
        int proxyPort = proxyIsa.getPort();
        if (proxyPort < 1 || proxyPort > 65535) {
            throw new OutboundChannelPolicyException(
                    "outbound HTTP proxy port must be between 1 and 65535");
        }
        OutboundAddressRule rule = policy.addressRule();
        List<InetAddress> admittedProxyIps =
                resolveAdmittedProxyAddresses(proxyIsa, targetLabel, rule, addressResolver);
        validateProxiedTarget(target, targetLabel, rule);
        return new Route(selectedProxy, admittedProxyIps, proxyPort);
    }

    static Socket openTunnel(Route route, String targetAuthority, int connectMs, long deadlineNanos)
            throws IOException {
        IOException lastError = null;
        for (InetAddress proxyIp : route.proxyAddresses()) {
            Socket raw = new Socket(Proxy.NO_PROXY);
            try {
                raw.connect(new InetSocketAddress(proxyIp, route.proxyPort()), connectMs);
                OutboundHttpWire.establishConnectTunnel(raw, targetAuthority, deadlineNanos);
                return raw;
            } catch (OutboundChannelPolicyException e) {
                OutboundHttpClient.closeQuietly(raw);
                throw e;
            } catch (IOException e) {
                OutboundHttpClient.closeQuietly(raw);
                if (lastError != null) {
                    e.addSuppressed(lastError);
                }
                lastError = e;
            }
        }
        throw Objects.requireNonNull(lastError, "no admitted proxy address attempted");
    }

    private static List<InetAddress> resolveAdmittedProxyAddresses(
            InetSocketAddress proxyIsa,
            String targetLabel,
            OutboundAddressRule rule,
            OutboundHttpClient.AddressResolver addressResolver) throws IOException {
        InetAddress[] candidates = resolveProxyCandidates(proxyIsa, targetLabel, addressResolver);
        List<InetAddress> admitted = new ArrayList<>(candidates.length);
        Set<String> refusedClasses = new TreeSet<>();
        for (InetAddress candidate : candidates) {
            if (candidate == null) {
                continue;
            }
            OutboundAddressRule.AddressClass proxyRefused = rule.refusedClass(candidate);
            if (proxyRefused != null) {
                refusedClasses.add(PROXY_PREFIX + proxyRefused.label());
            } else if (!rule.isCoveredByAllowedCidr(candidate)) {
                refusedClasses.add(PROXY_NOT_IN_ALLOWED_CIDRS);
            } else {
                admitted.add(candidate);
            }
        }
        if (admitted.isEmpty()) {
            String classes = refusedClasses.isEmpty()
                    ? "proxied" : String.join(", ", refusedClasses);
            throw new OutboundChannelPolicyException("outbound policy refused every proxy address"
                    + " for " + targetLabel + " (" + classes + "); " + rule.uncovered("them"));
        }
        return List.copyOf(admitted);
    }

    private static InetAddress[] resolveProxyCandidates(
            InetSocketAddress proxyIsa,
            String targetLabel,
            OutboundHttpClient.AddressResolver addressResolver) throws IOException {
        if (!proxyIsa.isUnresolved()) {
            return new InetAddress[]{proxyIsa.getAddress()};
        }
        String proxyHost = proxyIsa.getHostString();
        if (proxyHost == null || proxyHost.isEmpty()) {
            throw new OutboundChannelPolicyException("outbound policy refused proxy for "
                    + targetLabel + " (proxied); " + OutboundNameResolver.NOT_CHECKABLE);
        }
        String literal = OutboundNameResolver.canonicalIpLiteral(proxyHost);
        if (literal != null) {
            return new InetAddress[]{InetAddress.ofLiteral(literal)};
        }
        if (!Hostnames.isHostname(proxyHost) || OutboundNameResolver.hasHexRightmostLabel(proxyHost)) {
            throw new OutboundChannelPolicyException("outbound policy refused proxy for "
                    + targetLabel + " (proxied); " + OutboundNameResolver.NOT_CHECKABLE);
        }
        InetAddress[] resolved = addressResolver.resolve(proxyHost);
        if (resolved == null || resolved.length == 0) {
            throw new IOException("DNS returned no addresses for HTTP proxy " + proxyHost);
        }
        return resolved;
    }

    private static void validateProxiedTarget(
            OutboundChannelPolicy.ValidatedTarget target,
            String targetLabel,
            OutboundAddressRule rule) {
        if (!target.scheme().equals("dns")) {
            OutboundAddressRule.AddressClass refused =
                    rule.refusedClass(InetAddress.ofLiteral(target.host()));
            if (refused != null) {
                throw new OutboundChannelPolicyException("outbound policy refused proxied target "
                        + targetLabel + " (" + TARGET_IP_LITERAL_PREFIX + refused.label() + "); "
                        + rule.uncovered("it"));
            }
            return;
        }
        String host = target.host();
        if (!Hostnames.isHostname(host) || OutboundNameResolver.hasHexRightmostLabel(host)) {
            throw new OutboundChannelPolicyException("outbound policy refused proxied target "
                    + targetLabel + " (unresolved); " + OutboundNameResolver.NOT_CHECKABLE);
        }
        if (OutboundNameResolver.isLocalhostDomain(host) && !rule.admitsLoopbackHostnames()) {
            throw new OutboundChannelPolicyException("outbound policy refused proxied target "
                    + targetLabel + " (" + PROXIED_TARGET_PREFIX
                    + OutboundAddressRule.AddressClass.LOOPBACK.label() + "); "
                    + rule.uncovered("them"));
        }
    }
}
