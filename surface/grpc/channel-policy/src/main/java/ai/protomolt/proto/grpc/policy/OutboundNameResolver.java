package ai.protomolt.proto.grpc.policy;

import ai.protomolt.proto.formats.Hostnames;
import ai.protomolt.proto.formats.IpAddresses;
import io.grpc.ChannelLogger;
import io.grpc.EquivalentAddressGroup;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.NameResolver;
import io.grpc.ProxiedSocketAddress;
import io.grpc.Status;
import io.grpc.StatusOr;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Wraps the DNS resolver of one policy channel and hands gRPC only the addresses the policy's
 * address rule admits, on the first resolution and on every re-resolution after it, so a name
 * that passed target validation cannot later be pointed at a refused address.
 *
 * <p>Refused addresses are dropped from each answer before the load balancer sees it, so the
 * channel never connects to them. When nothing survives, the channel receives
 * {@code UNAVAILABLE} naming the target and the refused address classes, and gRPC retries the
 * resolution with backoff; there is no fallback to another resolver or address. An HTTP CONNECT
 * proxied resolution ({@link HttpConnectProxiedSocketAddress}) stays fail-closed by default and is
 * admitted only when the proxy's own resolved IP address is explicitly covered by a configured
 * operator CIDR in {@link OutboundAddressRule} (even when the proxy IP is public), any resolved or
 * literal IP address on the target also passes the address rule, and any RFC 6761
 * {@code localhost} / {@code *.localhost} target name is accompanied by loopback CIDR allowances
 * for both {@code 127.0.0.1} and {@code ::1}. Unambiguous non-loopback DNS target host names then
 * delegate name resolution to the operator-admitted proxy. Any address the rule still cannot
 * inspect, such as an unresolved direct address, a non-IP socket address, or an opaque
 * {@link ProxiedSocketAddress} without a resolved IP proxy endpoint, is refused whatever CIDRs are
 * allowed. A resolution error from DNS passes through unchanged.</p>
 */
final class OutboundNameResolver extends NameResolver {

    private static final String PROXIED = "proxied";
    private static final String NON_IP = "non-IP";
    private static final String UNRESOLVED = "unresolved";
    private static final String PROXY_PREFIX = "proxy ";
    private static final String PROXY_NOT_IN_ALLOWED_CIDRS =
            "proxy address not in allowed outbound CIDRs";
    private static final String PROXIED_TARGET_PREFIX = "proxied target ";
    private static final String TARGET_IP_LITERAL_PREFIX = "target IP literal ";
    private static final String LOCALHOST_LABEL = "localhost";

    /** Refusals of addresses the rule cannot judge; no CIDR admits them. */
    private static final Set<String> UNJUDGED = Set.of(PROXIED, NON_IP, UNRESOLVED);

    private static final String NOT_CHECKABLE = "the policy checks only resolved IP addresses and"
            + " HTTP CONNECT proxies with resolved IP endpoints, so no CIDR allows these";

    private final NameResolver delegate;
    private final OutboundAddressRule rule;
    private final String target;
    private final ChannelLogger logger;

    /**
     * @param delegate the DNS resolver for the validated target
     * @param rule the policy's address rule
     * @param target the validated DNS target, named in refusals
     * @param logger the channel's logger, which records dropped addresses
     */
    OutboundNameResolver(NameResolver delegate, OutboundAddressRule rule, String target,
                         ChannelLogger logger) {
        this.delegate = delegate;
        this.rule = rule;
        this.target = target;
        this.logger = logger;
    }

    @Override
    public String getServiceAuthority() {
        return delegate.getServiceAuthority();
    }

    @Override
    public void start(Listener2 listener) {
        delegate.start(new Filtering(listener));
    }

    @Override
    public void refresh() {
        delegate.refresh();
    }

    @Override
    public void shutdown() {
        delegate.shutdown();
    }

    /** The result with refused addresses removed, or an UNAVAILABLE result if none remain. */
    ResolutionResult filter(ResolutionResult result) {
        StatusOr<List<EquivalentAddressGroup>> resolved = result.getAddressesOrError();
        if (!resolved.hasValue()) {
            return result;
        }
        List<EquivalentAddressGroup> admitted = new ArrayList<>();
        Set<String> refusedClasses = new TreeSet<>();
        int refused = 0;
        boolean judged = false;
        for (EquivalentAddressGroup group : resolved.getValue()) {
            List<SocketAddress> kept = new ArrayList<>();
            for (SocketAddress address : group.getAddresses()) {
                String refusal = refusal(address);
                if (refusal == null) {
                    kept.add(address);
                } else {
                    refusedClasses.add(refusal);
                    refused++;
                    judged |= !UNJUDGED.contains(refusal);
                }
            }
            if (!kept.isEmpty()) {
                admitted.add(new EquivalentAddressGroup(kept, group.getAttributes()));
            }
        }
        if (refused == 0) {
            return result;
        }
        String classes = String.join(", ", refusedClasses);
        if (admitted.isEmpty()) {
            Status unavailable = Status.UNAVAILABLE.withDescription(
                    OutboundChannelPolicy.ALL_ADDRESSES_REFUSED_PREFIX + target + " (" + classes
                            + "); " + (judged ? rule.uncovered("them") : NOT_CHECKABLE));
            logger.log(ChannelLogger.ChannelLogLevel.WARNING, unavailable.getDescription());
            return result.toBuilder().setAddressesOrError(StatusOr.fromStatus(unavailable)).build();
        }
        logger.log(ChannelLogger.ChannelLogLevel.WARNING,
                "outbound policy dropped {0} address(es) resolved for {1} ({2})",
                refused, target, classes);
        return result.toBuilder().setAddressesOrError(StatusOr.fromValue(List.copyOf(admitted)))
                .build();
    }

    /** The refused class of one resolved address, or null when the rule admits it. */
    private String refusal(SocketAddress address) {
        if (address instanceof ProxiedSocketAddress proxied) {
            return proxied instanceof HttpConnectProxiedSocketAddress httpConnect
                    ? httpConnectRefusal(httpConnect) : PROXIED;
        }
        if (!(address instanceof InetSocketAddress inet)) {
            return NON_IP;
        }
        if (inet.isUnresolved()) {
            return UNRESOLVED;
        }
        OutboundAddressRule.AddressClass refused = rule.refusedClass(inet.getAddress());
        return refused == null ? null : refused.label();
    }

    /**
     * Checks an HTTP CONNECT proxied resolution: the proxy endpoint must be a resolved IP address
     * explicitly covered by an operator CIDR in the rule (even when public), any resolved IP or
     * canonical IP literal on the target must pass the rule, and RFC 6761 {@code localhost} /
     * {@code *.localhost} target names require loopback CIDR coverage before DNS resolution is
     * delegated to the admitted proxy.
     */
    private String httpConnectRefusal(HttpConnectProxiedSocketAddress proxied) {
        if (!(proxied.getProxyAddress() instanceof InetSocketAddress proxy)
                || proxy.isUnresolved()) {
            return PROXIED;
        }
        InetAddress proxyAddress = proxy.getAddress();
        OutboundAddressRule.AddressClass proxyRefused = rule.refusedClass(proxyAddress);
        if (proxyRefused != null) {
            return PROXY_PREFIX + proxyRefused.label();
        }
        if (!rule.isCoveredByAllowedCidr(proxyAddress)) {
            return PROXY_NOT_IN_ALLOWED_CIDRS;
        }
        InetSocketAddress targetAddress = proxied.getTargetAddress();
        if (targetAddress == null) {
            return PROXIED;
        }
        if (!targetAddress.isUnresolved()) {
            InetAddress resolvedTarget = targetAddress.getAddress();
            OutboundAddressRule.AddressClass targetRefused = rule.refusedClass(resolvedTarget);
            if (targetRefused != null) {
                return PROXIED_TARGET_PREFIX + targetRefused.label();
            }
            if (resolvedTarget.getHostAddress().equals(targetAddress.getHostString())) {
                return null;
            }
        }
        return targetHostRefusal(targetAddress.getHostString());
    }

    private String targetHostRefusal(String host) {
        if (host == null || host.isEmpty()) {
            return UNRESOLVED;
        }
        String literal = canonicalIpLiteral(host);
        if (literal != null) {
            OutboundAddressRule.AddressClass refused =
                    rule.refusedClass(InetAddress.ofLiteral(literal));
            return refused == null ? null : TARGET_IP_LITERAL_PREFIX + refused.label();
        }
        if (!Hostnames.isHostname(host) || hasHexRightmostLabel(host)) {
            return UNRESOLVED;
        }
        if (isLocalhostDomain(host) && !rule.admitsLoopbackHostnames()) {
            return PROXIED_TARGET_PREFIX + OutboundAddressRule.AddressClass.LOOPBACK.label();
        }
        return null;
    }

    /**
     * True for RFC 6761 {@code localhost} and {@code *.localhost} domain names (ASCII
     * case-insensitive, with or without a trailing root dot).
     */
    private static boolean isLocalhostDomain(String host) {
        int end = host.endsWith(".") ? host.length() - 1 : host.length();
        int labelLen = LOCALHOST_LABEL.length();
        if (end < labelLen) {
            return false;
        }
        int labelStart = end - labelLen;
        if (!host.regionMatches(true, labelStart, LOCALHOST_LABEL, 0, labelLen)) {
            return false;
        }
        return labelStart == 0 || host.charAt(labelStart - 1) == '.';
    }

    private static String canonicalIpLiteral(String host) {
        if (host.charAt(0) == '[') {
            if (host.length() <= 2 || host.charAt(host.length() - 1) != ']') {
                return null;
            }
            String inner = host.substring(1, host.length() - 1);
            return inner.indexOf('%') < 0 && IpAddresses.isIpv6(inner) ? inner : null;
        }
        return host.indexOf('%') < 0 && IpAddresses.isIp(host, 0) ? host : null;
    }

    /**
     * True when the rightmost DNS label starts with {@code 0x} or {@code 0X} followed only by
     * ASCII hex digits, which {@code inet_aton} and {@code getaddrinfo} on HTTP proxies parse as
     * a numeric IPv4 component without querying DNS.
     */
    private static boolean hasHexRightmostLabel(String host) {
        String name = host.endsWith(".") ? host.substring(0, host.length() - 1) : host;
        int start = name.lastIndexOf('.') + 1;
        if (name.length() - start < 2 || name.charAt(start) != '0') {
            return false;
        }
        char prefix = name.charAt(start + 1);
        if (prefix != 'x' && prefix != 'X') {
            return false;
        }
        for (int i = start + 2; i < name.length(); i++) {
            char c = name.charAt(i);
            boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
                    || (c >= 'A' && c <= 'F');
            if (!hex) {
                return false;
            }
        }
        return true;
    }

    /** Filters every answer the delegate delivers, whichever listener method it uses. */
    private final class Filtering extends Listener2 {
        private final Listener2 downstream;

        private Filtering(Listener2 downstream) {
            this.downstream = downstream;
        }

        @Override
        public void onResult(ResolutionResult resolutionResult) {
            downstream.onResult(filter(resolutionResult));
        }

        @Override
        public Status onResult2(ResolutionResult resolutionResult) {
            return downstream.onResult2(filter(resolutionResult));
        }

        @Override
        public void onError(Status error) {
            downstream.onError(error);
        }
    }
}
