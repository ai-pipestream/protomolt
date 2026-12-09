package ai.protomolt.proto.grpc.policy;

import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.NameResolverProvider;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/**
 * Host-owned guardrail for every outbound gRPC channel.
 *
 * <p>The policy validates the target without resolving or contacting the host, checks the
 * transport and deadline, and leases one bounded channel slot until the returned channel is shut
 * down. Its address rule refuses loopback, link-local, private, shared, unique-local, multicast,
 * reserved and unspecified addresses unless an operator CIDR allows them ({@link Builder#allowCidr}): an IP
 * literal target is checked when it is validated, and every channel {@link #open} returns
 * re-checks each address its name resolves to, on every resolution, before gRPC connects.
 * Credential, trust, and client-certificate references are deliberately not accepted here: a
 * host must resolve those references in its own channel factory before it can open a
 * channel.</p>
 */
public final class OutboundChannelPolicy {

    private final Set<String> allowedSchemes;
    private final Set<String> allowedHosts;
    private final Set<Integer> allowedPorts;
    private final boolean allowPlaintext;
    private final boolean allowTls;
    private final long maxDeadlineMillis;
    private final int maxInboundMessageBytes;
    private final int maxOutboundMessageBytes;
    private final Semaphore channelSlots;
    private final OutboundAddressRule addressRule;
    private final OutboundNameResolverProvider.Route route;

    /** The gRPC default inbound message limit, used for both directions unless configured. */
    public static final int DEFAULT_MAX_MESSAGE_BYTES = 4 * 1024 * 1024;

    /**
     * Prefix of the {@code UNAVAILABLE} description the outbound name resolver reports when
     * policy refuses every resolved address for a target. Callers matching that refusal branch
     * must use this constant instead of a duplicated literal so a wording change cannot
     * silently stop matching.
     */
    public static final String ALL_ADDRESSES_REFUSED_PREFIX =
            "outbound policy refused every address resolved for ";

    private OutboundChannelPolicy(Builder builder) {
        allowedSchemes = Set.copyOf(builder.allowedSchemes);
        allowedHosts = Set.copyOf(builder.allowedHosts);
        allowedPorts = Set.copyOf(builder.allowedPorts);
        allowPlaintext = builder.allowPlaintext;
        allowTls = builder.allowTls;
        maxDeadlineMillis = builder.maxDeadline.toMillis();
        maxInboundMessageBytes = builder.maxInboundMessageBytes;
        maxOutboundMessageBytes = builder.maxOutboundMessageBytes;
        channelSlots = new Semaphore(builder.maxActiveChannels, true);
        addressRule = new OutboundAddressRule(builder.allowedCidrs, builder.allowanceSetting);
        route = new OutboundNameResolverProvider.Route(addressRule, builder.dnsResolver);
    }

    /**
     * Returns a policy with strict target parsing, broad hosts, and the address rule with no
     * CIDR allowance, so every special-use address is refused.
     */
    public static OutboundChannelPolicy defaults() {
        return builder().build();
    }

    /**
     * Starts a policy builder with DNS/IP targets, both transports, a 60-second deadline, and
     * {@link #DEFAULT_MAX_MESSAGE_BYTES} per message in each direction.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Validates a raw gRPC target without DNS resolution or network access. An IP literal host
     * is also checked against the address rule here; a DNS host is checked on resolution.
     */
    public ValidatedTarget validateTarget(String rawTarget, boolean tls) {
        ParsedTarget parsed = parse(rawTarget);
        if (!allowedSchemes.contains(parsed.scheme())) {
            throw new OutboundChannelPolicyException("gRPC target scheme is not allowed: "
                    + parsed.scheme());
        }
        if (!allowedHosts.isEmpty() && allowedHosts.stream().noneMatch(
                allowed -> hostMatches(allowed, parsed.host()))) {
            throw new OutboundChannelPolicyException("gRPC target host is not allowed: "
                    + parsed.host());
        }
        if (!allowedPorts.isEmpty() && !allowedPorts.contains(parsed.port())) {
            throw new OutboundChannelPolicyException("gRPC target port is not allowed: "
                    + parsed.port());
        }
        if (tls && !allowTls) {
            throw new OutboundChannelPolicyException("TLS outbound channels are disabled by policy");
        }
        if (!tls && !allowPlaintext) {
            throw new OutboundChannelPolicyException(
                    "plaintext outbound channels are disabled by policy");
        }
        if (!parsed.scheme().equals("dns") || looksLikeIpv4Literal(parsed.host())) {
            addressRule.checkLiteral(rawTarget, parsed.host());
        }
        return new ValidatedTarget(parsed.original(), parsed.scheme(), parsed.host(), parsed.port(),
                parsed.canonicalTarget(), tls);
    }

    /** Validates a per-call deadline before opening a channel or issuing a call. */
    public void validateDeadline(long deadlineMillis) {
        if (deadlineMillis <= 0) {
            throw new OutboundChannelPolicyException("gRPC deadline must be positive");
        }
        if (deadlineMillis > maxDeadlineMillis) {
            throw new OutboundChannelPolicyException("gRPC deadline exceeds policy maximum of "
                    + maxDeadlineMillis + "ms");
        }
    }

    /**
     * Validates and opens a channel through the supplied host factory. The factory never sees
     * the unparsed caller string: it receives the validated target's host and port under the
     * policy's {@code protomolt-outbound} resolver scheme, and builds its channel from that
     * string with gRPC's default name resolver registry (as {@code ManagedChannelBuilder.forTarget}
     * and {@code Grpc.newChannelBuilder} do). The channel then resolves through DNS and connects
     * only to addresses the address rule admits, re-checked on every re-resolution.
     */
    public ManagedChannel open(String rawTarget, boolean tls,
                               Function<String, ManagedChannel> opener) {
        if (opener == null) {
            throw new IllegalArgumentException("channel opener must not be null");
        }
        ValidatedTarget target = validateTarget(rawTarget, tls);
        if (!channelSlots.tryAcquire()) {
            throw new OutboundChannelPolicyException(
                    "outbound channel concurrency limit is exhausted", true);
        }
        try {
            ManagedChannel delegate = opener.apply(OutboundNameResolverProvider.channelTarget(
                    route, target.canonicalTarget()));
            if (delegate == null) {
                throw new IllegalStateException("channel opener returned null");
            }
            return new LeasedChannel(delegate, channelSlots, maxInboundMessageBytes,
                    maxOutboundMessageBytes);
        } catch (RuntimeException e) {
            channelSlots.release();
            throw e;
        }
    }

    /** A parsed target after policy validation. */
    public record ValidatedTarget(String original, String scheme, String host, int port,
                                  String canonicalTarget, boolean tls) {
    }

    /** Builder for host configuration. Empty host/port allowlists mean any valid value. */
    public static final class Builder {
        private final Set<String> allowedSchemes = new HashSet<>(Set.of("dns", "ipv4", "ipv6"));
        private final Set<String> allowedHosts = new HashSet<>();
        private final Set<Integer> allowedPorts = new HashSet<>();
        private boolean allowPlaintext = true;
        private boolean allowTls = true;
        private Duration maxDeadline = Duration.ofSeconds(60);
        private int maxInboundMessageBytes = DEFAULT_MAX_MESSAGE_BYTES;
        private int maxOutboundMessageBytes = DEFAULT_MAX_MESSAGE_BYTES;
        private int maxActiveChannels = 64;
        private final Set<OutboundCidr> allowedCidrs = new LinkedHashSet<>();
        private NameResolverProvider dnsResolver;
        private String allowanceSetting = "";

        public Builder allowedSchemes(Set<String> schemes) {
            allowedSchemes.clear();
            if (schemes != null) {
                schemes.forEach(scheme -> allowedSchemes.add(normalizeScheme(scheme)));
            }
            return this;
        }

        public Builder allowScheme(String scheme) {
            allowedSchemes.add(normalizeScheme(scheme));
            return this;
        }

        public Builder allowedHosts(Set<String> hosts) {
            allowedHosts.clear();
            if (hosts != null) {
                hosts.forEach(host -> allowedHosts.add(normalizeHostRule(host)));
            }
            return this;
        }

        public Builder allowHost(String host) {
            allowedHosts.add(normalizeHostRule(host));
            return this;
        }

        public Builder allowedPorts(Set<Integer> ports) {
            allowedPorts.clear();
            if (ports != null) {
                ports.forEach(this::addPort);
            }
            return this;
        }

        public Builder allowPort(int port) {
            addPort(port);
            return this;
        }

        public Builder allowPlaintext(boolean allowed) {
            allowPlaintext = allowed;
            return this;
        }

        public Builder allowTls(boolean allowed) {
            allowTls = allowed;
            return this;
        }

        public Builder maxDeadline(Duration deadline) {
            if (deadline == null || deadline.isZero() || deadline.isNegative()) {
                throw new IllegalArgumentException("max deadline must be positive");
            }
            try {
                if (deadline.toMillis() <= 0) {
                    throw new IllegalArgumentException("max deadline must be at least 1ms");
                }
            } catch (ArithmeticException e) {
                throw new IllegalArgumentException("max deadline is too large", e);
            }
            maxDeadline = deadline;
            return this;
        }

        /** Largest response message accepted on a policy channel; must be positive. */
        public Builder maxInboundMessageBytes(int bytes) {
            if (bytes <= 0) {
                throw new IllegalArgumentException("max inbound message bytes must be positive");
            }
            maxInboundMessageBytes = bytes;
            return this;
        }

        /** Largest request message sent on a policy channel; must be positive. */
        public Builder maxOutboundMessageBytes(int bytes) {
            if (bytes <= 0) {
                throw new IllegalArgumentException("max outbound message bytes must be positive");
            }
            maxOutboundMessageBytes = bytes;
            return this;
        }

        public Builder maxActiveChannels(int count) {
            if (count <= 0) {
                throw new IllegalArgumentException("max active channels must be positive");
            }
            maxActiveChannels = count;
            return this;
        }

        /**
         * Admits addresses inside {@code cidr} ({@code address/prefix-length}, such as
         * {@code 127.0.0.0/8} or {@code fd00::/8}) although they are loopback, link-local,
         * private or another special-use class. Other addresses need no allowance.
         */
        public Builder allowCidr(String cidr) {
            allowedCidrs.add(OutboundCidr.parse(cidr));
            return this;
        }

        /** Replaces the CIDR allowances; null or empty refuses every special-use address. */
        public Builder allowedCidrs(Set<String> cidrs) {
            allowedCidrs.clear();
            if (cidrs != null) {
                cidrs.forEach(this::allowCidr);
            }
            return this;
        }

        /**
         * Names the host setting that allows CIDRs, such as a command-line flag, so an address
         * refusal tells the operator where to allow a range. It must not carry a secret.
         */
        public Builder allowanceSetting(String setting) {
            if (setting == null || setting.isBlank()) {
                throw new IllegalArgumentException("allowance setting must not be blank");
            }
            allowanceSetting = setting;
            return this;
        }

        /** Tests substitute a fake DNS resolver; without one, the channel registry's is used. */
        Builder dnsResolver(NameResolverProvider provider) {
            dnsResolver = provider;
            return this;
        }

        public OutboundChannelPolicy build() {
            if (allowedSchemes.isEmpty()) {
                throw new IllegalArgumentException("at least one target scheme is required");
            }
            return new OutboundChannelPolicy(this);
        }

        private void addPort(int port) {
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("allowed port must be between 1 and 65535");
            }
            allowedPorts.add(port);
        }
    }

    private record ParsedTarget(String original, String scheme, String host, int port,
                                String canonicalTarget) {
    }

    private static ParsedTarget parse(String rawTarget) {
        if (rawTarget == null || rawTarget.isBlank() || !rawTarget.equals(rawTarget.trim())) {
            throw new OutboundChannelPolicyException("gRPC target must be a non-blank value without surrounding whitespace");
        }
        String value = rawTarget;
        String scheme = "dns";
        String authority = value;
        boolean explicitScheme = false;
        if (value.startsWith("dns:")) {
            scheme = "dns";
            explicitScheme = true;
            authority = value.substring(4);
            if (!authority.startsWith("///")) {
                throw new OutboundChannelPolicyException(
                        "DNS targets must use dns:///host:port form");
            }
            authority = authority.substring(3);
        } else if (value.startsWith("ipv4:")) {
            scheme = "ipv4";
            explicitScheme = true;
            authority = value.substring(5);
        } else if (value.startsWith("ipv6:")) {
            scheme = "ipv6";
            explicitScheme = true;
            authority = value.substring(5);
        } else if (value.startsWith("[")) {
            scheme = "ipv6";
        }
        if (authority.indexOf('/') >= 0 || authority.indexOf('?') >= 0
                || authority.indexOf('#') >= 0 || authority.indexOf('@') >= 0
                || authority.indexOf('%') >= 0) {
            throw new OutboundChannelPolicyException("gRPC target contains a forbidden URI component");
        }
        HostPort hostPort = splitHostPort(authority);
        if (!explicitScheme && looksLikeIpv4Literal(hostPort.host())) {
            scheme = "ipv4";
        }
        validateHost(scheme, hostPort.host());
        String canonicalHost = scheme.equals("ipv6") ? "[" + hostPort.host() + "]" : hostPort.host();
        // gRPC Java's built-in resolver is the DNS resolver; keep the validated IP
        // classification for policy allowlists while emitting a target syntax that the
        // standard ManagedChannelBuilder can resolve without a custom ipv4/ipv6 provider.
        String canonical = "dns:///" + canonicalHost + ":" + hostPort.port();
        return new ParsedTarget(rawTarget, scheme, hostPort.host(), hostPort.port(), canonical);
    }

    static boolean looksLikeIpv4Literal(String host) {
        List<String> segments = splitKeepEmpty(host, '.');
        if (segments.size() != 4) {
            return false;
        }
        for (String segment : segments) {
            if (!isAsciiDigits(segment)) {
                return false;
            }
        }
        return true;
    }

    private static HostPort splitHostPort(String authority) {
        if (authority.startsWith("[")) {
            int close = authority.indexOf(']');
            if (close < 0 || close + 2 > authority.length() || authority.charAt(close + 1) != ':') {
                throw new OutboundChannelPolicyException("IPv6 target must use [address]:port form");
            }
            return new HostPort(authority.substring(1, close), parsePort(authority.substring(close + 2)));
        }
        int separator = authority.lastIndexOf(':');
        if (separator <= 0 || separator == authority.length() - 1
                || authority.substring(0, separator).indexOf(':') >= 0) {
            throw new OutboundChannelPolicyException("gRPC target must use host:port form");
        }
        return new HostPort(authority.substring(0, separator),
                parsePort(authority.substring(separator + 1)));
    }

    private static int parsePort(String value) {
        try {
            int port = Integer.parseInt(value);
            if (port < 1 || port > 65535) {
                throw new NumberFormatException();
            }
            return port;
        } catch (NumberFormatException e) {
            throw new OutboundChannelPolicyException("gRPC target port must be between 1 and 65535");
        }
    }

    private static void validateHost(String scheme, String host) {
        if (host.isBlank() || host.codePoints().anyMatch(Character::isISOControl)) {
            throw new OutboundChannelPolicyException("gRPC target host is invalid");
        }
        if (scheme.equals("ipv6")) {
            if (!isValidIpv6(host)) {
                throw new OutboundChannelPolicyException("IPv6 target host is invalid");
            }
            return;
        }
        if (scheme.equals("ipv4")) {
            List<String> octets = splitKeepEmpty(host, '.');
            if (octets.size() != 4) {
                throw new OutboundChannelPolicyException("IPv4 target host is invalid");
            }
            for (String octet : octets) {
                try {
                    if (octet.isEmpty() || octet.length() > 3
                            || !octet.chars().allMatch(Character::isDigit)
                            || Integer.parseInt(octet) > 255) {
                        throw new NumberFormatException();
                    }
                } catch (NumberFormatException e) {
                    throw new OutboundChannelPolicyException("IPv4 target host is invalid");
                }
            }
            return;
        }
        if (host.length() > 253) {
            throw new OutboundChannelPolicyException("DNS target host is too long");
        }
        for (String label : splitKeepEmpty(host, '.')) {
            if (!isDnsLabel(label)) {
                throw new OutboundChannelPolicyException("DNS target host is invalid");
            }
        }
    }

    /**
     * An RFC 1123 DNS label: 1..63 ASCII letters, digits, or interior hyphens, starting and
     * ending with an ASCII letter or digit.
     */
    static boolean isDnsLabel(String label) {
        if (label == null || label.isEmpty() || label.length() > 63) {
            return false;
        }
        if (!isAsciiAlphaNumeric(label.charAt(0))
                || !isAsciiAlphaNumeric(label.charAt(label.length() - 1))) {
            return false;
        }
        for (int i = 1; i < label.length() - 1; i++) {
            char c = label.charAt(i);
            if (!isAsciiAlphaNumeric(c) && c != '-') {
                return false;
            }
        }
        return true;
    }

    private static boolean isAsciiAlphaNumeric(char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
    }

    private static boolean isAsciiDigits(String value) {
        if (value.isEmpty()) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

    static List<String> splitKeepEmpty(String value, char delimiter) {
        List<String> parts = new ArrayList<>();
        int from = 0;
        while (true) {
            int at = value.indexOf(delimiter, from);
            if (at < 0) {
                parts.add(value.substring(from));
                return parts;
            }
            parts.add(value.substring(from, at));
            from = at + 1;
        }
    }

    private static boolean isValidIpv6(String host) {
        int compression = host.indexOf("::");
        if (compression != host.lastIndexOf("::")) {
            return false;
        }
        if (compression < 0) {
            return validIpv6Groups(host) == 8;
        }
        int left = validIpv6Groups(host.substring(0, compression));
        int right = validIpv6Groups(host.substring(compression + 2));
        return left >= 0 && right >= 0 && left + right < 8;
    }

    private static int validIpv6Groups(String section) {
        if (section.isEmpty()) {
            return 0;
        }
        List<String> groups = splitKeepEmpty(section, ':');
        for (String group : groups) {
            if (group.isEmpty() || group.length() > 4
                    || !group.chars().allMatch(value -> Character.digit(value, 16) >= 0)) {
                return -1;
            }
        }
        return groups.size();
    }

    private static boolean hostMatches(String rule, String host) {
        host = host.toLowerCase(Locale.ROOT);
        if (rule.startsWith("*.")) {
            return host.endsWith(rule.substring(1)) && !host.equals(rule.substring(2));
        }
        return rule.equals(host);
    }

    private static String normalizeScheme(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("target scheme must not be blank");
        }
        return value.toLowerCase(Locale.ROOT);
    }

    private static String normalizeHostRule(String value) {
        if (value == null || value.isBlank() || value.codePoints().anyMatch(Character::isWhitespace)) {
            throw new IllegalArgumentException("allowed host must be a non-blank host");
        }
        String normalized = value.toLowerCase(Locale.ROOT);
        if (normalized.startsWith("*.") && normalized.length() == 2) {
            throw new IllegalArgumentException("allowed host wildcard must name a suffix");
        }
        return normalized;
    }

    private record HostPort(String host, int port) {
    }

    /** The CIDRs that admit special-use addresses, as configured, in a stable order. */
    public List<String> allowedCidrs() {
        return addressRule.allowedCidrs();
    }

    /** Largest single response message a policy channel accepts, in bytes. */
    public int maxInboundMessageBytes() {
        return maxInboundMessageBytes;
    }

    /** Largest single request message a policy channel sends, in bytes. */
    public int maxOutboundMessageBytes() {
        return maxOutboundMessageBytes;
    }

    boolean allowsScheme(String scheme) {
        return scheme != null && allowedSchemes.contains(scheme.toLowerCase(Locale.ROOT));
    }

    long maxDeadlineMillis() {
        return maxDeadlineMillis;
    }

    Semaphore channelSlots() {
        return channelSlots;
    }

    OutboundAddressRule addressRule() {
        return addressRule;
    }

    private static final class LeasedChannel extends ManagedChannel {
        private final ManagedChannel delegate;
        private final Semaphore slots;
        private final int maxInboundMessageBytes;
        private final int maxOutboundMessageBytes;
        private final AtomicBoolean released = new AtomicBoolean();

        private LeasedChannel(ManagedChannel delegate, Semaphore slots,
                              int maxInboundMessageBytes, int maxOutboundMessageBytes) {
            this.delegate = delegate;
            this.slots = slots;
            this.maxInboundMessageBytes = maxInboundMessageBytes;
            this.maxOutboundMessageBytes = maxOutboundMessageBytes;
        }

        /**
         * Every call carries the policy's message limits. A caller may ask for a smaller
         * limit, never a larger one. An oversized response fails the call with gRPC's own
         * {@code RESOURCE_EXHAUSTED}; an oversized known-length request (every protobuf
         * request) is refused here with
         * {@code RESOURCE_EXHAUSTED} before any byte of it is framed.
         */
        @Override
        public <RequestT, ResponseT> ClientCall<RequestT, ResponseT> newCall(
                MethodDescriptor<RequestT, ResponseT> methodDescriptor,
                CallOptions callOptions) {
            int outbound = smaller(callOptions.getMaxOutboundMessageSize(),
                    maxOutboundMessageBytes);
            CallOptions bounded = callOptions
                    .withMaxInboundMessageSize(smaller(callOptions.getMaxInboundMessageSize(),
                            maxInboundMessageBytes))
                    .withMaxOutboundMessageSize(outbound);
            return new SizedCall<>(delegate.newCall(methodDescriptor, bounded),
                    methodDescriptor, outbound);
        }

        private static int smaller(Integer requested, int limit) {
            return requested == null ? limit : Math.min(requested, limit);
        }


        @Override
        public String authority() {
            return delegate.authority();
        }

        @Override
        public io.grpc.ConnectivityState getState(boolean requestConnection) {
            return delegate.getState(requestConnection);
        }

        @Override
        public void notifyWhenStateChanged(io.grpc.ConnectivityState source,
                                           Runnable callback) {
            delegate.notifyWhenStateChanged(source, callback);
        }

        @Override
        public void resetConnectBackoff() {
            delegate.resetConnectBackoff();
        }

        @Override
        public void enterIdle() {
            delegate.enterIdle();
        }

        @Override
        public ManagedChannel shutdown() {
            release();
            delegate.shutdown();
            return this;
        }

        @Override
        public boolean isShutdown() {
            return delegate.isShutdown();
        }

        @Override
        public ManagedChannel shutdownNow() {
            release();
            delegate.shutdownNow();
            return this;
        }

        @Override
        public boolean isTerminated() {
            boolean terminated = delegate.isTerminated();
            if (terminated) {
                release();
            }
            return terminated;
        }

        @Override
        public boolean awaitTermination(long timeout, java.util.concurrent.TimeUnit unit)
                throws InterruptedException {
            boolean terminated = delegate.awaitTermination(timeout, unit);
            if (terminated) {
                release();
            }
            return terminated;
        }

        private void release() {
            if (released.compareAndSet(false, true)) {
                slots.release();
            }
        }
    }
}
