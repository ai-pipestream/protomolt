package ai.protomolt.proto.grpc.policy;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Set;

/**
 * The resolved-address half of {@link OutboundChannelPolicy}: which IP addresses a policy
 * channel may connect to.
 *
 * <p>Loopback, link-local (169.254.0.0/16, which holds the 169.254.169.254 cloud metadata
 * address, and fe80::/10), private (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16 and the
 * deprecated IPv6 site-local fec0::/10), shared carrier-grade NAT (100.64.0.0/10, which some
 * clouds use for metadata and internal services), unique-local IPv6 (fc00::/7), multicast,
 * reserved (240.0.0.0/4, which holds the 255.255.255.255 broadcast address) and unspecified
 * (0.0.0.0/8 and ::) addresses are refused unless an operator CIDR covers them. Every other
 * address is admitted.</p>
 *
 * <p>IPv4-mapped ({@code ::ffff:a.b.c.d}) and IPv4-compatible ({@code ::a.b.c.d}) IPv6
 * addresses are judged as the IPv4 address they carry, so {@code ::ffff:127.0.0.1} is loopback
 * and only an IPv4 CIDR admits it. A NAT64 ({@code 64:ff9b::/96}) or 6to4 ({@code 2002::/16})
 * address is a route to the IPv4 address it embeds: it is refused with that address's class
 * when the embedded address is special-use, and only an IPv6 CIDR covering the address as
 * written admits it, so an IPv4 allowance never opens a translated path. The local-use NAT64
 * prefix {@code 64:ff9b:1::/48} is refused as private. Nothing here resolves a name.</p>
 */
final class OutboundAddressRule {

    /** A special-use address class the rule refuses unless a CIDR allows it. */
    enum AddressClass {
        LOOPBACK("loopback"),
        LINK_LOCAL("link-local"),
        PRIVATE("private"),
        SHARED("shared (carrier-grade NAT)"),
        UNIQUE_LOCAL("unique-local"),
        MULTICAST("multicast"),
        RESERVED("reserved"),
        UNSPECIFIED("unspecified");

        private final String label;

        AddressClass(String label) {
            this.label = label;
        }

        /** The class name used in refusals. */
        String label() {
            return label;
        }
    }

    private static final InetAddress IPV4_LOOPBACK = InetAddress.ofLiteral("127.0.0.1");
    private static final InetAddress IPV6_LOOPBACK = InetAddress.ofLiteral("::1");

    private final Set<OutboundCidr> allowed;
    private final String allowanceSetting;

    OutboundAddressRule(Collection<OutboundCidr> allowed) {
        this(allowed, "");
    }

    /**
     * @param allowed the operator CIDRs
     * @param allowanceSetting the host setting that allows CIDRs, named in refusals; empty
     *        when the host names none
     */
    OutboundAddressRule(Collection<OutboundCidr> allowed, String allowanceSetting) {
        this.allowed = Set.copyOf(allowed);
        this.allowanceSetting = allowanceSetting;
    }

    /** The class that refuses {@code address}, or null when the rule admits it. */
    AddressClass refusedClass(InetAddress address) {
        byte[] effective = effectiveBytes(address.getAddress());
        AddressClass special = specialUseClass(effective);
        if (special == null && effective.length == 16) {
            special = translatedClass(effective);
        }
        if (special == null) {
            return null;
        }
        for (OutboundCidr cidr : allowed) {
            if (cidr.contains(effective)) {
                return null;
            }
        }
        return special;
    }

    /**
     * True when at least one configured operator CIDR explicitly covers {@code address}. HTTP
     * CONNECT proxy endpoints require explicit CIDR opt-in even when the proxy IP is public so
     * deployments with no configured CIDRs stay fail-closed.
     */
    boolean isCoveredByAllowedCidr(InetAddress address) {
        byte[] effective = effectiveBytes(address.getAddress());
        for (OutboundCidr cidr : allowed) {
            if (cidr.contains(effective)) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when configured CIDRs admit both {@code 127.0.0.1} and {@code ::1}, required before
     * delegating an RFC 6761 {@code localhost} or {@code *.localhost} target name to an admitted
     * HTTP CONNECT proxy.
     */
    boolean admitsLoopbackHostnames() {
        return refusedClass(IPV4_LOOPBACK) == null && refusedClass(IPV6_LOOPBACK) == null;
    }

    /**
     * Checks a literal IP target host before any channel opens. The host is converted with
     * {@link InetAddress#ofLiteral}, which never looks a name up.
     *
     * @param target the target as the caller gave it, named in the refusal
     * @param host the policy-validated host without brackets
     */
    void checkLiteral(String target, String host) {
        InetAddress address;
        try {
            address = InetAddress.ofLiteral(host);
        } catch (IllegalArgumentException e) {
            OutboundChannelPolicyException invalid = new OutboundChannelPolicyException(
                    "gRPC target host is not an unambiguous IP literal: " + target);
            invalid.initCause(e);
            throw invalid;
        }
        AddressClass refused = refusedClass(address);
        if (refused != null) {
            throw new OutboundChannelPolicyException("gRPC target " + target
                    + " is in the refused " + refused.label() + " address class; "
                    + uncovered("it"));
        }
    }

    /** The end of a refusal: no allowance covers {@code what}, and where to add one. */
    String uncovered(String what) {
        return "no allowed outbound CIDR covers " + what
                + (allowanceSetting.isEmpty() ? "" : "; allow a range with " + allowanceSetting);
    }

    /** The operator CIDRs, as written, in a stable order. */
    List<String> allowedCidrs() {
        List<String> texts = new ArrayList<>();
        allowed.forEach(cidr -> texts.add(cidr.text()));
        texts.sort(null);
        return List.copyOf(texts);
    }

    /**
     * The address the rule judges: the embedded IPv4 address of an IPv4-mapped or
     * IPv4-compatible IPv6 address, otherwise the address itself.
     */
    static byte[] effectiveBytes(byte[] address) {
        return address.length == 16 && embedsIpv4(address)
                ? Arrays.copyOfRange(address, 12, 16) : address;
    }

    /**
     * True for {@code ::ffff:0:0/96} (IPv4-mapped) and for {@code ::/96} (IPv4-compatible)
     * except {@code ::} and {@code ::1}, which are IPv6 unspecified and loopback.
     */
    static boolean embedsIpv4(byte[] address) {
        if (address.length != 16) {
            return false;
        }
        for (int i = 0; i < 10; i++) {
            if (address[i] != 0) {
                return false;
            }
        }
        if (address[10] == (byte) 0xFF && address[11] == (byte) 0xFF) {
            return true;
        }
        if (address[10] != 0 || address[11] != 0) {
            return false;
        }
        boolean upperZero = address[12] == 0 && address[13] == 0 && address[14] == 0;
        return !(upperZero && (address[15] & 0xFF) <= 1);
    }

    /** The special-use class of a 4- or 16-byte address, or null for any other address. */
    static AddressClass specialUseClass(byte[] address) {
        int first = address[0] & 0xFF;
        int second = address[1] & 0xFF;
        if (address.length == 4) {
            if (first == 0) {
                return AddressClass.UNSPECIFIED;
            }
            if (first == 127) {
                return AddressClass.LOOPBACK;
            }
            if (first == 169 && second == 254) {
                return AddressClass.LINK_LOCAL;
            }
            if (first == 10 || (first == 172 && (second & 0xF0) == 16)
                    || (first == 192 && second == 168)) {
                return AddressClass.PRIVATE;
            }
            if (first == 100 && (second & 0xC0) == 64) {
                return AddressClass.SHARED;
            }
            if ((first & 0xF0) == 224) {
                return AddressClass.MULTICAST;
            }
            return (first & 0xF0) == 240 ? AddressClass.RESERVED : null;
        }
        if (isZeroThroughByte14(address)) {
            int last = address[15] & 0xFF;
            if (last == 0) {
                return AddressClass.UNSPECIFIED;
            }
            if (last == 1) {
                return AddressClass.LOOPBACK;
            }
        }
        if (first == 0xFF) {
            return AddressClass.MULTICAST;
        }
        if (first == 0xFE && (second & 0xC0) == 0x80) {
            return AddressClass.LINK_LOCAL;
        }
        if (first == 0xFE && (second & 0xC0) == 0xC0) {
            return AddressClass.PRIVATE;
        }
        return (first & 0xFE) == 0xFC ? AddressClass.UNIQUE_LOCAL : null;
    }

    /**
     * The class that refuses a 16-byte address because of the IPv4 address it translates to:
     * the embedded address's class for NAT64 {@code 64:ff9b::/96} and 6to4 {@code 2002::/16},
     * private for the local-use NAT64 prefix {@code 64:ff9b:1::/48}, otherwise null.
     */
    static AddressClass translatedClass(byte[] address) {
        if ((address[0] & 0xFF) == 0x20 && (address[1] & 0xFF) == 0x02) {
            return specialUseClass(Arrays.copyOfRange(address, 2, 6));
        }
        if (address[0] != 0 || (address[1] & 0xFF) != 0x64 || (address[2] & 0xFF) != 0xFF
                || (address[3] & 0xFF) != 0x9B) {
            return null;
        }
        if (address[4] == 0 && address[5] == 1) {
            return AddressClass.PRIVATE;
        }
        for (int i = 4; i < 12; i++) {
            if (address[i] != 0) {
                return null;
            }
        }
        return specialUseClass(Arrays.copyOfRange(address, 12, 16));
    }

    private static boolean isZeroThroughByte14(byte[] address) {
        for (int i = 0; i < 15; i++) {
            if (address[i] != 0) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof OutboundAddressRule rule && allowed.equals(rule.allowed)
                && allowanceSetting.equals(rule.allowanceSetting);
    }

    @Override
    public int hashCode() {
        return 31 * allowed.hashCode() + allowanceSetting.hashCode();
    }
}
