package ai.protomolt.proto.grpc.policy;

import ai.protomolt.proto.formats.IpAddresses;

import java.net.InetAddress;
import java.util.Arrays;

/**
 * One operator CIDR allowance, such as {@code 127.0.0.0/8} or {@code fd00::/8}, held as network
 * bytes and a prefix length.
 *
 * <p>The address half must be a strict IP literal ({@link IpAddresses}: dotted-quad IPv4 without
 * shorthand or leading zeros, RFC 4291 IPv6 without a zone) and is converted to bytes with
 * {@link InetAddress#ofLiteral}, which never looks a name up. Host bits below the prefix must be
 * zero, so a typo such as {@code 10.0.0.1/8} is refused instead of silently widened. An
 * IPv4-mapped or IPv4-compatible IPv6 network is refused too: those addresses are judged as the
 * IPv4 address they carry, so only the IPv4 form of the range can admit them.</p>
 */
final class OutboundCidr {

    private final byte[] network;
    private final int prefixLength;
    private final String text;

    private OutboundCidr(byte[] network, int prefixLength, String text) {
        this.network = network;
        this.prefixLength = prefixLength;
        this.text = text;
    }

    static OutboundCidr parse(String value) {
        if (value == null || value.isBlank() || !value.equals(value.strip())) {
            throw new IllegalArgumentException(
                    "allowed CIDR must be a non-blank address/prefix-length without spaces");
        }
        int slash = value.indexOf('/');
        if (slash <= 0 || slash != value.lastIndexOf('/')) {
            throw new IllegalArgumentException(
                    "allowed CIDR must be address/prefix-length, for example 127.0.0.0/8: " + value);
        }
        String address = value.substring(0, slash);
        if (address.indexOf('%') >= 0 || !IpAddresses.isIp(address, 0)) {
            throw new IllegalArgumentException(
                    "allowed CIDR address is not an IPv4 or IPv6 literal: " + value);
        }
        byte[] bytes = InetAddress.ofLiteral(address).getAddress();
        boolean ipv6Text = address.indexOf(':') >= 0;
        if (ipv6Text && (bytes.length == 4 || OutboundAddressRule.embedsIpv4(bytes))) {
            throw new IllegalArgumentException("allowed CIDR " + value + " is an IPv4-mapped or"
                    + " IPv4-compatible IPv6 range; allow the IPv4 range it carries instead");
        }
        int prefix = parsePrefixLength(value.substring(slash + 1), bytes.length * 8, value);
        if (!hostBitsZero(bytes, prefix)) {
            throw new IllegalArgumentException("allowed CIDR " + value
                    + " has address bits set below its /" + prefix + " prefix");
        }
        return new OutboundCidr(bytes, prefix, value);
    }

    /** True when {@code address} (4 or 16 bytes) lies in this range of the same family. */
    boolean contains(byte[] address) {
        if (address.length != network.length) {
            return false;
        }
        int whole = prefixLength / 8;
        for (int i = 0; i < whole; i++) {
            if (address[i] != network[i]) {
                return false;
            }
        }
        int remaining = prefixLength % 8;
        if (remaining == 0) {
            return true;
        }
        int mask = (0xFF << (8 - remaining)) & 0xFF;
        return (address[whole] & mask) == (network[whole] & mask);
    }

    /** The CIDR as the operator wrote it. */
    String text() {
        return text;
    }

    private static int parsePrefixLength(String digits, int max, String value) {
        if (digits.isEmpty() || digits.length() > 3
                || (digits.length() > 1 && digits.charAt(0) == '0')) {
            throw new IllegalArgumentException("allowed CIDR prefix length must be 0 to " + max
                    + " without leading zeros: " + value);
        }
        int length = 0;
        for (int i = 0; i < digits.length(); i++) {
            char c = digits.charAt(i);
            if (c < '0' || c > '9') {
                throw new IllegalArgumentException("allowed CIDR prefix length must be 0 to "
                        + max + " without leading zeros: " + value);
            }
            length = length * 10 + (c - '0');
        }
        if (length > max) {
            throw new IllegalArgumentException("allowed CIDR prefix length must be 0 to " + max
                    + " without leading zeros: " + value);
        }
        return length;
    }

    private static boolean hostBitsZero(byte[] address, int prefixLength) {
        for (int bit = prefixLength; bit < address.length * 8; bit++) {
            if ((address[bit >>> 3] & (0x80 >>> (bit & 7))) != 0) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof OutboundCidr cidr && prefixLength == cidr.prefixLength
                && Arrays.equals(network, cidr.network);
    }

    @Override
    public int hashCode() {
        return 31 * Arrays.hashCode(network) + prefixLength;
    }

    @Override
    public String toString() {
        return text;
    }
}
