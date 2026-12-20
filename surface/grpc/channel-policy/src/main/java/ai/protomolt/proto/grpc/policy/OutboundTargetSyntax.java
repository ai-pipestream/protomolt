package ai.protomolt.proto.grpc.policy;

import java.util.ArrayList;
import java.util.List;

/**
 * Parses a gRPC target string into a scheme, host, port, and the canonical
 * {@code dns:///host:port} form a managed channel can resolve. Parsing checks shape only: it does
 * not resolve DNS or apply the policy allowlists.
 */
final class OutboundTargetSyntax {

    private OutboundTargetSyntax() {
    }

    record ParsedTarget(String original, String scheme, String host, int port,
                        String canonicalTarget) {
    }

    static ParsedTarget parse(String rawTarget) {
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
        if (!isAsciiDigits(value)) {
            throw new OutboundChannelPolicyException("gRPC target port must contain only ASCII digits");
        }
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
                    if (octet.length() > 3 || !isAsciiDigits(octet)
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
                    || !group.chars().allMatch(value -> value < 128 && Character.digit(value, 16) >= 0)) {
                return -1;
            }
        }
        return groups.size();
    }

    private record HostPort(String host, int port) {
    }
}
