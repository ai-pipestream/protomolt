package ai.protomolt.proto.iggy;

import java.util.Objects;

/**
 * Connection, authentication, and stream target configuration for an Apache Iggy
 * native binary TCP endpoint.
 *
 * @param host the Iggy TCP server hostname or IP address
 * @param port the Iggy TCP port (1..65535; standard server default is {@link #DEFAULT_TCP_PORT})
 * @param auth the authentication credentials (redacted in {@link #toString()})
 * @param stream the Iggy stream name or numeric identifier
 * @param tls TLS transport settings
 */
public record IggyEndpointConfig(
        String host,
        int port,
        IggyAuth auth,
        String stream,
        IggyTlsConfig tls) {

    /** Default Apache Iggy native binary TCP port. */
    public static final int DEFAULT_TCP_PORT = 8090;

    /** Default ProtoMolt event stream name on Apache Iggy. */
    public static final String DEFAULT_STREAM = "protomolt";

    /** Maximum identifier UTF-8 byte length accepted by Iggy's wire protocol. */
    static final int MAX_IDENTIFIER_BYTES = 255;

    public IggyEndpointConfig {
        host = validateHost(host);
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Iggy TCP port must be in 1..65535: " + port);
        }
        Objects.requireNonNull(auth, "auth");
        stream = validateIdentifier("stream", stream);
        tls = tls == null ? IggyTlsConfig.plaintext() : tls;
    }

    /** Convenience plaintext constructor using username/password credentials. */
    public static IggyEndpointConfig plaintext(
            String host, int port, String username, String password, String stream) {
        return new IggyEndpointConfig(
                host,
                port,
                IggyAuth.usernamePassword(username, password),
                stream,
                IggyTlsConfig.plaintext());
    }

    /** Validates an Iggy stream, topic, or consumer-group identifier without regex. */
    public static String validateIdentifier(String label, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Iggy " + label + " must not be blank");
        }
        String trimmed = value.trim();
        int utf8Bytes = trimmed.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        if (utf8Bytes > MAX_IDENTIFIER_BYTES) {
            throw new IllegalArgumentException(
                    "Iggy " + label + " exceeds " + MAX_IDENTIFIER_BYTES + " UTF-8 bytes");
        }
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (Character.isISOControl(c)) {
                throw new IllegalArgumentException(
                        "Iggy " + label + " must not contain control characters");
            }
        }
        return trimmed;
    }

    private static String validateHost(String rawHost) {
        if (rawHost == null || rawHost.isBlank()) {
            throw new IllegalArgumentException("Iggy host must not be blank");
        }
        String trimmed = rawHost.trim();
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (Character.isWhitespace(c) || Character.isISOControl(c)) {
                throw new IllegalArgumentException(
                        "Iggy host must not contain whitespace or control characters");
            }
        }
        return trimmed;
    }
}
