package ai.protomolt.proto.iggy;

import java.nio.file.Path;

/**
 * TLS settings for an Apache Iggy TCP client connection.
 *
 * @param enabled whether TLS is enabled on the TCP connection
 * @param caCertificatePath optional PEM CA certificate bundle; allowed only when {@code enabled}
 */
public record IggyTlsConfig(boolean enabled, Path caCertificatePath) {

    public IggyTlsConfig {
        if (!enabled && caCertificatePath != null) {
            throw new IllegalArgumentException(
                    "Iggy TLS CA certificate path requires TLS to be enabled");
        }
    }

    /** Plaintext TCP connection. */
    public static IggyTlsConfig plaintext() {
        return new IggyTlsConfig(false, null);
    }

    /** System-trust TLS TCP connection. */
    public static IggyTlsConfig systemTrust() {
        return new IggyTlsConfig(true, null);
    }

    /** TLS TCP connection pinned to the given PEM CA certificate file. */
    public static IggyTlsConfig withCaCertificate(Path caCertificatePath) {
        if (caCertificatePath == null) {
            throw new IllegalArgumentException("caCertificatePath must not be null");
        }
        return new IggyTlsConfig(true, caCertificatePath);
    }
}
