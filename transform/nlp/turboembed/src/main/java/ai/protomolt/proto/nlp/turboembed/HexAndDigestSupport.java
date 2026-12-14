package ai.protomolt.proto.nlp.turboembed;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CertificateEncodingException;
import java.security.cert.X509Certificate;
import java.util.HexFormat;

/**
 * Package-private SHA-256 and lowercase hexadecimal utilities implemented with
 * character scans rather than regular expressions.
 */
final class HexAndDigestSupport {

    static final int SHA256_BYTES = 32;
    static final int SHA256_HEX_LEN = 64;
    private static final HexFormat LOWER_HEX = HexFormat.of();

    private HexAndDigestSupport() {
    }

    static byte[] sha256(byte[] data) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return digest.digest(data);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 MessageDigest unavailable", e);
        }
    }

    static byte[] sha256Utf8(String text) {
        return sha256(text.getBytes(StandardCharsets.UTF_8));
    }

    static byte[] certificateFingerprint(X509Certificate certificate) {
        try {
            return sha256(certificate.getEncoded());
        } catch (CertificateEncodingException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.CREDENTIAL_UNAVAILABLE,
                    "failed to encode peer X.509 certificate",
                    e);
        }
    }

    static String toLowerHex(byte[] bytes) {
        return LOWER_HEX.formatHex(bytes);
    }

    static boolean isLowerHex(String value, int expectedLength) {
        if (value == null || value.length() != expectedLength) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean digit = c >= '0' && c <= '9';
            boolean lowerHex = c >= 'a' && c <= 'f';
            if (!digit && !lowerHex) {
                return false;
            }
        }
        return true;
    }

    static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}
