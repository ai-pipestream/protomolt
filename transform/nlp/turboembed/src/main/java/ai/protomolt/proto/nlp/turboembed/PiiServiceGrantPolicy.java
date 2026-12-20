package ai.protomolt.proto.nlp.turboembed;

import com.google.protobuf.ByteString;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import turbo.audit.v1.PiiAccessForm;

/**
 * Allowlist mapping verified client certificate SHA-256 DER fingerprints to granted
 * {@code (kind, PiiAccessForm)} capabilities for protected PII value releases.
 *
 * <p>Ungranted services, kinds, or forms are denied fail-closed.
 */
public final class PiiServiceGrantPolicy {

    /**
     * Identifies a PII kind: either a non-zero built-in kind id (a uint32, so values of
     * 2^31 and above are negative ints) or a non-empty custom kind name.
     */
    public record PiiKindKey(int builtinKind, String customKind) {
        public PiiKindKey {
            Objects.requireNonNull(customKind, "customKind");
            boolean hasBuiltin = builtinKind != 0;
            boolean hasCustom = !customKind.isEmpty();
            if (hasBuiltin == hasCustom) {
                throw new IllegalArgumentException(
                        "PiiKindKey must specify exactly one of builtinKind != 0 or non-empty customKind");
            }
        }

        public static PiiKindKey builtin(int builtinKind) {
            return new PiiKindKey(builtinKind, "");
        }

        public static PiiKindKey custom(String customKind) {
            return new PiiKindKey(0, customKind);
        }
    }

    private final Map<String, Map<PiiKindKey, Set<PiiAccessForm>>> grantsByFingerprintHex;

    private PiiServiceGrantPolicy(Map<String, Map<PiiKindKey, Set<PiiAccessForm>>> grants) {
        this.grantsByFingerprintHex = grants;
    }

    /** Creates a new policy builder. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns {@code true} if the verified certificate fingerprint holds any grant. */
    public boolean isKnownService(byte[] certSha256Fingerprint) {
        if (certSha256Fingerprint == null
                || certSha256Fingerprint.length != HexAndDigestSupport.SHA256_BYTES) {
            return false;
        }
        return grantsByFingerprintHex.containsKey(
                HexAndDigestSupport.toLowerHex(certSha256Fingerprint));
    }

    /** Returns {@code true} only when the verified service is explicitly granted {@code form} for {@code kind}. */
    public boolean isGranted(byte[] certSha256Fingerprint, PiiKindKey kind, PiiAccessForm form) {
        Objects.requireNonNull(kind, "kind");
        if (certSha256Fingerprint == null
                || certSha256Fingerprint.length != HexAndDigestSupport.SHA256_BYTES
                || form == null
                || form == PiiAccessForm.PII_ACCESS_FORM_UNSPECIFIED
                || form == PiiAccessForm.UNRECOGNIZED) {
            return false;
        }
        Map<PiiKindKey, Set<PiiAccessForm>> byKind = grantsByFingerprintHex.get(
                HexAndDigestSupport.toLowerHex(certSha256Fingerprint));
        if (byKind == null) {
            return false;
        }
        Set<PiiAccessForm> forms = byKind.get(kind);
        return forms != null && forms.contains(form);
    }

    /** Builder for {@link PiiServiceGrantPolicy}. */
    public static final class Builder {
        private final Map<String, Map<PiiKindKey, EnumSet<PiiAccessForm>>> grants = new HashMap<>();

        private Builder() {
        }

        /** Grants {@code forms} for {@code kind} to the service identified by its 32-byte cert SHA-256. */
        public Builder grant(byte[] certSha256Fingerprint, PiiKindKey kind, PiiAccessForm... forms) {
            Objects.requireNonNull(certSha256Fingerprint, "certSha256Fingerprint");
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(forms, "forms");
            if (certSha256Fingerprint.length != HexAndDigestSupport.SHA256_BYTES) {
                throw new IllegalArgumentException("certSha256Fingerprint must be 32 bytes");
            }
            if (forms.length == 0) {
                throw new IllegalArgumentException("at least one PiiAccessForm must be granted");
            }
            String hex = HexAndDigestSupport.toLowerHex(certSha256Fingerprint);
            Map<PiiKindKey, EnumSet<PiiAccessForm>> byKind =
                    grants.computeIfAbsent(hex, ignored -> new HashMap<>());
            EnumSet<PiiAccessForm> target =
                    byKind.computeIfAbsent(kind, ignored -> EnumSet.noneOf(PiiAccessForm.class));
            for (PiiAccessForm form : forms) {
                if (form == null
                        || form == PiiAccessForm.PII_ACCESS_FORM_UNSPECIFIED
                        || form == PiiAccessForm.UNRECOGNIZED) {
                    throw new IllegalArgumentException("cannot grant UNSPECIFIED or unrecognized form");
                }
                target.add(form);
            }
            return this;
        }

        /** Convenience overload accepting a {@link ByteString} fingerprint. */
        public Builder grant(ByteString certSha256Fingerprint, PiiKindKey kind, PiiAccessForm... forms) {
            Objects.requireNonNull(certSha256Fingerprint, "certSha256Fingerprint");
            return grant(certSha256Fingerprint.toByteArray(), kind, forms);
        }

        /** Builds an immutable {@link PiiServiceGrantPolicy}. */
        public PiiServiceGrantPolicy build() {
            Map<String, Map<PiiKindKey, Set<PiiAccessForm>>> copy = new HashMap<>();
            for (Map.Entry<String, Map<PiiKindKey, EnumSet<PiiAccessForm>>> entry : grants.entrySet()) {
                Map<PiiKindKey, Set<PiiAccessForm>> kindCopy = new HashMap<>();
                for (Map.Entry<PiiKindKey, EnumSet<PiiAccessForm>> k : entry.getValue().entrySet()) {
                    kindCopy.put(k.getKey(), Set.copyOf(k.getValue()));
                }
                copy.put(entry.getKey(), Map.copyOf(kindCopy));
            }
            return new PiiServiceGrantPolicy(Map.copyOf(copy));
        }
    }
}
