package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.receipt.TrustSnapshot;
import ai.protomolt.proto.receipt.TrustSnapshots;
import ai.protomolt.proto.repo.accession.external.ExternalProviderVerifier;
import ai.protomolt.proto.repo.v1.Principal;
import java.io.IOException;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;

/**
 * Explicit host configuration for external-system bindings, outbound provider
 * execution, and publication ledger reads. The feature is off until a
 * composition root supplies this config; there is no default drive,
 * datasource, writer set, or verifier mode. Environment keys (the five base
 * keys are all required once any {@code PROTOMOLT_EXTERNAL_*} key is present,
 * {@code PROTOMOLT_EXTERNAL_TRUST_SNAPSHOT} is required when
 * {@code PROTOMOLT_EXTERNAL_VERIFIER=signed}, and
 * {@code PROTOMOLT_EXTERNAL_CURSOR_KEY} is optional):
 *
 * <ul>
 *   <li>{@code PROTOMOLT_EXTERNAL_DRIVE}: repository drive holding binding and ledger documents</li>
 *   <li>{@code PROTOMOLT_EXTERNAL_BINDINGS_DATASOURCE_ID}: intake datasource binding saves act as</li>
 *   <li>{@code PROTOMOLT_EXTERNAL_PUBLICATIONS_DATASOURCE_ID}: intake datasource ledger saves act as</li>
 *   <li>{@code PROTOMOLT_EXTERNAL_BINDING_WRITERS}: comma-separated {@code type:id} principals
 *       granted WRITE on binding documents</li>
 *   <li>{@code PROTOMOLT_EXTERNAL_VERIFIER}: receipt verifier mode ({@code unsigned} or {@code signed})</li>
 *   <li>{@code PROTOMOLT_EXTERNAL_TRUST_SNAPSHOT}: path to a {@code .json}, {@code .binpb}, or
 *       {@code .pb} {@link TrustSnapshot} file; required when {@code PROTOMOLT_EXTERNAL_VERIFIER=signed}
 *       and optional under {@code unsigned}</li>
 *   <li>{@code PROTOMOLT_EXTERNAL_CURSOR_KEY}: optional shared 32-byte AES-256 key (64 ASCII hex
 *       characters or 32-byte Base64/Base64url) sealing {@code ListExternalBindings} and
 *       {@code ListActiveExternalLinks} continuation cursors across restarts and replicas;
 *       defaults to an ephemeral per-instance key when omitted</li>
 * </ul>
 *
 * @param drive named repository drive for binding and ledger saves
 * @param bindingsDatasourceId intake datasource ID binding saves act as
 * @param publicationsDatasourceId intake datasource ID ledger saves act as
 * @param bindingWriters the only identities granted WRITE on binding documents
 * @param runtime receipt verification, outbound channel policy, and cursor key options
 */
public record ExternalPublicationHostConfig(
        String drive,
        String bindingsDatasourceId,
        String publicationsDatasourceId,
        Set<Principal> bindingWriters,
        RuntimeOptions runtime) {

    /** Environment key naming the drive. */
    public static final String ENV_DRIVE = "PROTOMOLT_EXTERNAL_DRIVE";
    /** Environment key naming the bindings datasource. */
    public static final String ENV_BINDINGS_DATASOURCE_ID =
            "PROTOMOLT_EXTERNAL_BINDINGS_DATASOURCE_ID";
    /** Environment key naming the publications datasource. */
    public static final String ENV_PUBLICATIONS_DATASOURCE_ID =
            "PROTOMOLT_EXTERNAL_PUBLICATIONS_DATASOURCE_ID";
    /** Environment key listing binding-writer principals as {@code type:id} pairs. */
    public static final String ENV_BINDING_WRITERS = "PROTOMOLT_EXTERNAL_BINDING_WRITERS";
    /** Environment key selecting the receipt verifier mode ({@code unsigned} or {@code signed}). */
    public static final String ENV_VERIFIER = "PROTOMOLT_EXTERNAL_VERIFIER";
    /** Environment key naming the trust snapshot file ({@code .json}, {@code .binpb}, or {@code .pb}). */
    public static final String ENV_TRUST_SNAPSHOT = "PROTOMOLT_EXTERNAL_TRUST_SNAPSHOT";
    /** Optional environment key supplying the shared 32-byte AES-256 pagination cursor key. */
    public static final String ENV_CURSOR_KEY = "PROTOMOLT_EXTERNAL_CURSOR_KEY";

    /** Verifier mode accepting structural receipts without requiring a SignedWorkRecord. */
    public static final String VERIFIER_UNSIGNED = "unsigned";
    /** Verifier mode requiring a cryptographically verified SignedWorkRecord on every receipt. */
    public static final String VERIFIER_SIGNED = "signed";

    private static final int CURSOR_KEY_BYTES = 32;
    private static final int CURSOR_KEY_HEX_LENGTH = CURSOR_KEY_BYTES * 2;
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    private static final List<String> REQUIRED_KEYS = List.of(
            ENV_DRIVE,
            ENV_BINDINGS_DATASOURCE_ID,
            ENV_PUBLICATIONS_DATASOURCE_ID,
            ENV_BINDING_WRITERS,
            ENV_VERIFIER);

    /**
     * Receipt verification, outbound gRPC channel guardrail policy, and pagination cursor key
     * options for external publication.
     *
     * @param verifierMode receipt verifier mode ({@code unsigned} or {@code signed})
     * @param trustSnapshot pinned trust snapshot (required when {@code verifierMode} is {@code signed})
     * @param outboundPolicy outbound gRPC channel guardrail policy
     * @param cursorKey 32-byte AES-256 key sealing external pagination cursors
     */
    public record RuntimeOptions(
            String verifierMode,
            Optional<TrustSnapshot> trustSnapshot,
            OutboundChannelPolicy outboundPolicy,
            SecretKey cursorKey) {

        /** Creates runtime options using a fresh per-instance 32-byte AES-256 cursor key. */
        public RuntimeOptions(
                String verifierMode,
                Optional<TrustSnapshot> trustSnapshot,
                OutboundChannelPolicy outboundPolicy) {
            this(verifierMode, trustSnapshot, outboundPolicy, generateRandomCursorKey());
        }

        /** Validates verifier mode, trust snapshot requirements, outbound policy, and cursor key. */
        public RuntimeOptions {
            verifierMode = requireNonBlank(verifierMode, "verifierMode");
            if (!VERIFIER_UNSIGNED.equals(verifierMode) && !VERIFIER_SIGNED.equals(verifierMode)) {
                throw new IllegalArgumentException(
                        "unsupported external verifier mode '" + verifierMode
                                + "' (supported: " + VERIFIER_UNSIGNED + ", " + VERIFIER_SIGNED + ")");
            }
            Objects.requireNonNull(trustSnapshot, "trustSnapshot");
            trustSnapshot = trustSnapshot.map(TrustSnapshots::requireWellFormed);
            if (VERIFIER_SIGNED.equals(verifierMode) && trustSnapshot.isEmpty()) {
                throw new IllegalArgumentException(
                        "external verifier mode '" + VERIFIER_SIGNED
                                + "' requires a TrustSnapshot (" + ENV_TRUST_SNAPSHOT + ")");
            }
            Objects.requireNonNull(outboundPolicy, "outboundPolicy");
            cursorKey = copyAes256Key(cursorKey);
        }

        @Override
        public String toString() {
            return "RuntimeOptions[verifierMode=" + verifierMode
                    + ", trustSnapshotPresent=" + trustSnapshot.isPresent()
                    + ", outboundPolicy=" + outboundPolicy
                    + ", cursorKey=REDACTED]";
        }
    }

    /**
     * Creates a host configuration with no trust snapshot, the process
     * {@code PROTOMOLT_GRPC_ALLOWED_CIDRS} outbound channel policy, and an ephemeral cursor key.
     * Signed verifier mode is refused here because that mode requires a trust snapshot.
     *
     * @param drive named repository drive for binding and ledger saves
     * @param bindingsDatasourceId intake datasource ID binding saves act as
     * @param publicationsDatasourceId intake datasource ID ledger saves act as
     * @param bindingWriters identities granted WRITE on binding documents
     * @param verifierMode receipt verifier mode
     */
    public ExternalPublicationHostConfig(
            String drive,
            String bindingsDatasourceId,
            String publicationsDatasourceId,
            Set<Principal> bindingWriters,
            String verifierMode) {
        this(
                drive,
                bindingsDatasourceId,
                publicationsDatasourceId,
                bindingWriters,
                new RuntimeOptions(
                        verifierMode,
                        Optional.empty(),
                        OutboundAllowedCidrs.policyFromEnvironment(),
                        generateRandomCursorKey()));
    }

    /** Validates the explicit host configuration. */
    public ExternalPublicationHostConfig {
        drive = requireNonBlank(drive, "drive");
        bindingsDatasourceId = requireNonBlank(bindingsDatasourceId, "bindingsDatasourceId");
        publicationsDatasourceId =
                requireNonBlank(publicationsDatasourceId, "publicationsDatasourceId");
        bindingWriters = Set.copyOf(Objects.requireNonNull(bindingWriters, "bindingWriters"));
        if (bindingWriters.isEmpty()) {
            throw new IllegalArgumentException("bindingWriters must not be empty");
        }
        Objects.requireNonNull(runtime, "runtime");
    }

    /** Returns the configured receipt verifier mode ({@code unsigned} or {@code signed}). */
    public String verifierMode() {
        return runtime.verifierMode();
    }

    /** Returns the pinned trust snapshot when configured. */
    public Optional<TrustSnapshot> trustSnapshot() {
        return runtime.trustSnapshot();
    }

    /** Returns the outbound gRPC channel guardrail policy. */
    public OutboundChannelPolicy outboundPolicy() {
        return runtime.outboundPolicy();
    }

    /** Returns the 32-byte AES-256 key sealing external pagination cursors. */
    public SecretKey cursorKey() {
        return runtime.cursorKey();
    }

    /**
     * Returns a copy of this configuration using the supplied 32-byte AES-256 {@code cursorKey}.
     *
     * @param cursorKey shared 32-byte AES-256 key
     * @return configuration sharing {@code cursorKey}
     */
    public ExternalPublicationHostConfig withCursorKey(SecretKey cursorKey) {
        return new ExternalPublicationHostConfig(
                drive,
                bindingsDatasourceId,
                publicationsDatasourceId,
                bindingWriters,
                new RuntimeOptions(
                        runtime.verifierMode(),
                        runtime.trustSnapshot(),
                        runtime.outboundPolicy(),
                        cursorKey));
    }

    @Override
    public String toString() {
        return "ExternalPublicationHostConfig[drive=" + drive
                + ", bindingsDatasourceId=" + bindingsDatasourceId
                + ", publicationsDatasourceId=" + publicationsDatasourceId
                + ", bindingWriters=" + bindingWriters
                + ", verifierMode=" + runtime.verifierMode()
                + ", cursorKey=REDACTED]";
    }

    /**
     * Reads the config from {@code environment}: absent when no
     * {@code PROTOMOLT_EXTERNAL_*} key is set, and an {@link IllegalArgumentException}
     * naming every missing key when some but not all required keys are set, so a
     * half-configured deployment fails the boot instead of silently serving without
     * the feature or downgrading {@code signed} verification to {@code unsigned}.
     *
     * @param environment environment map
     * @return the parsed config, or empty when the feature is not configured
     */
    public static Optional<ExternalPublicationHostConfig> fromEnvironment(
            Map<String, String> environment) {
        Objects.requireNonNull(environment, "environment");
        if (REQUIRED_KEYS.stream().noneMatch(environment::containsKey)
                && !environment.containsKey(ENV_TRUST_SNAPSHOT)
                && !environment.containsKey(ENV_CURSOR_KEY)) {
            return Optional.empty();
        }
        List<String> missing = new ArrayList<>();
        for (String key : REQUIRED_KEYS) {
            String value = environment.get(key);
            if (value == null || value.isBlank()) {
                missing.add(key);
            }
        }
        if (!missing.isEmpty()) {
            throw new IllegalArgumentException(
                    "incomplete external publication configuration: missing or blank "
                            + String.join(", ", missing)
                            + " (all are required once any is present)");
        }
        String mode = environment.get(ENV_VERIFIER).strip();
        Optional<TrustSnapshot> snapshot = loadOptionalTrustSnapshot(environment, mode);
        OutboundChannelPolicy policy = OutboundAllowedCidrs.policy(
                environment.get(OutboundAllowedCidrs.ENVIRONMENT_VARIABLE),
                OutboundAllowedCidrs.ENVIRONMENT_VARIABLE);
        SecretKey cursorKey = environment.containsKey(ENV_CURSOR_KEY)
                ? parseCursorKey(environment.get(ENV_CURSOR_KEY))
                : generateRandomCursorKey();
        return Optional.of(new ExternalPublicationHostConfig(
                environment.get(ENV_DRIVE).strip(),
                environment.get(ENV_BINDINGS_DATASOURCE_ID).strip(),
                environment.get(ENV_PUBLICATIONS_DATASOURCE_ID).strip(),
                parseWriters(environment.get(ENV_BINDING_WRITERS)),
                new RuntimeOptions(mode, snapshot, policy, cursorKey)));
    }

    /**
     * Parses a 32-byte AES-256 cursor key encoded as 64 ASCII hex digits or 32-byte
     * Base64/Base64url without echoing key material in refusal messages.
     *
     * @param raw raw environment value
     * @return validated 32-byte AES {@link SecretKey}
     */
    public static SecretKey parseCursorKey(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException(ENV_CURSOR_KEY + " must not be blank");
        }
        String trimmed = raw.strip();
        byte[] decoded;
        if (trimmed.length() == CURSOR_KEY_HEX_LENGTH && isAsciiHex(trimmed)) {
            decoded = HexFormat.of().parseHex(trimmed);
        } else {
            Base64.Decoder decoder =
                    (trimmed.indexOf('-') >= 0 || trimmed.indexOf('_') >= 0)
                            ? Base64.getUrlDecoder()
                            : Base64.getDecoder();
            try {
                decoded = decoder.decode(trimmed);
            } catch (IllegalArgumentException badEncoding) {
                throw new IllegalArgumentException(
                        ENV_CURSOR_KEY
                                + " must be 64 hex characters or valid base64/base64url encoding"
                                + " 32 AES-256 bytes");
            }
        }
        try {
            if (decoded.length != CURSOR_KEY_BYTES) {
                throw new IllegalArgumentException(
                        ENV_CURSOR_KEY + " must decode to " + CURSOR_KEY_BYTES
                                + " AES-256 bytes, got " + decoded.length + " bytes");
            }
            return new SecretKeySpec(decoded, "AES");
        } finally {
            Arrays.fill(decoded, (byte) 0);
        }
    }

    ExternalProviderVerifier createVerifier() {
        return new ExternalProviderVerifier(
                runtime.trustSnapshot().orElse(null),
                VERIFIER_SIGNED.equals(runtime.verifierMode()));
    }

    private static Optional<TrustSnapshot> loadOptionalTrustSnapshot(
            Map<String, String> environment, String verifierMode) {
        if (!environment.containsKey(ENV_TRUST_SNAPSHOT)) {
            if (VERIFIER_SIGNED.equals(verifierMode)) {
                throw new IllegalArgumentException(
                        ENV_VERIFIER + "=" + VERIFIER_SIGNED + " requires "
                                + ENV_TRUST_SNAPSHOT + " to name a trust snapshot file");
            }
            return Optional.empty();
        }
        String rawPath = environment.get(ENV_TRUST_SNAPSHOT);
        if (rawPath == null || rawPath.isBlank()) {
            throw new IllegalArgumentException(ENV_TRUST_SNAPSHOT + " must not be blank");
        }
        Path path = Path.of(rawPath.strip());
        try {
            return Optional.of(TrustSnapshots.load(path));
        } catch (IOException ioError) {
            throw new IllegalArgumentException(
                    "failed to read " + ENV_TRUST_SNAPSHOT + " at '" + path + "': "
                            + ioError.getMessage(),
                    ioError);
        }
    }

    static SecretKey generateRandomCursorKey() {
        byte[] keyBytes = new byte[CURSOR_KEY_BYTES];
        SECURE_RANDOM.nextBytes(keyBytes);
        try {
            return new SecretKeySpec(keyBytes, "AES");
        } finally {
            Arrays.fill(keyBytes, (byte) 0);
        }
    }

    static SecretKey copyAes256Key(SecretKey cursorKey) {
        Objects.requireNonNull(cursorKey, "cursorKey");
        byte[] encoded = cursorKey.getEncoded();
        if (encoded == null || encoded.length != CURSOR_KEY_BYTES) {
            if (encoded != null) {
                Arrays.fill(encoded, (byte) 0);
            }
            throw new IllegalArgumentException(
                    "cursorKey must encode " + CURSOR_KEY_BYTES + " AES-256 bytes");
        }
        try {
            return new SecretKeySpec(encoded, "AES");
        } finally {
            Arrays.fill(encoded, (byte) 0);
        }
    }

    private static boolean isAsciiHex(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            boolean hex = (c >= '0' && c <= '9')
                    || (c >= 'a' && c <= 'f')
                    || (c >= 'A' && c <= 'F');
            if (!hex) {
                return false;
            }
        }
        return true;
    }

    private static Set<Principal> parseWriters(String raw) {
        Set<Principal> writers = new LinkedHashSet<>();
        int start = 0;
        while (start <= raw.length()) {
            int comma = raw.indexOf(',', start);
            int end = comma < 0 ? raw.length() : comma;
            String entry = raw.substring(start, end).strip();
            if (entry.isEmpty()) {
                throw new IllegalArgumentException(
                        ENV_BINDING_WRITERS + " holds an empty principal");
            }
            int colon = entry.indexOf(':');
            if (colon <= 0 || colon == entry.length() - 1) {
                throw new IllegalArgumentException(ENV_BINDING_WRITERS
                        + " entries are type:id principals, got '" + entry + "'");
            }
            writers.add(Principal.newBuilder()
                    .setIdentityType(entry.substring(0, colon))
                    .setIdentity(entry.substring(colon + 1))
                    .build());
            start = end + 1;
        }
        return writers;
    }

    private static String requireNonBlank(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value.strip();
    }
}
