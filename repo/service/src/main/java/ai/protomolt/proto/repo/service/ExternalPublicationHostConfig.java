package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.receipt.TrustSnapshot;
import ai.protomolt.proto.receipt.TrustSnapshots;
import ai.protomolt.proto.repo.accession.external.ExternalProviderVerifier;
import ai.protomolt.proto.repo.v1.Principal;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Explicit host configuration for external-system bindings, outbound provider
 * execution, and publication ledger reads. The feature is off until a
 * composition root supplies this config; there is no default drive,
 * datasource, writer set, or verifier mode. Environment keys (the five base
 * keys are all required once any {@code PROTOMOLT_EXTERNAL_*} key is present,
 * and {@code PROTOMOLT_EXTERNAL_TRUST_SNAPSHOT} is required when
 * {@code PROTOMOLT_EXTERNAL_VERIFIER=signed}):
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
 * </ul>
 *
 * @param drive named repository drive for binding and ledger saves
 * @param bindingsDatasourceId intake datasource ID binding saves act as
 * @param publicationsDatasourceId intake datasource ID ledger saves act as
 * @param bindingWriters the only identities granted WRITE on binding documents
 * @param runtime receipt verification and outbound channel policy options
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

    /** Verifier mode accepting structural receipts without requiring a SignedWorkRecord. */
    public static final String VERIFIER_UNSIGNED = "unsigned";
    /** Verifier mode requiring a cryptographically verified SignedWorkRecord on every receipt. */
    public static final String VERIFIER_SIGNED = "signed";

    private static final List<String> REQUIRED_KEYS = List.of(
            ENV_DRIVE,
            ENV_BINDINGS_DATASOURCE_ID,
            ENV_PUBLICATIONS_DATASOURCE_ID,
            ENV_BINDING_WRITERS,
            ENV_VERIFIER);

    /**
     * Receipt verification and outbound gRPC channel guardrail policy for external publication.
     *
     * @param verifierMode receipt verifier mode ({@code unsigned} or {@code signed})
     * @param trustSnapshot pinned trust snapshot (required when {@code verifierMode} is {@code signed})
     * @param outboundPolicy outbound gRPC channel guardrail policy
     */
    public record RuntimeOptions(
            String verifierMode,
            Optional<TrustSnapshot> trustSnapshot,
            OutboundChannelPolicy outboundPolicy) {

        /** Validates verifier mode, trust snapshot requirements, and outbound policy. */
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
        }
    }

    /**
     * Creates an unsigned external publication host configuration using the process
     * {@code PROTOMOLT_GRPC_ALLOWED_CIDRS} outbound channel policy.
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
                        OutboundAllowedCidrs.policyFromEnvironment()));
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

    /**
     * Reads the config from {@code environment}: absent when no
     * {@code PROTOMOLT_EXTERNAL_*} key is set, and an {@link IllegalArgumentException}
     * naming every missing key when some but not all are set, so a half-configured
     * deployment fails the boot instead of silently serving without the feature or
     * downgrading {@code signed} verification to {@code unsigned}.
     *
     * @param environment environment map
     * @return the parsed config, or empty when the feature is not configured
     */
    public static Optional<ExternalPublicationHostConfig> fromEnvironment(
            Map<String, String> environment) {
        Objects.requireNonNull(environment, "environment");
        if (REQUIRED_KEYS.stream().noneMatch(environment::containsKey)
                && !environment.containsKey(ENV_TRUST_SNAPSHOT)) {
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
        return Optional.of(new ExternalPublicationHostConfig(
                environment.get(ENV_DRIVE).strip(),
                environment.get(ENV_BINDINGS_DATASOURCE_ID).strip(),
                environment.get(ENV_PUBLICATIONS_DATASOURCE_ID).strip(),
                parseWriters(environment.get(ENV_BINDING_WRITERS)),
                new RuntimeOptions(mode, snapshot, policy)));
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
