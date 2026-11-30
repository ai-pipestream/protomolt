package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.v1.Principal;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Explicit host configuration for external-system bindings and publication
 * ledger reads. The feature is off until a composition root supplies this
 * config; there is no default drive, datasource, writer set or verifier mode.
 * Environment keys (all required once any is present):
 *
 * <ul>
 *   <li>{@code PROTOMOLT_EXTERNAL_DRIVE} — repository drive holding binding and ledger documents</li>
 *   <li>{@code PROTOMOLT_EXTERNAL_BINDINGS_DATASOURCE_ID} — intake datasource binding saves act as</li>
 *   <li>{@code PROTOMOLT_EXTERNAL_PUBLICATIONS_DATASOURCE_ID} — intake datasource ledger saves act as</li>
 *   <li>{@code PROTOMOLT_EXTERNAL_BINDING_WRITERS} — comma-separated {@code type:id} principals
 *       granted WRITE on binding documents</li>
 *   <li>{@code PROTOMOLT_EXTERNAL_VERIFIER} — receipt verifier mode; only {@code unsigned}
 *       is supported until signed-receipt trust configuration exists</li>
 * </ul>
 *
 * @param drive named repository drive for binding and ledger saves
 * @param bindingsDatasourceId intake datasource ID binding saves act as
 * @param publicationsDatasourceId intake datasource ID ledger saves act as
 * @param bindingWriters the only identities granted WRITE on binding documents
 * @param verifierMode receipt verifier mode
 */
public record ExternalPublicationHostConfig(
        String drive,
        String bindingsDatasourceId,
        String publicationsDatasourceId,
        Set<Principal> bindingWriters,
        String verifierMode) {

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
    /** Environment key selecting the receipt verifier mode. */
    public static final String ENV_VERIFIER = "PROTOMOLT_EXTERNAL_VERIFIER";

    private static final String VERIFIER_UNSIGNED = "unsigned";

    private static final List<String> KEYS = List.of(
            ENV_DRIVE,
            ENV_BINDINGS_DATASOURCE_ID,
            ENV_PUBLICATIONS_DATASOURCE_ID,
            ENV_BINDING_WRITERS,
            ENV_VERIFIER);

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
        verifierMode = requireNonBlank(verifierMode, "verifierMode");
        if (!VERIFIER_UNSIGNED.equals(verifierMode)) {
            throw new IllegalArgumentException(
                    "unsupported external verifier mode '" + verifierMode
                            + "' (supported: " + VERIFIER_UNSIGNED + ")");
        }
    }

    /**
     * Reads the config from {@code environment}: absent when no
     * {@code PROTOMOLT_EXTERNAL_*} key is set, and an {@link IllegalArgumentException}
     * naming every missing key when some but not all are set, so a half-configured
     * deployment fails the boot instead of silently serving without the feature.
     *
     * @param environment environment map
     * @return the parsed config, or empty when the feature is not configured
     */
    public static Optional<ExternalPublicationHostConfig> fromEnvironment(
            Map<String, String> environment) {
        Objects.requireNonNull(environment, "environment");
        List<String> present = new ArrayList<>();
        List<String> missing = new ArrayList<>();
        for (String key : KEYS) {
            String value = environment.get(key);
            if (value == null || value.isBlank()) {
                missing.add(key);
            } else {
                present.add(key);
            }
        }
        if (present.isEmpty()) {
            return Optional.empty();
        }
        if (!missing.isEmpty()) {
            throw new IllegalArgumentException(
                    "incomplete external publication configuration: set "
                            + String.join(", ", present) + " but missing "
                            + String.join(", ", missing)
                            + " (all are required once any is present)");
        }
        return Optional.of(new ExternalPublicationHostConfig(
                environment.get(ENV_DRIVE).strip(),
                environment.get(ENV_BINDINGS_DATASOURCE_ID).strip(),
                environment.get(ENV_PUBLICATIONS_DATASOURCE_ID).strip(),
                parseWriters(environment.get(ENV_BINDING_WRITERS)),
                environment.get(ENV_VERIFIER).strip()));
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
