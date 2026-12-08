package ai.protomolt.proto.parse.service;

import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.workspace.ProfileTlsConfigs;
import ai.protomolt.proto.grpc.workspace.ProfileTlsResolver;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Standalone entry point: environment-configured parsing coordinator over
 * Netty.
 *
 * <p>The routing rules come from {@code DOCUMENT_PLATFORM_PARSE_RULES_JSON}
 * (an inline proto3-JSON array) or {@code DOCUMENT_PLATFORM_PARSE_RULES_FILE}
 * (a file holding the same): exactly one must be set. The parser fleet comes
 * from {@code DOCUMENT_PLATFORM_PARSE_PROFILES} (a service-profile store
 * directory plus {@code DOCUMENT_PLATFORM_PARSE_PROFILE_ENDPOINT}, the
 * endpoint name every profile must carry), or from
 * {@code DOCUMENT_PLATFORM_PARSE_PARSERS}, a comma-separated list of
 * {@code <parser_name>=<target>} entries. When parser profiles declare custom
 * {@code trust_ref} or {@code client_certificate_ref} bindings,
 * {@code PROTOMOLT_PROFILE_TLS_CONFIG} (or {@code --profile-tls-config <path>})
 * supplies the host {@code ProfileTlsConfig} file. Exactly one parser source
 * must be configured; a coordinator with zero parsers fails boot loudly.
 */
public final class ParseCoordinatorMain {

    private static final Logger LOG = LoggerFactory.getLogger(ParseCoordinatorMain.class);

    private ParseCoordinatorMain() {
    }

    /**
     * Boots the coordinator from the environment and serves until terminated.
     *
     * @param args optional {@code --profile-tls-config <path>} override
     * @throws Exception when the boot fails
     */
    public static void main(String[] args) throws Exception {
        Path tlsConfigPath = profileTlsConfigPath(
                args, System.getenv(ParseCoordinatorConfig.ENV_PROFILE_TLS_CONFIG));
        ParseCoordinatorConfig config = ParseCoordinatorConfig.fromEnvironment();
        RoutingRules rules = rulesFromEnvironment(
                System.getenv(ParseCoordinatorConfig.ENV_RULES_JSON),
                System.getenv(ParseCoordinatorConfig.ENV_RULES_FILE));
        ParserRegistry parsers = registryFromEnvironment(
                System.getenv(ParseCoordinatorConfig.ENV_PROFILES),
                System.getenv(ParseCoordinatorConfig.ENV_PROFILE_ENDPOINT),
                System.getenv(ParseCoordinatorConfig.ENV_PARSERS),
                tlsConfigPath);
        ParseCoordinatorServices services = ParseCoordinatorServices.build(config, rules, parsers);
        services.startNetty(config.grpcPort());
        LOG.info(
                "parse-coordinator listening on gRPC port {} (repo target {}, {} rules, parsers {})",
                services.server().getPort(),
                config.repoTarget(),
                rules.rules().size(),
                parsers.parserNames());
        Runtime.getRuntime().addShutdownHook(new Thread(services::close, "parse-shutdown"));
        services.server().awaitTermination();
    }

    /**
     * Resolves the optional {@code ProfileTlsConfig} file path from CLI flags
     * ({@code --profile-tls-config <path>}) or {@code PROTOMOLT_PROFILE_TLS_CONFIG},
     * with the CLI flag taking precedence.
     */
    static Path profileTlsConfigPath(String[] args, String envTlsConfig) {
        Path path = envTlsConfig == null || envTlsConfig.isBlank()
                ? null : Path.of(envTlsConfig.trim());
        if (args == null) {
            return path;
        }
        for (int i = 0; i < args.length; i++) {
            if (ProfileTlsConfigs.FLAG_PROFILE_TLS_CONFIG.equals(args[i])) {
                if (i + 1 >= args.length || args[i + 1] == null || args[i + 1].isBlank()) {
                    throw new IllegalArgumentException(
                            ProfileTlsConfigs.FLAG_PROFILE_TLS_CONFIG + " requires a path");
                }
                path = Path.of(args[++i].trim());
            } else {
                throw new IllegalArgumentException("unknown argument: " + args[i]);
            }
        }
        return path;
    }

    /**
     * Picks the parser source the environment configures without custom TLS
     * mounts.
     */
    static ParserRegistry registryFromEnvironment(
            String profilesDir, String endpointName, String parsersSpec) {
        return registryFromEnvironment(profilesDir, endpointName, parsersSpec, (Path) null);
    }

    /**
     * Picks the parser source the environment configures, loading
     * {@code profileTlsConfig} when non-blank.
     */
    static ParserRegistry registryFromEnvironment(
            String profilesDir,
            String endpointName,
            String parsersSpec,
            String profileTlsConfig) {
        Path tlsPath = profileTlsConfig == null || profileTlsConfig.isBlank()
                ? null : Path.of(profileTlsConfig.trim());
        return registryFromEnvironment(profilesDir, endpointName, parsersSpec, tlsPath);
    }

    /**
     * Picks the parser source the environment configures: the
     * service-profile store when {@code DOCUMENT_PLATFORM_PARSE_PROFILES}
     * is set (the endpoint name then required by name; the target list must
     * be absent), else the inline target list. Exactly one source.
     *
     * @param profilesDir the {@code PROFILES} value, possibly null
     * @param endpointName the {@code PROFILE_ENDPOINT} value, possibly null
     * @param parsersSpec the {@code PARSERS} value, possibly null
     * @param profileTlsConfig the {@code ProfileTlsConfig} file path, possibly null
     * @return the parser registry
     */
    static ParserRegistry registryFromEnvironment(
            String profilesDir,
            String endpointName,
            String parsersSpec,
            Path profileTlsConfig) {
        boolean profiles = profilesDir != null && !profilesDir.isBlank();
        boolean inline = parsersSpec != null && !parsersSpec.isBlank();
        if (profiles && inline) {
            throw new IllegalArgumentException(ParseCoordinatorConfig.ENV_PROFILES + " and "
                    + ParseCoordinatorConfig.ENV_PARSERS
                    + " are both set; configure exactly one parser source");
        }
        ProfileTlsResolver tlsResolver = loadTlsResolver(profileTlsConfig);
        if (profiles) {
            if (endpointName == null || endpointName.isBlank()) {
                throw new IllegalArgumentException(ParseCoordinatorConfig.ENV_PROFILE_ENDPOINT
                        + " is required with " + ParseCoordinatorConfig.ENV_PROFILES);
            }
            try {
                return ParserRegistry.fromProfiles(
                        new FileSystemServiceProfileRepository(Path.of(profilesDir.trim())),
                        endpointName.trim(),
                        tlsResolver);
            } catch (IOException e) {
                throw new IllegalArgumentException(
                        "could not open the service-profile store at " + profilesDir, e);
            }
        }
        return ParserRegistry.of(parsersFromEnvironment(parsersSpec));
    }

    private static ProfileTlsResolver loadTlsResolver(Path profileTlsConfig) {
        if (profileTlsConfig == null) {
            return null;
        }
        try {
            return ProfileTlsConfigs.loadResolver(profileTlsConfig);
        } catch (IOException | IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "could not read " + ParseCoordinatorConfig.ENV_PROFILE_TLS_CONFIG
                            + " at " + profileTlsConfig + ": " + e.getMessage(),
                    e);
        }
    }

    /**
     * Loads the routing rules from the inline JSON or the rules file —
     * exactly one of the two.
     *
     * @param inlineJson the {@code RULES_JSON} value, possibly null
     * @param rulesFile the {@code RULES_FILE} value, possibly null
     * @return the compiled rule set
     * @throws IOException when the rules file cannot be read
     */
    static RoutingRules rulesFromEnvironment(String inlineJson, String rulesFile)
            throws IOException {
        boolean hasJson = inlineJson != null && !inlineJson.isBlank();
        boolean hasFile = rulesFile != null && !rulesFile.isBlank();
        if (hasJson == hasFile) {
            throw new IllegalArgumentException("exactly one of "
                    + ParseCoordinatorConfig.ENV_RULES_JSON + " and "
                    + ParseCoordinatorConfig.ENV_RULES_FILE + " must be set");
        }
        return RoutingRules.fromJson(hasJson ? inlineJson : Files.readString(Path.of(rulesFile)));
    }

    /**
     * Parses the {@code DOCUMENT_PLATFORM_PARSE_PARSERS} format. Rejects a
     * missing or malformed value loudly — a coordinator with zero parsers
     * would only look healthy.
     *
     * @param spec the env value: {@code <name>=<target>,...}
     * @return parser name → target
     */
    static Map<String, String> parsersFromEnvironment(String spec) {
        if (spec == null || spec.isBlank()) {
            throw new IllegalArgumentException(ParseCoordinatorConfig.ENV_PARSERS
                    + " is required (format: <parser_name>=<target>,...)");
        }
        Map<String, String> targets = new LinkedHashMap<>();
        for (String entry : commaSegments(spec)) {
            String trimmed = entry.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int eq = trimmed.indexOf('=');
            if (eq <= 0 || eq == trimmed.length() - 1) {
                throw new IllegalArgumentException(ParseCoordinatorConfig.ENV_PARSERS
                        + " entry is not <parser_name>=<target>: '" + trimmed + "'");
            }
            targets.put(trimmed.substring(0, eq).trim(), trimmed.substring(eq + 1).trim());
        }
        if (targets.isEmpty()) {
            throw new IllegalArgumentException(ParseCoordinatorConfig.ENV_PARSERS
                    + " names no parsers");
        }
        return targets;
    }

    /**
     * The spec's comma-separated segments without regex, with the same limit-0
     * split behavior the entry walk relied on: an empty spec yields one empty
     * segment, trailing empty segments drop, inner ones stay to be skipped.
     */
    private static List<String> commaSegments(String spec) {
        if (spec.isEmpty()) {
            return List.of("");
        }
        List<String> parts = new ArrayList<>();
        int from = 0;
        while (true) {
            int comma = spec.indexOf(',', from);
            if (comma < 0) {
                parts.add(spec.substring(from));
                break;
            }
            parts.add(spec.substring(from, comma));
            from = comma + 1;
        }
        int end = parts.size();
        while (end > 0 && parts.get(end - 1).isEmpty()) {
            end--;
        }
        return parts.subList(0, end);
    }
}
