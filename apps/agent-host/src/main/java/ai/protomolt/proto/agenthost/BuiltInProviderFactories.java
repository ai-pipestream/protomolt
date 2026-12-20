package ai.protomolt.proto.agenthost;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Built-in {@link WorkerProviderFactory} implementations for Codex, Kimi, OpenAI-compatible
 * HTTP endpoints, Cursor ACP, Antigravity, Muse Code, the typed gRPC worker sidecar, and the
 * deterministic starter fixture.
 */
public final class BuiltInProviderFactories {

    private BuiltInProviderFactories() {
    }

    static List<WorkerProviderFactory> all() {
        return List.of(
                new Kimi(),
                new Codex(),
                new OpenAi(),
                new Cursor(),
                new Antigravity(),
                new Muse(),
                new Sidecar(),
                new Fixture());
    }

    /** Factory for {@code --provider kimi} ({@code kimi acp}). */
    public static final class Kimi implements WorkerProviderFactory {
        @Override
        public String name() {
            return "kimi";
        }

        @Override
        public AgentProvider open(ProviderLaunchConfig config) {
            List<String> command = config.settings().extra().commandOverride().isEmpty()
                    ? List.of("kimi", "acp")
                    : config.settings().extra().commandOverride();
            return new AcpAgentProvider(
                    config.session().workspace(),
                    config.session().savedSessionId(),
                    command,
                    config.settings().turnTimeout(),
                    config.settings().extra().permissionPolicy());
        }
    }

    /** Factory for {@code --provider codex} ({@code codex exec --json}). */
    public static final class Codex implements WorkerProviderFactory {
        @Override
        public String name() {
            return "codex";
        }

        @Override
        public AgentProvider open(ProviderLaunchConfig config) {
            List<String> executable = config.settings().extra().commandOverride().isEmpty()
                    ? List.of("codex")
                    : config.settings().extra().commandOverride();
            return new CodexAgentProvider(
                    config.session().workspace(),
                    config.session().statePath(),
                    config.session().savedSessionId(),
                    config.session().role(),
                    executable,
                    config.settings().model(),
                    config.settings().turnTimeout());
        }
    }

    /** Factory for {@code --provider openai} (OpenAI-compatible chat completions). */
    public static final class OpenAi implements WorkerProviderFactory {
        @Override
        public String name() {
            return "openai";
        }

        @Override
        public void validateOptions(ProviderLaunchConfig config) {
            if (config.settings().providerEndpoint() == null) {
                throw new IllegalArgumentException(
                        "--provider-endpoint is required with --provider openai");
            }
            if (config.settings().model() == null || config.settings().model().isBlank()) {
                throw new IllegalArgumentException(
                        "--model is required with --provider openai");
            }
            String tokenEnv = config.settings().providerTokenEnv();
            if (tokenEnv != null && !McpHttpClient.isTokenEnvironmentName(tokenEnv)) {
                throw new IllegalArgumentException(
                        "--provider-token-env must be a valid environment variable name");
            }
        }

        @Override
        public AgentProvider open(ProviderLaunchConfig config) {
            validateOptions(config);
            return new OpenAiAgentProvider(
                    new OpenAiAgentProvider.EndpointAuth(
                            config.settings().providerEndpoint(),
                            config.settings().providerTokenEnv()),
                    new OpenAiAgentProvider.ModelSession(
                            config.settings().model(),
                            config.session().role(),
                            config.session().savedSessionId(),
                            config.settings().turnTimeout()),
                    System::getenv);
        }
    }

    /** Factory for {@code --provider cursor} ({@code agent acp} with explicit or {@code auto} model). */
    public static final class Cursor implements WorkerProviderFactory {
        @Override
        public String name() {
            return "cursor";
        }

        @Override
        public AgentProvider open(ProviderLaunchConfig config) {
            List<String> command = config.settings().extra().commandOverride().isEmpty()
                    ? List.of("agent", "acp")
                    : config.settings().extra().commandOverride();
            return new CursorAgentProvider(
                    new CursorAgentProvider.LaunchSpec(
                            config.session().workspace(),
                            config.session().savedSessionId(),
                            command,
                            config.settings().turnTimeout(),
                            config.settings().extra().permissionPolicy()),
                    config.settings().model());
        }
    }

    /** Factory for {@code --provider antigravity} ({@code agy}). */
    public static final class Antigravity implements WorkerProviderFactory {
        @Override
        public String name() {
            return "antigravity";
        }

        @Override
        public AgentProvider open(ProviderLaunchConfig config) {
            List<String> executable = config.settings().extra().commandOverride().isEmpty()
                    ? List.of("agy")
                    : config.settings().extra().commandOverride();
            return new AntigravityAgentProvider(
                    config.session().workspace(),
                    config.session().statePath(),
                    config.session().savedSessionId(),
                    config.session().role(),
                    executable,
                    config.settings().model(),
                    config.settings().turnTimeout());
        }
    }

    /** Factory for {@code --provider muse} ({@code muse serve}). */
    public static final class Muse implements WorkerProviderFactory {
        @Override
        public String name() {
            return "muse";
        }

        @Override
        public AgentProvider open(ProviderLaunchConfig config) {
            List<String> command = config.settings().extra().commandOverride().isEmpty()
                    ? museCommand(config.settings().extra().museSandbox())
                    : config.settings().extra().commandOverride();
            return new MuseAgentProvider(
                    config.session().workspace(),
                    config.session().savedSessionId(),
                    command,
                    config.settings().model(),
                    config.settings().turnTimeout());
        }

        static List<String> museCommand(boolean museSandbox) {
            List<String> command = new ArrayList<>(
                    List.of("muse", "serve", "--trust-workspace"));
            if (!museSandbox) {
                command.add("--disable-sandbox");
            }
            return List.copyOf(command);
        }
    }

    /** Factory for {@code --provider sidecar} (private local mTLS gRPC worker sidecar). */
    public static final class Sidecar implements WorkerProviderFactory {
        /** Environment variable for the sidecar client certificate chain PEM path. */
        public static final String ENV_TLS_CERT = "PROTOMOLT_SIDECAR_TLS_CERT";
        /** Environment variable for the sidecar client private key PEM path. */
        public static final String ENV_TLS_KEY = "PROTOMOLT_SIDECAR_TLS_KEY";
        /** Environment variable for the sidecar CA trust bundle PEM path. */
        public static final String ENV_TLS_CA = "PROTOMOLT_SIDECAR_TLS_CA";
        /** Environment variable for the expected server certificate SHA-256 fingerprint. */
        public static final String ENV_PEER_FINGERPRINT = "PROTOMOLT_SIDECAR_PEER_FINGERPRINT";
        /** Environment variable for the expected server certificate RFC 2253 subject DN. */
        public static final String ENV_PEER_SUBJECT = "PROTOMOLT_SIDECAR_PEER_SUBJECT";
        /** Comma-separated relative allowed workspace path prefixes for sidecar execution. */
        public static final String ENV_ALLOWED_PATHS = "PROTOMOLT_SIDECAR_ALLOWED_PATHS";
        /** Comma-separated relative denied workspace path prefixes for sidecar execution. */
        public static final String ENV_DENIED_PATHS = "PROTOMOLT_SIDECAR_DENIED_PATHS";
        /**
         * {@code true} or {@code false}: asks the local executor for read-only workspace
         * execution, which the executor enforces. Any other value is refused.
         */
        public static final String ENV_READ_ONLY = "PROTOMOLT_SIDECAR_READ_ONLY";

        @Override
        public String name() {
            return "sidecar";
        }

        @Override
        public void validateOptions(ProviderLaunchConfig config) {
            if (config.settings().providerEndpoint() == null) {
                throw new IllegalArgumentException(
                        "--provider-endpoint is required with --provider sidecar");
            }
            SidecarWorkloadIdentity.Endpoint.parse(config.settings().providerEndpoint());
            if (config.settings().providerTokenEnv() != null) {
                throw new IllegalArgumentException(
                        "--provider-token-env is not used with --provider sidecar; use mTLS");
            }
            parseReadOnly(System.getenv(ENV_READ_ONLY));
        }

        @Override
        public AgentProvider open(ProviderLaunchConfig config) {
            validateOptions(config);
            SidecarWorkloadIdentity.Endpoint endpoint = SidecarWorkloadIdentity.Endpoint.parse(
                    config.settings().providerEndpoint());
            String cert = requireEnv(ENV_TLS_CERT);
            String key = requireEnv(ENV_TLS_KEY);
            String ca = requireEnv(ENV_TLS_CA);
            String fp = System.getenv(ENV_PEER_FINGERPRINT);
            String subj = System.getenv(ENV_PEER_SUBJECT);
            Set<String> subjects = subj == null || subj.isBlank() ? Set.of() : Set.of(subj.trim());
            Set<String> fps = fp == null || fp.isBlank() ? Set.of() : Set.of(fp.trim());
            SidecarWorkloadIdentity.Policy policy = new SidecarWorkloadIdentity.Policy(
                    subjects, fps);
            SidecarWorkloadIdentity.TlsMaterial tls = new SidecarWorkloadIdentity.TlsMaterial(
                    Path.of(cert), Path.of(key), Path.of(ca));
            try {
                WorkerSidecarClient client = WorkerSidecarClient.connect(
                        endpoint, tls, policy, config.settings().turnTimeout());
                List<String> allowedPaths = parseCsv(System.getenv(ENV_ALLOWED_PATHS));
                List<String> deniedPaths = parseCsv(System.getenv(ENV_DENIED_PATHS));
                boolean readOnly = parseReadOnly(System.getenv(ENV_READ_ONLY));
                return new SidecarAgentProvider(client, config.session().workspace(),
                        config.session().savedSessionId(), config.settings().turnTimeout(),
                        allowedPaths.isEmpty() ? List.of(".") : allowedPaths,
                        deniedPaths, readOnly, progress -> { }, checkpoint -> { });
            } catch (IOException e) {
                throw new AgentHostException("failed to connect local mTLS worker sidecar", e);
            }
        }

        private static List<String> parseCsv(String raw) {
            if (raw == null || raw.isBlank()) {
                return List.of();
            }
            List<String> items = new ArrayList<>();
            int start = 0;
            while (start <= raw.length()) {
                int comma = raw.indexOf(',', start);
                int end = comma < 0 ? raw.length() : comma;
                String token = raw.substring(start, end).trim();
                if (!token.isEmpty()) {
                    items.add(token);
                }
                if (comma < 0) {
                    break;
                }
                start = comma + 1;
            }
            return List.copyOf(items);
        }

        /**
         * Reads {@code PROTOMOLT_SIDECAR_READ_ONLY}: unset means read-write, and only
         * {@code true} or {@code false} are accepted, so a value such as {@code 1} or
         * {@code yes} is refused instead of silently meaning read-write.
         */
        static boolean parseReadOnly(String raw) {
            if (raw == null || raw.isBlank()) {
                return false;
            }
            String value = raw.trim();
            if (value.equals("true")) {
                return true;
            }
            if (value.equals("false")) {
                return false;
            }
            throw new IllegalArgumentException(ENV_READ_ONLY + " must be 'true' or 'false'");
        }

        private static String requireEnv(String name) {
            String value = System.getenv(name);
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(name + " must be set for --provider sidecar");
            }
            return value.trim();
        }
    }

    /** Factory for {@code --provider fixture} (deterministic starter worker). */
    public static final class Fixture implements WorkerProviderFactory {
        @Override
        public String name() {
            return "fixture";
        }

        @Override
        public boolean supportsRole(AgentRole role) {
            return role == AgentRole.WORKER;
        }

        @Override
        public int maxEventsCap(int requestedMaxEvents) {
            return Math.min(requestedMaxEvents, 8);
        }

        @Override
        public AgentProvider open(ProviderLaunchConfig config) {
            if (!supportsRole(config.session().role())) {
                throw new IllegalArgumentException(
                        "fixture provider supports only the worker role");
            }
            return new FixtureAgentProvider(config.session().workspace());
        }
    }
}
