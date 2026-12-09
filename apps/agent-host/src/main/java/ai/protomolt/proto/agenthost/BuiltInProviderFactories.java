package ai.protomolt.proto.agenthost;

import java.util.ArrayList;
import java.util.List;

/**
 * Built-in {@link WorkerProviderFactory} implementations for Codex, Kimi, OpenAI-compatible
 * HTTP endpoints, Cursor ACP, Antigravity, Muse Code, and the deterministic starter fixture.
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
