package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.acp.AcpClient;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Pluggable factory SPI for {@link AgentProvider} adapters. Implementations own their
 * provider-specific option validation, credential boundary, and child-process or HTTP
 * lifecycle; credentials never cross into {@link AgentHost} or delegation transcripts.
 */
public interface WorkerProviderFactory {

    /** Stable lowercase provider slug accepted by {@code --provider}. */
    String name();

    /** Whether this provider adapter supports {@code role}. */
    default boolean supportsRole(AgentRole role) {
        return true;
    }

    /** Caps the maximum event batch size for providers with per-event command expansion. */
    default int maxEventsCap(int requestedMaxEvents) {
        return requestedMaxEvents;
    }

    /**
     * Validates provider-specific launch options before opening a session, throwing
     * {@link IllegalArgumentException} on missing or unsupported flags.
     */
    default void validateOptions(ProviderLaunchConfig config) {
        if (config.settings().providerEndpoint() != null) {
            throw new IllegalArgumentException(
                    "--provider-endpoint is valid only with --provider openai");
        }
        if (config.settings().providerTokenEnv() != null) {
            throw new IllegalArgumentException(
                    "--provider-token-env is valid only with --provider openai");
        }
    }

    /** Opens a new or resumed {@link AgentProvider} session from {@code config}. */
    AgentProvider open(ProviderLaunchConfig config);

    /** Host session identity, workspace, and saved session cursor metadata. */
    record SessionContext(AgentRole role, String identity, Path workspace,
                          Path statePath, String savedSessionId) {
        public SessionContext {
            Objects.requireNonNull(role, "role");
            Objects.requireNonNull(identity, "identity");
            Objects.requireNonNull(workspace, "workspace");
            Objects.requireNonNull(statePath, "statePath");
            savedSessionId = savedSessionId == null ? "" : savedSessionId;
        }
    }

    /** Provider-specific runtime settings and non-secret credential environment references. */
    record ProviderSettings(String model, Duration turnTimeout, URI providerEndpoint,
                            String providerTokenEnv, ExtraOptions extra) {
        public ProviderSettings {
            Objects.requireNonNull(turnTimeout, "turnTimeout");
            extra = extra == null ? ExtraOptions.defaults() : extra;
        }
    }

    /** Auxiliary adapter settings for ACP permission policy, Muse sandboxing, and CLI overrides. */
    record ExtraOptions(AcpClient.PermissionPolicy permissionPolicy,
                        boolean museSandbox, List<String> commandOverride) {
        public ExtraOptions {
            permissionPolicy = permissionPolicy == null
                    ? AcpClient.PermissionPolicy.ALLOW_SINGLE : permissionPolicy;
            commandOverride = commandOverride == null ? List.of() : List.copyOf(commandOverride);
        }

        public static ExtraOptions defaults() {
            return new ExtraOptions(AcpClient.PermissionPolicy.ALLOW_SINGLE, true, List.of());
        }
    }

    /** Complete non-secret configuration passed when instantiating an {@link AgentProvider}. */
    record ProviderLaunchConfig(SessionContext session, ProviderSettings settings) {
        public ProviderLaunchConfig {
            Objects.requireNonNull(session, "session");
            Objects.requireNonNull(settings, "settings");
        }
    }
}
