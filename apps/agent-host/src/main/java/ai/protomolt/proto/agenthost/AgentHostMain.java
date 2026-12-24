package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.acp.AcpClient;
import ai.protomolt.proto.delegation.v1.ModelProfile;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/** Command line entry point for one persistent model process attached to delegation. */
public final class AgentHostMain {

    public static void main(String[] args) {
        if (Arrays.asList(args).contains("--help")
                || Arrays.asList(args).contains("-h")) {
            System.out.println(Options.usage());
            return;
        }
        start(args, WorkerProviderRegistry.defaults());
    }

    /** Runs the program with these providers, and ends it with a status when it cannot go on. */
    static void start(String[] args, WorkerProviderRegistry registry) {
        try {
            Options options = Options.parse(args, registry);
            run(options, registry);
        } catch (IllegalArgumentException | AgentHostException e) {
            System.err.println("agent-host: " + e.getMessage());
            System.err.println(Options.usage());
            System.exit(2);
        }
    }

    static void run(Options options) {
        run(options, WorkerProviderRegistry.defaults());
    }

    static void run(Options options, WorkerProviderRegistry registry) {
        AgentHostStateStore store = new AgentHostStateStore(options.state());
        AgentHostState state = store.loadOrCreate(options.identity(), options.role(),
                options.provider(), options.workspace());
        WorkerProviderFactory factory = registry.require(options.provider());
        AgentProvider provider = factory.open(options.toLaunchConfig(state.providerSessionId()));
        McpHttpClient mcp = McpHttpClient.usingTokenEnvironment(
                options.endpoint(), options.tokenEnvironment());
        AgentHost.Config config = new AgentHost.Config(options.role(), options.identity(),
                options.model(), options.workspace(), options.pollTimeout(),
                options.maxEvents(), options.resetOnTranscriptLoss(),
                options.maxBatchFailures());
        try (AgentHost host = new AgentHost(config, mcp, provider, store, state)
                .withRouting(options.routing())) {
            host.connect();
            if (options.bootstrap() != null) {
                final String objective;
                try {
                    objective = Files.readString(options.bootstrap());
                } catch (java.io.IOException e) {
                    throw new AgentHostException("could not read bootstrap objective", e);
                }
                host.bootstrap(objective);
                exitIfGivenUp(host);
            }
            if (options.once()) {
                pollOnce(host, options.role());
                return;
            }
            Thread runner = Thread.ofVirtual().name("protomolt-agent-host-")
                    .start(host::run);
            Runtime.getRuntime().addShutdownHook(
                    Thread.ofPlatform().unstarted(host::close));
            try {
                runner.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exitIfGivenUp(host);
        }
    }

    /** A coordinator's model that was not told yet is told at the next start, so this one is no success. */
    private static void pollOnce(AgentHost host, AgentRole role) {
        host.pollOnce();
        exitIfGivenUp(host);
        List<UndeliveredCommand> waiting = host.state().undelivered();
        if (role == AgentRole.COORDINATOR && !waiting.isEmpty()) {
            UndeliveredCommand last = waiting.getLast();
            throw new AgentHostException(waiting.size() + " command(s) were given up and the model does not"
                    + " know yet, the last one is " + last.tool() + " for task "
                    + last.arguments().path("taskId").asText() + " (" + last.code() + "): " + last.reason());
        }
    }

    private static void exitIfGivenUp(AgentHost host) {
        if (host.gaveUp()) {
            System.exit(3);
        }
    }

    record IdentityOptions(URI endpoint, AgentRole role, String identity,
                           Path workspace, Path state) {
    }

    record ProviderChoice(String provider, String model, URI providerEndpoint,
                          String providerTokenEnv, WorkerProviderFactory.ExtraOptions extra) {
    }

    record LoopOptions(Duration pollTimeout, Duration turnTimeout,
                       int maxEvents, int maxBatchFailures) {
    }

    record RunFlags(String tokenEnvironment, Path bootstrap, boolean once,
                    boolean resetOnTranscriptLoss, HostRoutingConfig routing) {
    }

    record Options(IdentityOptions target, ProviderChoice choice,
                   LoopOptions loop, RunFlags flags) {

        Options {
            Objects.requireNonNull(target, "target");
            Objects.requireNonNull(choice, "choice");
            Objects.requireNonNull(loop, "loop");
            Objects.requireNonNull(flags, "flags");
        }

        URI endpoint() {
            return target.endpoint();
        }

        AgentRole role() {
            return target.role();
        }

        String identity() {
            return target.identity();
        }

        String provider() {
            return choice.provider();
        }

        String model() {
            return choice.model();
        }

        Path workspace() {
            return target.workspace();
        }

        Path state() {
            return target.state();
        }

        String tokenEnvironment() {
            return flags.tokenEnvironment();
        }

        Path bootstrap() {
            return flags.bootstrap();
        }

        Duration pollTimeout() {
            return loop.pollTimeout();
        }

        Duration turnTimeout() {
            return loop.turnTimeout();
        }

        int maxEvents() {
            return loop.maxEvents();
        }

        AcpClient.PermissionPolicy permissionPolicy() {
            return choice.extra().permissionPolicy();
        }

        URI providerEndpoint() {
            return choice.providerEndpoint();
        }

        String providerTokenEnv() {
            return choice.providerTokenEnv();
        }

        boolean once() {
            return flags.once();
        }

        boolean resetOnTranscriptLoss() {
            return flags.resetOnTranscriptLoss();
        }

        int maxBatchFailures() {
            return loop.maxBatchFailures();
        }

        boolean museSandbox() {
            return choice.extra().museSandbox();
        }

        HostRoutingConfig routing() {
            return flags.routing();
        }

        WorkerProviderFactory.ProviderLaunchConfig toLaunchConfig(String savedSessionId) {
            return new WorkerProviderFactory.ProviderLaunchConfig(
                    new WorkerProviderFactory.SessionContext(
                            role(), identity(), workspace(), state(), savedSessionId),
                    new WorkerProviderFactory.ProviderSettings(
                            model(), turnTimeout(), providerEndpoint(),
                            providerTokenEnv(), choice.extra()));
        }

        static Options parse(String[] args) {
            return parse(args, WorkerProviderRegistry.defaults());
        }

        static Options parse(String[] args, WorkerProviderRegistry registry) {
            Objects.requireNonNull(registry, "registry");
            RawFlags raw = RawFlags.read(args);
            List<String> missing = new ArrayList<>();
            required(raw.endpoint, "--endpoint", missing);
            required(raw.role, "--role", missing);
            required(raw.identity, "--identity", missing);
            required(raw.provider, "--provider", missing);
            required(raw.workspace, "--workspace", missing);
            required(raw.state, "--state", missing);
            if (!missing.isEmpty()) {
                throw new IllegalArgumentException("missing required options: "
                        + String.join(", ", missing));
            }
            return buildValidatedOptions(raw, registry);
        }

        private static Options buildValidatedOptions(RawFlags raw,
                                                     WorkerProviderRegistry registry) {
            AgentRole parsedRole = AgentRole.parse(raw.role);
            String normalizedProvider = raw.provider.toLowerCase(Locale.ROOT);
            WorkerProviderFactory factory = registry.require(normalizedProvider);
            if (!factory.supportsRole(parsedRole)) {
                throw new IllegalArgumentException(normalizedProvider
                        + " provider supports only the worker role");
            }
            int maxEvents = factory.maxEventsCap(raw.maxEvents);
            Path workspacePath = Path.of(raw.workspace).toAbsolutePath().normalize();
            if (!Files.isDirectory(workspacePath)) {
                throw new IllegalArgumentException("workspace must be an existing directory");
            }
            if (raw.pollSeconds > 30) {
                throw new IllegalArgumentException("poll seconds must be at most 30");
            }
            if (raw.turnMinutes > 60) {
                throw new IllegalArgumentException("turn minutes must be at most 60");
            }
            if (maxEvents > 256) {
                throw new IllegalArgumentException("max events must be at most 256");
            }
            HostRoutingConfig routing = HostRoutingConfig.fromFiles(
                    raw.profilesFile == null ? null
                            : Path.of(raw.profilesFile).toAbsolutePath().normalize(),
                    raw.routingPolicyFile == null ? null
                            : Path.of(raw.routingPolicyFile).toAbsolutePath().normalize());
            String effectiveModel = raw.model;
            if ((effectiveModel == null || effectiveModel.isBlank()) && routing.hasProfiles()) {
                effectiveModel = routing.profiles().stream()
                        .filter(p -> p.getProvider().equals(normalizedProvider))
                        .map(ModelProfile::getModelId)
                        .findFirst()
                        .orElse(effectiveModel);
            }
            URI providerEndpointUri =
                    raw.providerEndpoint == null || raw.providerEndpoint.isBlank()
                            ? null : URI.create(raw.providerEndpoint);
            Path statePath = Path.of(raw.state).toAbsolutePath().normalize();
            Path bootstrapPath = raw.bootstrap == null ? null
                    : Path.of(raw.bootstrap).toAbsolutePath().normalize();
            if (bootstrapPath != null && parsedRole != AgentRole.COORDINATOR) {
                throw new IllegalArgumentException(
                        "--bootstrap is valid only for a coordinator");
            }
            WorkerProviderFactory.ExtraOptions extra = new WorkerProviderFactory.ExtraOptions(
                    raw.permissionPolicy, raw.museSandbox, List.of());
            Options candidate = new Options(
                    new IdentityOptions(URI.create(raw.endpoint), parsedRole, raw.identity,
                            workspacePath, statePath),
                    new ProviderChoice(normalizedProvider, effectiveModel, providerEndpointUri,
                            raw.providerTokenEnv, extra),
                    new LoopOptions(Duration.ofSeconds(raw.pollSeconds),
                            Duration.ofMinutes(raw.turnMinutes), maxEvents, raw.maxBatchFailures),
                    new RunFlags(raw.tokenEnvironment, bootstrapPath, raw.once,
                            raw.resetOnTranscriptLoss, routing));
            factory.validateOptions(candidate.toLaunchConfig(""));
            return candidate;
        }

        private static final class RawFlags {
            String endpoint = environment("PROTOMOLT_AGENT_MCP_ENDPOINT");
            String role = environment("PROTOMOLT_AGENT_ROLE");
            String identity = environment("PROTOMOLT_AGENT_ID");
            String provider = environment("PROTOMOLT_AGENT_PROVIDER");
            String model = environment("PROTOMOLT_AGENT_MODEL");
            String workspace = environment("PROTOMOLT_AGENT_WORKSPACE");
            String state = environment("PROTOMOLT_AGENT_STATE");
            String tokenEnvironment = environment("PROTOMOLT_AGENT_TOKEN_ENV");
            String bootstrap = environment("PROTOMOLT_AGENT_BOOTSTRAP");
            String providerEndpoint = environment("PROTOMOLT_AGENT_PROVIDER_ENDPOINT");
            String providerTokenEnv = environment("PROTOMOLT_AGENT_PROVIDER_TOKEN_ENV");
            String profilesFile = environment("PROTOMOLT_AGENT_PROFILES");
            String routingPolicyFile = environment("PROTOMOLT_AGENT_ROUTING_POLICY");
            long pollSeconds = 30;
            long turnMinutes = 30;
            int maxEvents = 64;
            int maxBatchFailures = 6;
            AcpClient.PermissionPolicy permissionPolicy = AcpClient.PermissionPolicy.ALLOW_SINGLE;
            boolean once;
            boolean resetOnTranscriptLoss;
            boolean museSandbox = true;

            static RawFlags read(String[] args) {
                RawFlags f = new RawFlags();
                for (int i = 0; i < args.length; i++) {
                    switch (args[i]) {
                        case "--endpoint" -> f.endpoint = value(args, ++i);
                        case "--role" -> f.role = value(args, ++i);
                        case "--identity" -> f.identity = value(args, ++i);
                        case "--provider" -> f.provider = value(args, ++i);
                        case "--model" -> f.model = value(args, ++i);
                        case "--workspace" -> f.workspace = value(args, ++i);
                        case "--state" -> f.state = value(args, ++i);
                        case "--token-env" -> f.tokenEnvironment = value(args, ++i);
                        case "--bootstrap" -> f.bootstrap = value(args, ++i);
                        case "--provider-endpoint" -> f.providerEndpoint = value(args, ++i);
                        case "--provider-token-env" -> f.providerTokenEnv = value(args, ++i);
                        case "--profiles" -> f.profilesFile = value(args, ++i);
                        case "--routing-policy" -> f.routingPolicyFile = value(args, ++i);
                        case "--poll-seconds" -> f.pollSeconds = positiveLong(
                                value(args, ++i), "--poll-seconds");
                        case "--turn-minutes" -> f.turnMinutes = positiveLong(
                                value(args, ++i), "--turn-minutes");
                        case "--max-events" -> f.maxEvents = positiveInt(
                                value(args, ++i), "--max-events");
                        case "--max-batch-failures" -> f.maxBatchFailures = positiveInt(
                                value(args, ++i), "--max-batch-failures");
                        case "--acp-permissions" -> f.permissionPolicy = permissionPolicy(
                                value(args, ++i));
                        case "--once" -> f.once = true;
                        case "--reset-on-transcript-loss" -> f.resetOnTranscriptLoss = true;
                        case "--muse-sandbox" -> f.museSandbox = museSandbox(value(args, ++i));
                        default -> throw new IllegalArgumentException(
                                "unknown option: " + args[i]);
                    }
                }
                return f;
            }
        }

        static String usage() {
            return "Usage: protomolt-agent-host --endpoint <https://host/mcp> "
                    + "--role <worker|coordinator> --identity <id> "
                    + "--provider <kimi|codex|openai|cursor|antigravity|muse|fixture|...> "
                    + "--workspace <dir> --state <file> "
                    + "[--model <name>] [--provider-endpoint <http://host:port/v1>] "
                    + "[--provider-token-env <ENV_NAME>] "
                    + "[--profiles <profiles.json>] [--routing-policy <policy.json>] "
                    + "[--token-env <ENV_NAME>] "
                    + "[--bootstrap <objective-file>] [--acp-permissions "
                    + "<allow-single|reject>] [--muse-sandbox <on|off>] "
                    + "[--reset-on-transcript-loss] [--max-batch-failures <count>]";
        }

        private static String value(String[] args, int index) {
            if (index >= args.length || args[index].isBlank()) {
                throw new IllegalArgumentException("option requires a value");
            }
            return args[index];
        }

        private static long positiveLong(String value, String option) {
            try {
                long parsed = Long.parseLong(value);
                if (parsed < 1) {
                    throw new NumberFormatException();
                }
                return parsed;
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(option + " requires a positive integer");
            }
        }

        private static int positiveInt(String value, String option) {
            long parsed = positiveLong(value, option);
            if (parsed > Integer.MAX_VALUE) {
                throw new IllegalArgumentException(option + " is too large");
            }
            return (int) parsed;
        }

        private static boolean museSandbox(String value) {
            return switch (value) {
                case "on" -> true;
                case "off" -> false;
                default -> throw new IllegalArgumentException(
                        "--muse-sandbox must be 'on' or 'off'");
            };
        }

        private static AcpClient.PermissionPolicy permissionPolicy(String value) {
            return switch (value) {
                case "allow-single" -> AcpClient.PermissionPolicy.ALLOW_SINGLE;
                case "reject" -> AcpClient.PermissionPolicy.REJECT;
                default -> throw new IllegalArgumentException(
                        "ACP permissions must be 'allow-single' or 'reject'");
            };
        }

        private static void required(String value, String option, List<String> missing) {
            if (value == null || value.isBlank()) {
                missing.add(option);
            }
        }

        private static String environment(String name) {
            String value = System.getenv(name);
            return value == null || value.isBlank() ? null : value;
        }
    }

    private AgentHostMain() {
    }
}
