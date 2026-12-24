package ai.protomolt.proto.agenthost;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** A host that starts from a state file, in which commands of its model still wait to be run. */
final class SavedHost implements AutoCloseable {

    final AskedModel model = new AskedModel();
    final HostTime time = new HostTime();
    final Path file;
    /** The host's {@code --max-batch-failures}. */
    int maxBatchFailures = 6;
    private final AgentRole role;
    private final Path workspace;
    private final AgentHostStateStore store;
    private AgentHost host;

    SavedHost(Path directory, AgentRole role) throws Exception {
        this.role = role;
        file = directory.resolve("state/host.json");
        workspace = Files.createDirectories(directory.resolve("workspace"));
        store = new AgentHostStateStore(file);
    }

    /** Writes the state of a host that has read the desk's feed and saved these commands as its answer. */
    SavedHost with(DelegationDesk desk, AgentTurn.Command... commands) {
        long end = desk.end();
        AgentHostState state = store.loadOrCreate(identity(), role, model.name(), workspace);
        store.save(state.withCursor(end).withPending(new AgentHostState.PendingTurn(
                end, List.of(end), List.of(commands), 0, false, desk.frameId(end))));
        return this;
    }

    /** Writes the state of a host that has saved these commands as its answer to the objective. */
    SavedHost withBootstrap(AgentTurn.Command... commands) {
        AgentHostState state = store.loadOrCreate(identity(), role, model.name(), workspace);
        store.save(state.withPending(new AgentHostState.PendingTurn(0, List.of(), List.of(commands), 0, true)));
        return this;
    }

    /** Starts the host from its file, in place of the one that runs. */
    SavedHost start(URI coordinator, boolean resetOnTranscriptLoss) {
        if (host != null) {
            host.close();
        }
        host = new AgentHost(new AgentHost.Config(role, identity(), null, workspace.toAbsolutePath(),
                Duration.ofMillis(50), 64, resetOnTranscriptLoss, maxBatchFailures),
                new McpHttpClient(coordinator, () -> null), model, store,
                store.loadOrCreate(identity(), role, model.name(), workspace), time);
        return this;
    }

    SavedHost start(URI coordinator) {
        return start(coordinator, false);
    }

    private String identity() {
        return role == AgentRole.WORKER ? DelegationDesk.FIRST : "lead";
    }

    AgentHostState state() {
        return host.state();
    }

    boolean poll() {
        return host.pollOnce();
    }

    void bootstrap(String objective) {
        host.bootstrap(objective);
    }

    /** Runs the host until it stops by itself. */
    void run() {
        Thread runner = Thread.ofVirtual().start(host::run);
        try {
            if (!runner.join(Duration.ofSeconds(30))) {
                host.close();
                throw new AssertionError("the host does not stop");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted", e);
        }
    }

    boolean gaveUp() {
        return host.gaveUp();
    }

    void pollUntilIdle() {
        while (host.pollOnce()) {
            assertThat(host.state().pending()).isNull();
        }
    }

    @Override
    public void close() {
        if (host != null) {
            host.close();
        }
    }
}
