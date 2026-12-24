package ai.protomolt.proto.agenthost;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static ai.protomolt.proto.agenthost.DelegationDesk.FIRST;
import static org.assertj.core.api.Assertions.assertThat;

/** What a service manager sees of a coordinator host whose offers are refused, in a program of its own. */
class AgentHostExitStatusTest {

    private static final String TASK = "11111111-1111-4111-8111-111111111111";
    private static final String CLOSED = "the provider was closed";

    @TempDir
    private Path temporary;
    private DelegationDesk desk;
    private Path objective;
    private Path errors;

    @BeforeEach
    void start() throws Exception {
        desk = new DelegationDesk();
        desk.register(FIRST);
        objective = Files.writeString(temporary.resolve("objective.txt"), "Delegate the work and review it");
    }

    @AfterEach
    void stop() throws Exception {
        desk.close();
    }

    @Test
    void aRefusedBootstrapOfferEndsEveryStartWithAStatusAndTheReason() throws Exception {
        for (int start = 1; start <= 2; start++) {
            assertEndsWith(3, "--max-batch-failures", "1", "--bootstrap", objective.toString());
        }
        // Without the objective the model is told in a turn of the loop.
        assertEndsWith(3, "--max-batch-failures", "1");
        assertThat(desk.frames(TASK, "offer")).isEmpty();
    }

    /** It ends at once, with the limit and the pauses of a program that goes on. */
    @Test
    void aSingleAttemptThatLeavesANoticeIsNoSuccess() throws Exception {
        assertEndsWith(2, "--once", "--bootstrap", objective.toString());
        assertEndsWith(2, "--once", "--bootstrap", objective.toString());
        assertEndsWith(2, "--once");
        assertThat(desk.frames(TASK, "offer")).isEmpty();
    }

    /** From outside, a host that says nothing here looks like one that has nothing to do. */
    @Test
    void anEmptyFeedIsReportedAtOnceUntilTheOperatorSaysThatTheLossIsReal() throws Exception {
        AgentHostStateStore store = new AgentHostStateStore(temporary.resolve("state/host.json"));
        store.save(AgentHostState.initial("lead", AgentRole.COORDINATOR, "fixture-lead",
                        temporary.toAbsolutePath().normalize().toString())
                .withCursor(7, "the-frame-of-a-transcript-that-is-gone"));

        assertThat(exitStatus("--once")).isEqualTo(2);
        assertThat(Files.readString(errors)).contains("does not have event 7", "--reset-on-transcript-loss");
        Process host = start("--max-events", "64");
        try {
            await("does not have event 7");
            assertThat(host.isAlive()).isTrue();
        } finally {
            host.destroyForcibly().waitFor();
        }

        assertThat(exitStatus("--once", "--reset-on-transcript-loss")).isZero();
        assertThat(exitStatus("--once")).as("the host remembers it").isZero();
    }

    /** The provider can have a process and a session of its own. */
    @Test
    void aStopDuringThePauseOfTheBootstrapClosesTheProvider() throws Exception {
        Process host = start("--bootstrap", objective.toString());
        try {
            await("next one in 1 minutes");
            assertThat(Files.readString(errors)).doesNotContain(CLOSED);
            host.destroy();
            assertThat(host.waitFor(10, TimeUnit.SECONDS)).as("the host ends").isTrue();
        } finally {
            host.destroyForcibly();
        }
        assertThat(Files.readString(errors)).contains(CLOSED);
    }

    private void assertEndsWith(int status, String... more) throws IOException, InterruptedException {
        int ended = exitStatus(more);
        assertThat(Files.readString(errors)).contains("delegation-offer for task " + TASK, "invalid-input", CLOSED);
        assertThat(ended).isEqualTo(status);
    }

    private int exitStatus(String... more) throws IOException, InterruptedException {
        Process host = start(more);
        try {
            assertThat(host.waitFor(30, TimeUnit.SECONDS)).as("the host ends").isTrue();
        } finally {
            host.destroyForcibly();
        }
        return host.exitValue();
    }

    private void await(String line) throws IOException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!Files.readString(errors).contains(line)) {
            assertThat(System.nanoTime()).as("the host says '%s'", line).isLessThan(deadline);
            DelegationDesk.pause(Duration.ofMillis(50));
        }
    }

    private Process start(String... more) throws IOException {
        errors = temporary.resolve("errors.txt");
        List<String> command = new ArrayList<>(WorkerProviderRegistryAndCursorTest.fakeJavaCommand(
                RefusedMain.class, "--endpoint", desk.endpoint().toString(), "--role", "coordinator",
                "--identity", "lead", "--provider", "fixture-lead", "--workspace", temporary.toString(),
                "--state", temporary.resolve("state/host.json").toString(), "--poll-seconds", "1"));
        command.addAll(List.of(more));
        return new ProcessBuilder(command).redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(errors.toFile()).start();
    }

    /** The real program, with a model that makes the same mistake each time. */
    public static final class RefusedMain {

        public static void main(String[] args) {
            AskedModel model = new AskedModel();
            model.otherwise = List.of(RefusedOffer.CHECK_NAMED_TWICE.of(TASK, FIRST));
            model.closing = () -> System.err.println(CLOSED);
            AgentHostMain.start(args, WorkerProviderRegistry.empty().register(new WorkerProviderFactory() {
                @Override
                public String name() {
                    return "fixture-lead";
                }

                @Override
                public AgentProvider open(ProviderLaunchConfig config) {
                    return model;
                }
            }));
        }
    }
}
