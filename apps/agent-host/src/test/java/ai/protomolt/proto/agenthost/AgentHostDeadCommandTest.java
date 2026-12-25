package ai.protomolt.proto.agenthost;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static ai.protomolt.proto.agenthost.DelegationDesk.FIRST;
import static ai.protomolt.proto.agenthost.DelegationDesk.SECOND;
import static ai.protomolt.proto.agenthost.DelegationDesk.accept;
import static ai.protomolt.proto.agenthost.DelegationDesk.cancel;
import static ai.protomolt.proto.agenthost.DelegationDesk.candidate;
import static ai.protomolt.proto.agenthost.DelegationDesk.checkpoint;
import static ai.protomolt.proto.agenthost.DelegationDesk.message;
import static ai.protomolt.proto.agenthost.DelegationDesk.offer;
import static ai.protomolt.proto.agenthost.DelegationDesk.progress;
import static ai.protomolt.proto.agenthost.DelegationDesk.reject;
import static ai.protomolt.proto.agenthost.DelegationDesk.review;
import static ai.protomolt.proto.agenthost.DelegationDesk.revise;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * A saved command that can never go through must not stop the host. Every case saves one such
 * command together with one for another task, and changes the first task before they run.
 */
class AgentHostDeadCommandTest {

    private static final String TASK = "11111111-1111-4111-8111-111111111111";
    private static final String OTHER = "22222222-2222-4222-8222-222222222222";
    private static final String NOBODYS = "33333333-3333-4333-8333-333333333333";
    private static final String NEXT = "the next command";
    private static final Duration MORE_THAN_A_SECOND = Duration.ofMillis(1_200);

    @TempDir
    private Path temporary;
    private DelegationDesk desk;
    private SavedHost host;

    @BeforeEach
    void start() throws Exception {
        desk = new DelegationDesk();
        desk.register(FIRST);
        desk.register(SECOND);
        desk.lease(OTHER, FIRST);
    }

    @AfterEach
    void stop() throws Exception {
        if (host != null) {
            host.close();
        }
        desk.close();
    }

    private static final Consumer<DelegationDesk> OFFERED = desk -> desk.run(offer(TASK, FIRST));
    private static final Consumer<DelegationDesk> LEASED = desk -> desk.lease(TASK, FIRST);
    private static final Consumer<DelegationDesk> SUBMITTED =
            LEASED.andThen(desk -> desk.run(candidate(TASK, FIRST, 1, 1)));
    private static final Consumer<DelegationDesk> REVISED = SUBMITTED
            .andThen(desk -> desk.run(revise(TASK, 1, 1, "once more")));
    private static final Consumer<DelegationDesk> BRIEFLY_LEASED = desk -> {
        desk.run(offer(TASK, FIRST, 1));
        desk.run(accept(TASK, FIRST, 1));
    };

    private static final Consumer<DelegationDesk> NOTHING = desk -> { };
    private static final Consumer<DelegationDesk> CANCELLED = desk -> desk.cancel(TASK);
    private static final Consumer<DelegationDesk> MOVED = desk -> desk.moveTo(TASK, SECOND);
    private static final Consumer<DelegationDesk> ACCEPTED =
            desk -> desk.run(review(TASK, 1, 1, "good"));
    private static final Consumer<DelegationDesk> EXPIRED = desk -> desk.awaitFrame(TASK, "expired");

    /** Role, what was before, the saved command, what happened then, and the coordinator's code. */
    static Stream<Arguments> deadCommands() {
        AgentRole lead = AgentRole.COORDINATOR;
        AgentRole worker = AgentRole.WORKER;
        String moved = "task-moved-on";
        String elsewhere = "task-not-assigned";
        return Stream.of(
                // The table of issue 1425.
                of("review, cancelled", lead, SUBMITTED, review(TASK, 1, 1, "good"), CANCELLED, moved),
                of("review, moved", lead, SUBMITTED, review(TASK, 1, 1, "good"), MOVED, moved),
                of("review, accepted by another", lead, SUBMITTED, review(TASK, 1, 1, "good"), ACCEPTED, moved),
                of("cancel, cancelled by another", lead, LEASED, cancel(TASK, "stop"), CANCELLED, moved),
                of("cancel, accepted", lead, SUBMITTED, cancel(TASK, "stop"), ACCEPTED, moved),
                of("offer, offered by another", lead, NOTHING, offer(TASK, SECOND), OFFERED, moved),
                of("accept, cancelled", worker, OFFERED, accept(TASK, FIRST, 1), CANCELLED, moved),
                of("accept, moved", worker, OFFERED, accept(TASK, FIRST, 1), MOVED, elsewhere),
                of("reject, cancelled", worker, OFFERED, reject(TASK, FIRST, 1), CANCELLED, moved),
                of("progress, cancelled", worker, LEASED, progress(TASK, FIRST, 1, "half"), CANCELLED, moved),
                of("progress, moved", worker, LEASED, progress(TASK, FIRST, 1, "half"), MOVED, elsewhere),
                of("checkpoint, moved", worker, LEASED, checkpoint(TASK, FIRST, 1, "half"), MOVED, elsewhere),
                of("candidate, cancelled", worker, LEASED, candidate(TASK, FIRST, 1, 1), CANCELLED, moved),
                of("candidate, moved", worker, LEASED, candidate(TASK, FIRST, 1, 1), MOVED, elsewhere),
                of("message, moved", worker, LEASED, message(TASK, FIRST, "coordinator", "hm"), MOVED, elsewhere),
                // Its comment.
                of("checkpoint, cancelled", worker, LEASED, checkpoint(TASK, FIRST, 1, "half"), CANCELLED, moved),
                of("reject, moved", worker, OFFERED, reject(TASK, FIRST, 1), MOVED, elsewhere),
                of("keyed message, moved", worker, LEASED,
                        keyed(message(TASK, FIRST, "coordinator", "hm")), MOVED, elsewhere),
                of("accept, offer ran out", worker, desk -> desk.run(offer(TASK, FIRST, 1)),
                        accept(TASK, FIRST, 1), desk -> DelegationDesk.pause(MORE_THAN_A_SECOND), moved),
                of("progress, offer ran out", worker, desk -> desk.run(offer(TASK, FIRST, 1)),
                        progress(TASK, FIRST, 1, "half"),
                        desk -> DelegationDesk.pause(MORE_THAN_A_SECOND), moved),
                of("reject, lease ran out", worker, BRIEFLY_LEASED, reject(TASK, FIRST, 1), EXPIRED, moved),
                of("progress, lease ran out", worker, BRIEFLY_LEASED,
                        progress(TASK, FIRST, 1, "half"), EXPIRED, moved),
                of("checkpoint, lease ran out", worker, BRIEFLY_LEASED,
                        checkpoint(TASK, FIRST, 1, "half"), EXPIRED, moved),
                of("candidate, lease ran out", worker, BRIEFLY_LEASED,
                        candidate(TASK, FIRST, 1, 1), EXPIRED, moved),
                of("message about an unknown task", lead, NOTHING,
                        message(NOBODYS, "coordinator", FIRST, "go"), NOTHING, "delegation-not-recorded"),
                of("message to a worker that never came", lead, LEASED,
                        message(TASK, "coordinator", "nobody", "go"), NOTHING, elsewhere),
                // An earlier try went through, but the host stopped before it noted that.
                of("accept, accepted before", worker, LEASED, accept(TASK, FIRST, 1), NOTHING, moved),
                of("candidate, submitted before", worker, SUBMITTED, candidate(TASK, FIRST, 1, 1), NOTHING, moved),
                of("review, revision requested before", lead, REVISED,
                        revise(TASK, 1, 1, "once more"), NOTHING, moved),
                of("offer, accepted before", lead, SUBMITTED, offer(TASK, FIRST), ACCEPTED, moved),
                // What the model made up.
                of("review of a revision that was never submitted", lead, SUBMITTED,
                        review(TASK, 1, 2, "good"), NOTHING, moved),
                of("review of an unknown task", lead, NOTHING, review(NOBODYS, 1, 1, "good"),
                        NOTHING, "delegation-not-recorded"),
                of("progress on an attempt that never was", worker, LEASED,
                        progress(TASK, FIRST, 7, "half"), NOTHING, moved),
                of("offer from an unknown checkpoint", lead, LEASED,
                        resuming(offer(TASK, SECOND)), CANCELLED, "delegation-not-recorded"),
                // Contents that pass the request's rules and not the frame's.
                of("cancel without a reason", lead, LEASED, cancel(TASK, "  "), NOTHING, "invalid-input"),
                of("review without a verdict", lead, SUBMITTED, review(TASK, 1, 1, "  "), NOTHING, "invalid-input"),
                of("progress without a text", worker, LEASED, progress(TASK, FIRST, 1, "  "), NOTHING, "invalid-input"));
    }

    @ParameterizedTest
    @MethodSource("deadCommands")
    void theHostGivesTheCommandUpOnceTellsTheModelAndGoesOn(AgentRole role,
            Consumer<DelegationDesk> before, AgentTurn.Command dead, Consumer<DelegationDesk> change,
            String code) throws Exception {
        before.accept(desk);
        AgentTurn.Command next = role == AgentRole.WORKER ? progress(OTHER, FIRST, 1, NEXT)
                : message(OTHER, "coordinator", FIRST, NEXT);
        host = new SavedHost(temporary, role).with(desk, dead, next).start(desk.endpoint());
        long streams = desk.registrations(FIRST);
        change.accept(desk);
        String task = dead.arguments().path("taskId").asText();

        HostReports.during(reported -> {
            assertThat(host.poll()).isTrue();
            assertThat(host.state().pending()).isNull();
            assertThat(reported.get().lines().filter(line -> line.contains("given up")))
                    .singleElement().asString().contains(dead.tool(), task, code);
        });
        assertThat(nextCommands(role)).isEqualTo(1);
        assertThat(desk.registrations(FIRST)).as("streams of the worker").isEqualTo(streams);

        anEventForTheHost(role);
        host.pollUntilIdle();
        assertThat(host.model.told()).singleElement().satisfies(given -> {
            assertThat(given.path("tool").asText()).isEqualTo(dead.tool());
            assertThat(given.path("arguments")).isEqualTo(dead.arguments());
            assertThat(given.path("code").asText()).isEqualTo(code);
            assertThat(given.path("reason").asText()).isNotBlank();
        });
        assertThat(nextCommands(role)).isEqualTo(1);
    }

    private static Arguments of(String name, AgentRole role, Consumer<DelegationDesk> before,
                                AgentTurn.Command dead, Consumer<DelegationDesk> change, String code) {
        return arguments(named(role.name().toLowerCase(java.util.Locale.ROOT) + ": " + name, role),
                before, dead, change, code);
    }

    private static AgentTurn.Command keyed(AgentTurn.Command command) {
        AgentTurn.Command keyed = new AgentTurn.Command(command.tool(), command.arguments());
        keyed.arguments().put("idempotencyKey", "note-1");
        return keyed;
    }

    private static AgentTurn.Command resuming(AgentTurn.Command offer) {
        AgentTurn.Command resuming = new AgentTurn.Command(offer.tool(), offer.arguments());
        resuming.arguments().putObject("resumeFrom")
                .put("attempt", 1).put("checkpointSeq", 1).put("resumeToken", "made-up");
        return resuming;
    }

    private long nextCommands(AgentRole role) {
        return desk.frames(OTHER, role == AgentRole.WORKER ? "progress" : "taskMessage").stream()
                .filter(frame -> NEXT.equals(frame.path("message").asText())
                        || NEXT.equals(frame.path("text").asText())).count();
    }

    private void anEventForTheHost(AgentRole role) {
        desk.run(role == AgentRole.WORKER ? message(OTHER, "coordinator", FIRST, "news")
                : message(OTHER, FIRST, "coordinator", "news"));
    }
}
