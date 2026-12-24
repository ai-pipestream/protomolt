package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

import static ai.protomolt.proto.agenthost.DelegationDesk.FIRST;
import static ai.protomolt.proto.agenthost.DelegationDesk.SECOND;
import static ai.protomolt.proto.agenthost.DelegationDesk.accept;
import static ai.protomolt.proto.agenthost.DelegationDesk.cancel;
import static ai.protomolt.proto.agenthost.DelegationDesk.candidate;
import static ai.protomolt.proto.agenthost.DelegationDesk.message;
import static ai.protomolt.proto.agenthost.DelegationDesk.offer;
import static ai.protomolt.proto.agenthost.DelegationDesk.progress;
import static ai.protomolt.proto.agenthost.DelegationDesk.review;
import static ai.protomolt.proto.agenthost.DelegationDesk.revise;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What happens around a saved command that was given up: which commands wait instead, who learns of
 * it, and what an outage, a restart, a lost transcript, or a second host changes.
 */
class AgentHostUndeliveredCommandTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String TASK = "11111111-1111-4111-8111-111111111111";
    private static final String OTHER = "22222222-2222-4222-8222-222222222222";

    @TempDir
    private Path temporary;
    private DelegationDesk desk;
    private LossyLink link;
    private SavedHost worker;
    private SavedHost lead;

    @BeforeEach
    void start() throws Exception {
        desk = new DelegationDesk();
        link = new LossyLink(desk.endpoint());
        desk.register(FIRST);
        desk.register(SECOND);
        desk.lease(OTHER, FIRST);
        worker = new SavedHost(temporary.resolve("worker"), AgentRole.WORKER);
        lead = new SavedHost(temporary.resolve("lead"), AgentRole.COORDINATOR);
    }

    @AfterEach
    void stop() throws Exception {
        worker.close();
        lead.close();
        link.close();
        desk.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"delegation-rejected", "worker-stream-failed", "delegation-unavailable",
            "unknown-worker", "permission-denied", "resource-exhausted", "internal-error",
            "a-code-of-a-later-version", ""})
    void aCommandWaitsForEveryStateThatCanPass(String code) {
        desk.lease(TASK, FIRST);
        worker.with(desk, progress(TASK, FIRST, 1, "first"), progress(OTHER, FIRST, 1, "second"))
                .start(link.endpoint());
        link.failTool("\"first\"", code, 3);

        for (int time = 1; time <= 3; time++) {
            assertThatThrownBy(worker::poll).isInstanceOf(AgentHostException.class);
            assertThat(progressOf(OTHER)).isEmpty();
            worker.start(link.endpoint());
        }
        worker.pollUntilIdle();
        assertThat(progressOf(TASK)).containsExactly("first");
        assertThat(progressOf(OTHER)).containsExactly("second");
        assertThat(worker.state().undelivered()).isEmpty();
    }

    /** What the worker's own candidate leads to decides about the progress behind it. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void progressBehindTheOwnCandidateWaitsForTheReview(boolean revise) {
        desk.lease(TASK, FIRST);
        worker.with(desk, candidate(TASK, FIRST, 1, 1), progress(TASK, FIRST, 1, "still at it"))
                .start(desk.endpoint());

        for (int time = 1; time <= 2; time++) {
            assertThatThrownBy(worker::poll).isInstanceOf(AgentHostException.class);
            assertThat(worker.state().pending().nextCommand()).isEqualTo(1);
        }
        desk.run(revise ? revise(TASK, 1, 1, "once more") : review(TASK, 1, 1, "good"));
        assertThat(worker.poll()).isTrue();
        assertThat(progressOf(TASK)).hasSize(revise ? 1 : 0);
        assertThat(codes(worker)).isEqualTo(revise ? List.of() : List.of("task-moved-on"));
    }

    @Test
    void anOutageInTheMiddleOnlyDelaysIt() {
        lead.with(desk, cancel(TASK, "stop"), cancel(OTHER, "stop")).start(link.endpoint());
        desk.run(offer(TASK, FIRST));
        desk.cancel(TASK);
        link.lose("delegation-cancel", 503, 1);
        assertThatThrownBy(lead::poll).isInstanceOf(AgentHostException.class);
        // The coordinator's answer comes through, and then it cannot be asked for its transcript.
        link.lose("delegation-watch");
        assertThatThrownBy(lead::poll).isInstanceOf(AgentHostException.class);
        assertThat(lead.state().pending().nextCommand()).isZero();
        assertThat(lead.state().undelivered()).isEmpty();
        assertThat(desk.frames(OTHER, "cancellation")).isEmpty();

        link.restore();
        assertThat(lead.poll()).isTrue();
        assertThat(codes(lead)).containsExactly("task-moved-on");
        assertThat(desk.frames(TASK, "cancellation")).hasSize(1);
        assertThat(desk.frames(OTHER, "cancellation")).hasSize(1);
    }

    @Test
    void aRestartBeforeTheRecordGivesTheCommandUpAgainAndKeepsOneCopy() throws Exception {
        desk.lease(TASK, FIRST);
        worker.with(desk, candidate(TASK, FIRST, 1, 1), progress(OTHER, FIRST, 1, "next"))
                .start(desk.endpoint());
        desk.cancel(TASK);
        // The host cannot write its state any more, as if it stopped right there.
        Path blocked = Files.createDirectory(worker.file.resolveSibling("host.json.tmp"));
        assertThatThrownBy(worker::poll).hasMessageContaining("could not persist agent state");
        assertThat(progressOf(OTHER)).isEmpty();
        Files.delete(blocked);
        // The second answer differs from the first.
        desk.run(offer(TASK, SECOND));

        worker.start(desk.endpoint());
        assertThat(worker.state().pending().nextCommand()).isZero();
        assertThat(worker.poll()).isTrue();
        assertThat(codes(worker)).containsExactly("task-not-assigned");
        assertThat(progressOf(OTHER)).containsExactly("next");
        assertThat(kept(worker)).singleElement().satisfies(file -> {
            assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(file))).isEqualTo("rw-------");
            JsonNode copy = MAPPER.readTree(file.toFile());
            assertThat(copy.path("tool").asText()).isEqualTo("delegation-candidate");
            assertThat(copy.path("arguments")).isEqualTo(candidate(TASK, FIRST, 1, 1).arguments());
            assertThat(copy.path("code").asText()).isEqualTo("task-not-assigned");
            assertThat(copy.path("reason").asText()).contains(SECOND);
            assertThat(worker.state().undelivered().getFirst().file()).isEqualTo(file.toString());
        });
    }

    /** The second time it is an answer to other events, and the coordinator can say something else. */
    @Test
    void aCommandThatIsGivenUpTwiceIsKeptTwice() {
        lead.with(desk, cancel(TASK, "stop")).start(desk.endpoint());
        assertThat(lead.poll()).isTrue();
        desk.lease(TASK, FIRST);
        desk.cancel(TASK);
        lead.with(desk, cancel(TASK, "stop")).start(desk.endpoint());
        assertThat(lead.poll()).isTrue();
        assertThat(codes(lead)).containsExactly("delegation-not-recorded", "task-moved-on");
        assertThat(kept(lead)).hasSize(2).extracting(file -> MAPPER.readTree(file.toFile()).path("code").asText())
                .containsExactlyInAnyOrder("delegation-not-recorded", "task-moved-on");
    }

    /** In full it would not fit into the prompt either, and the host would stand still again. */
    @Test
    void aCommandThatIsGivenUpForItsSizeDoesNotFillThePrompt() {
        String much = "words ".repeat(100_000);
        lead.with(desk, message(OTHER, "coordinator", FIRST, much)).start(desk.endpoint());
        HostReports.during(reported -> {
            assertThat(lead.poll()).isTrue();
            assertThat(kept(lead)).singleElement().satisfies(file -> {
                assertThat(reported.get()).contains(file.toString());
                assertThat(MAPPER.readTree(file.toFile()).at("/arguments/text").asText()).isEqualTo(much);
            });
        });
        desk.run(message(OTHER, FIRST, "coordinator", "news"));
        lead.pollUntilIdle();
        assertThat(lead.model.told()).singleElement().satisfies(told -> {
            assertThat(told.at("/arguments/taskId").asText()).isEqualTo(OTHER);
            assertThat(told.at("/arguments/leftOut").asText()).contains("600");
            assertThat(told.path("code").asText()).isEqualTo("invalid-input");
        });
        assertThat(lead.model.prompts).last().asString().hasSizeLessThan(20_000);
    }

    /** The notice waits for an answer that the host can use, also across a restart. */
    @Test
    void theModelIsToldUntilItHasAnswered() {
        lead.with(desk, cancel(TASK, "stop")).start(desk.endpoint());
        desk.run(offer(TASK, FIRST));
        desk.cancel(TASK);
        assertThat(lead.poll()).isTrue();
        lead.start(desk.endpoint());
        desk.run(message(OTHER, FIRST, "coordinator", "news"));

        lead.model.unreadable = 2;
        assertThatThrownBy(lead::pollUntilIdle).isInstanceOf(ModelReplyException.class);
        assertThat(lead.model.told()).hasSize(2);
        lead.start(desk.endpoint());
        lead.pollUntilIdle();
        assertThat(lead.model.told()).hasSize(3);
        assertThat(lead.model.prompts).last().asString()
                .contains("undeliveredCommands are commands of an earlier turn");

        desk.run(message(OTHER, FIRST, "coordinator", "more news"));
        lead.pollUntilIdle();
        assertThat(lead.model.told()).hasSize(3);
        assertThat(lead.model.prompts).last().asString().doesNotContain("undeliveredCommands");
        assertThat(lead.state().undelivered()).isEmpty();
    }

    /** The model that runs a turn for one task must not get to see the work on another. */
    @Test
    void aTurnForOneTaskIsToldOfThatTaskOnly() {
        worker.model.taskScoped = true;
        worker.with(desk, progress(TASK, FIRST, 1, "half")).start(desk.endpoint());
        desk.run(offer(TASK, FIRST));
        desk.cancel(TASK);
        assertThat(worker.poll()).isTrue();

        desk.run(message(OTHER, "coordinator", FIRST, "news"));
        worker.pollUntilIdle();
        assertThat(worker.model.packets).isNotEmpty();
        assertThat(worker.model.told()).isEmpty();

        desk.run(offer(TASK, FIRST));
        worker.model.answer = List.of(accept(TASK, FIRST, 2));
        worker.pollUntilIdle();
        assertThat(worker.model.told()).singleElement().satisfies(told ->
                assertThat(told.path("arguments")).isEqualTo(progress(TASK, FIRST, 1, "half").arguments()));
        assertThat(worker.state().undelivered()).isEmpty();
    }

    /** Its answer never came, so the next turn for the task is told again. */
    @Test
    void aTurnThatTheCoordinatorEndsDoesNotCountAsTold() {
        worker.model.taskScoped = true;
        worker.with(desk, progress(TASK, FIRST, 1, "half")).start(desk.endpoint());
        desk.run(offer(TASK, FIRST));
        desk.cancel(TASK);
        assertThat(worker.poll()).isTrue();

        desk.run(offer(TASK, FIRST));
        worker.model.meanwhile = () -> {
            desk.cancel(TASK);
            worker.model.awaitCancelledTurn();
        };
        assertThat(worker.poll()).isTrue();
        assertThat(worker.model.told()).hasSize(1);
        assertThat(codes(worker)).containsExactly("task-moved-on");
        worker.pollUntilIdle();
        desk.run(offer(TASK, FIRST));
        worker.model.answer = List.of(accept(TASK, FIRST, 3));
        worker.pollUntilIdle();
        assertThat(worker.model.told()).hasSize(2);
        assertThat(worker.state().undelivered()).isEmpty();
    }

    private enum Other { EMPTY, ANOTHER_ONE }

    /** It knows nothing of the candidate, but the coordinator that does can come back. */
    @ParameterizedTest
    @EnumSource(Other.class)
    void aCoordinatorWithoutTheTranscriptCannotEndACommand(Other other) throws Exception {
        desk.lease(TASK, FIRST);
        desk.run(candidate(TASK, FIRST, 1, 1));
        lead.with(desk, review(TASK, 1, 1, "good"), message(OTHER, "coordinator", FIRST, "next"));
        try (DelegationDesk second = new DelegationDesk()) {
            if (other == Other.ANOTHER_ONE) {
                second.register(FIRST);
                second.lease(OTHER, FIRST);
                while (second.end() <= desk.end()) {
                    second.run(progress(OTHER, FIRST, 1, "at work"));
                }
            }
            lead.start(second.endpoint());
            assertThatThrownBy(lead::poll).hasMessageContaining("unknown task")
                    .hasMessageContaining("--reset-on-transcript-loss");
            lead.start(desk.endpoint());
            assertThat(lead.poll()).isTrue();
            assertThat(lead.state().undelivered()).isEmpty();
            assertThat(desk.frames(TASK, "accepted")).hasSize(1);
        }
    }

    @Test
    void anOperatorCanSayThatTheTranscriptIsLost() throws Exception {
        desk.lease(TASK, FIRST);
        desk.run(candidate(TASK, FIRST, 1, 1));
        lead.with(desk, review(TASK, 1, 1, "good"));
        try (DelegationDesk second = new DelegationDesk()) {
            lead.start(second.endpoint(), true);
            assertThat(lead.poll()).isTrue();
            assertThat(codes(lead)).containsExactly("delegation-not-recorded");
        }
    }

    /** Another coordinator on the same transcript has registered the worker, and this one reads that late. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aCoordinatorThatOnlyListsTheWorkerLateHasNotLostTheTranscript(boolean resetOnTranscriptLoss) {
        worker.with(desk, progress(OTHER, FIRST, 1, "at work")).start(link.endpoint(), resetOnTranscriptLoss);
        long cursor = worker.state().cursor();
        link.answerTool("delegation-worker-list", "{\"workers\":[]}", 1);
        assertThat(worker.poll()).isTrue();
        assertThat(progressOf(OTHER)).containsExactly("at work");
        assertThat(worker.state().cursor()).isEqualTo(cursor);
    }

    /** Two coordinator hosts judge the same candidate, or offer the same task, at the same time. */
    @ParameterizedTest
    @ValueSource(strings = {"accepted", "offer"})
    void ofTwoHostsOneWinsAndTheOtherGoesOn(String frame) throws Exception {
        if ("accepted".equals(frame)) {
            desk.lease(TASK, FIRST);
            desk.run(candidate(TASK, FIRST, 1, 1));
        }
        try (SavedHost second = new SavedHost(temporary.resolve("second"), AgentRole.COORDINATOR);
             var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            CyclicBarrier together = new CyclicBarrier(2);
            List<Future<Boolean>> polls = Stream.of(lead, second).map(host -> {
                boolean first = host == lead;
                host.with(desk, "offer".equals(frame) ? offer(TASK, first ? FIRST : SECOND)
                                : review(TASK, 1, 1, first ? "good" : "fine"),
                        message(OTHER, "coordinator", FIRST, first ? "from the first" : "from the second"))
                        .start(desk.endpoint());
                Callable<Boolean> poll = () -> {
                    together.await();
                    return host.poll();
                };
                return threads.submit(poll);
            }).toList();
            for (Future<Boolean> poll : polls) {
                assertThat(poll.get()).isTrue();
            }
            assertThat(desk.frames(TASK, frame)).hasSize(1);
            assertThat(Stream.concat(codes(lead).stream(), codes(second).stream()))
                    .containsExactly("task-moved-on");
            assertThat(desk.frames(OTHER, "taskMessage")).extracting(sent -> sent.path("text").asText())
                    .containsExactlyInAnyOrder("from the first", "from the second");
        }
    }

    /** The accept went through before, but the host did not note it. */
    @Test
    void theCommandsBehindItRunInTheirOrder() {
        desk.lease(TASK, FIRST);
        worker.with(desk, accept(TASK, FIRST, 1), progress(TASK, FIRST, 1, "one"),
                progress(TASK, FIRST, 1, "two"), candidate(TASK, FIRST, 1, 1)).start(desk.endpoint());

        assertThat(worker.poll()).isTrue();
        assertThat(codes(worker)).containsExactly("task-moved-on");
        assertThat(progressOf(TASK)).containsExactly("one", "two");
        assertThat(desk.frames(TASK, "completion")).hasSize(1);
        assertThat(kept(worker)).hasSize(1);
    }

    /** Somebody else has cancelled the attempt already, and the new offer is still wanted. */
    @Test
    void anOfferBehindALateCancellationGoesThrough() {
        desk.lease(TASK, FIRST);
        lead.with(desk, cancel(TASK, "stop"), offer(TASK, SECOND)).start(desk.endpoint());
        desk.cancel(TASK);

        assertThat(lead.poll()).isTrue();
        assertThat(codes(lead)).containsExactly("task-moved-on");
        assertThat(desk.frames(TASK, "offer")).hasSize(2);
    }

    @Test
    void aCommandThatIsGivenUpCostsOneCallAndNoStream() {
        desk.lease(TASK, FIRST);
        worker.with(desk, progress(TASK, FIRST, 1, "half")).start(link.endpoint());
        desk.cancel(TASK);
        worker.pollUntilIdle();
        assertThat(link.calls("delegation-progress")).isEqualTo(1);
        assertThat(link.calls("delegation-worker-register")).isZero();
    }

    private static List<String> codes(SavedHost host) {
        return host.state().undelivered().stream().map(UndeliveredCommand::code).toList();
    }

    private List<String> progressOf(String task) {
        return desk.frames(task, "progress").stream().map(frame -> frame.path("message").asText()).toList();
    }

    private static List<Path> kept(SavedHost host) {
        try (Stream<Path> files = Files.list(host.file.resolveSibling("host.json.undelivered"))) {
            return files.toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
