package ai.protomolt.proto.agenthost;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Refusals, replays and retries of a leased turn's frames, driven through the host's poll. */
class AgentHostTurnRetryIT {

    private static final String WORKER = "retry-worker";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Long enough for two polls on a slow machine; the re-offer test waits until it has run out. */
    private static final int REOFFER_LEASE_SECONDS = 20;

    private static final String TOKEN = "operator-token";
    private static final String WORKER_TOKEN = "worker-token";
    /** Enough for a registration and an ordinary frame. */
    private static final int PAYLOAD_CAP = 800;

    private static final String CHECKPOINT_FIRST = "\"resumeToken\":\"first\"";
    private static final String NOTE_WORKING = "\"message\":\"working\"";

    @TempDir
    Path dir;

    /** Between the host and the coordinator, while a scenario runs. */
    private LossyLink link;

    @Test
    void aRefusedCheckpointFailsThePollAndOnlyCommittedEvidenceIsLeft() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            long before = host.state().cursor();
            provider.turn = context -> {
                checkpoint(context, 1, "committed");
                checkpoint(context, 2, "");
            };
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("was not recorded");
            assertThat(host.state().cursor()).isEqualTo(before);
            assertThat(host.state().pending()).isNull();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:committed");
        });
    }

    @Test
    void replayingAFailedTurnWithTheSameFramesRecordsThemOnce() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            Consumer<AgentProvider.TurnContext> frames = context -> {
                progress(context, 1, "working");
                checkpoint(context, 1, "same");
            };
            provider.turn = failingAfter(frames);
            assertThatThrownBy(host::pollOnce).hasMessageContaining("provider went away");
            provider.turn = frames;
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("progress:working", "checkpoint:same");
        });
    }

    @Test
    void aRetriedTurnIsANewExecutionWhoseFirstCheckpointMayDiffer() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = failingAfter(context -> checkpoint(context, 1, "first-call"));
            assertThatThrownBy(host::pollOnce).hasMessageContaining("provider went away");
            provider.turn = context -> checkpoint(context, 1, "second-call");
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first-call", "checkpoint:second-call");
        });
    }

    @Test
    void aRetryThatRepeatsALaterCheckpointAfterADifferentFirstOneStillRecordsIt() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = failingAfter(context -> {
                checkpoint(context, 1, "first-call");
                checkpoint(context, 2, "shared");
            });
            assertThatThrownBy(host::pollOnce).hasMessageContaining("provider went away");
            provider.turn = context -> {
                checkpoint(context, 1, "second-call");
                checkpoint(context, 2, "shared");
            };
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first-call", "checkpoint:shared",
                    "checkpoint:second-call", "checkpoint:shared");
        });
    }

    @Test
    void theInitialAndTheRepairCallOfOneTurnEachRecordTheSameCheckpoint() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            boolean[] called = {false};
            provider.turn = context -> {
                checkpoint(context, 1, "same");
                if (!called[0]) {
                    called[0] = true;
                    throw new AgentHostException("provider went away");
                }
            };
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:same", "checkpoint:same");
        });
    }

    @Test
    void twoTurnsOnOneLeaseEachRecordTheSameCheckpoint() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> checkpoint(context, 1, "same");
            assertThat(host.pollOnce()).isTrue();
            note(coord, taskId, "and again");
            provider.cursor = end(coord);
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:same", "checkpoint:same");
        });
    }

    @Test
    void theRetryAfterALostCheckpointRecordsBothInOrderAndAReofferResumesFromTheSecond() throws Exception {
        withLeasedTurn(REOFFER_LEASE_SECONDS, (host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "second");
            };
            link.lose(CHECKPOINT_FIRST);
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("was not recorded")
                    .hasMessageContaining("HTTP 503");
            assertThat(frames(coord, taskId)).isEmpty();
            link.restore();
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
            assertThat(resumeTokenOfTheReoffer(coord, taskId)).isEqualTo("second");
        });
    }

    @Test
    void noLaterCheckpointIsRecordedBeforeTheRetryOfALostOne() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            int[] prompts = {0};
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                progress(context, 1, "working");
                checkpoint(context, 2, "later");
                if (prompts[0]++ % 2 == 0) {
                    throw new AgentHostException("provider went away");
                }
            };
            link.lose(CHECKPOINT_FIRST);
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("was not recorded");
            assertThat(frames(coord, taskId)).doesNotContain("checkpoint:first", "checkpoint:later");
            link.restore();
            // The initial call and the repair call of the retry each stream every frame.
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).filteredOn(frame -> frame.startsWith("checkpoint:"))
                    .containsExactly("checkpoint:first", "checkpoint:later", "checkpoint:first", "checkpoint:later");
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"checkpoint:first", "progress:working"})
    void aTurnThatLosesOneRequestAndOutlivesItsLeaseIsOfferedAgainFromItsLastCheckpoint(String first)
            throws Exception {
        withLeasedTurn(REOFFER_LEASE_SECONDS, (host, provider, coord, taskId) -> {
            boolean note = first.startsWith("progress:");
            provider.turn = context -> {
                if (note) {
                    progress(context, 1, "working");
                } else {
                    checkpoint(context, 1, "first");
                }
                checkpoint(context, 2, "half-done");
                checkpoint(context, 3, "almost-done");
                await("the lease has run out", REOFFER_LEASE_SECONDS + 60,
                        () -> expired(coord, taskId));
            };
            link.lose(note ? NOTE_WORKING : CHECKPOINT_FIRST, 503, 1);
            assertThat(host.pollOnce()).isTrue();
            // A lost note does not hold the checkpoints back, so its place among them is open.
            assertThat(frames(coord, taskId))
                    .containsExactlyInAnyOrder(first, "checkpoint:half-done", "checkpoint:almost-done")
                    .containsSubsequence("checkpoint:half-done", "checkpoint:almost-done");
            if (!note) {
                assertThat(frames(coord, taskId)).startsWith(first);
            }
            assertThat(resumeTokenOfTheReoffer(coord, taskId)).isEqualTo("almost-done");
        });
    }

    @ParameterizedTest
    @CsvSource({"503,4", "404,1", "403,1", "401,3", "500,2", "400,1", "422,1"})
    void aCheckpointIsSentAgainInItsPlaceUntilTheOutageIsOver(int status, int times) throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            List<String> expected = List.of("checkpoint:first", "progress:working", "checkpoint:second");
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                progress(context, 1, "working");
                checkpoint(context, 2, "second");
                awaitRecorded(coord, taskId, expected);
            };
            link.lose(CHECKPOINT_FIRST, status, times);
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).isEqualTo(expected);
            assertThat(link.lost()).isEqualTo(times);
        });
    }

    /** The server closes the old session, and then also the one that was opened for the checkpoint. */
    @ParameterizedTest
    @ValueSource(ints = {-32600, -32602})
    void aCheckpointIsSentAgainWhenItsNewSessionIsClosedToo(int code) throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "second");
                awaitRecorded(coord, taskId, List.of("checkpoint:second"));
            };
            link.lose(CHECKPOINT_FIRST, 404, 1);
            link.failRequest(CHECKPOINT_FIRST, code, 1);
            assertThat(host.pollOnce()).isTrue();
            assertThat(link.lost()).isEqualTo(2);
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
        });
    }

    /** A permission can come back while the server runs, and a fault of the server can pass. */
    @ParameterizedTest
    @ValueSource(strings = {"permission-denied", "unknown-action", "internal-error", "invalid-response"})
    void aRefusalThatIsNotAboutTheCheckpointIsWaitedFor(String code) throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                progress(context, 1, "working");
                checkpoint(context, 2, "second");
            };
            link.failTool(CHECKPOINT_FIRST, code, 1);
            assertThat(host.pollOnce()).isTrue();
            assertThat(link.lost()).isEqualTo(1);
            assertThat(frames(coord, taskId))
                    .containsExactly("checkpoint:first", "progress:working", "checkpoint:second");
        });
    }

    @Test
    void aCheckpointIsSentAgainWhileTheCoordinatorCannotReachItsTranscript() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "second");
                awaitRecorded(coord, taskId, List.of("checkpoint:first", "checkpoint:second"));
            };
            long listed = link.calls("delegation-worker-list");
            link.failTool(CHECKPOINT_FIRST, "delegation-unavailable", 3);
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
            assertThat(link.lost()).isEqualTo(3);
            // Only the poll before the turn looked at the worker list; the stream is not in doubt.
            assertThat(link.calls("delegation-worker-list")).isEqualTo(listed + 1);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"429", "resource-exhausted"})
    void aCheckpointIsSentAgainAfterAUsedUpLimit(String answer) throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            List<String> checkpoints = List.of("checkpoint:first", "checkpoint:second");
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                progress(context, 1, "working");
                checkpoint(context, 2, "second");
                awaitRecorded(coord, taskId, checkpoints);
            };
            if ("429".equals(answer)) {
                link.lose(CHECKPOINT_FIRST, 429, 2);
            } else {
                link.failTool(CHECKPOINT_FIRST, answer, 2);
            }
            assertThat(host.pollOnce()).isTrue();
            assertThat(link.lost()).isEqualTo(2);
            assertThat(frames(coord, taskId)).containsOnlyOnce("progress:working")
                    .filteredOn(frame -> frame.startsWith("checkpoint:")).isEqualTo(checkpoints);
        });
    }

    /**
     * The sidecar streams more than the budget admits. When the budget is renewed, a checkpoint
     * reaches the coordinator before the notes that have waited longer, and none of them is lost.
     */
    @Test
    void whileTheRequestBudgetIsShortTheCheckpointsGoFirstAndNothingIsLost() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            List<String> notes = IntStream.rangeClosed(1, 40).mapToObj(i -> "note-" + i).toList();
            provider.turn = context -> {
                link.budget(20, Duration.ofSeconds(8));
                checkpoint(context, 1, "early");
                for (String note : notes) {
                    progress(context, 1, note);
                }
                checkpoint(context, 2, "middle");
                await("the budget is used up", 60, () -> link.lost() > 0);
                awaitRecorded(coord, taskId, List.of("checkpoint:middle"));
                checkpoint(context, 3, "late");
                awaitRecorded(coord, taskId, List.of("checkpoint:late"));
                assertThat(frames(coord, taskId)).doesNotContain("progress:note-40");
                link.restore();
            };
            assertThat(host.pollOnce()).isTrue();
            List<String> recorded = frames(coord, taskId);
            assertThat(recorded).filteredOn(frame -> frame.startsWith("checkpoint:"))
                    .containsExactly("checkpoint:early", "checkpoint:middle", "checkpoint:late");
            assertThat(recorded).filteredOn(frame -> frame.startsWith("progress:"))
                    .containsExactlyElementsOf(notes.stream().map(note -> "progress:" + note).toList());
        });
    }

    @Test
    void aReadThatMeetsAUsedUpBudgetIsNotSentAgainAtOnce() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> { };
            long listed = link.calls("delegation-worker-list");
            long opened = link.sent("\"initialize\"");
            link.failTool("\"delegation-worker-list\"", "resource-exhausted", 1);
            assertThatThrownBy(host::pollOnce).isInstanceOf(ThrottledException.class);
            assertThat(link.calls("delegation-worker-list")).isEqualTo(listed + 1);
            assertThat(link.sent("\"initialize\"")).isEqualTo(opened);
            assertThat(host.pollOnce()).isTrue();
        });
    }

    /** The coordinator was away while the turn ran, and no longer knows the session when it is back. */
    @Test
    void aSessionThatIsGoneWhenTheTurnEndsCostsATryAndNoCheckpoint() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> HostReports.during(reported -> {
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "second");
                await("the first try is over", 60, () -> reported.get().contains("did not get through"));
            });
            link.lose(CHECKPOINT_FIRST, 503, 1);
            link.lose(CHECKPOINT_FIRST, 404, 1);
            assertThat(host.pollOnce()).isTrue();
            assertThat(link.lost()).isEqualTo(2);
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
        });
    }

    /** The same, but the turn ends before the coordinator's failure has arrived. */
    @Test
    void aTryThatIsUnderWayWhenTheTurnEndsCostsNoCheckpoint() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "second");
                await("the first try is under way", 60, () -> link.sent(CHECKPOINT_FIRST) > 0);
            };
            link.loseLate(CHECKPOINT_FIRST, 503, Duration.ofSeconds(1));
            link.lose(CHECKPOINT_FIRST, 404, 1);
            assertThat(host.pollOnce()).isTrue();
            assertThat(link.lost()).isEqualTo(2);
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
        });
    }

    /** The coordinator has room for a limited number of sessions, which its clients share. */
    @ParameterizedTest
    @ValueSource(strings = {CHECKPOINT_FIRST, "\"delegation-watch\""})
    void anHttp400ThatLastsOpensOneNewSession(String refused) throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            long[] opened = {0};
            provider.turn = context -> {
                opened[0] = link.sent("\"initialize\"");
                link.lose(refused, 400, 4);
                checkpoint(context, 1, "first");
                await("four calls are refused", 60, () -> link.lost() == 4);
                awaitRecorded(coord, taskId, List.of("checkpoint:first"));
            };
            assertThat(host.pollOnce()).isTrue();
            assertThat(link.sent("\"initialize\"")).isEqualTo(opened[0] + 1);
        });
    }

    @Test
    void aTurnThatEndsWithoutBudgetFailsAndItsRetryRecordsEveryCheckpointInOrder() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                progress(context, 1, "working");
                checkpoint(context, 2, "last");
            };
            link.failTool("\"idempotencyKey\"", "resource-exhausted", Integer.MAX_VALUE);
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("2 checkpoint(s)");
            assertThat(frames(coord, taskId)).isEmpty();
            link.restore();
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId))
                    .containsExactly("checkpoint:first", "progress:working", "checkpoint:last");
        });
    }

    /**
     * The coordinator limits the size of the worker's requests. The cap is not renewed like a used-up
     * rate, so a checkpoint over it is not sent again and does not hold the later ones back.
     */
    @Test
    void aCheckpointOverThePayloadCapIsTriedOnceAndTheLaterOnesAreRecorded() throws Exception {
        withLeasedTurn(REOFFER_LEASE_SECONDS, PAYLOAD_CAP, (host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                context.checkpointListener().accept(WorkspaceTaskCheckpoint.newBuilder().setCheckpointSeq(2)
                        .setResumeToken("oversize").setNote("x".repeat(PAYLOAD_CAP)).build());
                checkpoint(context, 3, "third");
                checkpoint(context, 4, "fourth");
                awaitRecorded(coord, taskId, List.of("checkpoint:fourth"));
            };
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("was not recorded")
                    .hasMessageContaining(PAYLOAD_CAP + "-byte budget").hasMessageContaining("1 checkpoint(s)");
            assertThat(link.sent("\"resumeToken\":\"oversize\"")).isEqualTo(1);
            assertThat(frames(coord, taskId))
                    .containsExactly("checkpoint:first", "checkpoint:third", "checkpoint:fourth");
            assertThat(resumeTokenOfTheReoffer(coord, taskId)).isEqualTo("fourth");
        });
    }

    /** The stream may belong to another live host with this identity, and opening one would end it. */
    @Test
    void theHostOpensNoStreamWhileItsWorkerIsConnected() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                awaitRecorded(coord, taskId, List.of("checkpoint:first"));
            };
            long registered = link.calls("delegation-worker-register");
            link.failTool(CHECKPOINT_FIRST, "worker-stream-failed", 2);
            assertThat(host.pollOnce()).isTrue();
            assertThat(link.lost()).isEqualTo(2);
            assertThat(link.calls("delegation-worker-register")).isEqualTo(registered);
        });
    }

    /** A coordinator that lost the worker has lost the task too; see {@code AgentHost.connect}. */
    @Test
    void theHostDoesNotRegisterWithACoordinatorThatNoLongerKnowsTheWorker() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                // Only while the turn runs: the poll before it checks the list as well.
                link.failTool(CHECKPOINT_FIRST, "unknown-worker", 2);
                link.answerTool("\"delegation-worker-list\"", "{\"workers\":[]}", 2);
                checkpoint(context, 1, "first");
                awaitRecorded(coord, taskId, List.of("checkpoint:first"));
            };
            long registered = link.calls("delegation-worker-register");
            assertThat(host.pollOnce()).isTrue();
            assertThat(link.lost()).isEqualTo(4);
            assertThat(link.calls("delegation-worker-register")).isEqualTo(registered);
        });
    }

    @Test
    void afterACancellationALostCheckpointIsNotSentAgainAndAgain() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                await("the checkpoint is lost", 60, () -> link.lost() > 0);
                coord.callTool("delegation-cancel", MAPPER.createObjectNode()
                        .put("taskId", taskId).put("reason", "no longer needed"));
                // Longer than the longest pause, so a publisher that keeps trying is never quiet.
                awaitQuiet(FramePublisher.Pauses.DEFAULT.longest().plusSeconds(2));
            };
            link.lose(CHECKPOINT_FIRST);
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("1 checkpoint(s)");
        });
    }

    @Test
    void aNoteThatNeverGetsThroughHoldsBackNoCheckpointAndIsReported() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                progress(context, 1, "working");
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "second");
                awaitRecorded(coord, taskId, List.of("checkpoint:first", "checkpoint:second"));
            };
            link.lose(NOTE_WORKING);
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-progress").hasMessageContaining("was not recorded")
                    .hasMessageContaining("HTTP 503");
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
            link.restore();
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId))
                    .containsExactly("checkpoint:first", "checkpoint:second", "progress:working");
        });
    }

    @Test
    void aRefusedNoteHoldsBackNothingAndIsReported() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                progress(context, 1, "x".repeat(5000));
                progress(context, 2, "short");
                checkpoint(context, 1, "first");
                awaitRecorded(coord, taskId, List.of("progress:short", "checkpoint:first"));
            };
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-progress").hasMessageContaining("was not recorded");
            assertThat(frames(coord, taskId)).containsExactly("progress:short", "checkpoint:first");
        });
    }

    /** The coordinator checks the contents twice: the empty token is invalid-input, the blank one is not. */
    @Test
    void aCheckpointWithWrongContentsIsTriedOnceAndTheLaterOnesAreRecorded() throws Exception {
        withLeasedTurn(REOFFER_LEASE_SECONDS, (host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "");
                checkpoint(context, 3, "third");
                checkpoint(context, 4, "  ");
                checkpoint(context, 5, "fifth");
                progress(context, 1, "still working");
                awaitRecorded(coord, taskId, List.of("progress:still working"));
            };
            assertThatThrownBy(host::pollOnce).isInstanceOf(AgentHostException.class)
                    .hasMessageContaining("delegation-checkpoint").hasMessageContaining("was not recorded")
                    .hasMessageContaining("2 checkpoint(s)");
            assertThat(link.sent("\"resumeToken\":\"\"")).isEqualTo(1);
            assertThat(link.sent("\"resumeToken\":\"  \"")).isEqualTo(1);
            assertThat(frames(coord, taskId)).containsExactly(
                    "checkpoint:first", "checkpoint:third", "checkpoint:fifth", "progress:still working");
            assertThat(resumeTokenOfTheReoffer(coord, taskId)).isEqualTo("fifth");
        });
    }

    @Test
    void aWorkerStreamThatClosesDuringTheTurnIsOpenedAgain() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                checkpoint(context, 1, "first");
                awaitRecorded(coord, taskId, List.of("checkpoint:first"));
                closeStream(coord);
                checkpoint(context, 2, "second");
                checkpoint(context, 3, "third");
                awaitRecorded(coord, taskId, List.of("checkpoint:second", "checkpoint:third"));
            };
            assertThat(host.pollOnce()).isTrue();
            assertThat(frames(coord, taskId))
                    .containsExactly("checkpoint:first", "checkpoint:second", "checkpoint:third");
        });
    }

    /**
     * The host reads the list of workers before it opens the stream again. It tries that as often as
     * the frame, so it must not open a session each time, as it may between two turns.
     */
    @ParameterizedTest
    @CsvSource({"403, 1", "503, 0", "permission-denied, 0"})
    void aListOfWorkersThatFailsDuringATurnOpensNoSessionForEachTry(String answer, int sessions) throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            long[] opened = {0};
            provider.turn = context -> {
                closeStream(coord);
                opened[0] = link.sent("\"initialize\"");
                if (answer.startsWith("permission")) {
                    link.failTool("\"delegation-worker-list\"", answer, 4);
                } else {
                    link.lose("\"delegation-worker-list\"", Integer.parseInt(answer), 4);
                }
                checkpoint(context, 1, "first");
                awaitRecorded(coord, taskId, List.of("checkpoint:first"));
            };
            assertThat(host.pollOnce()).isTrue();
            assertThat(link.lost()).isEqualTo(4);
            assertThat(link.sent("\"initialize\"")).isEqualTo(opened[0] + sessions);
        });
    }

    /** The coordinator closes the stream when it cannot save a frame, and here that hits the next one too. */
    @Test
    void twoFailedSavesInARowCostNoCheckpoint() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                closeStream(coord);
                checkpoint(context, 1, "first");
                checkpoint(context, 2, "second");
            };
            long registered = link.calls("delegation-worker-register");
            link.failTool(CHECKPOINT_FIRST, "worker-stream-failed", 2);
            assertThat(host.pollOnce()).isTrue();
            assertThat(link.lost()).isEqualTo(2);
            assertThat(link.calls("delegation-worker-register")).isEqualTo(registered + 1);
            assertThat(frames(coord, taskId)).containsExactly("checkpoint:first", "checkpoint:second");
        });
    }

    @Test
    void aCancellationAfterAnOutageStillReachesTheProvider() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            provider.turn = context -> {
                link.lose("\"method\"");
                await("the watch has failed twice", 60, () -> link.lost() > 1);
                link.restore();
                coord.callTool("delegation-cancel", MAPPER.createObjectNode()
                        .put("taskId", taskId).put("reason", "no longer needed"));
                await("the cancellation arrives", 30, () -> taskId.equals(provider.cancelled));
            };
            assertThat(host.pollOnce()).isTrue();
        });
    }

    @Test
    void theWatchForACancellationWaitsForAUsedUpBudgetToo() throws Exception {
        withLeasedTurn((host, provider, coord, taskId) -> {
            Duration[] waited = {null};
            provider.turn = context -> {
                long start = System.nanoTime();
                link.failTool("\"delegation-watch\"", "resource-exhausted", 2);
                await("the watch has asked twice", 60, () -> link.lost() > 1);
                waited[0] = Duration.ofNanos(System.nanoTime() - start);
            };
            assertThat(host.pollOnce()).isTrue();
            assertThat(waited[0]).isGreaterThanOrEqualTo(FramePublisher.Pauses.DEFAULT.longest());
        });
    }

    /** The coordinator closes the stream of a worker that sends a checkpoint before its accept. */
    private static void closeStream(McpHttpClient coord) {
        String offered = UUID.randomUUID().toString();
        offer(coord, offered, 60);
        assertThatThrownBy(() -> coord.callTool("delegation-checkpoint", MAPPER.createObjectNode()
                .put("workerId", WORKER).put("taskId", offered).put("attempt", 1)
                .put("resumeToken", "stray"))).isInstanceOf(AgentHostException.class);
        assertThat(connected(coord)).isFalse();
    }

    /** The provider streams on the first prompt, then fails it and the repair. */
    private static Consumer<AgentProvider.TurnContext> failingAfter(Consumer<AgentProvider.TurnContext> frames) {
        boolean[] streamed = {false};
        return context -> {
            if (!streamed[0]) {
                streamed[0] = true;
                frames.accept(context);
            }
            throw new AgentHostException("provider went away");
        };
    }

    private static void progress(AgentProvider.TurnContext context, int seq, String message) {
        context.progressListener().accept(WorkspaceTaskProgress.newBuilder()
                .setProgressSeq(seq).setMessage(message).build());
    }

    private static void checkpoint(AgentProvider.TurnContext context, int seq, String token) {
        context.checkpointListener().accept(WorkspaceTaskCheckpoint.newBuilder()
                .setCheckpointSeq(seq).setResumeToken(token).build());
    }

    private interface Scenario {
        void run(AgentHost host, ScriptedProvider provider, McpHttpClient coord, String taskId) throws Exception;
    }

    private void withLeasedTurn(Scenario scenario) throws Exception {
        withLeasedTurn(60, scenario);
    }

    private void withLeasedTurn(int leaseSeconds, Scenario scenario) throws Exception {
        withLeasedTurn(leaseSeconds, 0, scenario);
    }

    /** @param payloadCap the size limit for the worker's requests in bytes, or 0 for none */
    private void withLeasedTurn(int leaseSeconds, int payloadCap, Scenario scenario) throws Exception {
        Path workspace = Files.createDirectories(dir.resolve("workspace"));
        String taskId = UUID.randomUUID().toString();
        var config = new AgentHost.Config(AgentRole.WORKER, WORKER, "gpt-5.2-codex", workspace,
                Duration.ofMillis(200), 16);
        try (ProtoMoltServe serve = ProtoMoltServe.start(options(payloadCap));
             LossyLink lossy = new LossyLink(endpoint(serve));
             McpHttpClient mcp = new McpHttpClient(lossy.endpoint(), () -> payloadCap == 0 ? null : WORKER_TOKEN);
             McpHttpClient coord = new McpHttpClient(endpoint(serve), () -> payloadCap == 0 ? null : TOKEN)) {
            link = lossy;
            var provider = new ScriptedProvider();
            var states = new AgentHostStateStore(dir.resolve("state.json"));
            var initial = states.loadOrCreate(WORKER, AgentRole.WORKER, provider.name(), workspace);
            new AgentHost(config, mcp, provider, states, initial).connect();
            offer(coord, taskId, leaseSeconds);
            coord.callTool("delegation-accept", MAPPER.createObjectNode().put("workerId", WORKER)
                    .put("taskId", taskId).put("attempt", 1));
            long accepted = end(coord);
            states.save(initial.withCursor(accepted, ""));
            note(coord, taskId, "keep going");
            provider.cursor = accepted + 1;
            try (var host = new AgentHost(config, mcp, provider, states,
                    states.loadOrCreate(WORKER, AgentRole.WORKER, provider.name(), workspace))) {
                scenario.run(host, provider, coord, taskId);
            }
        }
    }

    private ProtoMoltServe.Options options(int payloadCap) throws Exception {
        if (payloadCap == 0) {
            return new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0);
        }
        String credential = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(WORKER_TOKEN.getBytes(StandardCharsets.UTF_8)));
        Path file = Files.writeString(dir.resolve("policy.json"), """
                {"principals": [{"name": "%s", "credentialSha256": ["%s"], "scopes": ["worker-coordinate"],
                  "budgets": [{"scope": "worker-coordinate", "maxPayloadBytes": "%d"}]}]}
                """.formatted(WORKER, credential, payloadCap));
        return new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0, TOKEN, false, null, null,
                List.of(), null, null, null, null, null, null, file);
    }

    private static void offer(McpHttpClient coord, String taskId, int leaseSeconds) {
        ObjectNode spec = MAPPER.createObjectNode().put("objective", "bounded work");
        spec.putArray("allowedScope").add("src/main");
        spec.putArray("requiredChecks").addObject().put("name", "tests").put("description", "pass");
        spec.putObject("autoReoffer").put("maxAttempt", 2).put("resumeWindow", "60s");
        coord.callTool("delegation-offer", MAPPER.createObjectNode().put("workerId", WORKER)
                .put("taskId", taskId).put("leaseSeconds", leaseSeconds).set("spec", spec));
    }

    private static void note(McpHttpClient coord, String taskId, String text) {
        coord.callTool("delegation-message", MAPPER.createObjectNode().put("taskId", taskId)
                .put("sender", "coordinator").put("recipient", WORKER)
                .put("kind", "TASK_MESSAGE_KIND_NOTE").put("text", text));
    }

    private static URI endpoint(ProtoMoltServe serve) {
        return URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp");
    }

    private static long end(McpHttpClient coord) {
        return coord.callTool("delegation-watch", MAPPER.createObjectNode()
                .put("afterCursor", 0).put("timeoutMs", 0).put("maxEvents", 256)).path("cursor").asLong();
    }

    private static JsonNode transcript(McpHttpClient coord, String taskId) {
        return coord.callTool("delegation-transcript", MAPPER.createObjectNode()
                .put("taskId", taskId).put("maxEntries", 500)).path("events");
    }

    /** Waits until the lease has run out and the coordinator offers the task again. */
    private static String resumeTokenOfTheReoffer(McpHttpClient coord, String taskId) {
        String[] token = {null};
        await("the task is offered again", REOFFER_LEASE_SECONDS + 60, () -> {
            for (JsonNode event : transcript(coord, taskId)) {
                JsonNode offer = event.path("entry").path("coordinatorFrame").path("offer");
                if (offer.path("attempt").asInt() == 2) {
                    token[0] = offer.path("resumeFrom").path("resumeToken").asText();
                }
            }
            return token[0] != null;
        });
        return token[0];
    }

    private static boolean expired(McpHttpClient coord, String taskId) {
        for (JsonNode event : transcript(coord, taskId)) {
            if (event.path("entry").path("coordinatorFrame").has("expired")) {
                return true;
            }
        }
        return false;
    }

    private static boolean connected(McpHttpClient coord) {
        for (JsonNode worker : coord.callTool("delegation-worker-list", MAPPER.createObjectNode()).path("workers")) {
            if (WORKER.equals(worker.path("workerId").asText())) {
                return worker.path("connected").asBoolean();
            }
        }
        return false;
    }

    /** Waits until the link has lost nothing more for {@code quiet}. */
    private void awaitQuiet(Duration quiet) {
        long[] last = {link.lost(), System.nanoTime()};
        await("nothing is lost for " + quiet, 60, () -> {
            if (link.lost() != last[0]) {
                last[0] = link.lost();
                last[1] = System.nanoTime();
            }
            return System.nanoTime() - last[1] > quiet.toNanos();
        });
    }

    /** Waits until the coordinator has each of {@code expected}, whatever else it has. */
    private static void awaitRecorded(McpHttpClient coord, String taskId, List<String> expected) {
        await(expected + " are recorded", 60, () -> frames(coord, taskId).containsAll(expected));
    }

    private static void await(String what, int seconds, BooleanSupplier reached) {
        long deadline = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
        while (!reached.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("waited " + seconds + " s in vain until " + what);
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while waiting until " + what, e);
            }
        }
    }

    private static List<String> frames(McpHttpClient coord, String taskId) {
        List<String> frames = new ArrayList<>();
        for (JsonNode event : transcript(coord, taskId)) {
            JsonNode frame = event.path("entry").path("workerFrame");
            if (frame.has("progress")) {
                frames.add("progress:" + frame.path("progress").path("message").asText());
            } else if (frame.has("checkpoint")) {
                frames.add("checkpoint:" + frame.path("checkpoint").path("resumeToken").asText());
            }
        }
        return frames;
    }

    private static final class ScriptedProvider implements AgentProvider {
        Consumer<TurnContext> turn;
        long cursor;
        volatile String cancelled;
        private TurnContext context;

        @Override
        public String name() {
            return "scripted";
        }

        @Override
        public String sessionId() {
            return "scripted-session";
        }

        @Override
        public boolean taskScopedTurns() {
            return true;
        }

        @Override
        public void prepareTurn(TurnContext context) {
            this.context = context;
        }

        @Override
        public boolean cancelTurn(String taskId, int attempt, String reason) {
            cancelled = taskId;
            return true;
        }

        @Override
        public String prompt(String prompt) {
            turn.accept(context);
            return "{\"handledEventCursors\":[" + cursor + "],\"commands\":[{\"tool\":\"host-ack\","
                    + "\"arguments\":{\"reason\":\"noted\"}}]}";
        }

        @Override
        public void close() {
        }
    }
}
