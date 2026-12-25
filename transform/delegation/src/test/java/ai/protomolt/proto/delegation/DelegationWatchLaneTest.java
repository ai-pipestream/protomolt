package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.ObservedEvent;
import ai.protomolt.proto.delegation.v1.TaskMessageKind;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.WatchEventsRequest;
import ai.protomolt.proto.delegation.v1.WatchEventsResponse;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@code delegation-watch} can wait for the frames of one side only. */
@Timeout(60)
class DelegationWatchLaneTest {

    private static final String SECOND_TASK = DelegationFixtures.uuid("second-task");
    private static final TaskSpec SPEC = DelegationFixtures.spec("tests");

    private final InProcessDelegationCoordinator coordinator = new InProcessDelegationCoordinator();
    private final DelegationBridge bridge = new DelegationBridge(coordinator);
    private final ActionCatalog catalog =
            DelegationActions.register(ActionCatalog.defaults(ActionContext.create()), bridge);

    @BeforeEach
    void lease() {
        bridge.registerWorker(WorkerHello.newBuilder().setWorkerId(WORKER).setProtocolVersion(1)
                .setProvider("scripted").setModel("deterministic").build());
        bridge.offer(WORKER, TASK, SPEC, Duration.ofMinutes(5), null);
        bridge.accept(WORKER, TASK, 1);
    }

    @AfterEach
    void close() {
        bridge.close();
        coordinator.close();
    }

    @Test
    void aWatchOfTheCoordinatorDoesNotEndWithAFrameOfTheWorker() throws Exception {
        WatchEventsRequest request = WatchEventsRequest.newBuilder()
                .setTaskId(TASK).setLane(Lane.LANE_COORDINATOR).setAfterCursor(end()).setTimeoutMs(30_000).build();
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<WatchEventsResponse> watch = threads.submit(() -> watch(request));
            // Another watch that waits for the worker sees each of these at once.
            for (int seq = 1; seq <= 3; seq++) {
                long before = end();
                bridge.progress(WORKER, TASK, 1, "note " + seq);
                assertThat(payloads(watch(request.toBuilder()
                        .setLane(Lane.LANE_WORKER).setAfterCursor(before).build()))).containsExactly("PROGRESS");
            }
            bridge.cancel(TASK, "no longer needed");

            WatchEventsResponse answer = watch.get();
            assertThat(payloads(answer)).containsExactly("CANCELLATION");
            assertThat(answer.getCursor()).isEqualTo(end());
        }
    }

    @Test
    void theLaneAndTheTaskNarrowTheWatchTogether() throws Exception {
        bridge.offer(WORKER, SECOND_TASK, SPEC, Duration.ofMinutes(5), null);
        bridge.progress(WORKER, TASK, 1, "halfway");
        bridge.cancel(TASK, "no longer needed");

        WatchEventsRequest both = WatchEventsRequest.newBuilder().setTaskId(TASK).setTimeoutMs(0).build();
        assertThat(payloads(watch(both))).containsExactly("OFFER", "ACCEPT", "PROGRESS", "CANCELLATION");
        assertThat(payloads(watch(both.toBuilder().setLane(Lane.LANE_WORKER).build())))
                .containsExactly("ACCEPT", "PROGRESS");
        assertThat(payloads(watch(both.toBuilder().setLane(Lane.LANE_COORDINATOR).build())))
                .containsExactly("OFFER", "CANCELLATION");
        assertThat(payloads(watch(both.toBuilder().clearTaskId().setLane(Lane.LANE_COORDINATOR).build())))
                .containsExactly("ADMISSION", "OFFER", "OFFER", "CANCELLATION");
    }

    /** A batch ends at an event of the lane, so nothing of it is lost between two calls. */
    @Test
    void smallBatchesOfOneLaneLeaveNoGap() throws Exception {
        for (int seq = 1; seq <= 3; seq++) {
            bridge.progress(WORKER, TASK, 1, "note " + seq);
            bridge.sendCoordinatorMessage(WORKER, TASK,
                    TaskMessageKind.TASK_MESSAGE_KIND_NOTE, "answer " + seq, "", List.of());
        }
        WatchEventsRequest request = WatchEventsRequest.newBuilder()
                .setLane(Lane.LANE_COORDINATOR).setMaxEvents(2).setTimeoutMs(0).build();
        List<String> seen = new ArrayList<>();
        WatchEventsResponse answer = watch(request);
        while (answer.getEventsCount() > 0) {
            seen.addAll(payloads(answer));
            answer = watch(request.toBuilder().setAfterCursor(answer.getCursor()).build());
        }
        assertThat(seen).containsExactly("ADMISSION", "OFFER", "TASK_MESSAGE", "TASK_MESSAGE", "TASK_MESSAGE");
    }

    @Test
    void aLaneThatTheContractDoesNotHaveIsRefused() {
        assertThatThrownBy(() -> watch(WatchEventsRequest.newBuilder().setLaneValue(7).setTimeoutMs(0).build()))
                .isInstanceOfSatisfying(ActionException.class,
                        refused -> assertThat(refused.code()).isEqualTo("invalid-input"));
    }

    private WatchEventsResponse watch(WatchEventsRequest request) throws ActionException {
        return (WatchEventsResponse) catalog.execute("delegation-watch", request);
    }

    private long end() {
        return coordinator.eventsAfter(null, 0).getLast().cursor();
    }

    private static List<String> payloads(WatchEventsResponse answer) {
        return answer.getEventsList().stream().map(ObservedEvent::getEntry)
                .map(entry -> entry.hasWorkerFrame() ? entry.getWorkerFrame().getPayloadCase().name()
                        : entry.getCoordinatorFrame().getPayloadCase().name()).toList();
    }
}
