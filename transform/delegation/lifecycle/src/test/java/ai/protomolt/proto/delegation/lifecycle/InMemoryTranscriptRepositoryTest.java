package ai.protomolt.proto.delegation.lifecycle;

import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.AdmissionDecision;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.TaskAccept;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit and fencing tests for {@link InMemoryTranscriptRepository}.
 */
class InMemoryTranscriptRepositoryTest {

    private static final String WORKER = "worker-alpha";
    private static final String OTHER_WORKER = "worker-beta";
    private static final String TASK_ID = uuid("task-1");
    private static final Timestamp NOW = Timestamp.newBuilder().setSeconds(1_700_000_000L).build();

    @Test
    void emptyRepositoryLoadsEmptyAndIsolatesRunsAcrossInstances() {
        var firstRepo = new InMemoryTranscriptRepository();
        var secondRepo = new InMemoryTranscriptRepository();
        assertThat(firstRepo.load()).isEmpty();
        assertThat(secondRepo.load()).isEmpty();

        Transcript firstTranscript = admittedTranscript(WORKER, "session-1");
        Transcript secondTranscript = admittedTranscript(OTHER_WORKER, "session-2");
        firstRepo.save(firstTranscript);
        secondRepo.save(secondTranscript);

        assertThat(firstRepo.load()).contains(firstTranscript);
        assertThat(secondRepo.load()).contains(secondTranscript);
    }

    @Test
    void saveRejectsNullWithoutMutatingConfirmedTranscript() {
        var repo = new InMemoryTranscriptRepository();
        assertThatThrownBy(() -> repo.save(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("transcript");
        assertThat(repo.load()).isEmpty();

        Transcript confirmed = admittedTranscript(WORKER, "session-1");
        repo.save(confirmed);
        assertThatThrownBy(() -> repo.save(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("transcript");
        assertThat(repo.load()).contains(confirmed);
    }

    @Test
    void saveRejectsBlankAndInvalidIdentifiersWithoutMutatingConfirmedState() {
        var repo = new InMemoryTranscriptRepository();
        Transcript confirmed = admittedTranscript(WORKER, "session-1");
        repo.save(confirmed);

        Transcript blankWorkerId = Transcript.newBuilder()
                .addEntries(helloEntry("", 1, "blank-worker"))
                .build();
        var hello = helloEntry(WORKER, 1, "valid-seed");
        Transcript invalidFrameId = Transcript.newBuilder()
                .addEntries(hello.toBuilder()
                        .setWorkerFrame(hello.getWorkerFrame()
                                .toBuilder().setFrameId("not-a-uuid")))
                .build();
        Transcript blankTaskIdOnOffer = confirmed.toBuilder()
                .addEntries(TranscriptEntry.newBuilder()
                        .setLane(Lane.LANE_COORDINATOR)
                        .setWorkerId(WORKER)
                        .setCoordinatorFrame(DelegateResponse.newBuilder()
                                .setFrameId(uuid("offer-blank-task"))
                                .setTaskId("")
                                .setSeq(1)
                                .setSentAt(NOW)
                                .setOffer(taskOffer(1, "build"))))
                .build();

        for (Transcript invalid : List.of(blankWorkerId, invalidFrameId, blankTaskIdOnOffer)) {
            assertThatThrownBy(() -> repo.save(invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(repo.load()).contains(confirmed);
    }

    @Test
    void saveRejectsOutOfOrderSequenceAndConflictingDuplicateFrameId() {
        var repo = new InMemoryTranscriptRepository();
        Transcript confirmed = admittedTranscript(WORKER, "session-1");
        repo.save(confirmed);

        // Out-of-order / skipped sequence on offer scope (seq 2 before seq 1).
        Transcript gappedOffer = confirmed.toBuilder()
                .addEntries(offerEntry(WORKER, TASK_ID, 1, 2, "gapped-offer", "build"))
                .build();
        assertThatThrownBy(() -> repo.save(gappedOffer))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("sequence: ");

        // Rewound sequence: seq 1 repeated with a different frame_id on the same scope.
        Transcript validOffer = confirmed.toBuilder()
                .addEntries(offerEntry(WORKER, TASK_ID, 1, 1, "offer-1", "build"))
                .build();
        repo.save(validOffer);

        Transcript rewoundOffer = validOffer.toBuilder()
                .addEntries(offerEntry(WORKER, TASK_ID, 1, 1, "offer-1-rewind", "build-2"))
                .build();
        assertThatThrownBy(() -> repo.save(rewoundOffer))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("sequence: ");

        // Conflicting duplicate frame_id with changed payload.
        Transcript conflictingDuplicate = validOffer.toBuilder()
                .addEntries(offerEntry(WORKER, TASK_ID, 1, 2, "offer-1", "different-objective"))
                .build();
        assertThatThrownBy(() -> repo.save(conflictingDuplicate))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("duplicate: ");

        assertThat(repo.load()).contains(validOffer);
    }

    @Test
    void saveReportsEarliestLifecycleFindingWhenMultipleViolationsExist() {
        var repo = new InMemoryTranscriptRepository();
        // Two findings: first a sequence gap on hello (seq 2 instead of 1), then a
        // transition violation (accepting a task that was never offered).
        Transcript multiFault = Transcript.newBuilder()
                .addEntries(helloEntry(WORKER, 2, "hello-gap"))
                .addEntries(acceptEntry(WORKER, TASK_ID, 1, 1, "orphan-accept"))
                .build();

        assertThatThrownBy(() -> repo.save(multiFault))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("sequence: ");
        assertThat(repo.load()).isEmpty();
    }

    @Test
    void saveRejectsStaleDivergentAndTruncatedPrefixesAndUnknownFieldMutations() {
        var repo = new InMemoryTranscriptRepository();
        UnknownFieldSet unknown = UnknownFieldSet.newBuilder()
                .addField(999, UnknownFieldSet.Field.newBuilder().addVarint(77).build())
                .build();
        Transcript base = admittedTranscript(WORKER, "session-1").toBuilder()
                .addEntries(offerEntry(WORKER, TASK_ID, 1, 1, "offer-1", "objective-a"))
                .build();
        Transcript confirmed = base.toBuilder()
                .setUnknownFields(unknown)
                .setEntries(0, base.getEntries(0).toBuilder().setUnknownFields(unknown))
                .build();
        repo.save(confirmed);

        // Identical snapshot re-save succeeds.
        repo.save(confirmed);

        // Truncated snapshot is rejected.
        Transcript truncated = confirmed.toBuilder().removeEntries(2).build();
        assertThatThrownBy(() -> repo.save(truncated))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("transcript must preserve confirmed history");

        // Divergent snapshot of same or greater length is rejected.
        Transcript divergent = admittedTranscript(OTHER_WORKER, "session-2").toBuilder()
                .setUnknownFields(unknown)
                .addEntries(offerEntry(OTHER_WORKER, TASK_ID, 1, 1, "offer-2", "objective-b"))
                .build();
        assertThatThrownBy(() -> repo.save(divergent))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("transcript must preserve confirmed history");

        // Stripping snapshot-level or entry-level unknown fields is rejected.
        assertThatThrownBy(() -> repo.save(confirmed.toBuilder()
                .setUnknownFields(UnknownFieldSet.getDefaultInstance()).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("transcript must preserve confirmed history");
        assertThatThrownBy(() -> repo.save(confirmed.toBuilder()
                .setEntries(0, base.getEntries(0)).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("transcript must preserve confirmed history");

        // Extending confirmed history (while preserving snapshot unknown fields) succeeds.
        Transcript extended = confirmed.toBuilder()
                .addEntries(acceptEntry(WORKER, TASK_ID, 1, 1, "accept-1"))
                .build();
        repo.save(extended);
        assertThat(repo.load()).contains(extended);
    }

    @Test
    void concurrentExtensionWritersSerializeAtomicallyAndRejectLosers() throws Exception {
        var repo = new InMemoryTranscriptRepository();
        Transcript base = admittedTranscript(WORKER, "session-1");
        repo.save(base);

        int writers = 8;
        CountDownLatch ready = new CountDownLatch(writers);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger fenced = new AtomicInteger();

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var futures = new java.util.ArrayList<java.util.concurrent.Future<?>>();
            for (int i = 0; i < writers; i++) {
                final int index = i;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    // The test thread always releases start, so this wait needs no time bound.
                    start.await();
                    Transcript candidate = base.toBuilder()
                            .addEntries(offerEntry(WORKER, TASK_ID, 1, 1,
                                    "race-offer-" + index, "objective-" + index))
                            .build();
                    try {
                        repo.save(candidate);
                        succeeded.incrementAndGet();
                    } catch (IllegalArgumentException e) {
                        assertThat(e).hasMessage("transcript must preserve confirmed history");
                        fenced.incrementAndGet();
                    }
                    return null;
                }));
            }
            try {
                assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                start.countDown();
            }
            for (var future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
        }

        assertThat(succeeded.get()).isEqualTo(1);
        assertThat(fenced.get()).isEqualTo(writers - 1);
        Transcript confirmed = repo.load().orElseThrow();
        assertThat(confirmed.getEntriesCount()).isEqualTo(base.getEntriesCount() + 1);
        assertThat(confirmed.getEntriesList().subList(0, base.getEntriesCount()))
                .containsExactlyElementsOf(base.getEntriesList());
    }

    private static Transcript admittedTranscript(String workerId, String sessionSeed) {
        return Transcript.newBuilder()
                .addEntries(helloEntry(workerId, 1, sessionSeed + "-hello"))
                .addEntries(admitEntry(workerId, sessionSeed + "-admit", sessionSeed))
                .build();
    }

    private static TranscriptEntry helloEntry(String workerId, long seq, String frameSeed) {
        return TranscriptEntry.newBuilder()
                .setLane(Lane.LANE_WORKER)
                .setWorkerId(workerId)
                .setWorkerFrame(DelegateRequest.newBuilder()
                        .setFrameId(uuid(frameSeed))
                        .setSeq(seq)
                        .setSentAt(NOW)
                        .setHello(WorkerHello.newBuilder()
                                .setWorkerId(workerId)
                                .setProtocolVersion(1)))
                .build();
    }

    private static TranscriptEntry admitEntry(String workerId, String frameSeed, String sessionSeed) {
        return TranscriptEntry.newBuilder()
                .setLane(Lane.LANE_COORDINATOR)
                .setWorkerId(workerId)
                .setCoordinatorFrame(DelegateResponse.newBuilder()
                        .setFrameId(uuid(frameSeed))
                        .setSeq(1)
                        .setSentAt(NOW)
                        .setAdmission(AdmissionDecision.newBuilder()
                                .setAdmitted(true)
                                .setSessionId(uuid(sessionSeed))))
                .build();
    }

    private static TranscriptEntry offerEntry(String workerId, String taskId, int attempt,
                                              long seq, String frameSeed, String objective) {
        return TranscriptEntry.newBuilder()
                .setLane(Lane.LANE_COORDINATOR)
                .setWorkerId(workerId)
                .setCoordinatorFrame(DelegateResponse.newBuilder()
                        .setFrameId(uuid(frameSeed))
                        .setTaskId(taskId)
                        .setSeq(seq)
                        .setSentAt(NOW)
                        .setOffer(taskOffer(attempt, objective)))
                .build();
    }

    private static TranscriptEntry acceptEntry(String workerId, String taskId, int attempt,
                                               long seq, String frameSeed) {
        return TranscriptEntry.newBuilder()
                .setLane(Lane.LANE_WORKER)
                .setWorkerId(workerId)
                .setWorkerFrame(DelegateRequest.newBuilder()
                        .setFrameId(uuid(frameSeed))
                        .setTaskId(taskId)
                        .setSeq(seq)
                        .setSentAt(NOW)
                        .setAccept(TaskAccept.newBuilder().setAttempt(attempt)))
                .build();
    }

    private static TaskOffer taskOffer(int attempt, String objective) {
        return TaskOffer.newBuilder()
                .setAttempt(attempt)
                .setSpec(TaskSpec.newBuilder()
                        .setObjective(objective)
                        .addRequiredChecks(AcceptanceCheck.newBuilder()
                                .setName("build")
                                .setDescription("build check")))
                .setLeaseDuration(Duration.newBuilder().setSeconds(300))
                .setExpiresAt(Timestamp.newBuilder().setSeconds(NOW.getSeconds() + 300))
                .build();
    }

    private static String uuid(String seed) {
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8)).toString();
    }
}
