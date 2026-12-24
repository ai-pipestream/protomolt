package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.WorkerHello;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;

/** A runner whose tasks end when the test says so. */
final class ControlledTasks implements WorkerRunner {

    private static final Duration PATIENCE = Duration.ofSeconds(20);

    /** One run of a task. */
    record Run(Thread thread, WorkerEvents events) {
    }

    /** How a run ends. */
    @FunctionalInterface
    interface Ending {
        CompletionCandidate end(WorkerEvents events) throws Exception;
    }

    private record Attempt(String taskId, int number) {
    }

    private final Map<Attempt, CompletableFuture<Run>> runs = new ConcurrentHashMap<>();
    private final Map<Attempt, CompletableFuture<Ending>> endings = new ConcurrentHashMap<>();
    /** Changes the hello, or fails instead of giving one. */
    volatile UnaryOperator<WorkerHello> hello = UnaryOperator.identity();

    @Override
    public WorkerHello hello() {
        return hello.apply(WorkerHello.newBuilder().setWorkerId(WORKER).setProtocolVersion(1)
                .setProvider("scripted").setModel("deterministic").build());
    }

    /** An interrupt does not end the run, as in a runner that finishes what it has begun. */
    @Override
    public CompletionCandidate run(WorkerTask task, WorkerEvents events) throws Exception {
        Attempt attempt = new Attempt(task.taskId(), task.offer().getAttempt());
        of(runs, attempt).complete(new Run(Thread.currentThread(), events));
        Ending ending = of(endings, attempt).join();
        endings.remove(attempt);
        return ending.end(events).toBuilder().setRevision(task.expectedRevision()).build();
    }

    /** Waits until the attempt runs. */
    Run running(String taskId, int attempt) throws Exception {
        return of(runs, new Attempt(taskId, attempt)).get(PATIENCE.toSeconds(), TimeUnit.SECONDS);
    }

    /** Whether the attempt has begun. */
    boolean hasRun(String taskId, int attempt) {
        return of(runs, new Attempt(taskId, attempt)).isDone();
    }

    /**
     * Ends the attempt with a candidate, or with {@code failure} if there is one. After a revision
     * request it runs again, and has to be ended again.
     */
    void finish(String taskId, int attempt, Exception failure) {
        end(taskId, attempt, events -> {
            if (failure != null) {
                throw failure;
            }
            return candidate(attempt);
        });
    }

    void end(String taskId, int attempt, Ending ending) {
        of(endings, new Attempt(taskId, attempt)).complete(ending);
    }

    static CompletionCandidate candidate(int attempt) {
        return CompletionCandidate.newBuilder().setAttempt(attempt).setRevision(1).setSummary("done")
                .addCommits(DelegationFixtures.commit("done"))
                .addEvidence(DelegationFixtures.evidence("tests")).build();
    }

    private static <T> CompletableFuture<T> of(Map<Attempt, CompletableFuture<T>> all, Attempt attempt) {
        return all.computeIfAbsent(attempt, unknown -> new CompletableFuture<>());
    }
}
