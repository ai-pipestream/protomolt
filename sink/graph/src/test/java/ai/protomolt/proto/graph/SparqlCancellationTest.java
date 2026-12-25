package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.protomolt.proto.graph.SparqlRoutes.Route;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryResponse;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc;
import ai.protomolt.proto.graph.spi.jena.v1.StreamRdfRequest;
import ai.protomolt.proto.graph.spi.jena.v1.StreamRdfResponse;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.EnumSource.Mode;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A query or an update ends soon after its caller has gone, also if it has no row yet, and gives back
 * its thread and its transaction. The long texts here would each work for more than a minute.
 */
class SparqlCancellationTest {
    private static final int SECONDS = 20;
    private static final Duration LONG_DEADLINE = Duration.ofMinutes(5);
    private static final SparqlDatasetRestriction SCOPE =
            SparqlDatasetRestriction.scoped(Set.of("urn:g"), Set.of("urn:g"));

    /** The store has two triples, so each pattern doubles the rows. */
    private static final String MANY_ROWS = IntStream.range(0, 26)
            .mapToObj(i -> "?s# ?p# ?o#".replace("#", Integer.toString(i))).collect(Collectors.joining(" . "));
    private static final String NO_ROW = MANY_ROWS + " FILTER (CONCAT(STR(?s0), STR(?s25)) = 'none')";

    private static final List<String> QUERIES = List.of(
            "SELECT (COUNT(*) AS ?n) { GRAPH <urn:g> { " + MANY_ROWS + " } }",
            "ASK { GRAPH <urn:g> { " + NO_ROW + " } }",
            "CONSTRUCT { ?s0 ?p0 ?o0 } { GRAPH <urn:g> { " + NO_ROW + " } }",
            "DESCRIBE ?s0 { GRAPH <urn:g> { " + NO_ROW + " } }");
    private static final SparqlQueryCall LONG_QUERY = SparqlQueryCall.of(QUERIES.getFirst(), SCOPE);
    private static final SparqlUpdateCall STORED = SparqlUpdateCall.of(
            "INSERT DATA { GRAPH <urn:g> { <urn:a> <urn:q> 'ab' . <urn:b> <urn:q> <urn:a> } }");

    private static final List<String> UPDATES = List.of(
            "INSERT { GRAPH <urn:g> { <urn:new> ?p0 ?o0 } } WHERE { GRAPH <urn:g> { " + MANY_ROWS + " } }",
            "DELETE { GRAPH <urn:g> { ?s0 ?p0 ?o0 } } WHERE { GRAPH <urn:g> { " + MANY_ROWS + " } }",
            "INSERT DATA { GRAPH <urn:g> { <urn:new> <urn:p> 1 } } ; "
                    + "INSERT { GRAPH <urn:g> { <urn:new> ?p0 ?o0 } } WHERE { GRAPH <urn:g> { " + MANY_ROWS + " } }");

    private SparqlRoutes routes;
    private List<RdfQuad> stored;

    @BeforeEach
    void start() throws Exception {
        routes = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of("urn:g"));
        routes.update(Route.LOCAL, STORED);
        stored = routes.everyQuad();
    }

    @AfterEach
    void stop() throws Exception {
        routes.close();
    }

    @ParameterizedTest
    @MethodSource("queriesOnEveryRoute")
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aCancelledQueryEnds(Route route, String text) throws Exception {
        var failure = catchThrowableOfType(GraphProviderException.class,
                () -> routes.query(route, SparqlQueryCall.of(text, SCOPE), afterAMoment(), LONG_DEADLINE));
        assertThat(failure.code()).isEqualTo(Status.Code.CANCELLED);
        awaitAnIdleServer();
    }

    @ParameterizedTest
    @MethodSource("updatesOnEveryRoute")
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aCancelledUpdateEndsAndChangesNothing(Route route, String text) throws Exception {
        var failure = catchThrowableOfType(GraphProviderException.class,
                () -> routes.update(route, SparqlUpdateCall.of(text), afterAMoment(), LONG_DEADLINE));
        assertThat(failure.code()).isEqualTo(Status.Code.CANCELLED);
        awaitAnIdleServer();
        // There is only one writer at a time, so this waits until the other one has gone.
        routes.update(Route.LOCAL, SparqlUpdateCall.of("INSERT DATA { }"));
        assertThat(routes.everyQuad()).containsExactlyInAnyOrderElementsOf(stored);
    }

    @ParameterizedTest
    @EnumSource(value = Route.class, mode = Mode.INCLUDE, names = {"GRPC", "GRPC_TRANSACTION"})
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aQueryEndsAtItsDeadline(Route route) throws Exception {
        for (String text : QUERIES) {
            var failure = catchThrowableOfType(GraphProviderException.class, () -> routes.query(
                    route, SparqlQueryCall.of(text, SCOPE), Cancellation.NONE, Duration.ofSeconds(1)));
            assertThat(failure.code()).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
            awaitAnIdleServer();
        }
    }

    @ParameterizedTest
    @EnumSource(value = Route.class, mode = Mode.INCLUDE, names = {"GRPC", "GRPC_TRANSACTION"})
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void anUpdateEndsAtItsDeadlineAndChangesNothing(Route route) throws Exception {
        for (String text : UPDATES) {
            var failure = catchThrowableOfType(GraphProviderException.class, () -> routes.update(
                    route, SparqlUpdateCall.of(text), Cancellation.NONE, Duration.ofSeconds(1)));
            assertThat(failure.code()).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
            awaitAnIdleServer();
            routes.update(Route.LOCAL, SparqlUpdateCall.of("INSERT DATA { }"));
            assertThat(routes.everyQuad()).containsExactlyInAnyOrderElementsOf(stored);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Route.class, mode = Mode.INCLUDE, names = {"LOCAL", "LOCAL_TRANSACTION"})
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void anInterruptedThreadEndsItsWork(Route route) {
        Thread worker = Thread.currentThread();
        for (Runnable work : List.<Runnable>of(
                () -> routes.query(route, LONG_QUERY),
                () -> routes.update(route, SparqlUpdateCall.of(UPDATES.getFirst())))) {
            Thread.ofVirtual().start(() -> {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(500));
                worker.interrupt();
            });
            var failure = catchThrowableOfType(GraphProviderException.class, work::run);
            assertThat(Thread.interrupted()).isTrue();
            assertThat(failure.code()).isEqualTo(Status.Code.CANCELLED);
        }
    }

    @ParameterizedTest
    @EnumSource
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aCallerThatCannotBeAskedHasGone(Route route) throws Exception {
        Cancellation gone = afterAMoment();
        Cancellation broken = () -> {
            if (gone.isCancelled()) {
                throw new IllegalStateException("not known");
            }
            return false;
        };
        Throwable failure = catchThrowable(() -> routes.query(
                route, LONG_QUERY, broken, LONG_DEADLINE));
        if (failure instanceof GraphProviderException ended) {
            assertThat(ended.code()).isEqualTo(Status.Code.CANCELLED);
        } else {
            assertThat(failure).isInstanceOf(IllegalStateException.class).hasMessage("not known");
        }
        awaitAnIdleServer();
    }

    /** The deadline of a remote call is not the only one. A caller can have its own. */
    @ParameterizedTest
    @EnumSource
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void theCallerSaysWhyItHasGone(Route route) throws Exception {
        for (Consumer<Cancellation> work : List.<Consumer<Cancellation>>of(
                caller -> routes.query(route, LONG_QUERY, caller, LONG_DEADLINE),
                caller -> routes.update(route, SparqlUpdateCall.of(UPDATES.getFirst()), caller, LONG_DEADLINE))) {
            Cancellation gone = afterAMoment();
            var failure = catchThrowableOfType(GraphProviderException.class, () -> work.accept(new Cancellation() {
                @Override
                public boolean isCancelled() {
                    return gone.isCancelled();
                }

                @Override
                public void check() {
                    if (isCancelled()) {
                        throw new GraphProviderException(Status.Code.DEADLINE_EXCEEDED, "too late");
                    }
                }
            }));
            assertThat(failure.code()).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
            assertThat(failure).hasMessage("too late");
            awaitAnIdleServer();
        }
    }

    @ParameterizedTest
    @EnumSource
    void theCallerIsNotAskedAnyMoreAfterItsWork(Route route) throws Exception {
        var asked = new AtomicInteger();
        Cancellation counting = () -> {
            asked.incrementAndGet();
            return false;
        };
        routes.query(route, SparqlQueryCall.of("ASK { }", SCOPE), counting, LONG_DEADLINE);
        routes.update(route, SparqlUpdateCall.of("INSERT DATA { }"), counting, LONG_DEADLINE);
        requireNoFurtherQuestion(asked);
    }

    @Test
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void theCallerIsNotAskedAnyMoreAfterLongWork() throws Exception {
        var asked = new AtomicInteger();
        var watch = new CallerWatch(() -> asked.incrementAndGet() == 0, () -> { });
        while (asked.get() < 2) {
            Thread.sleep(10);
        }
        watch.close();
        requireNoFurtherQuestion(asked);
    }

    private static void requireNoFurtherQuestion(AtomicInteger asked) throws InterruptedException {
        Thread.sleep(200);
        int before = asked.get();
        Thread.sleep(300);
        assertThat(asked).hasValue(before);
    }

    @Test
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aCallerThatHasGoneDoesNotWaitForASilentServer() throws Exception {
        var ended = new Semaphore(0);
        var silent = new RdfDatasetServiceGrpc.RdfDatasetServiceImplBase() {
            @Override
            public void executeQuery(ExecuteQueryRequest request, StreamObserver<ExecuteQueryResponse> observer) {
                ((ServerCallStreamObserver<?>) observer).setOnCancelHandler(ended::release);
            }

            @Override
            public void streamRdf(StreamRdfRequest request, StreamObserver<StreamRdfResponse> observer) {
                ((ServerCallStreamObserver<?>) observer).setOnCancelHandler(ended::release);
            }
        };
        String name = InProcessServerBuilder.generateName();
        var server = InProcessServerBuilder.forName(name).addService(silent).build().start();
        var channel = InProcessChannelBuilder.forName(name).build();
        try (var client = new GrpcGraphProvider(SparqlRoutes.capabilities(), channel, true, LONG_DEADLINE)) {
            for (Consumer<Cancellation> call : List.<Consumer<Cancellation>>of(
                    caller -> client.query(LONG_QUERY, caller),
                    caller -> client.readGraph(new GraphReadSelection.EntireDataset(), caller))) {
                var failure = catchThrowableOfType(
                        GraphProviderException.class, () -> call.accept(afterAMoment()));
                assertThat(failure.code()).isEqualTo(Status.Code.CANCELLED);
                ended.acquire();
            }
        } finally {
            server.shutdownNow();
        }
    }

    /**
     * A query that computes does not leave the processor of its virtual thread. With one on each processor,
     * no other virtual thread has a turn, so nothing that stops them can wait for one.
     */
    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {"DEADLINE_EXCEEDED", "CANCELLED"})
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aServerWithVirtualThreadsIsFreeAgain(Status.Code end) throws Exception {
        boolean late = end == Status.Code.DEADLINE_EXCEEDED;
        try (var server = new SparqlRoutes(
                SparqlRoutes.capabilities(), Set.of("urn:g"), Executors.newVirtualThreadPerTaskExecutor())) {
            server.update(Route.LOCAL, STORED);
            assertThat(oneOnEachProcessor(Executors.newCachedThreadPool(), () -> server.query(Route.GRPC, LONG_QUERY,
                    late ? Cancellation.NONE : afterAMoment(), late ? Duration.ofSeconds(1) : LONG_DEADLINE)))
                    .containsOnly(end);
            server.query(Route.GRPC, SparqlQueryCall.of("ASK { }", SCOPE));
        }
    }

    @Test
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aQueryOnEachVirtualThreadEnds() throws Exception {
        assertThat(oneOnEachProcessor(Executors.newVirtualThreadPerTaskExecutor(),
                () -> routes.query(Route.LOCAL, LONG_QUERY, afterAMoment(), LONG_DEADLINE)))
                .containsOnly(Status.Code.CANCELLED);
    }

    @Test
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aServerWhoseVirtualThreadsAreInterruptedEndsItsWork() throws Exception {
        ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
        try (var server = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of("urn:g"), threads)) {
            server.update(Route.LOCAL, STORED);
            Thread.ofPlatform().start(() -> {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(500));
                threads.shutdownNow();
            });
            var failure = catchThrowableOfType(GraphProviderException.class,
                    () -> server.query(Route.GRPC, LONG_QUERY, Cancellation.NONE, LONG_DEADLINE));
            assertThat(failure.code()).isEqualTo(Status.Code.CANCELLED);
            while (Thread.getAllStackTraces().keySet().stream()
                    .anyMatch(thread -> thread.getName().equals("protomolt-jena-grpc-call"))) {
                Thread.sleep(10);
            }
        }
    }

    /** Returns how each of the queries ended. */
    private static List<Status.Code> oneOnEachProcessor(ExecutorService callers, Runnable query) throws Exception {
        try {
            var ends = new ArrayList<Future<Status.Code>>();
            for (int i = 0; i < Runtime.getRuntime().availableProcessors(); i++) {
                ends.add(callers.submit(
                        () -> catchThrowableOfType(GraphProviderException.class, query::run).code()));
            }
            var codes = new ArrayList<Status.Code>();
            for (Future<Status.Code> end : ends) {
                codes.add(end.get());
            }
            return codes;
        } finally {
            callers.shutdownNow();
        }
    }

    /** A caller that goes after the query has begun. */
    private static Cancellation afterAMoment() {
        long start = System.nanoTime();
        return () -> System.nanoTime() - start > TimeUnit.MILLISECONDS.toNanos(500);
    }

    private void awaitAnIdleServer() throws InterruptedException {
        while (routes.serverIsBusy()) {
            Thread.sleep(10);
        }
    }

    static Stream<Arguments> queriesOnEveryRoute() {
        return onEveryRoute(QUERIES);
    }

    static Stream<Arguments> updatesOnEveryRoute() {
        return onEveryRoute(UPDATES);
    }

    private static Stream<Arguments> onEveryRoute(List<String> texts) {
        return Arrays.stream(Route.values())
                .flatMap(route -> texts.stream().map(text -> Arguments.of(route, text)));
    }
}
