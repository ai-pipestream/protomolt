package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.protomolt.proto.graph.SparqlRoutes.Route;
import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import io.grpc.Status;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.DatasetFactory;
import org.apache.jena.query.TxnType;
import org.apache.jena.sparql.core.Transactional.Promote;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.EnumSource.Mode;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A store has one writer at a time. A caller that goes while it waits for that one is not kept until
 * the other writer has ended. Each test here asks for the end while the other writer is still there.
 */
@Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
class WriterTurnTest {
    private static final SparqlUpdateCall LATE = insert("late");
    private static final Duration LONG_DEADLINE = Duration.ofMinutes(5);

    @TempDir
    Path directory;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aCancelledUpdateDoesNotWaitForTheOtherWriter(boolean onDisk) throws Exception {
        try (var provider = store(onDisk)) {
            whileWriting(provider, () -> requireEnd(
                    Status.Code.CANCELLED, () -> provider.update(LATE, afterAMoment())));
            provider.update(insert("next"), Cancellation.NONE);
            assertThat(subjects(provider)).containsExactly("urn:next");
        }
    }

    /** An interrupt while TDB2 reads or writes closes its files, so the wait must not be in TDB2. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anInterruptedThreadDoesNotWaitForTheOtherWriter(boolean onDisk) throws Exception {
        try (var provider = store(onDisk)) {
            whileWriting(provider, () -> {
                Thread waiting = Thread.currentThread();
                Thread.ofPlatform().start(() -> {
                    pause(300);
                    waiting.interrupt();
                });
                requireEnd(Status.Code.CANCELLED, () -> provider.update(LATE, Cancellation.NONE));
                assertThat(Thread.interrupted()).isTrue();
            });
            provider.update(insert("next"), Cancellation.NONE);
            assertThat(subjects(provider)).containsExactly("urn:next");
        }
    }

    @ParameterizedTest
    @EnumSource(value = Route.class, mode = Mode.INCLUDE, names = {"GRPC", "GRPC_TRANSACTION"})
    void aServerDoesNotKeepAThreadForACallerThatHasGone(Route route) throws Exception {
        try (var routes = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of("urn:g"))) {
            onAnotherThread(gone -> routes.whileWriting(gone), () -> {
                requireEnd(Status.Code.DEADLINE_EXCEEDED,
                        () -> update(route, routes.client(route, Duration.ofSeconds(1))));
                while (routes.serverIsBusy()) {
                    pause(10);
                }
            });
            routes.update(route, insert("next"));
            assertThat(routes.everyQuad()).extracting(quad -> quad.subject().toString())
                    .singleElement().asString().contains("urn:next");
        }
    }

    @Test
    void aServerWithVirtualThreadsDoesNotKeepAThreadEither() throws Exception {
        ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
        try (var routes = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of("urn:g"), threads)) {
            onAnotherThread(gone -> routes.whileWriting(gone), () -> {
                requireEnd(Status.Code.CANCELLED,
                        () -> routes.update(Route.GRPC, LATE, afterAMoment(), LONG_DEADLINE));
                while (Thread.getAllStackTraces().keySet().stream()
                        .anyMatch(thread -> thread.getName().equals("protomolt-jena-grpc-call"))) {
                    pause(10);
                }
            });
            routes.update(Route.GRPC, insert("next"));
            assertThat(routes.everyQuad()).hasSize(1);
        }
    }

    /** One caller in the middle goes. The others still write, in the order in which they came. */
    @Test
    void theOthersKeepTheirPlaces() throws Exception {
        Dataset dataset = DatasetFactory.createTxnMem();
        var order = Collections.synchronizedList(new ArrayList<Integer>());
        var gone = new AtomicBoolean();
        var writers = new ArrayList<Thread>();
        var failure = new AtomicReference<Throwable>();
        try (var first = WriterTurn.await(dataset, Cancellation.NONE)) {
            for (int i = 0; i < 5; i++) {
                int number = i;
                Thread writer = Thread.ofPlatform().start(() -> {
                    try (var turn = WriterTurn.await(dataset, number == 2 ? gone::get : Cancellation.NONE)) {
                        order.add(number);
                    } catch (GraphProviderException cancelled) {
                        failure.set(cancelled);
                    }
                });
                writers.add(writer);
                while (writer.getState() != Thread.State.TIMED_WAITING) {
                    pause(1);
                }
            }
            gone.set(true);
            writers.get(2).join();
            assertThat(order).isEmpty();
        }
        for (Thread writer : writers) {
            writer.join();
        }
        assertThat(order).containsExactly(0, 1, 3, 4);
        assertThat(failure.get()).isInstanceOf(GraphProviderException.class);
    }

    /** Many callers go in the same moment in which their turn comes. No turn may get lost. */
    @Test
    void aTurnThatComesTooLateGoesToTheNextOne() throws Exception {
        Dataset dataset = DatasetFactory.createTxnMem();
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var inside = new AtomicBoolean();
            for (int i = 0; i < 2_000; i++) {
                long end = System.nanoTime() + TimeUnit.MICROSECONDS.toNanos(i * 100L);
                callers.submit(() -> {
                    try (var turn = WriterTurn.await(dataset, () -> System.nanoTime() > end)) {
                        assertThat(inside.compareAndSet(false, true)).isTrue();
                        Thread.sleep(0, 100_000);
                        inside.set(false);
                    }
                    return null;
                });
            }
        }
        WriterTurn.await(dataset, Cancellation.NONE).close();
    }

    /** Two objects over one store, as with a provider and a projector. */
    @Test
    void everyWriterOfAStoreStandsInTheSameLine() {
        Dataset dataset = DatasetFactory.createTxnMem();
        try (var turn = WriterTurn.await(dataset, Cancellation.NONE)) {
            requireEnd(Status.Code.CANCELLED,
                    () -> WriterTurn.await(DatasetFactory.wrap(dataset.asDatasetGraph()), afterAMoment()));
            WriterTurn.await(DatasetFactory.createTxnMem(), Cancellation.NONE).close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRemoteReaderThatBecomesAWriterTakesItsTurn(boolean commit) throws Exception {
        try (var provider = store(true)) {
            var reader = new RemoteTxnWorker(provider, TxnType.READ_COMMITTED_PROMOTE, Cancellation.NONE);
            whileWriting(provider, () -> requireEnd(
                    Status.Code.CANCELLED, () -> promote(reader, Promote.READ_COMMITTED, afterAMoment())));
            assertThat(promote(reader, Promote.READ_COMMITTED, Cancellation.NONE)).isTrue();
            assertThat(promote(reader, Promote.READ_COMMITTED, Cancellation.NONE)).isTrue();
            requireEnd(Status.Code.CANCELLED, () -> provider.update(LATE, afterAMoment()));
            reader.call(() -> provider.update(insert("promoted"), Cancellation.NONE));
            if (commit) {
                reader.commitAndClose();
            } else {
                reader.abortAndClose();
            }
            provider.update(insert("next"), Cancellation.NONE);
            assertThat(subjects(provider)).containsExactlyInAnyOrderElementsOf(
                    commit ? List.of("urn:promoted", "urn:next") : List.of("urn:next"));
        }
    }

    /** Someone else has written since the reader began, so it stays a reader and holds nobody up. */
    @Test
    void aReaderThatCannotBecomeAWriterGivesItsTurnBack() throws Exception {
        try (var provider = store(true)) {
            var reader = new RemoteTxnWorker(provider, TxnType.READ_PROMOTE, Cancellation.NONE);
            provider.update(insert("between"), Cancellation.NONE);
            assertThat(promote(reader, Promote.ISOLATED, Cancellation.NONE)).isFalse();
            provider.update(insert("next"), Cancellation.NONE);
            reader.abortAndClose();
            assertThat(subjects(provider)).containsExactlyInAnyOrder("urn:between", "urn:next");
        }
    }

    /** In a transaction, the wait is for the begin of it. */
    private static long update(Route route, GraphProvider client) {
        return route == Route.GRPC
                ? client.update(LATE, Cancellation.NONE)
                : client.inWriteTransaction(session -> session.update(LATE, Cancellation.NONE), Cancellation.NONE);
    }

    private static boolean promote(RemoteTxnWorker worker, Promote mode, Cancellation caller) {
        try {
            return worker.promote(mode, caller);
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new AssertionError(failure);
        }
    }

    private JenaGraphProvider store(boolean onDisk) {
        return onDisk
                ? JenaGraphProvider.openTdb2(directory.resolve("tdb2"), SparqlRoutes.capabilities())
                : JenaGraphProvider.createInMemory(SparqlRoutes.capabilities());
    }

    private static SparqlUpdateCall insert(String name) {
        return SparqlUpdateCall.of("INSERT DATA { <urn:" + name + "> <urn:p> 1 }");
    }

    private static List<String> subjects(JenaGraphProvider provider) {
        return provider.readGraph(new GraphReadSelection.EntireDataset(), Cancellation.NONE).quads().stream()
                .map(RdfQuad::subject).map(PbRdfCodec::toJenaNode).map(Object::toString).toList();
    }

    private static void whileWriting(JenaGraphProvider provider, Runnable work) throws Exception {
        onAnotherThread(held -> provider.inWriteTransaction(session -> {
            held.run();
            return null;
        }, Cancellation.NONE), work);
    }

    private interface Holder {
        /** Runs {@code held} while it holds the writer. */
        void hold(Runnable held);
    }

    /** Runs {@code work} here while {@code holder} holds the writer on another thread. */
    private static void onAnotherThread(Holder holder, Runnable work) throws Exception {
        var writes = new CountDownLatch(1);
        var done = new CountDownLatch(1);
        CompletableFuture<Void> other = CompletableFuture.runAsync(() -> holder.hold(() -> {
            writes.countDown();
            awaitUninterrupted(done);
        }), task -> Thread.ofPlatform().daemon().start(task));
        writes.await();
        try {
            work.run();
            assertThat(other).isNotDone();
        } finally {
            done.countDown();
        }
        other.get();
    }

    private static void awaitUninterrupted(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException interrupted) {
            throw new AssertionError(interrupted);
        }
    }

    private static void requireEnd(Status.Code code, Runnable work) {
        var failure = catchThrowableOfType(GraphProviderException.class, work::run);
        assertThat(failure.code()).isEqualTo(code);
    }

    private static Cancellation afterAMoment() {
        long start = System.nanoTime();
        return () -> System.nanoTime() - start > TimeUnit.MILLISECONDS.toNanos(300);
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            throw new AssertionError(interrupted);
        }
    }
}
