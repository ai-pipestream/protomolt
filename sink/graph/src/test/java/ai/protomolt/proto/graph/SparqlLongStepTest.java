package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.protomolt.proto.graph.spi.GraphProvider;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.v1.GraphCapability;
import io.grpc.Status;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.query.ARQ;
import org.apache.jena.query.DatasetFactory;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphBase;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.core.DatasetGraphWrapper;
import org.apache.jena.sparql.core.GraphView;
import org.apache.jena.sparql.core.Quad;
import org.apache.jena.sparql.engine.ExecutionContext;
import org.apache.jena.sparql.engine.main.OpExecutor;
import org.apache.jena.sparql.engine.main.QC;
import org.apache.jena.system.Txn;
import org.apache.jena.tdb2.solver.OpExecutorTDB2;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A single step of a query or an update can take long as well: a path, a list, or the writing. It ends
 * soon after the caller has gone, too.
 */
class SparqlLongStepTest {
    private static final int SECONDS = 20;
    private static final int TRIPLES = 40_000;
    private static final Node GRAPH = NodeFactory.createURI("urn:g");
    private static final SparqlDatasetRestriction SCOPE =
            SparqlDatasetRestriction.scoped(Set.of("urn:g"), Set.of("urn:g"));
    private static final String LIST = "PREFIX list: <http://jena.apache.org/ARQ/list#> ";

    /** Thirty nodes that all know each other, and a list that comes back to its start. */
    private static final String STORED = "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> "
            + "INSERT DATA { GRAPH <urn:g> { <urn:l0> rdf:first 1 ; rdf:rest <urn:l1> . "
            + "<urn:l1> rdf:first 2 ; rdf:rest <urn:l0> . <urn:m0> rdf:first 3 ; rdf:rest <urn:m1> . "
            + "<urn:m1> rdf:first 4 ; rdf:rest rdf:nil . "
            + IntStream.range(0, 900).mapToObj(i -> "<urn:k%d> <urn:p> <urn:k%d>".formatted(i / 30, i % 30))
                    .collect(Collectors.joining(" . ")) + " } }";

    @TempDir
    Path directory;

    @ParameterizedTest
    @ValueSource(strings = {
            "ASK { GRAPH <urn:g> { <urn:k0> <urn:p>{8} <urn:none> } }",
            "ASK { GRAPH <urn:g> { <urn:none> ^<urn:p>{8} <urn:k0> } }",
            "SELECT ?s { GRAPH <urn:g> { ?s <urn:p> <urn:k1> FILTER NOT EXISTS { ?s (!<urn:q>){8} <urn:none> } } }",
            "SELECT ?o { GRAPH ?g { <urn:k0> (<urn:p>|<urn:q>){8} ?o } }",
            LIST + "SELECT ?n { GRAPH <urn:g> { <urn:l0> list:length ?n } }",
            LIST + "SELECT ?n { GRAPH <urn:g> { <urn:l1> list:member ?n } }",
            "INSERT { GRAPH <urn:g> { <urn:new> <urn:p> ?o } } WHERE { GRAPH <urn:g> { <urn:k0> <urn:p>{8} ?o } }",
            "DELETE { GRAPH <urn:g> { <urn:k0> <urn:p> ?o } } USING <urn:g> WHERE { <urn:k0> <urn:p>{8} ?o }",
            "WITH <urn:g> DELETE { <urn:k0> <urn:p> ?o } WHERE { <urn:k0> <urn:p>{8} ?o }",
            LIST + "WITH <urn:g> INSERT { <urn:new> <urn:p> ?n } WHERE { <urn:l0> list:length ?n }"
    })
    @Timeout(value = 2 * SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aLongPathOrListEnds(String text) {
        for (JenaGraphProvider provider : bothStores()) {
            try (provider) {
                provider.update(SparqlUpdateCall.of(STORED), Cancellation.NONE);
                long before = size(provider);
                requireCancelled(provider, text);
                assertThat(size(provider)).isEqualTo(before);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "ASK { GRAPH <urn:g> { <urn:k0> <urn:p>{8} <urn:none> } }",
            "DELETE { GRAPH <urn:g> { <urn:k0> <urn:p> ?o } } USING <urn:g> WHERE { <urn:k0> <urn:p>{8} ?o }"
    })
    @Timeout(value = 2 * SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aLongPathEndsInAnInterruptedThread(String text) {
        Thread worker = Thread.currentThread();
        for (JenaGraphProvider provider : bothStores()) {
            try (provider) {
                provider.update(SparqlUpdateCall.of(STORED), Cancellation.NONE);
                Thread.ofVirtual().start(() -> {
                    pause(500);
                    worker.interrupt();
                });
                requireCancelled(provider, text, Cancellation.NONE);
                assertThat(Thread.interrupted()).isTrue();
                long before = size(provider);
                provider.update(SparqlUpdateCall.of("INSERT DATA { <urn:new> <urn:p> 1 }"), Cancellation.NONE);
                assertThat(size(provider)).isEqualTo(before + 1);
            }
        }
    }

    /** An interrupt in the commit closes the files of TDB2, and then it takes no update any more. */
    @Test
    void aTransactionIsDoneThoughItsThreadIsInterruptedAtTheEnd() {
        for (JenaGraphProvider provider : bothStores()) {
            try (provider) {
                long written = provider.inWriteTransaction(session -> {
                    long done = session.update(
                            SparqlUpdateCall.of("INSERT DATA { <urn:a> <urn:p> 1 }"), Cancellation.NONE);
                    Thread.currentThread().interrupt();
                    return done;
                }, Cancellation.NONE);
                assertThat(Thread.interrupted()).isTrue();
                assertThat(written).isEqualTo(1);
                provider.update(SparqlUpdateCall.of("INSERT DATA { <urn:b> <urn:p> 1 }"), Cancellation.NONE);
                assertThat(size(provider)).isEqualTo(2);
            }
        }
    }

    @Test
    void aShortPathOrListGivesItsRows() {
        for (JenaGraphProvider provider : bothStores()) {
            try (provider) {
                provider.update(SparqlUpdateCall.of(STORED), Cancellation.NONE);
                assertThat(count(provider, "<urn:k0> <urn:p>{2} ?o")).isEqualTo(900);
                assertThat(count(provider, "<urn:k0> <urn:p>* ?o")).isEqualTo(30);
                assertThat(count(provider, "?s <urn:p>+ <urn:k7>")).isEqualTo(30);
                assertThat(count(provider, "?s !<urn:p> ?o")).isEqualTo(8);
                assertThat(count(provider, "<urn:m0> <http://jena.apache.org/ARQ/list#member> ?o")).isEqualTo(2);
                assertThat(count(provider, "<urn:m0> <http://jena.apache.org/ARQ/list#length> ?n")).isEqualTo(1);
            }
        }
    }

    /** Each quad takes a millisecond to write here, so that each of these updates would take 40 seconds. */
    @ParameterizedTest
    @ValueSource(strings = {
            "INSERT { GRAPH <urn:new> { ?s ?p ?o } } WHERE { GRAPH <urn:g> { ?s ?p ?o } }",
            "DELETE { GRAPH <urn:g> { ?s ?p ?o } } WHERE { GRAPH <urn:g> { ?s ?p ?o } }",
            "DELETE WHERE { GRAPH <urn:g> { ?s ?p ?o } }",
            "INSERT DATA { GRAPH <urn:new> { %s } }",
            "DELETE DATA { GRAPH <urn:g> { %s } }",
            "COPY <urn:g> TO <urn:new>",
            "ADD <urn:g> TO DEFAULT",
            "COPY DEFAULT TO <urn:g>",
            "MOVE <urn:g> TO <urn:new>",
            "CLEAR GRAPH <urn:g>",
            "CLEAR ALL",
            "LOAD <%f>",
            "LOAD <%f> INTO GRAPH <urn:new>",
            "LOAD SILENT <%f> INTO GRAPH <urn:new>"
    })
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void anUpdateEndsWhileItWrites(String text) throws Exception {
        DatasetGraph store = DatasetGraphFactory.createTxnMem();
        Node property = NodeFactory.createURI("urn:p");
        Txn.executeWrite(store, () -> IntStream.range(0, TRIPLES).forEach(i -> {
            Node subject = NodeFactory.createURI("urn:s" + i);
            store.add(GRAPH, subject, property, property);
            store.add(Quad.defaultGraphIRI, subject, property, property);
        }));
        String triples = IntStream.range(0, TRIPLES)
                .mapToObj(i -> "<urn:s" + i + "> <urn:p> <urn:p> .").collect(Collectors.joining("\n"));
        Path file = Files.writeString(directory.resolve("data.ttl"), triples);
        try (JenaGraphProvider provider = over(new SlowStore(store))) {
            requireCancelled(provider, text.replace("%s", triples).replace("%f", file.toUri().toString()));
            assertThat(size(provider)).isEqualTo(2 * TRIPLES);
        }
    }

    @Test
    void noFurtherOperationBeginsAfterTheCallerHasGone() {
        AtomicBoolean gone = new AtomicBoolean();
        List<String> dropped = new ArrayList<>();
        DatasetGraph store = new DatasetGraphWrapper(DatasetGraphFactory.createTxnMem()) {
            @Override
            public void removeGraph(Node graph) {
                dropped.add(graph.getURI());
                gone.set(true);
                pause(1_000);
            }
        };
        try (JenaGraphProvider provider = over(store)) {
            provider.update(SparqlUpdateCall.of("INSERT DATA { GRAPH <urn:a> { <urn:s> <urn:p> 1 } "
                    + "GRAPH <urn:b> { <urn:s> <urn:p> 1 } }"), Cancellation.NONE);
            var failure = catchThrowableOfType(GraphProviderException.class, () -> provider.update(
                    SparqlUpdateCall.of("DROP GRAPH <urn:a> ; DROP GRAPH <urn:b>"), gone::get));
            assertThat(dropped).containsExactly("urn:a");
            assertThat(failure.code()).isEqualTo(Status.Code.CANCELLED);
        }
    }

    /** A host program can have changed how Jena runs a query, in the settings of Jena. */
    @Test
    void theExecutorOfTheHostProgramStays() {
        AtomicBoolean used = new AtomicBoolean();
        try (JenaGraphProvider provider = JenaGraphProvider.createInMemory(SparqlRoutes.capabilities())) {
            QC.setFactory(ARQ.getContext(), execution -> {
                used.set(true);
                return OpExecutor.stdFactory.create(execution);
            });
            count(provider, "?s ?p ?o");
            assertThat(used).isTrue();
            used.set(false);
            provider.update(SparqlUpdateCall.of("DELETE WHERE { ?s ?p ?o }"), Cancellation.NONE);
            assertThat(used).isTrue();
        } finally {
            QC.setFactory(ARQ.getContext(), null);
        }
    }

    /** TDB2 has an executor of its own, which joins triples without reading their names. */
    @Test
    void theExecutorOfAStoreOnDiskStays() {
        try (var provider = JenaGraphProvider.openTdb2(directory, SparqlRoutes.capabilities())) {
            DatasetGraph store = provider.dataset().asDatasetGraph();
            var execution = ExecutionContext.create(store, SparqlFunctions.contextFor(store));
            assertThat(QC.getFactory(execution.getContext()).create(execution)).isInstanceOf(OpExecutorTDB2.class);
        }
    }

    private List<JenaGraphProvider> bothStores() {
        return List.of(JenaGraphProvider.createInMemory(SparqlRoutes.capabilities()),
                JenaGraphProvider.openTdb2(directory.resolve("tdb2"), SparqlRoutes.capabilities()));
    }

    private static JenaGraphProvider over(DatasetGraph store) {
        return new JenaGraphProvider(DatasetFactory.wrap(store),
                SparqlRoutes.capabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD), false);
    }

    private static void requireCancelled(GraphProvider provider, String text) {
        long start = System.nanoTime();
        requireCancelled(provider, text, () -> System.nanoTime() - start > TimeUnit.MILLISECONDS.toNanos(500));
    }

    private static void requireCancelled(GraphProvider provider, String text, Cancellation caller) {
        boolean query = text.contains("ASK {") || text.contains("SELECT ");
        var failure = catchThrowableOfType(GraphProviderException.class, () -> {
            if (query) {
                provider.query(SparqlQueryCall.of(text, SCOPE), caller);
            } else {
                provider.update(SparqlUpdateCall.of(text), caller);
            }
        });
        assertThat(failure.code()).isEqualTo(Status.Code.CANCELLED);
    }

    private static int count(GraphProvider provider, String pattern) {
        var rows = (SparqlQueryResult.Select) provider.query(SparqlQueryCall.of(
                "SELECT * { GRAPH <urn:g> { " + pattern + " } }", SCOPE), Cancellation.NONE);
        return rows.rows().size();
    }

    private static long size(JenaGraphProvider provider) {
        DatasetGraph store = provider.dataset().asDatasetGraph();
        return Txn.calculateRead(store, () -> store.stream().count());
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class SlowStore extends DatasetGraphWrapper {
        private SlowStore(DatasetGraph store) {
            super(store);
        }

        @Override
        public Graph getDefaultGraph() {
            return GraphView.createDefaultGraph(this);
        }

        @Override
        public Graph getGraph(Node graph) {
            return GraphView.createNamedGraph(this, graph);
        }

        @Override
        public void add(Quad quad) {
            pause(1);
            super.add(quad);
        }

        @Override
        public void add(Node graph, Node subject, Node predicate, Node object) {
            pause(1);
            super.add(graph, subject, predicate, object);
        }

        @Override
        public void delete(Quad quad) {
            pause(1);
            super.delete(quad);
        }

        @Override
        public void delete(Node graph, Node subject, Node predicate, Node object) {
            pause(1);
            super.delete(graph, subject, predicate, object);
        }

        @Override
        public void deleteAny(Node graph, Node subject, Node predicate, Node object) {
            DatasetGraphBase.deleteAny(this, graph, subject, predicate, object);
        }
    }
}
