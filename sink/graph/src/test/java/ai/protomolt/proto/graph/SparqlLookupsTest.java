package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import java.util.Iterator;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.jena.atlas.iterator.Iter;
import org.apache.jena.graph.Graph;
import org.apache.jena.graph.Node;
import org.apache.jena.query.DatasetFactory;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.core.DatasetGraphWrapper;
import org.apache.jena.sparql.core.GraphView;
import org.apache.jena.sparql.core.Quad;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A query with a value in a filter looks this value up. It does not read all triples to test each row. */
class SparqlLookupsTest {
    private static final int ENTITIES = 1_000;
    private static final int FEW = 100;
    private static final String STORED = IntStream.range(0, ENTITIES).mapToObj(i -> """
            <urn:e%1$d> <urn:type> <urn:T> ; <urn:id> <urn:id%1$d> ; <urn:name> 'n%1$d' ; <urn:score> %1$d ; <urn:knows> <urn:e%2$d> .
            """.formatted(i, (i + 1) % ENTITIES) + (i % 10 == 1 ? "<urn:e%d> <urn:replacedBy> <urn:e%d> .\n".formatted(i, i / 2) : ""))
            .collect(Collectors.joining("", "INSERT DATA { GRAPH <urn:g> {\n", "} }"));

    private final AtomicInteger read = new AtomicInteger();
    private JenaGraphProvider provider;

    @BeforeEach
    void start() {
        provider = new JenaGraphProvider(DatasetFactory.wrap(new CountingStore(DatasetGraphFactory.createTxnMem())),
                SparqlRoutes.capabilities(), false);
        provider.update(SparqlServerStateTest.update(STORED), Cancellation.NONE);
    }

    @AfterEach
    void stop() {
        provider.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "?s :id ?id . ?s :name ?n FILTER (?s = :e5 || ?n = 'n7')",
        "?s :id ?id . ?s :name ?n FILTER (?n = 'n7' || ?s = :e5)",
        "?s :id ?id ; :name ?n FILTER (?id = :id5 || ?n = 'n7')",
        "?s :type ?t ; :id ?id ; :name ?n ; :score ?c FILTER (?id = :id5 || ?n = 'n7')",
        "?s :type ?t ; :id ?id ; :name ?n ; :score ?c FILTER (?s = :e5 || ?n = 'n7')",
        "?s :type ?t ; :id ?id ; :name ?n FILTER (?id = :id5 || ?n = 'n7' || ?s = :e9)",
        "?s :id ?id ; :name ?n OPTIONAL { ?s :replacedBy ?r } FILTER (?id = :id5 || ?n = 'n7')",
        "?s :id ?id ; :name ?n ; :replacedBy ?r FILTER (?id = :id11 || ?r = :e10)",
        "?s :knows ?t . ?t :id ?id ; :name ?n FILTER (?s = :e5 || ?n = 'n7')",
        "?s :id ?id ; :name ?n FILTER (?id = :id5 || ?n = 'n7') FILTER (?n != 'n1')",
        "{ ?s :id ?id ; :name ?n } UNION { ?s :id ?id ; :knows ?t . ?t :name ?n } FILTER (?id = :id5 || ?n = 'n7')",
        "?s :name ?n ; :knows/:name ?m FILTER (?n = 'n5' || ?m = 'n7')",
        "?s :id ?id VALUES ?s { :e1 :e2 :e3 :e4 :e5 :e6 :e7 :e8 } FILTER (?s IN (:e1, :e2, :e3, :e4, :e5, :e6, :e7, :e8))",
        "GRAPH ?g { ?s :id ?id ; :name ?n FILTER (?id = :id5 || ?n = 'n7') }",
        "OPTIONAL { ?s :name ?n } OPTIONAL { ?s :id ?id } FILTER (?s = :e5)",
        "OPTIONAL { ?s :name ?n } OPTIONAL { ?s :id ?id } FILTER (?s IN (:e5, :e6))",
        "OPTIONAL { ?s :name ?n } OPTIONAL { ?s :id ?id } OPTIONAL { ?s :replacedBy ?r } FILTER (?s = :e5)",
        "OPTIONAL { :e1 :name ?m } OPTIONAL { ?s :id ?id ; :name ?n } FILTER (?s = :e5)"
    })
    void aValueIsLookedUp(String pattern) {
        assertThat(readFor(pattern)).isLessThan(FEW);
    }

    /** Then only the rows that are right have to be looked up in the other triples. */
    @ParameterizedTest
    @ValueSource(strings = {
        "?s :score ?c ; :id ?id ; :name ?n FILTER (?id = :id5 || ?c = 7)",
        "?s :score ?c ; :id ?id ; :name ?n FILTER (?c > 995 || ?id = :id5)",
        "?s :score ?c ; :id ?id ; :name ?n FILTER (?id = :id5 || ?n = 'n8' || ?c = 7)",
        "?s :id ?id ; :name ?n FILTER (?id IN (:id5, :id6) || ?n = 'n7')",
        "?s :score ?c FILTER EXISTS { ?s :type :T } FILTER (?c = 5 || ?c = 7)",
        "?s :name ?n OPTIONAL { { ?x :knows ?k FILTER (?s = ?k) } } FILTER (?s IN (:e5, :e6))",
        "?s :name ?n OPTIONAL { { ?x :knows ?k FILTER (?s = ?k) } } FILTER (?s = :e5 || ?n = 'n7')",
        "?s :name ?n { SELECT ?s { ?s :score ?c } ORDER BY ?c LIMIT 10 } FILTER (?s IN (:e5, :e6))"
    })
    void anotherConditionTestsTheRowsOfOneTriple(String pattern) {
        assertThat(readFor(pattern)).isLessThan(ENTITIES + FEW);
    }

    private int readFor(String pattern) {
        read.set(0);
        var result = (SparqlQueryResult.Select) provider.query(SparqlServerStateTest.query(
                "PREFIX : <urn:> SELECT * { GRAPH <urn:g> { " + pattern + " } }"), Cancellation.NONE);
        assertThat(result.rows()).isNotEmpty();
        return read.get();
    }

    /** Counts the triples that it gives, and each search for some. */
    private final class CountingStore extends DatasetGraphWrapper {
        private CountingStore(DatasetGraph store) {
            super(store);
        }

        @Override
        public Graph getGraph(Node graph) {
            return GraphView.createNamedGraph(this, graph);
        }

        @Override
        public Iterator<Quad> find(Node graph, Node subject, Node predicate, Node object) {
            read.incrementAndGet();
            return Iter.map(super.find(graph, subject, predicate, object), quad -> {
                read.incrementAndGet();
                return quad;
            });
        }
    }
}
