package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryRequest;
import ai.protomolt.proto.graph.spi.jena.v1.ExecuteQueryResponse;
import ai.protomolt.proto.graph.spi.jena.v1.RdfDatasetServiceGrpc.RdfDatasetServiceImplBase;
import ai.protomolt.proto.graph.spi.jena.v1.SelectRowBatch;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_DataTuple;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Var;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_VarTuple;
import ai.protomolt.proto.graph.v1.GraphCapability;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.jena.irix.IRIs;
import org.apache.jena.sparql.expr.aggregate.AggregateRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * What {@link GrpcGraphProvider} checks before it sends a query: the graphs that the text names, and
 * {@code SERVICE}. The rules that protect the process that runs the query are up to the server. It
 * need not be ours, and it may have functions that Jena does not have here.
 */
class GrpcGraphProviderQueryChecksTest {
    private static final RdfTerm ANSWER = RdfTerm.Literal.string("answer of the server");

    @ParameterizedTest
    @ValueSource(strings = {
        "SELECT (<http://jena.apache.org/ARQ/function#print>('x') AS ?v) {}",
        "SELECT (<java:org.example.Function>('x') AS ?v) {}",
        "SELECT (CALL(<http://jena.apache.org/ARQ/function#wait>, 1) AS ?v) {}",
        "SELECT (<http://jena.apache.org/ARQ/jsFunction#f>(1) AS ?v) {}",
        "SELECT (FOLD(?s ORDER BY CALL(?f, ?s)) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT (FOLD(?s ORDER BY <http://www.w3.org/ns/sparql#now>()) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT (FOLD(?s, ?s ORDER BY EXISTS { ?s ?p ?o }) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT ?v { <urn:a> DISTINCT(<java:org.example.Property>) ?v }",
        "SELECT ?v { <urn:a> MULTI(<urn:q>/<http://jena.apache.org/ARQ/property#unknown>) ?v }",
        "BASE <file:x> SELECT (<y> AS ?v) {}",
        "SELECT (COUNT(*) AS ?v) {}",
        "SELECT (AGG <urn:x>(?s) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT (<urn:x>(DISTINCT ?s) AS ?v) { VALUES ?s { 1 2 } }"
    })
    void theServerDecidesAboutFunctionsPathsAndTheBase(String text) throws Exception {
        assertThat(sent(SparqlQueryCall.of(text, scope(false)))).containsExactly(text);
    }

    /** The program of the client has an aggregate that is not one of Jena's. The server may have it too. */
    @ParameterizedTest
    @ValueSource(strings = {
        "SELECT (AGG <urn:x>(?s) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT (<urn:x>(DISTINCT ?s) AS ?v) { VALUES ?s { 1 2 } }"
    })
    void theServerDecidesAboutAnAggregateOfTheProgramOfTheClient(String text) throws Exception {
        AggregateRegistry.register("urn:x", (aggregate, distinct) -> {
            throw new AssertionError("the client computes nothing");
        });
        try {
            assertThat(sent(SparqlQueryCall.of(text, scope(false)))).containsExactly(text);
        } finally {
            AggregateRegistry.unregister("urn:x");
        }
    }

    @Test
    void theServerDecidesAboutTheBaseOfTheCall() throws Exception {
        String text = "SELECT (<y> AS ?v) {}";
        assertThat(sent(new SparqlQueryCall(text, "file:x", scope(false)))).containsExactly(text);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            SELECT ?v FROM <urn:other> { ?s ?p ?v }                                   | PERMISSION_DENIED
            SELECT ?v FROM NAMED <urn:other> { GRAPH ?g { ?s ?p ?v } }                | PERMISSION_DENIED
            SELECT ?v { GRAPH <urn:other> { ?s ?p ?v } }                              | PERMISSION_DENIED
            SELECT ?v { ?s ?p ?v } ORDER BY (EXISTS { GRAPH <urn:other> { ?a ?b ?c } }) | PERMISSION_DENIED
            SELECT (FOLD(?s ORDER BY EXISTS { GRAPH <urn:other> { ?a ?b ?c } }) AS ?v) { ?s ?p ?o } | PERMISSION_DENIED
            SELECT ?v { SERVICE <urn:remote> { ?s ?p ?v } }                           | PERMISSION_DENIED
            SELECT (SUM(IF(EXISTS { SERVICE <urn:remote> { ?a ?b ?c } }, 1, 0)) AS ?v) {} | PERMISSION_DENIED
            JSON { 'v' : ?v } WHERE { ?s ?p ?v }                                      | INVALID_ARGUMENT
            SELECT ?v { ?s ?p                                                         | INVALID_ARGUMENT
            """)
    void theClientStillRefusesWhatLeavesTheDatasetOfTheCaller(String text, Status.Code code) throws Exception {
        var requests = new ArrayList<ExecuteQueryRequest>();
        assertThatThrownBy(() -> ask(requests, SparqlQueryCall.of(text, scope(false))))
                .isInstanceOfSatisfying(GraphProviderException.class,
                        error -> assertThat(error.code()).isEqualTo(code));
        assertThat(requests).isEmpty();
    }

    @Test
    void theClientSendsAServiceThatTheCallerMayUse() throws Exception {
        String text = "SELECT ?v { SERVICE <urn:remote> { ?s ?p ?v } }";
        assertThat(sent(SparqlQueryCall.of(text, scope(true)))).containsExactly(text);
    }

    @Test
    void aProcessWithOnlyTheClientKeepsTheDefaultBaseOfJena() throws Exception {
        assertThat(inAnotherProcess(ClientProcess.class, "baseAfterAQuery"))
                .isEqualTo(Path.of("").toAbsolutePath().toUri().toString());
    }

    /**
     * Calls a static method with its own copy of Jena, because another test may have created a
     * provider or asked a query in this process.
     */
    static Object inAnotherProcess(Class<?> type, String method) throws Exception {
        var classPath = new ArrayList<URL>();
        for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
            classPath.add(Path.of(entry).toUri().toURL());
        }
        try (var isolated = new URLClassLoader(
                classPath.toArray(URL[]::new), ClassLoader.getPlatformClassLoader())) {
            Class<?> process = Class.forName(type.getName(), true, isolated);
            assertThat(process.getClassLoader()).isSameAs(isolated);
            return process.getMethod(method).invoke(null);
        }
    }

    /** A process that only asks a remote server. */
    public static final class ClientProcess {
        public static String baseAfterAQuery() throws Exception {
            sent(SparqlQueryCall.of("SELECT (<x> AS ?v) {}", scope(false)));
            return IRIs.getBaseStr();
        }

        /** The refusals of the client for the names of {@link SparqlRelativeGraphNameTest}, one in each line. */
        public static String refusedNames() throws Exception {
            var refusals = new ArrayList<String>();
            for (List<String> name : SparqlRelativeGraphNameTest.NAMES) {
                for (SparqlQueryCall call : SparqlRelativeGraphNameTest.calls(
                        name.get(0), name.get(1), name.getLast())) {
                    try {
                        sent(call);
                    } catch (GraphProviderException refusal) {
                        refusals.add(call + ": " + refusal.getMessage());
                    }
                }
            }
            return String.join("\n", refusals);
        }
    }

    private static SparqlDatasetRestriction scope(boolean federation) {
        return new SparqlDatasetRestriction(Set.of("urn:g"), Set.of("urn:g"), federation);
    }

    /** The texts that the server received for {@code call}, which it answered. */
    private static List<String> sent(SparqlQueryCall call) throws Exception {
        var requests = new ArrayList<ExecuteQueryRequest>();
        var answer = (SparqlQueryResult.Select) ask(requests, call);
        assertThat(answer.rows()).containsExactly(Map.of("v", ANSWER));
        assertThat(requests).allSatisfy(request ->
                assertThat(request.getBaseUri()).isEqualTo(call.baseUri() == null ? "" : call.baseUri()));
        return requests.stream().map(ExecuteQueryRequest::getQuery).toList();
    }

    /** Asks a server that answers every query. */
    private static SparqlQueryResult ask(List<ExecuteQueryRequest> requests, SparqlQueryCall call) throws Exception {
        String name = InProcessServerBuilder.generateName();
        var server = InProcessServerBuilder.forName(name).directExecutor().addService(new RdfDatasetServiceImplBase() {
            @Override
            public void executeQuery(ExecuteQueryRequest request, StreamObserver<ExecuteQueryResponse> answers) {
                requests.add(request);
                answers.onNext(ExecuteQueryResponse.newBuilder().setSelectHeader(
                        RDF_VarTuple.newBuilder().addVars(RDF_Var.newBuilder().setName("v"))).build());
                answers.onNext(ExecuteQueryResponse.newBuilder().setSelectRows(SelectRowBatch.newBuilder().addRows(
                        RDF_DataTuple.newBuilder().addRow(PbRdfCodec.toPbTerm(ANSWER)))).build());
                answers.onCompleted();
            }
        }).build().start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try (var client = new GrpcGraphProvider(
                SparqlRoutes.capabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_FEDERATION),
                channel, true, Duration.ofSeconds(20))) {
            return client.query(call, Cancellation.NONE);
        } finally {
            server.shutdownNow();
        }
    }
}
