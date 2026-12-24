package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphWriteCommand;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import io.grpc.Status;
import java.util.List;
import java.util.Set;
import org.apache.jena.query.Query;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SparqlDatasetAuthorizerTest {
    private static final SparqlDatasetRestriction SCOPE =
            SparqlDatasetRestriction.scoped(Set.of(), Set.of("urn:allowed"));

    @Test
    void rejectsFederationInFilterExistsBeforeEvaluation() {
        requireDenied("ASK { FILTER EXISTS { SERVICE <urn:remote> { ?s ?p ?o } } }");
    }

    @Test
    void rejectsForbiddenGraphInProjectedExpression() {
        requireDenied("SELECT (EXISTS { GRAPH <urn:private> { ?s ?p ?o } } AS ?private) WHERE {}");
    }

    @Test
    void permitsVisibleGraphInNegatedExpression() {
        authorize("ASK { FILTER NOT EXISTS { GRAPH <urn:allowed> { ?s ?p ?o } } }");
    }

    @ParameterizedTest
    @ValueSource(strings = {
        // Sort conditions
        "SELECT * WHERE { ?s ?p ?o } ORDER BY (EXISTS { %s })",
        "SELECT * WHERE { ?s ?p ?o } ORDER BY ?s DESC(IF(EXISTS { %s }, 1, 0))",
        "SELECT * WHERE { VALUES ?s { 1 2 } } ORDER BY (NOT EXISTS { %s })",
        "SELECT * WHERE { { SELECT ?s WHERE { ?s ?p ?o } ORDER BY (EXISTS { %s }) LIMIT 1 } }",
        "ASK { FILTER EXISTS { SELECT ?s WHERE { ?s ?p ?o } ORDER BY (EXISTS { %s }) LIMIT 1 } }",
        "SELECT * WHERE { ?s ?p ?o } ORDER BY (EXISTS { ?a ?b ?c FILTER NOT EXISTS { %s } })",
        "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o } ORDER BY (EXISTS { %s }) LIMIT 1",
        "DESCRIBE ?s WHERE { ?s ?p ?o } ORDER BY (EXISTS { %s }) LIMIT 1",
        // Aggregate arguments
        "SELECT (SUM(IF(EXISTS { %s }, 1, 0)) AS ?n) WHERE { ?s ?p ?o }",
        "SELECT (COUNT(DISTINCT EXISTS { %s }) AS ?n) WHERE { ?s ?p ?o }",
        "SELECT ?s (SAMPLE(EXISTS { %s }) AS ?n) WHERE { ?s ?p ?o } GROUP BY ?s",
        "SELECT (GROUP_CONCAT(STR(EXISTS { %s }); separator=',') AS ?n) WHERE { ?s ?p ?o }",
        "SELECT ?s WHERE { ?s ?p ?o } GROUP BY ?s HAVING (SUM(IF(EXISTS { %s }, 1, 0)) > 0)",
        "SELECT ?s WHERE { ?s ?p ?o } GROUP BY ?s ORDER BY MAX(EXISTS { %s })",
        "SELECT (SUM(IF(EXISTS { ?a ?b ?c FILTER NOT EXISTS { %s } }, 1, 0)) AS ?n) {}",
        "SELECT * { ?s ?p ?o } ORDER BY (EXISTS { SELECT (SUM(IF(EXISTS { %s }, 1, 0)) AS ?m) { ?a ?b ?c } })",
        // Positions the walker already reached
        "ASK { FILTER EXISTS { FILTER NOT EXISTS { %s } } }",
        "ASK { OPTIONAL { ?s ?p ?o FILTER EXISTS { %s } } }",
        "ASK { ?s ?p ?o MINUS { ?s ?p ?o FILTER EXISTS { %s } } }",
        "ASK { { ?s ?p ?o } UNION { FILTER EXISTS { %s } } }",
        "ASK { ?s ?p ?o LATERAL { ?s ?q ?v FILTER EXISTS { %s } } }",
        "ASK { UNFOLD (IF(EXISTS { %s }, ?a, ?b) AS ?v) }",
        "ASK { FILTER <urn:function>(EXISTS { %s }) }",
        "SELECT * WHERE { BIND (EXISTS { %s } AS ?v) }",
        "SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o } GROUP BY (EXISTS { %s } AS ?v)",
        "SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o } HAVING (EXISTS { %s })",
        "SELECT * WHERE { { SELECT * WHERE { %s } } }",
        "ASK { ?s ?p ?o . ?list <http://jena.apache.org/ARQ/list#member> ?m FILTER EXISTS { %s } }",
        "CONSTRUCT { ?s ?p ?v } WHERE { ?s ?p ?o BIND (EXISTS { %s } AS ?v) }",
        "DESCRIBE ?s WHERE { ?s ?p ?o FILTER EXISTS { %s } }"
    })
    void deniesFederationAndForbiddenGraphsWhereverAQueryCarriesAPattern(String shape) {
        requireDenied(shape.replace("%s", "SERVICE <urn:remote> { ?x ?y ?z }"));
        requireDenied(shape.replace("%s", "GRAPH <urn:private> { ?x ?y ?z }"));
        requireDenied(shape.replace("%s", "GRAPH <" + SnapshotProjector.CONTROL_GRAPH + "> { ?x ?y ?z }"));
        authorize(shape.replace("%s", "GRAPH <urn:allowed> { ?x ?y ?z }"));
    }

    @Test
    void formsThatNameAGraphOrResourceOnlyAsDataCannotReachAHiddenGraph() {
        try (var provider = JenaGraphProvider.createInMemory(JenaGraphProvider.defaultCapabilities("test"))) {
            provider.writeGraph(GraphWriteCommand.replaceNamedGraph("urn:private", List.of(new RdfTriple(
                    new RdfTerm.Iri("urn:secret"), new RdfTerm.Iri("urn:p"), RdfTerm.Literal.string("hidden")))),
                    Cancellation.NONE);
            for (String query : List.of(
                    "ASK { VALUES ?g { <urn:private> } GRAPH ?g { ?s ?p ?o } }",
                    "ASK { GRAPH ?g { ?s ?p ?o } } VALUES ?g { <urn:private> }",
                    "ASK { BIND (<urn:private> AS ?g) GRAPH ?g { ?s ?p ?o } }")) {
                var answer = (SparqlQueryResult.Ask) provider.query(SparqlQueryCall.of(query, SCOPE), Cancellation.NONE);
                assertThat(answer.answer()).as(query).isFalse();
            }
            for (String query : List.of(
                    "DESCRIBE <urn:secret>",
                    "DESCRIBE ?s WHERE { VALUES ?s { <urn:secret> } }",
                    "CONSTRUCT { <urn:secret> ?p ?o } WHERE { <urn:secret> ?p ?o }",
                    "CONSTRUCT { GRAPH <urn:private> { ?s ?p ?o } } WHERE { GRAPH ?g { ?s ?p ?o } }")) {
                var graph = (SparqlQueryResult.Construct)
                        provider.query(SparqlQueryCall.of(query, SCOPE), Cancellation.NONE);
                assertThat(graph.triples()).as(query).isEmpty();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "INSERT { <urn:s> <urn:p> ?z } WHERE { %s }",
        "DELETE { ?s ?p ?o } WHERE { ?s ?p ?o FILTER EXISTS { %s } }",
        "INSERT { <urn:s> <urn:p> ?n } WHERE { SELECT (SUM(IF(EXISTS { %s }, 1, 0)) AS ?n) { ?s ?p ?o } }",
        "INSERT { ?s <urn:p> 1 } WHERE { SELECT ?s { ?s ?p ?o } ORDER BY (EXISTS { %s }) LIMIT 1 }",
        "CREATE SILENT GRAPH <urn:g> ; INSERT { <urn:s> <urn:p> ?z } WHERE { %s }"
    })
    void updatesNeedTheFederationCapabilityForServiceInTheirWhereClause(String shape) {
        var service = SparqlUpdateCall.of(shape.replace("%s", "SERVICE <urn:remote> { ?x ?y ?z }"));
        var capabilities = JenaGraphProvider.defaultCapabilities("test");
        requireDenied(() -> JenaDatasetOperations.parseUpdateWithUsing(capabilities, service));
        requireDenied(() -> JenaDatasetOperations.parseUpdateWithUsing(capabilities, new SparqlUpdateCall(
                service.update(), null, List.of("urn:allowed"), List.of())));

        GraphProviderCapabilities federated = capabilities.toBuilder()
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_FEDERATION).build();
        JenaDatasetOperations.parseUpdateWithUsing(federated, service);
        // The trusted control plane writes any graph, so a graph pattern is not restricted here.
        JenaDatasetOperations.parseUpdateWithUsing(
                capabilities, SparqlUpdateCall.of(shape.replace("%s", "GRAPH <urn:private> { ?x ?y ?z }")));
    }

    @Test
    void theBaseOfAParsedQueryCanBeReplacedAndCleared() {
        Query query = SparqlDatasetAuthorizer.authorizeAndParse(JenaGraphProvider.defaultCapabilities("test"),
                SparqlQueryCall.of("BASE <http://example.org/> ASK {}", SCOPE)).parsedQuery();
        assertThat(query.getBaseURI()).isEqualTo("http://example.org/");
        query.setBaseURI("urn:other");
        assertThat(query.getBaseURI()).isEqualTo("urn:other");
        query.setBaseURI(null);
        assertThat(query.getBaseURI()).isNull();
    }

    private static void requireDenied(String query) {
        requireDenied(() -> authorize(query));
    }

    private static void requireDenied(ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOfSatisfying(GraphProviderException.class,
                error -> assertThat(error.code())
                        .isEqualTo(Status.Code.PERMISSION_DENIED));
    }

    private static void authorize(String query) {
        SparqlDatasetAuthorizer.authorizeAndParse(
                JenaGraphProvider.defaultCapabilities("test"), SparqlQueryCall.of(query, SCOPE));
    }
}
