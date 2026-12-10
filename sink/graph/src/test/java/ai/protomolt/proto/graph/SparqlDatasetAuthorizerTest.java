package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import io.grpc.Status;
import java.util.Set;
import org.junit.jupiter.api.Test;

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

    private static void requireDenied(String query) {
        assertThatThrownBy(() -> authorize(query)).isInstanceOfSatisfying(GraphProviderException.class,
                error -> assertThat(error.code())
                        .isEqualTo(Status.Code.PERMISSION_DENIED));
    }

    private static void authorize(String query) {
        SparqlDatasetAuthorizer.authorizeAndParse(
                JenaGraphProvider.defaultCapabilities("test"), SparqlQueryCall.of(query, SCOPE));
    }
}
