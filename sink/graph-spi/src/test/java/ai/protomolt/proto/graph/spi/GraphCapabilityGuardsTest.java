package ai.protomolt.proto.graph.spi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.graph.v1.RdfVersion;
import ai.protomolt.proto.graph.v1.SparqlVersion;
import io.grpc.Status;
import java.util.List;
import org.junit.jupiter.api.Test;

class GraphCapabilityGuardsTest {

    private static GraphProviderCapabilities baseCapabilities(RdfVersion rdfVersion) {
        return GraphProviderCapabilities.newBuilder()
                .setProviderName("test-provider")
                .setProviderVersion("6.3.0")
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_GRAPH_READ)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_GRAPH_STORE_WRITE)
                .setRdfVersion(rdfVersion)
                .setMaxRequestBytes(4096)
                .setMaxResponseBytes(8192)
                .setMaxRowsPerBatch(16)
                .build();
    }

    @Test
    void validatesDualDialectCapabilityDeclarationAndRefusesMalformedDeclarations() {
        GraphProviderCapabilities valid = baseCapabilities(RdfVersion.RDF_VERSION_1_2);
        assertThat(GraphCapabilityGuards.validateCapabilities(valid)).isEqualTo(valid);

        GraphProviderCapabilities missingSparqlVersion = valid.toBuilder()
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_QUERY)
                .build();
        assertThatThrownBy(() -> GraphCapabilityGuards.validateCapabilities(missingSparqlVersion))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sparql_version");

        GraphProviderCapabilities publicationWithoutTransactions = valid.toBuilder()
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION)
                .build();
        assertThatThrownBy(() -> GraphCapabilityGuards.validateCapabilities(publicationWithoutTransactions))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("transactions");
    }

    @Test
    void enforcesFailClosedCapabilitiesRdf12PreconditionsAndByteRowLimits() {
        GraphProviderCapabilities rdf11 = baseCapabilities(RdfVersion.RDF_VERSION_1_1);

        assertThatThrownBy(() -> GraphCapabilityGuards.requireCapability(
                        rdf11, GraphCapability.GRAPH_CAPABILITY_SPARQL_QUERY))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(error -> assertThat(((GraphProviderException) error).code())
                        .isEqualTo(Status.Code.UNIMPLEMENTED))
                .hasMessageContaining("GRAPH_CAPABILITY_SPARQL_QUERY");

        RdfTriple directional = new RdfTriple(
                new RdfTerm.Iri("https://example.org/s"),
                new RdfTerm.Iri("https://example.org/p"),
                RdfTerm.Literal.dirLang("مرحبا", "ar", RdfTerm.BaseDirection.RTL));
        assertThatThrownBy(() -> GraphCapabilityGuards.requireStatementsSupported(
                        rdf11, List.of(directional), List.of()))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(error -> assertThat(((GraphProviderException) error).code())
                        .isEqualTo(Status.Code.FAILED_PRECONDITION));

        RdfTriple tripleTerm = new RdfTriple(
                new RdfTerm.Iri("https://example.org/claim"),
                new RdfTerm.Iri("https://example.org/asserts"),
                new RdfTerm.TripleTerm(
                        new RdfTerm.Iri("https://example.org/a"),
                        new RdfTerm.Iri("https://example.org/b"),
                        RdfTerm.Literal.string("c")));
        assertThatThrownBy(() -> GraphCapabilityGuards.requireStatementsSupported(
                        rdf11, List.of(tripleTerm), List.of()))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(error -> assertThat(((GraphProviderException) error).code())
                        .isEqualTo(Status.Code.FAILED_PRECONDITION));

        assertThatThrownBy(() -> GraphCapabilityGuards.requireRequestBudget(rdf11, 5000))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(error -> assertThat(((GraphProviderException) error).code())
                        .isEqualTo(Status.Code.RESOURCE_EXHAUSTED));

        assertThatThrownBy(() -> GraphCapabilityGuards.requireBatchRowBudget(rdf11, 17))
                .isInstanceOf(GraphProviderException.class)
                .satisfies(error -> assertThat(((GraphProviderException) error).code())
                        .isEqualTo(Status.Code.RESOURCE_EXHAUSTED));

        GraphProviderCapabilities rdf12WithSparql = rdf11.toBuilder()
                .setRdfVersion(RdfVersion.RDF_VERSION_1_2)
                .setSparqlVersion(SparqlVersion.SPARQL_VERSION_1_2)
                .addCapabilities(GraphCapability.GRAPH_CAPABILITY_SPARQL_QUERY)
                .build();
        GraphCapabilityGuards.validateCapabilities(rdf12WithSparql);
        GraphCapabilityGuards.requireStatementsSupported(
                rdf12WithSparql, List.of(directional, tripleTerm), List.of());
    }
}
