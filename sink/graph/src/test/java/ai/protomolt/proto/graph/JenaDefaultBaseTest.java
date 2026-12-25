package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.SparqlRoutes.Route;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.jena.irix.IRIException;
import org.apache.jena.irix.IRIProvider;
import org.apache.jena.irix.IRIs;
import org.apache.jena.irix.IRIx;
import org.apache.jena.irix.SystemIRIx;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The default base of Jena in a program that has its own {@link IRIProvider}, which is the only way
 * to choose that base. Each program runs with its own copy of Jena.
 */
class JenaDefaultBaseTest {
    private static final String OF_THE_HOST = "http://host.example/data/";

    @Test
    void queriesAndUpdatesMeanTheSameGraphUnderTheBaseOfTheHost() throws Exception {
        assertThat(GrpcGraphProviderQueryChecksTest.inAnotherProcess(HostWithItsOwnBase.class, "notFound"))
                .isEqualTo("");
    }

    /** Our server does not have the base of the client's program. */
    @Test
    void theClientMeansTheGraphsOfTheServerWhateverItsOwnBaseIs() throws Exception {
        assertThat(GrpcGraphProviderQueryChecksTest.inAnotherProcess(HostWithItsOwnBase.class, "refusedByTheClient"))
                .isEqualTo("");
    }

    @ParameterizedTest
    @ValueSource(strings = {"afterAnIriException", "afterAnotherException"})
    void theProviderOfTheHostStaysIfItRefusesTheMadeUpBase(String program) throws Exception {
        assertThat(GrpcGraphProviderQueryChecksTest.inAnotherProcess(HostThatRefuses.class, program))
                .isEqualTo("the one of the host");
    }

    /** A program that gave Jena a base that says nothing about the working directory. */
    public static final class HostWithItsOwnBase {
        public static String notFound() throws Exception {
            useTheBaseOfTheHost();
            var missing = new ArrayList<String>();
            for (String base : List.of("", "more/")) {
                String graph = OF_THE_HOST + base + "g";
                var scope = SparqlDatasetRestriction.scoped(Set.of(graph), Set.of(graph));
                String declared = base.isEmpty() ? "" : "BASE <" + base + "> ";
                for (Route route : List.of(Route.LOCAL, Route.LOCAL_TRANSACTION)) {
                    try (var routes = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of(graph))) {
                        routes.update(route, SparqlUpdateCall.of(
                                declared + "INSERT DATA { GRAPH <g> { <urn:s> <urn:p> <o> } }"));
                        for (String query : List.of(
                                "SELECT ?v { GRAPH <g> { ?s ?p ?v } }",
                                "SELECT ?v FROM <g> { ?s ?p ?v }",
                                "SELECT ?v { GRAPH ?g { ?s ?p ?v FILTER (?v = <o>) } }",
                                "SELECT ?v { GRAPH <" + graph + "> { ?s ?p ?v FILTER (?v = IRI('o')) } }")) {
                            var rows = routes.select(route, SparqlQueryCall.of(declared + query, scope)).rows();
                            if (!rows.equals(List.of(Map.of("v", new RdfTerm.Iri(OF_THE_HOST + base + "o"))))) {
                                missing.add(route + ": " + declared + query + ": " + rows);
                            }
                        }
                    }
                }
            }
            return String.join("\n", missing);
        }

        public static String refusedByTheClient() throws Exception {
            useTheBaseOfTheHost();
            return GrpcGraphProviderQueryChecksTest.ClientProcess.refusedNames();
        }

        private static void useTheBaseOfTheHost() {
            String workingDirectory = IRIs.getBaseStr();
            IRIProvider jena = SystemIRIx.getProvider();
            SystemIRIx.setProvider(provider(jena,
                    iri -> jena.create(iri.equals(workingDirectory) ? OF_THE_HOST : iri)));
            assertThat(IRIs.getBaseStr()).isEqualTo(OF_THE_HOST);
        }
    }

    /** A program whose provider does not take every IRI. Jena answers an {@link IRIException} itself. */
    public static final class HostThatRefuses {
        public static String afterAnIriException() {
            return providerAfterwards(new IRIException("not in this program"), "Jena did not take ");
        }

        public static String afterAnotherException() {
            return providerAfterwards(new IllegalArgumentException("not in this program"), "not in this program");
        }

        private static String providerAfterwards(RuntimeException refusal, String error) {
            IRIProvider jena = SystemIRIx.getProvider();
            IRIProvider host = provider(jena, iri -> {
                if (iri.equals(SparqlText.DEFAULT_BASE)) {
                    throw refusal;
                }
                return jena.create(iri);
            });
            SystemIRIx.setProvider(host);
            assertThatThrownBy(JenaDefaultBase::hideWorkingDirectory).rootCause().hasMessageStartingWith(error);
            return SystemIRIx.getProvider() == host ? "the one of the host" : "another one";
        }
    }

    private interface Create {
        IRIx create(String iri);
    }

    private static IRIProvider provider(IRIProvider jena, Create create) {
        return new IRIProvider() {
            @Override
            public IRIx create(String iri) {
                return create.create(iri);
            }

            @Override
            public void check(String iri) {
                jena.check(iri);
            }

            @Override
            public void strictMode(String scheme, boolean strict) {
                jena.strictMode(scheme, strict);
            }

            @Override
            public boolean isStrictMode(String scheme) {
                return jena.isStrictMode(scheme);
            }
        };
    }
}
