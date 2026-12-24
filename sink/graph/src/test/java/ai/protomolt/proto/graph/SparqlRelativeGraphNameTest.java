package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.graph.SparqlRoutes.Route;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.Syntax;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Which graph a text means by a relative name. The client and the server both check the name
 * against the graphs of the caller, so a query only runs if they agree. The names are those that
 * Jena finds by itself, except that a made-up directory stands for the working directory.
 */
class SparqlRelativeGraphNameTest {

    /** The bases, separated by blanks, a graph name, and the graph it means. No base is empty. */
    static final List<List<String>> NAMES = List.of(
            List.of("", "g", "file:///relative-iri.invalid/g"),
            List.of("", "/g", "file:///g"),
            List.of("", "file:g", "file:///relative-iri.invalid/g"),
            List.of("", "file:/srv/g", "file:///srv/g"),
            List.of("", "FILE:/srv/g", "FILE:/srv/g"),
            List.of("", "http:g", "http:g"),
            List.of("http://example.org/a/", "g", "http://example.org/a/g"),
            List.of("http://example.org/a/", "file:/srv/g", "file:/srv/g"),
            List.of("http:/a/", "g", "http:/a/g"),
            List.of("file:/srv/data/", "g", "file:///srv/data/g"),
            List.of("file:/srv/data/", "/g", "file:///g"),
            List.of("file:/srv/../data/", "g", "file:///data/g"),
            List.of("file://host/data/", "g", "file://host/data/g"),
            List.of("file:///srv/data/", "g", "file:///srv/data/g"),
            List.of("FILE:/srv/data/", "g", "FILE:/srv/data/g"),
            List.of("FILE:///srv/data/", "g", "FILE:///srv/data/g"),
            List.of("file:x/", "g", "file:///relative-iri.invalid/x/g"),
            List.of("urn:a:b", "g", "urn:g"),
            List.of("a/", "g", "file:///relative-iri.invalid/a/g"),
            List.of("/a/", "g", "file:///a/g"),
            List.of("http://example.org/ a/", "g", "http://example.org/a/g"),
            List.of("file:/srv/ data/", "g", "file:///srv/data/g"),
            List.of("FILE:/srv/ data/", "g", "FILE:/srv/data/g"),
            List.of("http://example.org/ file:x/", "g", "file:///relative-iri.invalid/x/g"),
            List.of("file:x/ http://example.org/", "g", "http://example.org/g"));

    @ParameterizedTest
    @FieldSource("NAMES")
    void theClientAndTheServerMeanTheSameGraph(List<String> name) throws Exception {
        String graph = name.getLast();
        try (var routes = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of(graph))) {
            routes.update(Route.LOCAL, SparqlUpdateCall.of(
                    "BASE <urn:base> INSERT DATA { GRAPH <" + graph + "> { <urn:s> <urn:p> 'found' } }"));
            for (SparqlQueryCall call : calls(name.get(0), name.get(1), graph)) {
                for (Route route : Route.values()) {
                    assertThat(routes.select(route, call).rows()).as("%s: %s", route, call)
                            .containsExactly(Map.of("v", RdfTerm.Literal.string("found")));
                }
            }
        }
    }

    /** Jena then has a made-up base of its own. A call has such a base only if the host made Jena stricter. */
    @ParameterizedTest
    @ValueSource(strings = {":", "%", "a b/", "http://exa mple/", "http://[::1/"})
    void aBaseThatJenaRefusesIsLeftToJena(String base) {
        String text = "SELECT * FROM <g> { GRAPH <h> { ?s <p> <> } }";
        assertThat(SparqlText.parseQuery(text, base, SparqlText.DEFAULT_BASE))
                .isEqualTo(QueryFactory.create(text, base, Syntax.syntaxARQ))
                .extracting(Query::getGraphURIs).isEqualTo(List.of("http://localhost/query/g"));
    }

    /** The client asks another process, so nothing here has replaced the default base of Jena. */
    @Test
    void aProcessWithOnlyTheClientMeansTheSameGraphs() throws Exception {
        assertThat(GrpcGraphProviderQueryChecksTest.inAnotherProcess(
                GrpcGraphProviderQueryChecksTest.ClientProcess.class, "refusedNames")).isEqualTo("");
    }

    @ParameterizedTest
    @CsvSource({"file:/srv/, file:///srv/", "file:///srv/, file:///srv/", "FILE:/srv/, FILE:/srv/",
            "/srv/, file:///srv/"})
    void anUpdateStoresTheNamesThatJenaFindsByItself(String written, String stored) throws Exception {
        try (var routes = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of("urn:g"))) {
            for (Route route : Route.values()) {
                routes.update(route, SparqlUpdateCall.of("INSERT DATA { GRAPH <" + written + "g> { <"
                        + written + "s> <urn:p> <" + written + "o> } }"));
                assertThat(routes.everyQuad()).as("%s", route).singleElement().satisfies(quad -> {
                    assertThat(quad.graph()).isEqualTo(new RdfTerm.Iri(stored + "g"));
                    assertThat(quad.subject()).isEqualTo(new RdfTerm.Iri(stored + "s"));
                    assertThat(quad.object()).isEqualTo(new RdfTerm.Iri(stored + "o"));
                });
                routes.update(route, SparqlUpdateCall.of("DROP ALL"));
            }
        }
    }

    /** Names {@code graph} in every clause, with the bases in the text, and in the call if that can have them. */
    static List<SparqlQueryCall> calls(String bases, String name, String graph) {
        var restriction = SparqlDatasetRestriction.scoped(Set.of(graph), Set.of(graph));
        var texts = List.of(
                "SELECT ?v { GRAPH <" + name + "> { ?s ?p ?v } }",
                "SELECT ?v FROM <" + name + "> { ?s ?p ?v }",
                "SELECT ?v FROM NAMED <" + name + "> { GRAPH ?g { ?s ?p ?v } }");
        var calls = new ArrayList<SparqlQueryCall>();
        String declared = bases.isEmpty() ? "" : "BASE <" + bases.replace(" ", "> BASE <") + "> ";
        boolean absolute = bases.contains(":") && !bases.contains(" ");
        for (String text : texts) {
            calls.add(new SparqlQueryCall(declared + text, null, restriction));
            if (absolute) {
                calls.add(new SparqlQueryCall(text, bases, restriction));
            }
        }
        return calls;
    }
}
