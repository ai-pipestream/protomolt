package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.graph.SparqlRoutes.Route;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphReadSelection;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlDatasetRestriction;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlUpdateCall;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.jena.sparql.expr.NodeValue;
import org.apache.jena.sparql.expr.aggregate.AggregateRegistry;
import org.apache.jena.sparql.function.FunctionBase1;
import org.apache.jena.sparql.function.FunctionRegistry;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * What a SPARQL text learns about the server process and does to it: nothing. A relative IRI never
 * shows the working directory, and a function computes its result from its arguments and the
 * dataset only.
 */
class SparqlServerStateTest {
    private static final String BASE = "file:///relative-iri.invalid/";
    private static final String WORKING_DIRECTORY = Path.of("").toAbsolutePath().toUri().toString();
    private static final SparqlDatasetRestriction SCOPE =
            SparqlDatasetRestriction.scoped(Set.of("urn:g"), Set.of("urn:g"));
    private static final String PREFIXES = """
            PREFIX afn: <http://jena.apache.org/ARQ/function#>
            PREFIX apf: <http://jena.apache.org/ARQ/property#>
            PREFIX fn: <http://www.w3.org/2005/xpath-functions#>
            PREFIX sparql: <http://www.w3.org/ns/sparql#>
            PREFIX cdt: <http://w3id.org/awslabs/neptune/SPARQL-CDTs/>
            PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
            PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
            PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
            """;
    private static final String PRINTED = "written by the caller";

    /** Counts the static initializers of the classes that a {@code java:} IRI below names. */
    private static final AtomicInteger LOADED = new AtomicInteger();

    private final PrintStream standardOut = System.out;
    private final PrintStream standardError = System.err;
    private final ByteArrayOutputStream written = new ByteArrayOutputStream();
    private SparqlRoutes routes;

    @BeforeEach
    void start() throws Exception {
        routes = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of("urn:g"));
        System.setOut(new PrintStream(written, true, StandardCharsets.UTF_8));
        System.setErr(new PrintStream(written, true, StandardCharsets.UTF_8));
    }

    @AfterEach
    void stop() throws Exception {
        System.setOut(standardOut);
        System.setErr(standardError);
        routes.close();
    }

    // Relative IRIs

    @ParameterizedTest
    @EnumSource
    void aRelativeIriOfAQueryDoesNotShowTheWorkingDirectory(Route route) {
        for (var expected : List.of(
                Map.entry("SELECT (<x> AS ?v) {}", BASE + "x"),
                Map.entry("SELECT (<> AS ?v) {}", BASE),
                Map.entry("SELECT (<../../x> AS ?v) {}", "file:///x"),
                Map.entry("SELECT (<file:x> AS ?v) {}", BASE + "x"),
                Map.entry("SELECT ?v { VALUES ?v { <x> } }", BASE + "x"),
                Map.entry("PREFIX : <x#> SELECT (:y AS ?v) {}", BASE + "x#y"),
                Map.entry("BASE <x/> SELECT (<y> AS ?v) {}", BASE + "x/y"),
                Map.entry("SELECT (IRI('x') AS ?v) {}", BASE + "x"),
                Map.entry("SELECT (URI(CONCAT('x', 'y')) AS ?v) {}", BASE + "xy"),
                Map.entry("SELECT (IRI('file:x') AS ?v) {}", "file:x"),
                Map.entry("SELECT (IRI(<x/>, 'y') AS ?v) {}", BASE + "x/y"),
                Map.entry("SELECT (sparql:iri('x') AS ?v) {}", BASE + "x"),
                Map.entry("SELECT (sparql:uri('x') AS ?v) {}", BASE + "x"),
                Map.entry("SELECT (CALL(sparql:iri, 'x') AS ?v) {}", BASE + "x"),
                Map.entry("SELECT (cdt:get('[<x>]'^^cdt:List, 1) AS ?v) {}", BASE + "x"),
                Map.entry("SELECT ?v { UNFOLD('[<x>]'^^cdt:List AS ?v) }", BASE + "x"),
                Map.entry("SELECT ?v { UNFOLD('{1: <x>}'^^cdt:Map AS ?k, ?v) }", BASE + "x"),
                Map.entry("SELECT ?v { BIND (STRDT('[<x>]', cdt:List) AS ?l) UNFOLD(?l AS ?v) }", BASE + "x"))) {
            assertThat(routes.select(route, query(expected.getKey())).rows()).as(expected.getKey())
                    .containsExactly(Map.of("v", new RdfTerm.Iri(expected.getValue())));
        }
    }

    @ParameterizedTest
    @EnumSource
    void aBaseInTheTextOrInTheCallStillResolvesRelativeIris(Route route) {
        for (String text : List.of("SELECT (<x> AS ?v) {}", "SELECT (IRI('x') AS ?v) {}")) {
            for (String base : List.of("http://example.org/a/", "file:///srv/data/", "file:/srv/data/")) {
                String absolute = base.replace("file:/srv/", "file:///srv/");
                Map<String, RdfTerm> expected = Map.of("v", new RdfTerm.Iri(absolute + "x"));
                assertThat(routes.select(route, query("BASE <" + base + "> " + text)).rows())
                        .as("BASE <%s>", base).containsExactly(expected);
                assertThat(routes.select(route, new SparqlQueryCall(text, base, SCOPE)).rows())
                        .as("base_uri %s", base).containsExactly(expected);
            }
        }
        routes.update(route, new SparqlUpdateCall(
                "INSERT DATA { <a> <b> <c> } ; BASE <d/> INSERT DATA { <a> <b> <c> }",
                "http://example.org/", List.of(), List.of()));
        assertThat(routes.everyQuad()).extracting(quad -> quad.object()).containsExactlyInAnyOrder(
                new RdfTerm.Iri("http://example.org/c"), new RdfTerm.Iri("http://example.org/d/c"));
    }

    /** A composite literal keeps its text, but its order against a guessed path would show the path. */
    @ParameterizedTest
    @EnumSource
    void comparingACompositeLiteralDoesNotShowTheWorkingDirectory(Route route) {
        String list = "'[<x>]'^^cdt:List";
        assertThat(ask(route, list + " = '[<" + WORKING_DIRECTORY + "x>]'^^cdt:List")).isFalse();
        assertThat(ask(route, list + " = '[<" + BASE + "x>]'^^cdt:List")).isTrue();
        String before = "[<" + BASE + "w>]";
        String after = "[<" + BASE + "y>]";
        assertThat(routes.select(route, query("SELECT (STR(?l) AS ?v) { VALUES ?l { '" + after + "'^^cdt:List "
                        + list + " '" + before + "'^^cdt:List } } ORDER BY ?l")).rows())
                .extracting(row -> row.get("v")).containsExactly(RdfTerm.Literal.string(before),
                        RdfTerm.Literal.string("[<x>]"), RdfTerm.Literal.string(after));
    }

    @ParameterizedTest
    @EnumSource
    void aRelativeIriOfAnUpdateDoesNotStoreTheWorkingDirectory(Route route) {
        for (String update : List.of(
                "INSERT DATA { <s> <p> <x> }",
                "INSERT { <s> <p> ?v } WHERE { BIND (IRI('x') AS ?v) }",
                "INSERT { <s> <p> ?v } WHERE { BIND (sparql:iri('x') AS ?v) }",
                "INSERT { <s> <p> ?v } WHERE { UNFOLD('[<x>]'^^cdt:List AS ?v) }",
                "INSERT DATA { <urn:s> <urn:p> 1 } ; DELETE { ?s ?p 1 } INSERT { <s> <p> <x> } WHERE { ?s ?p 1 }")) {
            routes.update(route, update(update));
            assertThat(routes.everyQuad()).as(update).singleElement().satisfies(quad -> {
                assertThat(quad.subject()).isEqualTo(new RdfTerm.Iri(BASE + "s"));
                assertThat(quad.predicate()).isEqualTo(new RdfTerm.Iri(BASE + "p"));
                assertThat(quad.object()).isEqualTo(new RdfTerm.Iri(BASE + "x"));
            });
            routes.update(route, update("DROP ALL"));
        }
    }

    @Test
    void anUpdateBeforeTheFirstQueryDoesNotStoreTheWorkingDirectory() throws Exception {
        assertThat(GrpcGraphProviderQueryChecksTest.inAnotherProcess(NewServer.class, "storedObject"))
                .isEqualTo(BASE + "x");
    }

    /** A process that has not asked a query yet. */
    public static final class NewServer {
        public static String storedObject() {
            try (var provider = JenaGraphProvider.createInMemory(SparqlRoutes.capabilities())) {
                provider.update(SparqlUpdateCall.of("INSERT DATA { <s> <p> <x> }"), Cancellation.NONE);
                return ((RdfTerm.Iri) provider.readGraph(new GraphReadSelection.EntireDataset(), Cancellation.NONE)
                        .quads().getFirst().object()).iri();
            }
        }
    }

    @ParameterizedTest
    @EnumSource
    void anErrorThatRepeatsARelativeIriDoesNotShowTheWorkingDirectory(Route route) {
        for (String query : List.of("SELECT * FROM <x> {}", "SELECT * { GRAPH <x> { ?s ?p ?o } }")) {
            // The client refuses these two before it sends them.
            assertThatThrownBy(() -> {
                if (route == Route.LOCAL || route == Route.LOCAL_TRANSACTION) {
                    routes.query(route, query(query));
                } else {
                    routes.queryWithoutAClient(query, "urn:g");
                }
            }).hasMessageContaining(BASE + "x").hasMessageNotContaining(WORKING_DIRECTORY);
        }
    }

    /** Jena drops the {@code ..} of such a base if the text or the call has another base before it. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            file:x                | file:///relative-iri.invalid/y   | file:///relative-iri.invalid/y
            file:x/               | file:///relative-iri.invalid/x/y | file:///relative-iri.invalid/x/y
            file:                 | file:///relative-iri.invalid/y   | file:///relative-iri.invalid/y
            file:?q               | file:///relative-iri.invalid/y   | file:///relative-iri.invalid/y
            file:.                | file:///relative-iri.invalid/y   | file:///relative-iri.invalid/y
            file:../x             | file:///y                        | file:///relative-iri.invalid/y
            file:../x/            | file:///x/y                      | file:///relative-iri.invalid/x/y
            \\u0066ile\\u003Ax    | file:///relative-iri.invalid/y   | file:///relative-iri.invalid/y
            """)
    void aFileBaseWithoutAnAbsolutePathDoesNotShowTheWorkingDirectory(String base, String alone, String second) {
        String select = "BASE <" + base + "> SELECT (<y> AS ?v) {}";
        String insert = "BASE <" + base + "> INSERT DATA { <y> <y> <y> }";
        String http = "http://example.org/";
        String plain = base.replace("\\u0066ile\\u003A", "file:");
        for (Route route : Route.values()) {
            for (var call : Map.of(
                    query(select), alone,
                    new SparqlQueryCall("SELECT (<y> AS ?v) {}", plain, SCOPE), alone,
                    query("BASE <" + http + "> " + select), second,
                    new SparqlQueryCall(select, http, SCOPE), second).entrySet()) {
                assertThat(routes.select(route, call.getKey()).rows()).as("%s: %s", route, call.getKey())
                        .containsExactly(Map.of("v", new RdfTerm.Iri(call.getValue())));
            }
            for (var call : Map.of(
                    update(insert), alone,
                    update("INSERT DATA { <urn:s> <urn:p> 1 } ; DROP ALL ; " + insert), alone,
                    update("BASE <" + http + "> " + insert), second,
                    new SparqlUpdateCall(insert, http, List.of(), List.of()), second).entrySet()) {
                var found = new RdfTerm.Iri(call.getValue());
                routes.update(route, call.getKey());
                assertThat(routes.everyQuad()).as("%s: %s", route, call.getKey())
                        .containsExactly(new RdfQuad(null, found, found, found));
                routes.update(route, update("DROP ALL"));
            }
        }
    }

    /** Only {@code file:} in small letters takes a path from the default base. */
    @ParameterizedTest
    @ValueSource(strings = {"FILE:x/", "File:x/"})
    void aFileBaseInCapitalLettersStaysAsItIs(String base) {
        for (Route route : Route.values()) {
            assertThat(routes.select(route, query("BASE <" + base + "> SELECT (<y> AS ?v) {}")).rows())
                    .as("%s", route).containsExactly(Map.of("v", new RdfTerm.Iri(base + "y")));
        }
    }

    // Time zone

    @ParameterizedTest
    @EnumSource
    void theCurrentTimeDoesNotShowTheTimeZoneOfTheServer(Route route) {
        inTokyo(() -> {
            for (String now : List.of("NOW()", "afn:now()", "sparql:now()", "CALL(IRI(CONCAT(STR(sparql:), 'now')))",
                    "fn:apply(sparql:now)", "COALESCE(fn:apply(sparql:now), 1)", "CALL(fn:apply, sparql:now)",
                    "afn:eval(fn:apply, sparql:now)", "fn:apply(IRI(CONCAT(STR(sparql:), 'now')))")) {
                assertThat(routes.select(route, query("SELECT (TZ(" + now + ") AS ?v) {}")).rows()).as(now)
                        .containsExactly(Map.of("v", RdfTerm.Literal.string("+00:00")));
                assertThat(ask(route, now + " = NOW()")).as(now).isTrue();
                routes.update(route, update("INSERT { <urn:s> <urn:p> ?v } WHERE { BIND (TZ(" + now + ") AS ?v) }"));
                assertThat(routes.everyQuad()).as(now).singleElement()
                        .satisfies(quad -> assertThat(quad.object()).isEqualTo(RdfTerm.Literal.string("+00:00")));
                routes.update(route, update("DROP ALL"));
            }
        });
    }

    @ParameterizedTest
    @EnumSource
    void aFormattedDateDoesNotShowTheTimeZoneOfTheServer(Route route) {
        inTokyo(() -> {
            for (var expected : List.of(
                    Map.entry("'%s', '2026-01-02T03:04:05Z'^^xsd:dateTime", "2026-01-02T03:04:05Z"),
                    Map.entry("'%s', '2026-01-02T03:04:05'^^xsd:dateTime", "2026-01-02T03:04:05"),
                    Map.entry("'%s %s', '2026-01-02Z'^^xsd:date, '03:04:05Z'^^xsd:time", "2026-01-02Z 03:04:05Z"),
                    Map.entry("'%s', '2026'^^xsd:gYear", "2026"),
                    Map.entry("'%s %05d %.2f', 'text', 42, 1.5", "text 00042 1.50"))) {
                String text = "SELECT (afn:sprintf(" + expected.getKey() + ") AS ?v) {}";
                assertThat(routes.select(route, query(text)).rows()).as(text)
                        .containsExactly(Map.of("v", RdfTerm.Literal.string(expected.getValue())));
            }
            assertThat(routes.select(route, query(
                            "SELECT (afn:sprintf('%tZ', '2026-01-02T03:04:05Z'^^xsd:dateTime) AS ?v) {}")).rows())
                    .containsExactly(Map.of());
        });
    }

    static void inTokyo(Runnable check) {
        TimeZone standard = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Tokyo"));
        try {
            check.run();
        } finally {
            TimeZone.setDefault(standard);
        }
    }

    // Functions

    @ParameterizedTest
    @ValueSource(strings = {
        // Write to the standard output and to the standard error of the server
        "afn:print('" + PRINTED + "')",
        "afn:execTime('" + PRINTED + "')",
        // Hold a server thread
        "afn:wait(1)",
        // Read the time zone of the server
        "afn:nowtz()",
        "afn:system-timezone()",
        // Run or load any class on the class path
        "<java:org.apache.jena.sparql.function.library.print>('" + PRINTED + "')",
        "<java:org.apache.jena.sparql.function.library.strlen>('" + PRINTED + "')",
        "<java:ai.protomolt.proto.graph.SparqlServerStateTest$NamedByAFunction>(1)",
        "<java:no.such.Class>(1)",
        "afn:SystemVar()",
        "afn:leviathan.sin(1)",
        "<http://www.dotnetrdf.org/leviathan#unknown>(1)",
        // The older name of the same library
        "<http://jena.hpl.hp.com/ARQ/function#print>('" + PRINTED + "')",
        // Scripts
        "<http://jena.apache.org/ARQ/jsFunction#f>(1)",
        // A constant name of a function that calls another
        "CALL(afn:print, '" + PRINTED + "')",
        "fn:apply(afn:print, '" + PRINTED + "')",
        "afn:eval(afn:print, '" + PRINTED + "')",
        "<http://jena.hpl.hp.com/ARQ/function#eval>(afn:print, '" + PRINTED + "')",
        "CALL(<java:org.apache.jena.sparql.function.library.print>, '" + PRINTED + "')",
        "CALL(fn:apply, afn:print, '" + PRINTED + "')",
        "fn:apply(afn:eval, fn:apply, afn:print, '" + PRINTED + "')",
        "afn:eval(afn:eval, <java:ai.protomolt.proto.graph.SparqlServerStateTest$NamedByAFunction>, 1)"
    })
    void aFunctionThatReachesTheServerIsRefused(String call) {
        for (Route route : Route.values()) {
            requireDenied(() -> routes.query(route, query("SELECT (" + call + " AS ?v) {}")));
            requireDenied(() -> routes.update(route,
                    update("INSERT { <urn:s> <urn:p> ?v } WHERE { BIND (" + call + " AS ?v) }")));
        }
        assertThatThrownBy(() -> routes.queryWithoutAClient(PREFIXES + "SELECT (" + call + " AS ?v) {}", "urn:g"))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        error -> assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED));
        requireNothingReachedTheServer();
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "SELECT * { FILTER (%s) }",
        "SELECT * { BIND (STR(%s) AS ?v) }",
        "SELECT * { BIND (IF(true, 1, %s) AS ?v) }",
        "SELECT * { BIND (COALESCE(1, %s) AS ?v) }",
        "SELECT (TRIPLE(<urn:s>, <urn:p>, %s) AS ?v) {}",
        "SELECT (<urn:function>(%s) AS ?v) {}",
        "SELECT * { VALUES ?s { 1 2 } } ORDER BY (%s)",
        "SELECT ?v { VALUES ?s { 1 2 } } GROUP BY (%s AS ?v)",
        "SELECT ?s { VALUES ?s { 1 2 } } GROUP BY ?s HAVING (%s)",
        "SELECT ?s { VALUES ?s { 1 2 } } GROUP BY ?s HAVING (MAX(%s) > 1)",
        "SELECT ?s { VALUES ?s { 1 2 } } GROUP BY ?s ORDER BY MAX(%s)",
        "SELECT (SUM(%s) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT (GROUP_CONCAT(DISTINCT %s; separator=',') AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT (<http://jena.apache.org/ARQ/function/aggregate#stdev>(%s) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT (FOLD(%s) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT (FOLD(?s, %s) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT (FOLD(?s ORDER BY %s) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT (FOLD(?s, ?s ORDER BY ?s DESC(%s)) AS ?v) { VALUES ?s { 1 2 } }",
        "SELECT * { UNFOLD (%s AS ?v) }",
        "SELECT * { FILTER EXISTS { FILTER (%s) } }",
        "SELECT * { VALUES ?s { 1 2 } FILTER NOT EXISTS { SELECT ?s { VALUES ?s { 1 } } ORDER BY (%s) } }",
        "SELECT * { { SELECT (%s AS ?v) {} } }",
        "SELECT * { VALUES ?s { 1 } OPTIONAL { FILTER (%s) } }",
        "SELECT * { VALUES ?s { 1 } MINUS { FILTER (%s) } }",
        "SELECT * { { VALUES ?s { 1 } } UNION { FILTER (%s) } }",
        "SELECT * { VALUES ?s { 1 } LATERAL { FILTER (%s) } }",
        "SELECT * { GRAPH <urn:g> { FILTER (%s) } }",
        "ASK { FILTER (%s) }",
        "CONSTRUCT { <urn:s> <urn:p> ?v } WHERE { BIND (%s AS ?v) }",
        "DESCRIBE ?s { VALUES ?s { <urn:s> } FILTER (%s) }"
    })
    void aRefusedFunctionIsFoundWhereverAQueryCarriesAnExpression(String shape) {
        requireDenied(() -> routes.query(Route.LOCAL, query(shape.replace("%s", "afn:print('" + PRINTED + "')"))));
        requireNothingReachedTheServer();
        // The same shape with a function that computes only.
        routes.query(Route.LOCAL, query(shape.replace("%s", "afn:strlen('" + PRINTED + "')")));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "DELETE { ?s ?p ?o } WHERE { ?s ?p ?o FILTER (%s) }",
        "WITH <urn:g> INSERT { <urn:s> <urn:p> ?v } WHERE { BIND (%s AS ?v) }",
        "INSERT { <urn:s> <urn:p> ?v } USING <urn:g> WHERE { BIND (%s AS ?v) }",
        "INSERT { <urn:s> <urn:p> ?v } WHERE { SELECT (SUM(%s) AS ?v) { VALUES ?s { 1 2 } } }",
        "INSERT { <urn:s> <urn:p> 1 } WHERE { SELECT ?s { VALUES ?s { 1 2 } } ORDER BY (%s) }",
        "INSERT DATA { <urn:s> <urn:p> 1 } ; INSERT { <urn:s> <urn:p> ?v } WHERE { BIND (%s AS ?v) }"
    })
    void aRefusedFunctionStopsAnUpdateBeforeItsFirstOperation(String shape) {
        requireDenied(() -> routes.update(Route.LOCAL, update(shape.replace("%s", "afn:print('" + PRINTED + "')"))));
        requireNothingReachedTheServer();
        assertThat(routes.everyQuad()).isEmpty();
        routes.update(Route.LOCAL, update(shape.replace("%s", "afn:strlen('" + PRINTED + "')")));
    }

    /** No check of the text finds a name that the query computes, so the function must not exist at all. */
    @ParameterizedTest
    @ValueSource(strings = {
        "http://jena.apache.org/ARQ/function#print",
        "http://jena.apache.org/ARQ/function#execTime",
        "http://jena.apache.org/ARQ/function#wait",
        "http://jena.apache.org/ARQ/function#nowtz",
        "http://jena.apache.org/ARQ/function#system-timezone",
        "http://jena.hpl.hp.com/ARQ/function#print",
        "java:org.apache.jena.sparql.function.library.print",
        "java:ai.protomolt.proto.graph.SparqlServerStateTest$NamedByAFunction"
    })
    void aComputedNameDoesNotReachARefusedFunction(String function) {
        String name = "IRI(CONCAT('" + function.substring(0, 6) + "', '" + function.substring(6) + "'))";
        String argument = switch (function.substring(function.indexOf('#') + 1)) {
            case "nowtz", "system-timezone" -> "";
            case "wait" -> ", 1";
            default -> ", '" + PRINTED + "'";
        };
        for (Route route : Route.values()) {
            for (String caller : List.of(
                    "CALL(%s)", "fn:apply(%s)", "afn:eval(%s)", "CALL(fn:apply, %s)", "CALL(afn:eval, %s)")) {
                String call = caller.replace("%s", name + argument);
                assertThat(routes.select(route, query("SELECT (" + call + " AS ?v) {}")).rows())
                        .as(call).containsExactly(Map.of());
                routes.update(route, update("INSERT { <urn:s> <urn:p> ?v } WHERE { BIND (" + call + " AS ?v) }"));
                assertThat(routes.everyQuad()).as(call).isEmpty();
            }
        }
        requireNothingReachedTheServer();
    }

    @ParameterizedTest
    @EnumSource
    void aComputedNameStillReachesAFunctionThatComputes(Route route) {
        for (String caller : List.of("CALL", "fn:apply", "afn:eval")) {
            assertThat(routes.select(route, query("SELECT ?v { BIND (IRI(CONCAT(STR(afn:), 'strlen')) AS ?f) BIND ("
                    + caller + "(?f, 'four') AS ?n) BIND (STR(?n) AS ?v) }")).rows()).as(caller)
                    .containsExactly(Map.of("v", RdfTerm.Literal.string("4")));
        }
    }

    /** Jena sorts the values of FOLD with its own function table, not with that of the query. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            FOLD(?s ORDER BY CALL(IRI(CONCAT(STR(afn:), 'print')), ?s))
            FOLD(?s, ?s ORDER BY STR(fn:apply(IRI(CONCAT(STR(afn:), 'print')), ?s)))
            FOLD(?s ORDER BY ?s DESC(afn:eval(IRI(CONCAT(STR(afn:), 'print')), ?s)))
            """)
    void aComputedNameIsRefusedInTheOrderOfAFold(String fold) {
        requireDenied(() -> routes.query(Route.LOCAL, query(
                "SELECT (" + fold + " AS ?v) { VALUES ?s { '" + PRINTED + "' '" + PRINTED + " too' } }")));
        requireNothingReachedTheServer();
    }

    @ParameterizedTest
    @EnumSource
    void aPredicateDoesNotLoadAClass(Route route) {
        for (String predicate : List.of(
                "<java:ai.protomolt.proto.graph.SparqlServerStateTest$NamedByAPredicate>",
                "<java:org.apache.jena.sparql.pfunction.library.str>")) {
            for (String pattern : List.of("?v %s 1", "?v (%s|<urn:p>) 1", "?v %s+ 1", "FILTER EXISTS { ?v %s 1 }")) {
                assertThat(routes.select(route, query("SELECT * { " + pattern.replace("%s", predicate) + " }")).rows())
                        .as(pattern, predicate).isEmpty();
            }
            routes.update(route, update("INSERT { <urn:s> <urn:p> ?v } WHERE { ?v " + predicate + " 1 }"));
            assertThat(routes.everyQuad()).isEmpty();
        }
        requireNothingReachedTheServer();
    }

    @Test
    void aFunctionOrAggregateThatTheHostProcessAddedToJenaIsRefused() {
        FunctionRegistry.get().put("urn:host:function", HostFunction.class);
        AggregateRegistry.register("urn:host:aggregate", AggregateRegistry.getAccumulatorFactory(
                "http://jena.apache.org/ARQ/function/aggregate#stdev"));
        try {
            requireDenied(() -> routes.query(Route.LOCAL, query("SELECT (<urn:host:function>(1) AS ?v) {}")));
            requireDenied(() -> routes.query(Route.LOCAL,
                    query("SELECT (<urn:host:aggregate>(?s) AS ?v) { VALUES ?s { 1 2 } }")));
        } finally {
            FunctionRegistry.get().remove("urn:host:function");
            AggregateRegistry.unregister("urn:host:aggregate");
        }
    }

    @Test
    void anUnknownFunctionStaysAnEvaluationError() {
        assertThat(routes.select(Route.LOCAL, query("SELECT (<urn:nothing>(1) AS ?v) {}")).rows())
                .containsExactly(Map.of());
    }

    public static final class NamedByAFunction extends FunctionBase1 {
        static {
            LOADED.incrementAndGet();
        }

        @Override
        public NodeValue exec(NodeValue value) {
            return NodeValue.TRUE;
        }
    }

    public static final class NamedByAPredicate extends org.apache.jena.sparql.pfunction.library.str {
        static {
            LOADED.incrementAndGet();
        }
    }

    public static final class HostFunction extends FunctionBase1 {
        @Override
        public NodeValue exec(NodeValue value) {
            return value;
        }
    }

    private boolean ask(Route route, String condition) {
        return ((SparqlQueryResult.Ask) routes.query(route, query("ASK { FILTER (" + condition + ") }"))).answer();
    }

    private void requireNothingReachedTheServer() {
        assertThat(written.toString(StandardCharsets.UTF_8)).doesNotContain(PRINTED);
        assertThat(LOADED).hasValue(0);
    }

    static SparqlQueryCall query(String text) {
        return SparqlQueryCall.of(PREFIXES + text, SCOPE);
    }

    static SparqlUpdateCall update(String text) {
        return SparqlUpdateCall.of(PREFIXES + text);
    }

    static void requireDenied(ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOfSatisfying(GraphProviderException.class,
                error -> assertThat(error.code()).isEqualTo(Status.Code.PERMISSION_DENIED));
    }
}
