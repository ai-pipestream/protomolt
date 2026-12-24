package ai.protomolt.proto.graph;

import static ai.protomolt.proto.graph.SparqlServerStateTest.query;
import static ai.protomolt.proto.graph.SparqlServerStateTest.requireDenied;
import static ai.protomolt.proto.graph.SparqlServerStateTest.update;
import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.graph.SparqlRoutes.Route;
import ai.protomolt.proto.graph.spi.RdfTerm;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.jena.query.ARQ;
import org.apache.jena.sparql.expr.NodeValue;
import org.apache.jena.sparql.function.FunctionBase1;
import org.apache.jena.sparql.function.FunctionFactory;
import org.apache.jena.sparql.function.FunctionRegistry;
import org.apache.jena.sparql.pfunction.PropertyFunctionFactory;
import org.apache.jena.sparql.pfunction.PropertyFunctionRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The places that Jena evaluates without the settings of the query, so with the function tables of
 * the whole process: the {@code ORDER BY} of a {@code FOLD}, and a path below {@code DISTINCT(...)}
 * or {@code MULTI(...)}. A text may do nothing there that it may not do elsewhere.
 */
class SparqlWithoutSettingsTest {
    private static final String FUNCTION =
            "java:ai.protomolt.proto.graph.SparqlWithoutSettingsTest$NamedByAFunction";
    /** The same name, put together by the query. */
    private static final String COMPUTED_FUNCTION =
            "IRI(CONCAT('java', ':ai.protomolt.proto.graph.SparqlWithoutSettingsTest$NamedByAFunction'))";
    private static final String PREDICATE =
            "java:ai.protomolt.proto.graph.SparqlWithoutSettingsTest$NamedByAPredicate";

    /** Counts the static initializers of the two classes that these names stand for. */
    private static final AtomicInteger LOADED = new AtomicInteger();

    /** The names that Jena looked up in the tables of the process while a text ran. */
    private final Set<String> askedOfTheProcess = ConcurrentHashMap.newKeySet();
    private final FunctionRegistry functions = FunctionRegistry.get();
    private final PropertyFunctionRegistry propertyFunctions = PropertyFunctionRegistry.get();
    private SparqlRoutes routes;

    @BeforeEach
    void start() throws Exception {
        routes = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of("urn:g"));
        var recordedFunctions = new FunctionRegistry() {
            @Override
            public FunctionFactory getFunctionFactory(String iri) {
                askedOfTheProcess.add(iri);
                return super.getFunctionFactory(iri);
            }
        };
        functions.keys().forEachRemaining(iri -> recordedFunctions.put(iri, functions.getFunctionFactory(iri)));
        FunctionRegistry.set(ARQ.getContext(), recordedFunctions);
        var recordedPropertyFunctions = new PropertyFunctionRegistry() {
            @Override
            public PropertyFunctionFactory get(String iri) {
                askedOfTheProcess.add(iri);
                return super.get(iri);
            }

            @Override
            public boolean manages(String iri) {
                askedOfTheProcess.add(iri);
                return super.manages(iri);
            }
        };
        propertyFunctions.keys().forEachRemaining(
                iri -> recordedPropertyFunctions.put(iri, propertyFunctions.get(iri)));
        PropertyFunctionRegistry.set(ARQ.getContext(), recordedPropertyFunctions);
        routes.update(Route.LOCAL, update("INSERT DATA { <urn:a> <urn:q> <urn:b> GRAPH <urn:g> {"
                + " <urn:a> <urn:q> <urn:b> . <urn:b> <urn:q> <urn:c> . <urn:bag> rdf:_1 <urn:a> } }"));
    }

    @AfterEach
    void stop() throws Exception {
        FunctionRegistry.set(ARQ.getContext(), functions);
        PropertyFunctionRegistry.set(ARQ.getContext(), propertyFunctions);
        routes.close();
    }

    // FOLD(... ORDER BY ...)

    @ParameterizedTest
    @ValueSource(strings = {
        // A caller that calls a caller
        "CALL(fn:apply, afn:print, ?s)",
        "CALL(fn:apply, <" + FUNCTION + ">, ?s)",
        "CALL(fn:apply, " + COMPUTED_FUNCTION + ", ?s)",
        "CALL(fn:apply, ?f, ?s)",
        "CALL(afn:eval, afn:wait, 1)",
        "CALL(STR(afn:print), ?s)",
        "fn:apply('java:ai.protomolt.proto.graph.SparqlWithoutSettingsTest$NamedByAFunction', ?s)",
        "CALL(CALL(fn:apply, sparql:iri, STR(afn:print)), ?s)",
        "afn:eval(afn:eval, <" + FUNCTION + ">, ?s)",
        "afn:eval(fn:apply, fn:apply, <" + FUNCTION + ">, ?s)",
        "fn:apply(fn:apply, afn:system-timezone)",
        "<http://jena.hpl.hp.com/ARQ/function#eval>(<http://jena.hpl.hp.com/ARQ/function#eval>, afn:print, ?s)",
        "IF(CALL(fn:apply, afn:system-timezone) = ?s, 0, 1)",
        "COALESCE(1, xsd:string(CALL(fn:apply, afn:nowtz)))",
        // A function that is Jena's own there, and shows the time zone
        "TZ(sparql:now())",
        "CALL(sparql:now)",
        "afn:sprintf('%tH', '2026-01-15T12:00:00Z'^^xsd:dateTime)",
        "<http://jena.hpl.hp.com/ARQ/function#sprintf>('%s', '2026-01-15T12:00:00Z'^^xsd:dateTime)",
        "fn:apply(afn:sprintf, '%tZ', '2026-01-15T12:00:00Z'^^xsd:dateTime)",
        // A graph pattern, which has no graph there
        "EXISTS { ?s (<" + PREDICATE + ">|<urn:q>)+ ?o }",
        "NOT EXISTS { ?s <" + PREDICATE + "> ?o }",
        "EXISTS { BIND (CALL(IRI(CONCAT(STR(afn:), 'print')), ?s) AS ?o) }"
    })
    void theOrderOfAFoldIsRefusedIfItDoesMoreThanCallAListedFunctionByItsName(String key) {
        for (String fold : List.of("FOLD(?s ORDER BY %s)", "FOLD(DISTINCT ?s ORDER BY ?s DESC(%s))",
                "FOLD(?s, 1 ORDER BY ?s %s)")) {
            String select = "SELECT (" + fold.replace("%s", "(" + key + ")") + " AS ?v) { VALUES ?s { 3 1 2 } }";
            for (Route route : Route.values()) {
                requireDenied(() -> routes.query(route, query(select)));
                requireDenied(() -> routes.query(route, query("SELECT * { FILTER EXISTS { " + select + " } }")));
                requireDenied(() -> routes.update(route,
                        update("INSERT { <urn:s> <urn:p> ?v } WHERE { " + select + " }")));
            }
        }
        requireNothingLoaded();
        assertThat(askedOfTheProcess).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', textBlock = """
            FOLD(?s ORDER BY ?s)                                                      ; [1, 2, 3]
            FOLD(?s ORDER BY DESC(?s))                                                ; [3, 2, 1]
            FOLD(?s ORDER BY xsd:string(-?s))                                         ; [1, 2, 3]
            FOLD(?s ORDER BY afn:strlen(SUBSTR('abc', ?s)) ?s)                        ; [3, 2, 1]
            FOLD(?s ORDER BY IF(?s = 2, 0, 1) ?s)                                     ; [2, 1, 3]
            FOLD(?s ORDER BY CALL(fn:apply, afn:eval, afn:strlen, SUBSTR('abc', ?s))) ; [3, 2, 1]
            FOLD(CALL(IRI(CONCAT(STR(xsd:), 'integer')), STR(?s)) ORDER BY ?s)        ; [1, 2, 3]
            FOLD(afn:sprintf('%02d', ?s) ORDER BY ?s)                                 ; ["01", "02", "03"]
            FOLD(EXISTS { <urn:a> <urn:q> <urn:b> FILTER (?s < 3) } ORDER BY DESC(?s)) ; [false, true, true]
            """)
    void aFoldWithAnOrderStillWorks(String fold, String expected) {
        for (Route route : Route.values()) {
            assertThat(routes.select(route, query(
                            "SELECT (STR(" + fold + ") AS ?v) { VALUES ?s { 3 1 2 } }")).rows())
                    .containsExactly(Map.of("v", RdfTerm.Literal.string(expected)));
        }
    }

    /** There is no {@code NOW()} without the settings of the query, so it is an error there. */
    @ParameterizedTest
    @EnumSource
    void theOrderOfAFoldDoesNotShowTheTimeZoneOfTheServer(Route route) {
        String text = "SELECT (STR(FOLD(?z ORDER BY IF(TZ(%s) = ?z, 0, 1))) AS ?v) { VALUES ?z { 'a' '+09:00' 'b' } }";
        SparqlServerStateTest.inTokyo(() -> {
            var withAnError = routes.select(route, query(text.replace("%s", "<urn:unknown>()"))).rows();
            for (String now : List.of("NOW()", "afn:now()")) {
                assertThat(routes.select(route, query(text.replace("%s", now))).rows()).as(now).isEqualTo(withAnError);
            }
        });
    }

    // DISTINCT(path) and MULTI(path)

    @ParameterizedTest
    @ValueSource(strings = {
        "DISTINCT(%s)",
        "MULTI(%s)",
        "DISTINCT(%s|<urn:q>)",
        "MULTI(<urn:q>/^%s)",
        "DISTINCT(^(%s+))",
        "MULTI((<urn:q>|%s?){1,2})",
        "DISTINCT(<urn:q>)/MULTI(DISTINCT(%s*))",
        "(<urn:q>|DISTINCT(<urn:q>/%s))+"
    })
    void aPathDoesNotReachAClassOrAFunctionOfTheProcess(String shape) {
        PropertyFunctionRegistry.get().put("urn:host:property", NamedByAPredicate.class);
        askedOfTheProcess.clear();
        for (String predicate : List.of("<" + PREDICATE + ">", "<java:no.such.Class>", "<urn:host:property>",
                "afn:print", "apf:nothing", "<http://jena.hpl.hp.com/ARQ/property#nothing>",
                "<http://jena.apache.org/ARQ/procedure#nothing>", "<http://www.dotnetrdf.org/leviathan#sin>")) {
            String pattern = "<urn:a> " + shape.replace("%s", predicate) + " ?o";
            for (Route route : Route.values()) {
                for (String text : List.of("SELECT * { %s }", "ASK { FILTER NOT EXISTS { %s } }",
                        "SELECT (COUNT(EXISTS { %s }) AS ?n) {}")) {
                    requireDenied(() -> routes.query(route, query(text.replace("%s", pattern))));
                }
                requireDenied(() -> routes.update(route,
                        update("INSERT { <urn:s> <urn:p> ?o } WHERE { " + pattern + " }")));
            }
        }
        requireNothingLoaded();
        assertThat(askedOfTheProcess).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', textBlock = """
            <urn:a>   ; DISTINCT(<urn:q>|<urn:q>)                  ; <urn:b>
            <urn:a>   ; MULTI(<urn:q>/<urn:q>)                     ; <urn:c>
            <urn:b>   ; DISTINCT(^<urn:q>)                         ; <urn:a>
            <urn:bag> ; DISTINCT(rdfs:member)                      ; <urn:a>
            <urn:a>   ; DISTINCT(!(<java:no.such.Class>|<urn:x>))  ; <urn:b>
            """)
    void aDistinctOrMultiPathStillWorks(String subject, String path, String object) {
        for (Route route : Route.values()) {
            assertThat(routes.select(route, query("SELECT (STR(?o) AS ?v) { " + subject + " " + path + " ?o }")).rows())
                    .containsExactly(Map.of("v", RdfTerm.Literal.string(object.substring(1, object.length() - 1))));
        }
    }

    // Every other place

    /** Fails if a place of the list, in a later version of Jena, no longer uses the settings of the query. */
    @ParameterizedTest
    @EnumSource
    void everyOtherPlaceUsesTheTablesOfTheQuery(Route route) {
        String call = "CALL(" + COMPUTED_FUNCTION + ", 1)";
        for (String place : List.of(
                "SELECT (%s AS ?v) {}",
                "SELECT * { FILTER (%s) }",
                "SELECT * { BIND (%s AS ?v) }",
                "SELECT * { LET (?v := %s) }",
                // Jena cannot run an UNFOLD of a constant that it computes before the query starts
                "SELECT * { BIND ('java' AS ?j) UNFOLD (" + call.replace("'java'", "?j") + " AS ?v) }",
                "SELECT * { VALUES ?s { 1 2 } FILTER (?s IN (%s, 1)) }",
                "SELECT * { VALUES ?s { 1 2 } } ORDER BY (%s)",
                "SELECT * { VALUES ?s { 1 2 } } ORDER BY (%s) LIMIT 1",
                "SELECT DISTINCT * { VALUES ?s { 1 2 } } ORDER BY (%s) LIMIT 1",
                "SELECT DISTINCT * { VALUES ?s { 1 2 } } ORDER BY (%s)",
                "SELECT ?v { VALUES ?s { 1 2 } } GROUP BY (%s AS ?v)",
                "SELECT ?s { VALUES ?s { 1 2 } } GROUP BY ?s HAVING (%s)",
                "SELECT ?s { VALUES ?s { 1 2 } } GROUP BY ?s ORDER BY MAX(%s)",
                "SELECT (COUNT(DISTINCT %s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (SUM(%s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (MIN(%s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (MEDIAN(%s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (MODE(%s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (SAMPLE(%s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (GROUP_CONCAT(%s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (<http://jena.apache.org/ARQ/function/aggregate#stdev>(%s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (FOLD(%s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (FOLD(%s ORDER BY ?s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (FOLD(?s, %s ORDER BY ?s) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT (COUNT(EXISTS { FILTER (%s) }) AS ?v) { VALUES ?s { 1 2 } }",
                "SELECT * { VALUES ?s { 1 } OPTIONAL { VALUES ?t { 1 } FILTER (?s = ?t && %s) } }",
                "SELECT * { VALUES ?s { 1 } MINUS { VALUES ?s { 1 } FILTER (%s) } }",
                "SELECT * { VALUES ?s { 1 } LATERAL { BIND (%s AS ?v) } }",
                "SELECT * { FILTER NOT EXISTS { SELECT * { VALUES ?t { 1 2 } } ORDER BY (%s) LIMIT 1 } }",
                "SELECT * { GRAPH ?g { ?a <urn:q> ?b FILTER (%s) } }",
                "SELECT (COALESCE(fn:apply(fn:not, %s), afn:eval(fn:not, %s)) AS ?v) {}",
                "ASK { FILTER (%s) }",
                "CONSTRUCT { <urn:s> <urn:p> ?v } WHERE { BIND (%s AS ?v) }",
                "DESCRIBE ?s { VALUES ?s { <urn:a> } FILTER (%s) }")) {
            routes.query(route, query(place.replace("%s", call)));
            assertThat(askedOfTheProcess).as(place).isEmpty();
        }
        routes.update(route, update("INSERT { <urn:s> <urn:p> ?v } WHERE { BIND (" + call + " AS ?v) }"));
        routes.update(route, update("DELETE { ?s ?p ?o } WHERE { ?s ?p ?o FILTER (" + call + ") }"));
        assertThat(askedOfTheProcess).isEmpty();
        for (String path : List.of("%s", "^%s", "%s|<urn:q>", "<urn:q>/%s", "%s+", "%s*", "%s?", "(%s|<urn:q>){1,2}",
                "(<urn:q>/^%s)+", "!(%s|<urn:q>)")) {
            String pattern = "{ <urn:a> " + path.replace("%s", "<" + PREDICATE + ">") + " ?o }";
            routes.query(route, query("SELECT * " + pattern));
            routes.query(route, query("SELECT * { FILTER EXISTS " + pattern + " }"));
            routes.update(route, update("DELETE { <urn:a> <urn:p> ?o } WHERE " + pattern));
            assertThat(askedOfTheProcess).as(path).isEmpty();
        }
        requireNothingLoaded();
    }

    @Test
    void theRecordingSeesTheTablesOfTheProcess() {
        routes.query(Route.LOCAL, query("SELECT (FOLD(?s ORDER BY afn:strlen(?s)) AS ?v) { VALUES ?s { 'b' 'a' } }"));
        assertThat(askedOfTheProcess).contains("http://jena.apache.org/ARQ/function#strlen");
        routes.query(Route.LOCAL, query("SELECT * { <urn:a> DISTINCT(<urn:q>) ?o }"));
        assertThat(askedOfTheProcess).contains("urn:q");
    }

    private static void requireNothingLoaded() {
        assertThat(LOADED).hasValue(0);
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
}
