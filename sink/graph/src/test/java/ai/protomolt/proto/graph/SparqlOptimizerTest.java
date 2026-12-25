package ai.protomolt.proto.graph;

import static ai.protomolt.proto.graph.SparqlServerStateTest.query;
import static ai.protomolt.proto.graph.SparqlServerStateTest.update;
import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.graph.SparqlRoutes.Route;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryCall;
import com.sun.management.ThreadMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.jena.query.ARQ;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.Syntax;
import org.apache.jena.sparql.ARQConstants;
import org.apache.jena.sparql.algebra.Algebra;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.algebra.optimize.Optimize;
import org.apache.jena.sparql.algebra.optimize.RewriteFactory;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.util.Context;
import org.apache.jena.sparql.util.Symbol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** What Jena's optimizer does to a query and an update before they read any data. */
class SparqlOptimizerTest {
    /**
     * Jena's own optimizer needs twice as long for each level, about eight minutes for these. A
     * computer that is a hundred times slower still ends in time, and one that is ten times faster
     * than ours still does not end with Jena's own.
     */
    private static final int LEVELS = 32;
    private static final int SECONDS = 20;

    private SparqlRoutes routes;

    @BeforeEach
    void start() throws Exception {
        routes = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of("urn:g"));
        routes.update(Route.LOCAL, update("INSERT DATA { GRAPH <urn:g> { <urn:a> <urn:q> 'ab' } }"));
    }

    @AfterEach
    void stop() throws Exception {
        routes.close();
    }

    // EXISTS inside EXISTS. An even number of NOT EXISTS is an EXISTS.

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            LOCAL | FILTER EXISTS { %s }           | SELECT ?v { VALUES ?v { 'row' } %s }
            GRPC  | FILTER EXISTS { %s }           | SELECT ?v { VALUES ?v { 'row' } %s }
            LOCAL | FILTER NOT EXISTS { %s }       | SELECT ?v { VALUES ?v { 'row' } %s }
            GRPC  | FILTER NOT EXISTS { %s }       | SELECT ?v { VALUES ?v { 'row' } %s }
            LOCAL | BIND (EXISTS { %s } AS ?b)     | SELECT ?v { VALUES ?v { 'row' } %s FILTER (?b) }
            GRPC  | BIND (EXISTS { %s } AS ?b)     | SELECT ?v { VALUES ?v { 'row' } %s FILTER (?b) }
            LOCAL | FILTER EXISTS { %s }           | SELECT ?v { VALUES ?v { 'row' } } ORDER BY (EXISTS { %s })
            GRPC  | FILTER EXISTS { %s }           | SELECT ?v { VALUES ?v { 'row' } } ORDER BY (EXISTS { %s })
            LOCAL | FILTER EXISTS { %s }           | SELECT (MAX(IF(EXISTS { %s }, 'row', '')) AS ?v) {}
            LOCAL | FILTER (1 = 1 && EXISTS { %s }) | SELECT ?v { VALUES ?v { 'row' } %s }
            LOCAL | UNFOLD (EXISTS { FILTER EXISTS { %s } } AS ?u) | SELECT ?v { VALUES ?v { 'row' } OPTIONAL { %s } }
            GRPC  | UNFOLD (EXISTS { FILTER EXISTS { %s } } AS ?u) | SELECT ?v { VALUES ?v { 'row' } OPTIONAL { %s } }
            LOCAL | UNFOLD (!EXISTS { FILTER EXISTS { %s } } AS ?u) | SELECT ?v { VALUES ?v { 'row' } OPTIONAL { %s } }
            LOCAL | UNFOLD (EXISTS { FILTER EXISTS { %s } } = 1 AS ?u) \
                  | SELECT ?v { VALUES ?v { 'row' } OPTIONAL { %s } }
            LOCAL | UNFOLD (IF(EXISTS { FILTER EXISTS { %s } }, 1, 2) AS ?u) \
                  | SELECT ?v { VALUES ?v { 'row' } OPTIONAL { %s } }
            LOCAL | UNFOLD (EXISTS { FILTER EXISTS { %s } } AS ?u) \
                  | SELECT ?v { VALUES ?v { 'row' } UNFOLD (cdt:List(1 + 1) AS ?two) OPTIONAL { %s } }
            LOCAL | UNFOLD (cdt:List(EXISTS { GRAPH <urn:g> { ?s ?p ?w FILTER EXISTS { %s } } }) AS ?u) \
                  | SELECT ('row' AS ?v) {} HAVING (EXISTS { %s })
            """)
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aQueryWithManyExistsInsideEachOtherEnds(Route route, String level, String text) {
        assertThat(routes.select(route, query(text.replace("%s", nested(level)))).rows())
                .containsExactly(Map.of("v", RdfTerm.Literal.string("row")));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            LOCAL | FILTER EXISTS { %s }       | INSERT { <urn:s> <urn:p> 'done' } WHERE { %s }
            GRPC  | FILTER EXISTS { %s }       | INSERT { <urn:s> <urn:p> 'done' } WHERE { %s }
            LOCAL | FILTER NOT EXISTS { %s }   | DELETE { ?s ?p ?o } INSERT { <urn:s> <urn:p> 'done' } WHERE { %s }
            GRPC  | BIND (EXISTS { %s } AS ?b) | INSERT { <urn:s> <urn:p> 'done' } WHERE { %s FILTER (?b) }
            GRPC  | UNFOLD (EXISTS { FILTER EXISTS { %s } } AS ?u) \
                  | INSERT { <urn:s> <urn:p> 'done' } WHERE { VALUES ?v { 1 } OPTIONAL { %s } }
            """)
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void anUpdateWithManyExistsInsideEachOtherEnds(Route route, String level, String text) {
        routes.update(route, update(text.replace("%s", nested(level))));
        assertThat(routes.everyQuad()).extracting(RdfQuad::object).contains(RdfTerm.Literal.string("done"));
    }

    /** Jena writes these out, with a copy of the inner pattern for each value or each branch. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
            LOCAL | FILTER (EXISTS { %s } IN (true, false))
            GRPC  | FILTER (EXISTS { %s } IN (true, false))
            LOCAL | FILTER (EXISTS { %s } NOT IN ('a', 'b'))
            LOCAL | FILTER (IF(EXISTS { %s }, 1, 0) IN (1, 2, 3, 4, 5, 6, 7, 8, 9))
            LOCAL | FILTER EXISTS { SELECT ?s { ?s ?p ?o } GROUP BY ?s HAVING (EXISTS { %s } IN (true, false)) }
            LOCAL | ?s ?p ?o FILTER (?o = 'ab' OR ?o = 'b') FILTER EXISTS { %s }
            GRPC  | ?s ?p ?o FILTER (?o = 'ab' OR ?o = 'b') FILTER EXISTS { %s }
            LOCAL | ?s ?p ?o FILTER (?o IN ('ab', 'b', 'c', 'd', 'e')) FILTER EXISTS { %s }
            LOCAL | { ?s ?p ?o FILTER EXISTS { %s } } FILTER (?o = 'ab' OR ?o = 'b')
            LOCAL | { SELECT * { ?s ?p ?o FILTER EXISTS { %s } } LIMIT 5 } FILTER (?o = 'ab' OR ?o = 'b')
            """)
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aQueryEndsWhoseExistsJenaWouldCopy(Route route, String level) {
        String pattern = nested(level.replace("OR", "||"));
        assertThat(routes.select(route, query("SELECT ?v { VALUES ?v { 'row' } " + pattern + " }")).rows())
                .containsExactly(Map.of("v", RdfTerm.Literal.string("row")));
    }

    // Patterns into which Jena puts the values of each row, while the query runs

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            LOCAL | FILTER EXISTS { %s }       | ?s ?p ?o OPTIONAL { ?s ?p ?v %s }
            GRPC  | FILTER EXISTS { %s }       | ?s ?p ?o OPTIONAL { ?s ?p ?v %s }
            LOCAL | FILTER NOT EXISTS { %s }   | ?s ?p ?o OPTIONAL { ?s ?p ?v %s }
            GRPC  | BIND (EXISTS { %s } AS ?b) | ?s ?p ?o OPTIONAL { ?s ?p ?v %s FILTER (?b) }
            LOCAL | FILTER EXISTS { %s }       | ?s ?p ?v FILTER EXISTS { GRAPH ?g { ?s ?p ?v %s } }
            LOCAL | FILTER EXISTS { %s }       | ?s ?p ?v FILTER EXISTS { { ?s ?p ?v %s } UNION { ?s <urn:none> ?v } }
            LOCAL | OPTIONAL { ?s ?p ?o FILTER EXISTS { %s } } | ?s ?p ?v %s
            """)
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aRowWithManyExistsInsideEachOtherEnds(Route route, String level, String text) {
        assertThat(routes.select(route, rows(text.replace("%s", nested(level)))).rows())
                .containsExactly(Map.of("v", RdfTerm.Literal.string("ab")));
    }

    @Test
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void anUpdateOfARowWithManyExistsInsideEachOtherEnds() {
        routes.update(Route.LOCAL, update("INSERT { ?s ?p 'done' } WHERE { GRAPH <urn:g> { ?s ?p ?o OPTIONAL { "
                + "?s ?p ?v " + nested("FILTER EXISTS { %s }") + " } } }"));
        assertThat(routes.everyQuad()).extracting(RdfQuad::object).contains(RdfTerm.Literal.string("done"));
    }

    /** With Jena's own {@code EXISTS}, all of these fail or have no row. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            LOCAL | ?s ?p ?o LATERAL { OPTIONAL { ?s ?p ?v FILTER EXISTS { ?s ?p ?v } } }
            GRPC  | ?s ?p ?o LATERAL { OPTIONAL { ?s ?p ?v FILTER EXISTS { ?s ?p ?v } } }
            LOCAL | ?s ?p ?o LATERAL { OPTIONAL { ?s ?p ?v FILTER NOT EXISTS { ?s <urn:none> ?v } } }
            LOCAL | ?s ?p ?v FILTER EXISTS { LATERAL { OPTIONAL { ?s ?p ?v FILTER EXISTS { ?s ?p ?v } } } }
            LOCAL | ?s ?p ?o OPTIONAL { ?s ?p ?v FILTER EXISTS { SELECT ?s { ?s ?p ?w } ORDER BY ?w LIMIT 1 } }
            LOCAL | UNFOLD (cdt:List(1 + 1) AS ?two) ?s ?p ?o LATERAL { OPTIONAL { ?s ?p ?v FILTER EXISTS { ?s ?p ?v } } }
            """)
    void theValuesOfARowReachAnExists(Route route, String text) {
        assertThat(routes.select(route, rows(text)).rows())
                .containsExactly(Map.of("v", RdfTerm.Literal.string("ab")));
    }

    /** Jena evaluates the right side of MINUS without the row, so the EXISTS needs its values. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            LOCAL | EXISTS     | FILTER EXISTS { %s } | none
            GRPC  | EXISTS     | FILTER EXISTS { %s } | none
            LOCAL | NOT EXISTS | FILTER EXISTS { %s } | ab
            GRPC  | NOT EXISTS | FILTER EXISTS { %s } | ab
            LOCAL | EXISTS     | LATERAL { %s }       | none
            LOCAL | NOT EXISTS | LATERAL { %s }       | ab
            LOCAL | EXISTS     | UNFOLD (cdt:List(EXISTS { %s }) AS ?b) FILTER (?b) | none
            GRPC  | NOT EXISTS | UNFOLD (cdt:List(EXISTS { %s }) AS ?b) FILTER (?b) | ab
            """)
    void anExistsAnswersForItsOwnRow(Route route, String exists, String text, String found) {
        String pattern = "GRAPH <urn:g> { ?s ?p ?o MINUS { ?s ?p ?o FILTER " + exists + " { ?x ?y ?v } } }";
        assertThat(routes.select(route, query("SELECT ?v { VALUES ?v { 'ab' 'none' } "
                + text.replace("%s", pattern) + " }")).rows())
                .containsExactly(Map.of("v", RdfTerm.Literal.string(found)));
    }

    private static SparqlQueryCall rows(String pattern) {
        return query("SELECT ?v { GRAPH <urn:g> { " + pattern + " } }");
    }

    private static String nested(String level) {
        return nested(level, LEVELS, "GRAPH <urn:g> { <urn:a> <urn:q> ?o }");
    }

    private static String nested(String level, int levels, String innermost) {
        String pattern = innermost;
        for (int i = 0; i < levels; i++) {
            pattern = level.replace("%s", pattern);
        }
        return pattern;
    }

    private static String repeated(int times, String separator, String text) {
        return IntStream.range(0, times).mapToObj(i -> text.replace("#", "" + i)).collect(Collectors.joining(separator));
    }

    // Everything else that the optimizer does

    /** Without its constant expression, the pattern has the value, and the query reads one triple. */
    @Test
    void aConstantExpressionBecomesPartOfThePattern() {
        assertThat(optimized("SELECT * { ?s <urn:q> ?o FILTER (?o = CONCAT('a', LCASE('B'))) }"))
                .isEqualTo(optimized("SELECT * { ?s <urn:q> ?o FILTER (?o = 'ab') }"))
                .asString().contains("\"ab\"").doesNotContain("filter");
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "SELECT * { ?s ?p ?o FILTER (?o < 5 * 2 - STRLEN(CONCAT('a', 'b'))) }",
        "SELECT * { ?s ?p ?o FILTER REGEX(?o, CONCAT('^a', 'b')) }",
        "SELECT * { ?s ?p ?o FILTER EXISTS { ?s ?q ?v FILTER (?v = CONCAT('a', 'b')) } }",
        "SELECT * { ?s ?p ?o FILTER (EXISTS { ?s ?q ?v FILTER (?v = CONCAT('a', 'b')) } = (1 = 1)) }",
        "SELECT * { ?s ?p ?o FILTER NOT EXISTS { BIND (1 + 1 AS ?v) FILTER EXISTS { ?s ?q 2 FILTER (1 = 2) } } }",
        "SELECT (SUM(IF(EXISTS { ?s ?q 2 FILTER (1 = 2) }, 1 + 1, 0)) AS ?v) { ?s ?p ?o } GROUP BY (1 + 1)",
        "SELECT * { ?s ?p ?o } ORDER BY (EXISTS { ?s ?q ?v FILTER (?v = 1 + 1) }) (?o + (1 + 1))",
        "SELECT * { ?s ?p ?o OPTIONAL { ?s ?q ?v FILTER (?v = 1 + 1) } MINUS { ?s ?p ?w FILTER (1 = 2) } }",
        "SELECT * { { ?s ?p ?o FILTER (?o IN (1, 2)) } OPTIONAL { ?s ?q ?v FILTER EXISTS { ?s ?q ?w FILTER EXISTS { ?s ?q 1 } } } }",
        "SELECT * { ?s <urn:q>/<urn:q> ?o . ?o rdfs:member ?m FILTER (?s = ?m) } LIMIT 5",
        "SELECT * { { ?s ?p ?o FILTER (?o = 1 + 1) } UNFOLD (cdt:List(?s, EXISTS { ?s ?p 1 }) AS ?v) }",
        "SELECT * { { ?s ?p ?o } UNION { ?o ?p ?s } FILTER NOT EXISTS { ?s ?p 1 FILTER EXISTS { ?s ?p 2 } } }",
        "SELECT * { ?a ?b ?c FILTER EXISTS { { ?s ?p ?o } UNION { ?o ?p ?s } "
                + "FILTER EXISTS { { ?s ?p 1 } UNION { ?s ?p 2 } UNION { ?s ?p 3 } FILTER EXISTS { ?s ?p 4 } } } }",
        "SELECT * { ?s ?p ?o FILTER (?o IN ('a', 'b')) FILTER EXISTS { ?s ?q ?v FILTER (?v = 'a' || ?v = 'b') } }"
    })
    void theOptimizedQueryIsTheOneOfJena(String text) {
        assertThat(optimized(text)).isEqualTo(optimizedByJena(text));
    }

    /** Jena looks up each value, with a copy of each EXISTS for it. Without that it reads the whole graph. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            249 | 1  | ?s <urn:deleted> ?v
            25  | 1  | ?s <urn:replacedBy> ?r FILTER NOT EXISTS { ?r <urn:withdrawn> true }
            249 | 1  | ?s <urn:replacedBy> ?r FILTER NOT EXISTS { ?r <urn:withdrawn> true }
            249 | 41 | ?s <urn:p#> ?v
            """)
    void aListKeepsItsLookups(int values, int times, String pattern) {
        String text = "SELECT * { { GRAPH ?g { ?s ?p ?o " + repeated(times, " ", "FILTER NOT EXISTS { " + pattern + " }")
                + " } } FILTER (?s IN (" + repeated(values, ", ", "<urn:s#>") + ")) }";
        assertThat(optimized(text)).isEqualTo(optimizedByJena(text));
        assertThat(existsIn(optimized(text))).isEqualTo(values * existsIn(compiled(text)));
    }

    @Test
    void everyListOfAQueryKeepsItsLookups() {
        String text = "SELECT * { " + repeated(5, " UNION ", "{ { GRAPH <urn:g#> { ?s ?p ?o FILTER NOT EXISTS { "
                + "?s <urn:deleted> ?v } } } FILTER (?s IN (@)) }").replace("@", repeated(100, ", ", "<urn:s#>")) + " }";
        assertThat(optimized(text)).isEqualTo(optimizedByJena(text));
        assertThat(existsIn(optimized(text))).isEqualTo(500);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            500 | ?s ?p# ?o# . ?o# ?q# ?v# FILTER (?o# != 'a') FILTER EXISTS { ?o# ?p ?v } | %s
            40  | FILTER EXISTS { ?s <urn:p#> ?o } | ?a ?b ?c FILTER EXISTS { { ?s ?p ?o } UNION { ?o ?p ?s } %s }
            40  | { ?s <urn:p#> ?o } UNION | { ?s ?p ?o } UNION { ?s ?q ?o BIND (EXISTS { ?s ?q 1 FILTER (?q != 1) } AS ?b) } FILTER EXISTS { %s { ?s ?p ?o } FILTER EXISTS { ?s <urn:q> ?o } }
            40  | { ?s <urn:p#> ?o } UNION | ?a ?b ?c FILTER EXISTS { ?s ?p ?o . ?o ?q ?v FILTER EXISTS { %s { ?s ?p ?o } FILTER EXISTS { ?s <urn:q> ?o } } }
            """)
    void aLongQueryKeepsThePlacesOfItsFilters(int times, String part, String pattern) {
        String text = "SELECT * { " + pattern.replace("%s", repeated(times, " ", part)) + " }";
        assertThat(optimized(text)).isEqualTo(optimizedByJena(text));
    }

    // A row pays for each EXISTS in the pattern of another one, so also for a copy.

    @ParameterizedTest
    @ValueSource(strings = {
        "?s ?p ?o FILTER (?o IN ('ab', 'b')) FILTER EXISTS { %s }",
        "?s ?p ?o FILTER (?o = 'ab' || ?o = 'b') FILTER NOT EXISTS { %s }",
        "{ ?s ?p ?o } UNION { ?o ?p ?s } FILTER EXISTS { %s }",
        "GRAPH ?g { ?s ?p ?o FILTER EXISTS { %s } } FILTER (?o = 'ab' || ?o = 'b')",
        "{ GRAPH ?g { ?s ?p ?o FILTER EXISTS { %s } } FILTER (?o = 'ab' || ?o = 'b') } UNION { ?s ?p 2 }",
        "?s ?p ?v OPTIONAL { { GRAPH ?g { ?s ?p ?o FILTER EXISTS { %s } } FILTER (?o = 'ab' || ?o = 'b') } }"
    })
    void aStepCopiesFewExists(String level) {
        for (int levels : new int[] {4, 8, 12, LEVELS}) {
            String text = "SELECT * { ?s ?p ?o FILTER EXISTS { " + nested(level, levels, "?s ?p ?o") + " } }";
            assertThat(existsIn(optimized(text)))
                    .as("%d levels", levels).isLessThan(levels + 70);
        }
    }

    /** The inner list has made copies. Outside of every EXISTS the outer list may copy many of them, inside only few. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            100 | 99  | %s | 10000 | 10000
            73  | 136 | %s | 137   | 10001
            5   | 29  | ?a ?b ?c FILTER EXISTS { %s } | 151 | 151
            5   | 30  | ?a ?b ?c FILTER EXISTS { %s } | 32  | 156
            """)
    void aListMayCopyTheCopiesOfAnother(int outer, int inner, String pattern, int copies, int copiesOfJena) {
        String text = "SELECT * { " + pattern.replace("%s", "{ GRAPH ?g { ?s ?p ?o FILTER NOT EXISTS { { GRAPH ?h { ?s ?q ?r "
                + "FILTER NOT EXISTS { ?r <urn:withdrawn> true } } } FILTER (?r IN (" + repeated(inner, ", ", "<urn:r#>")
                + ")) } } } FILTER (?s IN (" + repeated(outer, ", ", "<urn:s#>") + "))") + " }";
        assertThat(existsIn(optimized(text))).isEqualTo(copies);
        assertThat(existsIn(optimizedByJena(text))).isEqualTo(copiesOfJena);
    }

    /** The inner list has made 7,470 copies. It takes gigabytes to copy these for each value of the outer one. */
    @ParameterizedTest
    @ValueSource(strings = {"%s", "%s FILTER (?p = <urn:q>)", "FILTER (?p IN (<urn:q>, <urn:r>)) %s FILTER (?p != <urn:s>)"})
    void copiesThatAreTooManyAreNotMadeAtAll(String filters) {
        String list = "FILTER (%s IN (" + repeated(249, ", ", "<urn:s#>") + "))";
        Op query = compiled("SELECT * { GRAPH ?g { ?s ?p ?o FILTER EXISTS { GRAPH ?g { ?s ?p ?o "
                + repeated(30, " ", "FILTER EXISTS { ?s ?p # }") + " } " + list.replace("%s", "?s") + " } } "
                + filters.replace("%s", list.replace("%s", "?o")) + " }");
        var memory = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long before = memory.getCurrentThreadAllocatedBytes();
        Op plan = Algebra.optimize(query, SparqlFunctions.contextFor(DatasetGraphFactory.empty()));
        assertThat(memory.getCurrentThreadAllocatedBytes() - before).isLessThan(200_000_000);
        assertThat(existsIn(plan)).isEqualTo(1 + 30 * 249);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "{ %s OPTIONAL { ?s <urn:p#> ?x# } FILTER (?x# != 1) }",
        "{ %s OPTIONAL { { ?s <urn:p#> ?x# } UNION { ?s <urn:q#> ?x# } } FILTER (?x# IN (1, 2)) }"
    })
    void thePlanOfADeepQueryTakesFewMemory(String level) {
        String text = "?s <urn:p> ?x";
        for (int i = 0; i < 400; i++) {
            text = level.replace("#", "" + i).replace("%s", text);
        }
        Op query = compiled("SELECT * { " + text + " }");
        assertThat(allocatedBytes(() -> Algebra.optimize(query, SparqlFunctions.contextFor(DatasetGraphFactory.empty()))))
                .isLessThan(200_000_000);
    }

    private static long allocatedBytes(Runnable work) {
        var memory = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long before = memory.getCurrentThreadAllocatedBytes();
        work.run();
        return memory.getCurrentThreadAllocatedBytes() - before;
    }

    @Test
    void onlyTheExistsStaysWhereItIsIfItHasTooManyCopies() {
        String filters = "FILTER (?o != 'a') FILTER EXISTS { { "
                + repeated(40, " UNION ", "{ ?s <urn:q#> ?o }") + " } FILTER EXISTS { ?s <urn:q> ?o } }";
        Op plan = optimized("SELECT * { { " + repeated(300, " UNION ", "{ ?s ?p# ?o . ?o ?q ?v }") + " } " + filters + " }");
        assertThat(existsIn(plan)).isEqualTo(41);
        assertThat(plan.toString().split("!= ", -1)).hasSize(301);
    }

    /** Jena takes the condition that it cannot place out of the filter that it was given. */
    @Test
    void aFilterThatStaysKeepsItsConditions() {
        String pattern = "SELECT ?x { VALUES ?x { 'row' } FILTER EXISTS { "
                + "GRAPH <urn:g> { ?s ?p ?v } FILTER (?v IN ('ab', 'b', 'c', 1)) FILTER EXISTS { "
                + "?s ?p ?v FILTER (?v IN ('ab', " + repeated(40, ", ", "'#'") + ")) FILTER EXISTS { ?s ?p ?v } }";
        assertThat(routes.select(Route.LOCAL, query(pattern + " } }")).rows()).hasSize(1);
        assertThat(routes.select(Route.LOCAL, query(pattern + " FILTER (BOUND(?none)) } }")).rows()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
            'ab', 'b' | 1
            'a', 'b'  | 0
            """)
    void aListThatIsNotCopiedStillCounts(String values, int rows) {
        String copies = "GRAPH ?g { ?s ?p ?v FILTER NOT EXISTS { { GRAPH ?h { ?s ?q ?r FILTER NOT EXISTS { ?r ?a ?b } } } "
                + "FILTER (?r IN (" + repeated(40, ", ", "'#'") + ")) } }";
        assertThat(routes.select(Route.LOCAL, query("SELECT ?x { VALUES ?x { 'row' } FILTER EXISTS { " + copies
                + " FILTER (?v IN (" + values + ")) FILTER EXISTS { GRAPH ?g { ?s ?p ?v } } } }")).rows()).hasSize(rows);
    }

    /** Three copies of 99 values would be nearly a million EXISTS, made by the last filter alone. */
    @Test
    void theLastFilterDoesNotCopyTooOftenEither() {
        String values = IntStream.range(0, 99).mapToObj(Integer::toString).collect(Collectors.joining(", "));
        String pattern = "?s ?p ?o";
        for (int i = 0; i < 3; i++) {
            pattern = "FILTER (EXISTS { " + pattern + " } IN (" + values + "))";
        }
        assertThat(optimized("SELECT * { " + pattern + " }").toString()).containsOnlyOnce("(triple ");
    }

    /** One EXISTS for each value would read the same data again. */
    @ParameterizedTest
    @ValueSource(strings = {
        "?s ?p ?o FILTER (?o IN ('a', 'b')) "
                + "FILTER (EXISTS { ?s ?q 1 FILTER (EXISTS { ?s ?q 2 } NOT IN (1, 2, 3)) } IN (true, false))",
        "{ ?s ?p ?o FILTER (?o IN ('a', 'b')) } OPTIONAL { ?s ?q ?v FILTER (EXISTS { ?s ?q 1 } IN (true, false)) }"
    })
    void anExistsInFrontOfInIsNotCopied(String pattern) {
        String text = "SELECT * { " + pattern + " }";
        assertThat(optimized(text)).isEqualTo(optimized(text.replace("?o IN ('a', 'b')", "?o = 'a' || ?o = 'b'")));
        assertThat(existsIn(optimized(text))).isEqualTo(existsIn(compiled(text)));
    }

    @Test
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void aShortQueryWithManyRowsEnds() {
        routes.update(Route.LOCAL, update("INSERT DATA { GRAPH <urn:g> { "
                + repeated(2999, " . ", "<urn:s#> <urn:q> 'ab'") + " } }"));
        String pattern = nested("?s ?p ?o FILTER (?o IN ('ab', 'b')) FILTER EXISTS { %s }", 12, "?s ?p ?o");
        assertThat(routes.select(Route.LOCAL, query("SELECT (COUNT(*) AS ?n) { GRAPH <urn:g> { "
                + "?s ?p ?o LATERAL { ?s ?p ?v . " + pattern + " } } }")).rows())
                .containsExactly(Map.of("n", RdfTerm.Literal.ofInteger(3000)));
    }

    /** With a copy for each value, the big pattern would run 9,600 times. */
    @Test
    @Timeout(value = SECONDS, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
    void anExistsWithABigPatternEnds() {
        String pattern = "?s ?p ?o " + repeated(1000, " ", "OPTIONAL { ?s <urn:none> ?o }");
        assertThat(routes.select(Route.LOCAL, rows("?s ?p ?v FILTER (EXISTS { FILTER (EXISTS { " + pattern + " } IN ("
                + repeated(100, ", ", "#") + ")) } NOT IN (" + repeated(96, ", ", "#") + "))")).rows())
                .containsExactly(Map.of("v", RdfTerm.Literal.string("ab")));
    }

    /** A host program can choose how Jena places its filters. */
    @Test
    void theFiltersArePlacedAsTheHostWantsIt() {
        String text = "SELECT * { { ?s ?p ?o . ?o ?q ?v FILTER (?o != 'a') }"
                + " UNION { ?s ?p ?o BIND (?o AS ?v) FILTER (?o != 'a') } }";
        var plans = new ArrayList<Op>();
        for (Symbol setting : List.of(ARQ.optFilterPlacement, ARQ.optFilterPlacementBGP,
                ARQ.optFilterPlacementConservative)) {
            for (boolean on : new boolean[] {true, false}) {
                Context host = ARQ.getContext().copy().set(setting, on);
                Op plan = Algebra.optimize(compiled(text), host);
                assertThat(Algebra.optimize(compiled(text), SparqlFunctions.contextFor(DatasetGraphFactory.empty())
                        .set(setting, on))).as("%s = %s", setting, on).isEqualTo(plan);
                plans.add(plan);
            }
        }
        assertThat(new HashSet<>(plans)).hasSize(4);
    }

    /** A host program can also have an optimizer of its own, in the settings of Jena or for the whole process. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void theOptimizerOfTheHostIsUsed(boolean inTheSettings) {
        var optimized = new ArrayList<Op>();
        RewriteFactory ofTheHost = context -> op -> {
            optimized.add(op);
            return op;
        };
        RewriteFactory ofJena = Optimize.getFactory();
        try {
            if (inTheSettings) {
                ARQ.getContext().set(ARQConstants.sysOptimizerFactory, ofTheHost);
            } else {
                Optimize.setFactory(ofTheHost);
            }
            assertThat(routes.select(Route.LOCAL, rows("?s ?p ?v")).rows()).hasSize(1);
            assertThat(optimized).hasSize(1);
            routes.update(Route.LOCAL, update("INSERT { ?s ?p 'done' } WHERE { GRAPH <urn:g> { ?s ?p ?o } }"));
            assertThat(optimized).hasSize(2);
        } finally {
            ARQ.getContext().unset(ARQConstants.sysOptimizerFactory);
            Optimize.setFactory(ofJena);
        }
        assertThat(routes.select(Route.LOCAL, rows("?s ?p ?v")).rows()).hasSize(1);
        assertThat(optimized).hasSize(2);
    }

    // A constant expression in UNFOLD

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            LOCAL | UNFOLD (cdt:List(1, 1 + 1) AS ?v)
            GRPC  | UNFOLD (cdt:List(1, 1 + 1) AS ?v)
            LOCAL | VALUES ?one { 1 } UNFOLD (cdt:List(?one, 1 + 1) AS ?v)
            LOCAL | UNFOLD (STRDT(CONCAT('[1,', '2]'), cdt:List) AS ?v)
            LOCAL | UNFOLD (cdt:Map('a', 1, 'b', 1 + 1) AS ?k, ?v)
            LOCAL | UNFOLD (cdt:List(1, IF(EXISTS { FILTER (1 + 1 = 2) }, 2, 0)) AS ?v)
            LOCAL | VALUES ?v { 1 2 3 } FILTER EXISTS { UNFOLD (cdt:List(1, 1 + 1) AS ?w) FILTER (?v = ?w) }
            """)
    void anUnfoldMayHaveAConstantExpression(Route route, String pattern) {
        assertThat(routes.select(route, query("SELECT ?v { " + pattern + " }")).rows())
                .containsExactlyInAnyOrder(
                        Map.of("v", RdfTerm.Literal.ofInteger(1)), Map.of("v", RdfTerm.Literal.ofInteger(2)));
    }

    @Test
    void anUpdateMayUnfoldAConstantExpression() {
        routes.update(Route.LOCAL, update(
                "INSERT { <urn:s> <urn:p> ?v } WHERE { UNFOLD (cdt:List(1, 1 + 1) AS ?v) }"));
        assertThat(routes.everyQuad()).extracting(RdfQuad::object)
                .contains(RdfTerm.Literal.ofInteger(1), RdfTerm.Literal.ofInteger(2));
    }

    private static int existsIn(Op plan) {
        return plan.toString().split("exists", -1).length - 1;
    }

    private static Op optimized(String text) {
        return Algebra.optimize(compiled(text), SparqlFunctions.contextFor(DatasetGraphFactory.empty()));
    }

    private static Op optimizedByJena(String text) {
        return Algebra.optimize(compiled(text), ARQ.getContext().copy());
    }

    private static Op compiled(String text) {
        return Algebra.compile(QueryFactory.create(query(text).query(), Syntax.syntaxARQ));
    }
}
