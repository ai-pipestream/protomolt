package ai.protomolt.proto.graph;

import static ai.protomolt.proto.graph.SparqlServerStateTest.query;
import static ai.protomolt.proto.graph.SparqlServerStateTest.update;
import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.graph.SparqlRoutes.Route;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.SparqlContracts.SparqlQueryResult;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.jena.query.ARQ;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.Syntax;
import org.apache.jena.sparql.algebra.Algebra;
import org.apache.jena.sparql.algebra.Op;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.util.ExprUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Queries for which Jena alone has other rows than SPARQL defines, or fails. The rows are written as
 * {@code a b, c -}, in the order of the names in the first column and with {@code -} for no value.
 */
class SparqlRowsTest {
    private static final String STORED = "INSERT DATA { GRAPH <urn:g> { <urn:a> <urn:q> <urn:b> ; <urn:v> 'ab' . "
            + "<urn:b> <urn:q> <urn:a> . <urn:c> <urn:q> <urn:a> . <urn:m> <urn:n> 1 . <urn:n> <urn:n> 'x' } }";

    @TempDir
    Path directory;

    private SparqlRoutes routes;
    private JenaGraphProvider onDisk;

    @BeforeEach
    void start() throws Exception {
        routes = new SparqlRoutes(SparqlRoutes.capabilities(), Set.of("urn:g"));
        routes.update(Route.LOCAL, update(STORED));
        onDisk = JenaGraphProvider.openTdb2(directory, SparqlRoutes.capabilities());
        onDisk.update(update(STORED), Cancellation.NONE);
    }

    @AfterEach
    void stop() throws Exception {
        onDisk.close();
        routes.close();
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            s o   ; ?s <urn:q> ?o FILTER (?s = <urn:b> || ?o = <urn:a>)                                ; b a, c a
            s o   ; ?s <urn:q> ?o FILTER (sameTerm(?s, <urn:b>) || ?o = <urn:a> || ?s = <urn:c>)       ; b a, c a
            s o   ; ?s <urn:q> ?o FILTER (?s = <urn:b> || ?o = <urn:b> || ?o = <urn:a>)                ; a b, b a, c a
            s o   ; ?s <urn:q> ?o FILTER (?s IN (<urn:b>, <urn:c>, <urn:b>))                           ; b a, c a
            s o   ; ?s <urn:q> ?o FILTER (?s = <urn:b> || STRLEN(STR(?o)) = 5)                         ; a b, b a, c a
            s o   ; GRAPH ?g { ?s <urn:q> ?o } FILTER (?g = <urn:g> || ?s = <urn:b>)                   ; a b, b a, c a
            s p v ; ?s <urn:q> ?o . ?s ?p ?v FILTER (?p = <urn:v> || ?s = <urn:b> || ?o = <urn:b>)     ; a q b, a v ab, b q a
            k     ; ?k <urn:q> ?o BIND ('x'^^<urn:t> AS ?z) FILTER (?z = 'ab' || ?k = <urn:b>) ; b
            s z   ; ?s <urn:n> ?z FILTER (?z = 1.0 || ?z = 'x') ; m 1, n x
            s z   ; ?s <urn:n> ?z FILTER (?z = 1 || ?z = 1.0)                                          ; m 1
            s o   ; ?s <urn:q> ?o FILTER (STR(?o) = 'x' || STRLEN(STR(?o)) = 5 || ?s = <urn:b> || ?o = <urn:a>) ; a b, b a, c a
            s o   ; ?s <urn:q> ?o FILTER (?s = <urn:b> || ?z > 1)                                      ; b a
            s w   ; ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } FILTER (?s IN (<urn:a>, <urn:c>) || !BOUND(?w)) ; a ab, b -, c -
            s w   ; OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:a> || BOUND(?w))                      ; a ab
            s w   ; OPTIONAL { ?s <urn:v> ?w FILTER (?w = 'x') } FILTER (?s = <urn:a> || !BOUND(?w))   ; - -
            """)
    void aRowComesOnceThoughMoreThanOneAlternativeIsRight(String names, String pattern, String rows) {
        requireRows(names, pattern, rows);
    }

    /** Comparing the two texts is an error, and one alternative with an error does not count. */
    @Test
    void aValueThatCannotBeComparedDoesNotDisturbAnotherAlternative() {
        String more = "INSERT DATA { GRAPH <urn:g> { <urn:t> <urn:n> 'x'^^<urn:unknown> } }";
        routes.update(Route.LOCAL, update(more));
        onDisk.update(update(more), Cancellation.NONE);

        requireRows("s z", "?s <urn:n> ?z FILTER (?z = 'ab' || ?s = <urn:t>)", "t x");
    }

    /** The numbers are equal, but only one of them is the same term. */
    @Test
    void aNumberIsFoundInEachSpellingThoughAnotherAlternativeAsksForOne() {
        String more = "INSERT DATA { GRAPH <urn:g> { <urn:t> <urn:n> 1.0 } }";
        routes.update(Route.LOCAL, update(more));
        onDisk.update(update(more), Cancellation.NONE);

        requireRows("s z", "?s <urn:n> ?z FILTER (sameTerm(?z, 1) || ?z = 1)", "m 1, t 1.0");
        requireRows("s z", "?s <urn:n> ?z FILTER (?z = 1 || sameTerm(?z, 1))", "m 1, t 1.0");
        requireRows("s z", "?s <urn:n> ?z FILTER (sameTerm(?z, 1.0) || ?z = 'x' || ?z = 1.0)", "m 1, n x, t 1.0");
        requireRows("s z", "?s <urn:n> ?z FILTER (sameTerm(?z, 1) || ?z = 'x')", "m 1, n x");
    }

    /** Jena takes a condition out of a list that the other side of the {@code UNION} still needs. */
    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            s w ; { ?s <urn:v> ?w } UNION { GRAPH <urn:g> { ?s <urn:q> ?o } FILTER (?s = <urn:b> || ?o != <urn:x>) } FILTER (?w = 'ab') ; a ab
            s w ; { ?s <urn:v> ?w } UNION { GRAPH <urn:g> { ?s <urn:q> ?o } FILTER (?s = <urn:b> || ?o = <urn:b>) } FILTER (?w = 'ab')  ; a ab
            s w ; { ?s <urn:v> ?w } UNION { OPTIONAL { GRAPH <urn:g> { ?s <urn:q> ?o } } FILTER (?s IN (<urn:b>, <urn:c>)) } \
                    FILTER (STR(?w) = 'ab') ; a ab
            s w ; { ?s <urn:v> ?w } UNION { GRAPH <urn:g> { ?s <urn:q> ?o } FILTER EXISTS { ?s <urn:q> ?o } \
                    FILTER (?s = <urn:b> || ?o != <urn:x>) } FILTER (?w = 'ab') ; a ab
            s w ; { ?s <urn:v> ?w } UNION { GRAPH <urn:g> { ?s <urn:q> ?o } FILTER (?o != <urn:x>) \
                    FILTER (?s = <urn:b> || ?o != <urn:x>) } FILTER (?w = 'ab') ; a ab
            s w ; { ?s <urn:v> ?w } UNION { OPTIONAL { GRAPH <urn:g> { ?s <urn:q> ?o } } FILTER EXISTS { ?s <urn:q> ?o } \
                    FILTER (?s = <urn:b> || ?o != <urn:x>) } FILTER (?w = 'ab') ; a ab
            """)
    void aConditionAroundAUnionIsNotLost(String names, String pattern, String rows) {
        requireRows(names, pattern, rows);
    }

    /** The other patterns only count if the first ones have no row at all, and not if they have none with the value. */
    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            s o w ; OPTIONAL { ?s <urn:q> ?o } OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:a>)               ; a b ab
            s o w ; OPTIONAL { ?s <urn:q> ?o } OPTIONAL { ?s <urn:v> ?w } FILTER (?s IN (<urn:a>, <urn:c>))   ; a b ab, c a -
            s o w ; OPTIONAL { ?s <urn:n> ?o } OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:a>)               ;
            s o w ; OPTIONAL { ?s <urn:x> ?o } OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:a>)               ; a - ab
            s o w ; OPTIONAL { ?s <urn:n> ?o FILTER (?o = 'y') } OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:a>) ; a - ab
            s o w ; OPTIONAL { ?s <urn:q> ?o } OPTIONAL { ?s <urn:v> ?w FILTER (?o = <urn:a>) } FILTER (?s = <urn:a>) ; a b -
            s o w ; OPTIONAL { ?s <urn:x> ?o } OPTIONAL { ?s <urn:v> ?w FILTER (?o = <urn:a>) } FILTER (?s = <urn:a>) ;
            s o w ; OPTIONAL { ?s <urn:x> ?o } OPTIONAL { ?s <urn:v> ?w FILTER (?w = 'ab') } FILTER (?s = <urn:a>) ; a - ab
            s o w ; OPTIONAL { <urn:m> <urn:n> ?o } OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:a>)          ; a 1 ab
            s o w ; OPTIONAL { <urn:m> <urn:n> ?o } OPTIONAL { ?s <urn:v> ?w FILTER (?o = 2) } FILTER (?s = <urn:a>) ;
            s w y ; OPTIONAL { <urn:m> <urn:n> ?o } OPTIONAL { ?s <urn:v> ?w } OPTIONAL { ?s <urn:q> ?y } FILTER (?s = <urn:a>) ; a ab b
            s o y ; OPTIONAL { <urn:m> <urn:n> ?o } OPTIONAL { ?s <urn:x> ?w } OPTIONAL { ?s <urn:q> ?y } FILTER (?s = <urn:b>) ; b 1 a
            s o w ; OPTIONAL { ?s <urn:q> ?o } OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:c> || ?w = 'ab')  ; a b ab, c a -
            s w   ; OPTIONAL { <urn:a> <urn:v> ?w } OPTIONAL { ?s <urn:n> ?w } FILTER (?s = <urn:b> || ?w = 'ab')    ; - ab
            s o w ; ?s <urn:q> ?o OPTIONAL { ?s <urn:x> ?y } OPTIONAL { ?s <urn:v> ?w } FILTER (?s IN (<urn:a>, <urn:b>)) ; a b ab, b a -
            s i   ; OPTIONAL { { GRAPH <urn:g> { ?s <urn:q> ?o FILTER (?o = <urn:a> || ?o = <urn:b>) } FILTER (?s != <urn:a>) } } \
                    OPTIONAL { ?s <urn:v> ?i } FILTER (?s = <urn:a>) ;
            s w y ; OPTIONAL { ?s <urn:x> ?o } OPTIONAL { ?s <urn:x> ?w } OPTIONAL { ?s <urn:q> ?y } FILTER (?s = <urn:b>) ; b - a
            s w y ; OPTIONAL { ?s <urn:x> ?o } OPTIONAL { ?s <urn:v> ?w } OPTIONAL { ?s <urn:q> ?y } FILTER (?s = <urn:b>) ;
            s w y ; OPTIONAL { ?s <urn:x> ?o } OPTIONAL { ?s <urn:v> ?w } OPTIONAL { ?s <urn:q> ?y } FILTER (?s = <urn:a>) ; a ab b
            s o z ; OPTIONAL { ?s <urn:q> ?o } OPTIONAL { <urn:m> <urn:n> ?z } FILTER (?s = <urn:b>)          ; b a 1
            s o   ; OPTIONAL { ?s <urn:q> ?o } OPTIONAL { ?o <urn:q> ?x } FILTER (?s = <urn:b> && ?x = <urn:b>) ; b a
            s o   ; OPTIONAL { ?s <urn:q> ?o } OPTIONAL { ?o <urn:q> ?x } FILTER (?s = <urn:b> && ?x = <urn:c>) ;
            s w   ; ?x <urn:n> 1 { OPTIONAL { ?s <urn:x> ?o } OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:a>) } ; a ab
            """)
    void theFirstOptionalPatternWithARowDecides(String names, String pattern, String rows) {
        requireRows(names, pattern, rows);
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            s o w ; { ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } FILTER (?w = 'ab' || ?w = <urn:b>)             ; a - ab
            s o w ; { ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } FILTER (?w IN ('ab', 'x') || ?s = <urn:c>)     ; a - ab, c a -
            s w   ; ?s <urn:q> ?o { { ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } } FILTER (?w = 'ab')           ; a ab
            s y   ; { { ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } } OPTIONAL { ?y <urn:n> ?w } FILTER (?w IN (<urn:x>, 'x')) \
                    ; a n, b n, c n
            x     ; OPTIONAL { <urn:c> <urn:q> ?x } OPTIONAL { <urn:a> <urn:q> ?x } FILTER (?x = <urn:b>)    ;
            x     ; OPTIONAL { <urn:c> <urn:q> ?x } OPTIONAL { <urn:a> <urn:q> ?x } FILTER (?x IN (<urn:a>, <urn:b>)) ; a
            s o w ; { ?s <urn:q> ?o } UNION { ?s <urn:v> ?w } FILTER (?w = 'ab' || ?w = <urn:b>) ; a - ab
            s w   ; ?s <urn:q> ?o { { ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } } FILTER ('ab' = ?w) ; a ab
            s w   ; OPTIONAL { { ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } } FILTER (?w = 'ab') ; a ab
            s w   ; ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:c> || ?w = 'ab') ; a ab, c -
            s w   ; { SELECT * { ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } } ORDER BY ?o } FILTER (?s = <urn:b> && ?w = 'ab') ;
            s w   ; { SELECT * { ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } } ORDER BY ?o } FILTER (?s = <urn:a> && ?w = 'ab') ; a ab
            s w   ; ?s <urn:q> ?o { { ?s <urn:v> ?w } UNION { ?s <urn:q> ?z } } FILTER (?w = 'ab' || ?s = <urn:c>) ; a ab, c -
            """)
    void aRowWithoutAValueIsNotTakenForOneWithTheValue(String names, String pattern, String rows) {
        requireRows(names, pattern, rows);
    }

    /** Jena puts the value into the patterns, and then the condition of the {@code OPTIONAL} does not find it any more. */
    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            s o w ; ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w FILTER (?s != <urn:b>) } FILTER (?s IN (<urn:a>, <urn:b>))        ; a b ab, b a -
            s o w ; ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w FILTER (STR(?o) != 'x') } FILTER (?s = <urn:c> || ?o = <urn:b>)   ; a b ab, c a -
            s o w ; ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w FILTER (?s != <urn:b> && ?o = <urn:b>) } FILTER (?s = <urn:a> || ?o = <urn:b>) ; a b ab
            s o w ; ?s <urn:q> ?o OPTIONAL { <urn:m> <urn:n> ?w FILTER EXISTS { ?s <urn:v> ?x } } FILTER (?s IN (<urn:a>, <urn:b>)) ; a b 1, b a -
            s o z ; ?s <urn:q> ?o OPTIONAL { { <urn:m> <urn:n> ?z FILTER (!BOUND(?o)) } FILTER (?s != <urn:b>) } FILTER (?s = <urn:a>) ; a b 1
            s o z ; ?s <urn:q> ?o OPTIONAL { { SELECT ?z { <urn:m> <urn:n> ?z } LIMIT 1 } FILTER (?s != <urn:b>) } FILTER (?s IN (<urn:a>, <urn:b>)) \
                    ; a b 1, b a -
            s z   ; ?s <urn:q> ?o { <urn:a> <urn:v> ?w OPTIONAL { <urn:m> <urn:n> ?z FILTER (?s != <urn:x>) } } FILTER (?s IN (<urn:a>, <urn:b>)) ; a -, b -
            s z w ; ?s <urn:n> ?z OPTIONAL { <urn:a> <urn:v> ?w FILTER (STR(?z) = '1') } FILTER (?z = 1.0 || ?z = 'x')        ; m 1 ab, n x -
            s z w ; ?s <urn:n> ?z OPTIONAL { { <urn:a> <urn:v> ?w FILTER (!BOUND(?s)) } FILTER (STR(?z) = '1') } FILTER (?z = 1.0) ; m 1 ab
            s o z ; { VALUES ?s { UNDEF <urn:b> } ?s <urn:n> ?o } UNION { ?s <urn:q> ?o OPTIONAL { { <urn:m> <urn:n> ?z FILTER (!BOUND(?o)) } \
                    FILTER (?s != <urn:b>) } FILTER (?s = <urn:a>) } ; a b 1, m 1 -, n x -
            s z w ; { VALUES ?z { UNDEF 5 } <urn:n> ?p ?z . ?s <urn:n> ?z } UNION { ?s <urn:n> ?z OPTIONAL { { <urn:a> <urn:v> ?w FILTER (!BOUND(?s)) } \
                    FILTER (STR(?z) = '1') } FILTER (?z = 1.0) } ; m 1 ab, n x -
            """)
    void theConditionOfAnOptionalPatternKnowsTheValue(String names, String pattern, String rows) {
        requireRows(names, pattern, rows);
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            s     ; { SELECT * { ?s <urn:q> ?o } ORDER BY ?s LIMIT 1 } FILTER (?s = <urn:b>)                 ;
            s     ; { SELECT * { ?s <urn:q> ?o } ORDER BY ?s LIMIT 1 } FILTER (?s IN (<urn:a>, <urn:b>))     ; a
            s     ; { SELECT * { ?s <urn:q> ?o } ORDER BY ?s OFFSET 2 } FILTER (?s IN (<urn:b>, <urn:c>))    ; c
            s z   ; ?s <urn:q> ?o { SELECT * { ?s <urn:q> ?z } ORDER BY ?s LIMIT 1 } FILTER (?s = <urn:b>)   ;
            s z   ; ?s <urn:q> ?o { SELECT * { ?s <urn:q> ?z } ORDER BY ?s LIMIT 1 } FILTER (?s IN (<urn:a>, <urn:b>)) ; a b
            s o   ; { SELECT * { ?s <urn:q> ?z } ORDER BY ?s LIMIT 1 } ?s <urn:q> ?o FILTER (?s IN (<urn:b>, <urn:c>)) ;
            s z   ; ?s <urn:q> ?o { { SELECT * { ?s <urn:q> ?z } ORDER BY ?s LIMIT 1 } UNION { ?s <urn:x> ?z } } ; a b
            s z   ; ?s <urn:q> ?o OPTIONAL { { SELECT * { ?s <urn:q> ?z } ORDER BY ?s LIMIT 1 } UNION { ?s <urn:x> ?z } } \
                    ; a b, b -, c -
            u s   ; ?u <urn:q> <urn:a> { { SELECT ?s { ?s <urn:q> <urn:a> } LIMIT 2 } OPTIONAL { ?s <urn:v> ?w } }   ; b b, b c, c b, c c
            u s   ; VALUES ?u { 1 2 } { { SELECT DISTINCT ?s { ?s <urn:q> ?o } ORDER BY ?s LIMIT 2 } OPTIONAL { ?s <urn:v> ?w } } \
                    ; 1 a, 1 b, 2 a, 2 b
            s z   ; ?s <urn:q> ?o LATERAL { SELECT * { ?z <urn:q> ?o } ORDER BY ?z LIMIT 1 } FILTER (?z = <urn:c>) ;
            s z   ; ?s <urn:q> ?o OPTIONAL { SELECT * { ?s <urn:q> ?z } ORDER BY ?s LIMIT 1 } FILTER (?s IN (<urn:b>, <urn:c>)) ; b -, c -
            s     ; { { SELECT * { ?s <urn:q> ?o } ORDER BY ?s LIMIT 1 } OPTIONAL { ?s <urn:v> ?w } } FILTER (?s IN (<urn:a>, <urn:b>)) ; a
            s     ; { { SELECT * { ?s <urn:q> ?o } ORDER BY ?s LIMIT 1 } MINUS { ?s <urn:v> 'no' } } FILTER (?s IN (<urn:a>, <urn:b>)) ; a
            """)
    void theFirstRowsStayTheFirstOnes(String names, String pattern, String rows) {
        requireRows(names, pattern, rows);
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            s e   ; ?s <urn:q> ?o { <urn:a> <urn:v> ?w BIND (EXISTS { ?s <urn:v> 'ab' } AS ?e) FILTER (?e) }          ; a true, b true, c true
            s e   ; ?s <urn:q> ?o { { <urn:a> <urn:v> ?w BIND (EXISTS { ?s <urn:v> 'ab' } AS ?e) } UNION { } }        ; a -, a true, b -, b true, c -, c true
            s e   ; ?s <urn:q> ?o OPTIONAL { <urn:a> <urn:v> ?w BIND (EXISTS { ?s <urn:v> 'ab' } AS ?e) }             ; a true, b true, c true
            s e   ; { { <urn:a> <urn:v> ?w BIND (EXISTS { ?s <urn:v> 'ab' } AS ?e) } FILTER (?e) } VALUES ?s { <urn:b> } ; b true
            s w e ; ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } { { <urn:m> <urn:n> ?z BIND (STR(?w) AS ?e) } FILTER (!BOUND(?e)) } \
                    ; a ab -, b - -, c - -
            s     ; ?s <urn:q> ?o { <urn:a> <urn:v> ?w FILTER EXISTS { ?s <urn:v> 'ab' } } FILTER (?s IN (<urn:b>, <urn:c>)) ; b, c
            s     ; ?s <urn:q> ?o { <urn:a> <urn:v> ?w FILTER (!BOUND(?s)) } FILTER (?s IN (<urn:b>, <urn:x>))        ; b
            y z   ; <urn:m> <urn:n> ?y { { ?x <urn:n> ?z BIND (?z + 0 AS ?y) } FILTER (?y > 0) }                      ; 1 1
            k n   ; <urn:a> <urn:v> ?k { SELECT ?k (COUNT(*) AS ?n) { ?s <urn:q> ?o } GROUP BY (IF(?s = <urn:a>, 'no', 'ab') AS ?k) } ; ab 2
            s z   ; ?s <urn:q> ?o { <urn:a> <urn:v> ?w OPTIONAL { <urn:m> <urn:n> ?z FILTER EXISTS { ?s <urn:v> 'ab' } } } ; a 1, b 1, c 1
            s w   ; ?s <urn:q> ?o { <urn:a> <urn:v> ?w MINUS { ?s <urn:v> ?w } } ;
            s o   ; ?s <urn:q> ?o MINUS { ?s <urn:v> ?x } FILTER (?s IN (<urn:a>, <urn:b>)) ; b a
            s e   ; ?s <urn:q> ?o { <urn:a> <urn:v> ?w BIND (EXISTS { <urn:m> <urn:n> ?z OPTIONAL { <urn:n> <urn:n> ?y FILTER (BOUND(?s)) } FILTER (BOUND(?y)) } AS ?e) } \
                    ; a false, b false, c false
            s w   ; ?x <urn:n> ?w { { ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } OPTIONAL { ?s <urn:q> ?w } } FILTER (?w IN ('x', 'y')) ;
            s z   ; ?x <urn:n> ?w { { ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } OPTIONAL { <urn:m> <urn:n> ?z FILTER (?w = 'x') } } \
                    FILTER (?w IN ('x', 'y')) ; a -, b -, c -
            s w   ; ?s <urn:q> ?o OPTIONAL { <urn:a> <urn:v> ?w MINUS { ?s <urn:v> ?w } } ; a -, b -, c -
            s w   ; ?s <urn:q> ?o OPTIONAL { <urn:a> <urn:v> ?w MINUS { <urn:a> <urn:v> ?w FILTER EXISTS { ?s <urn:v> 'ab' } } } ; a -, b -, c -
            s w   ; ?x <urn:n> ?w { ?s <urn:q> ?o FILTER EXISTS { <urn:m> <urn:n> ?z OPTIONAL { <urn:n> <urn:n> ?y FILTER (BOUND(?w)) } FILTER (BOUND(?y)) } } FILTER (?w = 'x') \
                    ;
            s w   ; { SELECT * { <urn:n> <urn:n> ?w { ?s <urn:q> ?o { <urn:a> <urn:v> ?t FILTER (!BOUND(?w)) } } } ORDER BY ?s } FILTER (?w = 'x') \
                    ; a x, b x, c x
            """)
    void aGroupDoesNotSeeTheValuesOutsideOfIt(String names, String pattern, String rows) {
        requireRows(names, pattern, rows);
    }

    /** Not with the store on disk, where Jena refuses each UNFOLD with an EXISTS. */
    @ParameterizedTest
    @ValueSource(strings = {
        "?s <urn:q> ?o { <urn:a> <urn:v> ?w UNFOLD (cdt:List(EXISTS { ?s <urn:v> 'ab' }) AS ?e) }",
        "?s <urn:q> ?o OPTIONAL { <urn:a> <urn:v> ?w UNFOLD (cdt:List(EXISTS { ?s <urn:v> 'ab' }) AS ?e) }"
    })
    void anUnfoldDoesNotSeeTheValuesOutsideOfItsGroup(String pattern) {
        for (Route route : Route.values()) {
            assertThat(written("s e", routes.select(route, query("SELECT ?s ?e { " + pattern + " }"))))
                    .isEqualTo("a true, b true, c true");
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            s v   ; ?s ?p ?v . ?s <urn:q> ?o FILTER (?p IN ('ab', 1))                          ;
            s v   ; ?s ?p ?v . ?s <urn:q> ?o FILTER (?p IN ('ab', <urn:v>))                    ; a ab
            s v   ; ?s ?p ?v . ?s <urn:q> ?o FILTER (STRLEN(STR(?v)) = 2) FILTER (?p IN ('ab', <urn:v>)) ; a ab
            s v   ; VALUES ?p { 'ab' <urn:v> } ?s ?p ?v . ?s <urn:q> ?o                        ; a ab
            s v   ; BIND ('ab' AS ?p) ?s ?p ?v . ?s <urn:q> ?o                                 ;
            p v   ; <urn:a> <urn:v> ?p OPTIONAL { ?s ?p ?v . ?s <urn:q> ?o }                   ; ab -
            p v   ; <urn:a> <urn:v> ?p { { ?s ?p ?v . ?s <urn:q> ?o } UNION { ?s <urn:n> 1 } } ; ab -
            s v   ; VALUES ?p { 'ab' <urn:v> } ?s ?p ?v . ?s <urn:q> ?o FILTER (?o != ?s) ; a ab
            s v   ; GRAPH ?g { ?s ?p ?v . ?s <urn:q> ?o } FILTER (?p IN ('ab', <urn:v>)) ; a ab
            s v   ; VALUES ?p { 'ab' <urn:v> } GRAPH ?g { ?s ?p ?v . ?s <urn:q> ?o } ; a ab
            s v   ; VALUES ?p { 'ab' <urn:v> } GRAPH <urn:g> { ?s ?p ?v . ?s <urn:q> ?o FILTER (?o != ?s) } ; a ab
            s v   ; ?s ?p ?v . ?s <urn:q> ?o FILTER (?p = 'ab') ;
            """)
    void aTextIsNoPredicate(String names, String pattern, String rows) {
        requireRows(names, pattern, rows);
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            s o   ; VALUES ?s { UNDEF <urn:b> } { SELECT ?s ?o { ?s <urn:q> ?o } } FILTER (?s IN (<urn:b>, <urn:c>)) ; b a, b a, c a
            s m w ; { SELECT ?s ?w { ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } } } ?m <urn:n> ?w FILTER (STR(?w) = 'x') ; b n x, c n x
            s w   ; { SELECT ?s ?w { ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } } } OPTIONAL { <urn:n> <urn:n> ?w } FILTER (?w = 'x') \
                    ; b x, c x
            s o   ; <urn:m> <urn:n> ?y { { VALUES ?s { UNDEF <urn:b> } { SELECT ?s ?o { ?s <urn:q> ?o } } } } FILTER (?s IN (<urn:b>, <urn:c>)) \
                    ; b a, b a, c a
            w m   ; { SELECT ?w (COUNT(*) AS ?n) { ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } } GROUP BY ?w } ?m <urn:n> ?w FILTER (STR(?w) = 'x') ; x n
            s m w ; { SELECT ?s ?w { ?s <urn:q> ?o OPTIONAL { SELECT ?s ?w { ?s <urn:v> ?w } ORDER BY ?s LIMIT 2 } } } ?m <urn:n> ?w \
                    FILTER (STR(?w) != 'y') ; b m 1, b n x, c m 1, c n x
            x     ; ?x <urn:n> 1 FILTER EXISTS { VALUES ?s { UNDEF <urn:x> } { SELECT ?s ?o { ?s <urn:q> ?o } } FILTER (?s != <urn:x>) } ; m
            s o   ; { SELECT ?s (MIN(?v) AS ?o) { ?s <urn:q> ?o } GROUP BY ?s } ?s <urn:q> ?o FILTER (?o != <urn:x>) ; a b, b a, c a
            s o   ; { SELECT ?s ?o { ?s <urn:q> ?o OPTIONAL { ?s <urn:x> ?v } } GROUP BY ?s (?v AS ?o) } ?s <urn:q> ?o \
                    FILTER (?o != <urn:x>) ; a b, b a, c a
            """)
    void aConditionWaitsForAValueThatComesLater(String names, String pattern, String rows) {
        requireRows(names, pattern, rows);
    }

    /** SPARQL puts the values of the tested row into the whole pattern. Jena does so with its joins. */
    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            s o ; ?s <urn:q> ?o FILTER EXISTS { ?s <urn:q> ?o { ?s <urn:q> ?z BIND (EXISTS { ?o <urn:v> ?x } AS ?e) FILTER (!?e) } } ; a b
            s o ; ?s <urn:q> ?o FILTER EXISTS { ?s <urn:q> ?o { { SELECT ?s { ?s <urn:q> ?z } ORDER BY ?s LIMIT 1 } UNION { ?s <urn:x> ?z } } } \
                    ; a b, b a, c a
            s o   ; ?s <urn:q> ?o FILTER EXISTS { OPTIONAL { ?x <urn:v> ?w } OPTIONAL { ?s <urn:n> ?z } FILTER (?s = <urn:a>) } ; a b
            s o   ; ?s <urn:q> ?o FILTER EXISTS { ?s <urn:q> ?o OPTIONAL { <urn:a> <urn:v> ?w BIND (EXISTS { ?o <urn:v> ?x } AS ?e) } FILTER (!?e) } \
                    ; a b
            """)
    void aGroupInAnExistsHasTheValuesOfTheRow(String names, String pattern, String rows) {
        requireRows(names, pattern, rows);
    }

    @Test
    void anUpdateChangesTheSameRows() {
        String count = "INSERT { GRAPH <urn:g> { <urn:s> <urn:p> ?n } } WHERE { SELECT (COUNT(*) AS ?n) { GRAPH <urn:g> { "
                + "?s <urn:q> ?o FILTER (?s = <urn:b> || ?o = <urn:a>) } } }";
        for (Route route : Route.values()) {
            routes.update(route, update(count));
        }
        assertThat(routes.everyQuad()).filteredOn(quad -> quad.predicate().equals(new RdfTerm.Iri("urn:p")))
                .extracting(RdfQuad::object).containsExactly(RdfTerm.Literal.ofInteger(2));
    }

    /** An update reads the store on disk directly. A query has a view in front of it, and with it other steps of Jena. */
    @ParameterizedTest
    @ValueSource(strings = {
        "VALUES ?p { 'ab' <urn:v> } ?s ?p ?v . ?s <urn:q> ?o",
        "VALUES ?p { 'ab' <urn:v> } ?s ?p ?v . ?s <urn:q> ?o FILTER (?o != ?s)"
    })
    void aTextIsNoPredicateInAnUpdate(String pattern) {
        String copy = "INSERT { GRAPH <urn:g> { ?s <urn:p> ?v } } WHERE { GRAPH <urn:g> { " + pattern + " } }";
        for (Route route : Route.values()) {
            routes.update(route, update(copy));
        }
        onDisk.update(update(copy), Cancellation.NONE);

        requireRows("s v", "?s <urn:p> ?v", "a ab");
    }

    /** Else a query would read the whole graph and test each row. */
    @ParameterizedTest
    @CsvSource(delimiter = ';', quoteCharacter = '"', textBlock = """
            ?s <urn:q> ?o FILTER (?s = <urn:b> || ?o = <urn:a>)                      ; <urn:b> <urn:q> ?o, ?s <urn:q> <urn:a>
            { ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } FILTER (?w IN ('ab', 'x'))     ; ?s <urn:v> 'ab', ?s <urn:v> 'x', ?s <urn:q> ?o
            { SELECT * { ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } } ORDER BY ?o } FILTER (?s = <urn:b> && ?w = 'ab') \
                    ; <urn:b> <urn:q> ?o, <urn:b> <urn:v> ?w
            VALUES ?s { UNDEF <urn:b> } { SELECT ?s ?o { ?s <urn:q> ?o } } FILTER (?s != <urn:x>) FILTER (?o = <urn:a>) ; ?s <urn:q> <urn:a>
            { ?s <urn:v> ?w } UNION { ?s <urn:q> ?w } FILTER (?w = 'ab' || ?s = <urn:b>) \
                    ; ?s <urn:v> 'ab', ?s <urn:q> 'ab', <urn:b> <urn:v> ?w, <urn:b> <urn:q> ?w
            """)
    void aValueIsStillLookedUp(String pattern, String triples) {
        String plan = optimized(pattern).toString().replace('"', '\'');
        assertThat(plan.split("\\(triple ", -1)).hasSize(triples.split(", ").length + 1);
        for (String triple : triples.split(", ")) {
            assertThat(plan).contains("(triple " + triple + ")");
        }
    }

    /** A copy for each later one is too much for a long query, and copies could contain copies again. */
    @Test
    void manyLeadingOptionalPatternsAreNotCopied() {
        requireTriples("OPTIONAL { ?s <urn:q> ?o } ".repeat(11) + "FILTER (?s = <urn:b>)", 11);
        requireTriples("OPTIONAL { ".repeat(10) + "?s <urn:q> ?o"
                + " } OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:b>)".repeat(10), 11);
        requireTriples("OPTIONAL { ?s <urn:q> ?o FILTER EXISTS { ?s <urn:v> ?w } } OPTIONAL { ?s <urn:n> ?z } FILTER (?s = <urn:b>)", 3);
        requireTriples("OPTIONAL { ?s <urn:q> ?o FILTER (RAND() < 0.5) } OPTIONAL { ?s <urn:n> ?z } FILTER (?s = <urn:b>)", 2);
        requireTriples("OPTIONAL { ?s <urn:q> ?z } OPTIONAL { ?s <urn:n> ?z } FILTER (?z = 1)", 2);
    }

    private static void requireTriples(String pattern, int number) {
        assertThat(optimized(pattern).toString().split("\\(triple ", -1)).hasSize(number + 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "?s <urn:q> ?o FILTER (?s = <urn:b>)",
        "?s <urn:q> ?o . ?o ?p ?v FILTER (?s IN (<urn:b>, <urn:c>)) FILTER (?v = 'ab')",
        "?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } FILTER (?s = <urn:b> && ?w = 'ab')",
        "?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } FILTER (?s IN (<urn:b>, <urn:c>))",
        "?s <urn:q> ?o { SELECT ?o { ?o <urn:v> ?w } LIMIT 5 } FILTER (?s IN (<urn:b>, <urn:c>))",
        "OPTIONAL { ?s <urn:q> ?o } FILTER (?s = <urn:b>)",
        "OPTIONAL { ?s <urn:q> ?o } FILTER (?s IN (<urn:b>, <urn:c>))",
        "{ ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } FILTER (?s IN (<urn:b>, <urn:c>))",
        "{ ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } FILTER (?w = 'ab')",
        "GRAPH ?g { ?s <urn:q> ?o FILTER (?o != ?g) } FILTER (?g IN (<urn:g>, <urn:h>))",
        "{ SELECT DISTINCT * { ?s <urn:q> ?o } ORDER BY ?o } FILTER (?s IN (<urn:b>, <urn:c>))",
        "?s <urn:q>+ ?o FILTER (?s IN (<urn:b>, <urn:c>))",
        "?s <urn:q> ?o { ?o <urn:v> ?w BIND (STR(?w) AS ?e) FILTER (?e != ?w) } UNION { ?s <urn:v> ?w }",
        "?s <urn:q> ?o { ?s <urn:v> ?w } UNION { ?s <urn:q> ?w FILTER NOT EXISTS { ?s <urn:v> ?w } }",
        "?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w BIND (EXISTS { ?s <urn:q> ?w } AS ?e) } OPTIONAL { ?o <urn:v> ?x }",
        "?s <urn:q> ?o . VALUES ?s { <urn:b> <urn:c> } ?o <urn:v> ?w FILTER (STR(?w) != STR(?o))",
        "?s <urn:q> ?o BIND (STR(?o) AS ?e) FILTER (?e != 'x') ?o <urn:v> ?w FILTER (?w != ?e)",
        "{ SELECT ?s ?w { ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } } } ?s <urn:v> ?x FILTER (?w = 'ab') FILTER (?s != <urn:b>)",
        "{ SELECT ?s (COUNT(*) AS ?n) { ?s <urn:q> ?o } GROUP BY ?s } ?s <urn:v> ?x FILTER (?n > 0) FILTER (?s != <urn:b>)",
        "{ ?s <urn:q> ?o } { { ?o <urn:v> ?w } UNION { ?o <urn:q> ?w } } FILTER (?w IN ('ab', 'x'))",
        "{ ?s <urn:q> ?o LATERAL { ?o ?p ?w } } ?x <urn:q> ?w OPTIONAL { ?x <urn:v> ?y } FILTER (?w != <urn:x>)",
        "?l <http://jena.apache.org/ARQ/list#member> ?m . ?s <urn:q> ?m . ?s <urn:v> ?w FILTER (?m != <urn:x>)",
        "?s <urn:q> ?o BIND (?s AS ?t) ?t <urn:v> ?w FILTER (?t != <urn:b>)",
        "?s <urn:q> ?o LATERAL { ?o ?p ?w FILTER (?w != ?s) } FILTER (?s IN (<urn:b>, <urn:c>))",
        "{ ?s <urn:v> ?w } UNION { ?s <urn:q> ?o } ?x <urn:q> ?w { ?x <urn:q> ?y } UNION { ?x <urn:v> ?y } FILTER (STR(?w) != 'x')",
        "{ SELECT ?s ?w { ?s <urn:q> ?o OPTIONAL { ?s <urn:v> ?w } } } UNION { ?s <urn:v> ?w } FILTER (STR(?w) = 'ab')"
    })
    void anOrdinaryQueryKeepsThePlanOfJena(String pattern) {
        assertThat(optimized(pattern)).isEqualTo(
                Algebra.optimize(compiled(pattern), ARQ.getContext().copy()));
    }

    @Test
    void eachDifferentValueCountsAsACopy() {
        assertThat(SparqlLookups.copies(ExprUtils.parse("?s = <urn:a> || ?s = <urn:b> || <urn:a> = ?s || ?o = 'x'"))).isEqualTo(3);
        assertThat(SparqlLookups.copies(ExprUtils.parse("?s = <urn:a> || ?s = <urn:b> || ?s != ?o || ?o > 1"))).isEqualTo(3);
        assertThat(SparqlLookups.copies(ExprUtils.parse("?s = <urn:a> || ?o = <urn:a>"))).isEqualTo(2);
        assertThat(SparqlLookups.copies(ExprUtils.parse("?s = <urn:a>"))).isEqualTo(1);
    }

    private void requireRows(String names, String pattern, String rows) {
        String text = "SELECT * { " + pattern + " }";
        for (Route route : Route.values()) {
            assertThat(written(names, routes.select(route, query(text)))).as("%s", route).isEqualTo(orNone(rows));
        }
        assertThat(written(names, (SparqlQueryResult.Select) onDisk.query(query(text), Cancellation.NONE)))
                .as("on disk").isEqualTo(orNone(rows));
    }

    private static String orNone(String rows) {
        return rows == null ? "" : rows;
    }

    private static String written(String names, SparqlQueryResult.Select result) {
        return result.rows().stream()
                .map(row -> Stream.of(names.split(" ")).map(name -> written(row, name)).collect(Collectors.joining(" ")))
                .sorted().collect(Collectors.joining(", "));
    }

    private static String written(Map<String, RdfTerm> row, String name) {
        return switch (row.get(name)) {
            case null -> "-";
            case RdfTerm.Iri iri -> iri.iri().substring("urn:".length());
            case RdfTerm.Literal literal -> literal.lexicalForm();
            case RdfTerm other -> other.toString();
        };
    }

    private static Op optimized(String pattern) {
        return Algebra.optimize(compiled(pattern), SparqlFunctions.contextFor(DatasetGraphFactory.empty()));
    }

    private static Op compiled(String pattern) {
        return Algebra.compile(QueryFactory.create(query("SELECT * { " + pattern + " }").query(), Syntax.syntaxARQ));
    }
}
