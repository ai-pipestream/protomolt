package ai.protomolt.proto.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import java.lang.reflect.Modifier;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.jena.iri3986.provider.IRIProvider3986;
import org.apache.jena.irix.IRIs;
import org.apache.jena.irix.SystemIRIx;
import org.apache.jena.query.ARQ;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.Syntax;
import org.apache.jena.sparql.ARQConstants;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.core.DatasetGraphFactory;
import org.apache.jena.sparql.exec.QueryExec;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.function.Function;
import org.apache.jena.sparql.function.FunctionRegistry;
import org.apache.jena.sparql.function.scripting.ScriptDenyException;
import org.apache.jena.sparql.function.scripting.ScriptFunction;
import org.apache.jena.sparql.pfunction.PropertyFunction;
import org.apache.jena.sparql.pfunction.PropertyFunctionRegistry;
import org.apache.jena.sparql.util.Context;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The function table of {@link SparqlFunctions} next to that of the Jena version in use. A Jena
 * update that adds a function fails here until somebody decides on which side it belongs.
 */
class SparqlFunctionsTest {
    private static final String AFN = "http://jena.apache.org/ARQ/function#";
    private static final String APF = "http://jena.apache.org/ARQ/property#";
    private static final String CDT = "http://w3id.org/awslabs/neptune/SPARQL-CDTs/";
    private static final String LEVIATHAN = "http://www.dotnetrdf.org/leviathan#";

    /** Functions of Jena that read or change the server process. */
    private static final Set<String> REFUSED =
            Set.of("print", "execTime", "wait", "nowtz", "system-timezone", "SystemVar");

    /** Not the same in two evaluations. */
    private static final Set<String> VARYING = Set.of("bnode", "now", "rand", "rnd", "uuid", "struuid");

    /** Need the settings of the query, which {@code fn:apply} of Jena does not hand on. The query fails. */
    private static final Set<String> FAILING_BELOW_APPLY = Set.of(AFN + "now", ARQConstants.fnPrefix + "apply",
            CDT + "List", CDT + "Map", CDT + "put");

    /** Starts the outcome of an evaluation that ended the query. */
    private static final String STOPPED = "stopped by ";

    private static final List<String> ARGUMENTS = List.of(
            "", "'abc'", "'abc', 'b'", "'abc', 'b', 'c'", "'abc', 'b', 'c', 'i'", "'2026-12-23'", "'%s', 'a'",
            "'abc', 2, 3", "<_:label>",
            "1", "2, 3", "0.5", "0.5, 0.25", "0.5, 0, 0", "0, 0, 1, 1", "4, 4, 3, 3", "1.25e0, 1", "12, '#0.0'", "true",
            "true, false",
            "<urn:x>", "<urn:x#y>, <urn:x#y>", "<urn:s>, <urn:p>, 1", "<<( <urn:s> <urn:p> 1 )>>",
            "'abc', <http://www.w3.org/2001/XMLSchema#string>", "'x'@en", "'x'@en, 'en'", "'en', 'en'",
            "'abc', 'en', 'ltr'",
            "'2026-12-23T01:02:03Z'^^xsd:dateTime",
            "'2026-12-23T01:02:03Z'^^xsd:dateTime, 'PT1H'^^xsd:dayTimeDuration",
            "'2026-12-23Z'^^xsd:date", "'2026-12-23'^^xsd:date, '01:02:03'^^xsd:time",
            "'2026-12-23Z'^^xsd:date, 'PT1H'^^xsd:dayTimeDuration",
            "'01:02:03Z'^^xsd:time", "'01:02:03Z'^^xsd:time, 'PT1H'^^xsd:dayTimeDuration",
            "'P1Y2M3DT4H5M6S'^^xsd:duration", "'PT1H'", "'P1Y'",
            "'2026'", "'2026-12'", "'--12'", "'--12-23'", "'---23'",
            "'01:02:03'", "'-1'", "'1'", "'true'",
            "'[1, 2]'^^cdt:List", "'[1, 2]'^^cdt:List, 1", "'[1, 2]'^^cdt:List, '[3]'^^cdt:List",
            "'{1: 2}'^^cdt:Map", "'{1: 2}'^^cdt:Map, 1", "'{1: 2}'^^cdt:Map, 3, 4",
            "'{1: 2}'^^cdt:Map, '{3: 4}'^^cdt:Map",
            "<http://www.w3.org/2005/xpath-functions#abs>, -1");

    private static FunctionRegistry listed;
    private static PropertyFunctionRegistry listedProperties;

    @BeforeAll
    static void readTheTables() {
        Context context = SparqlFunctions.contextFor(DatasetGraphFactory.empty());
        listed = FunctionRegistry.get(context);
        listedProperties = PropertyFunctionRegistry.get(context);
    }

    @Test
    void everyFunctionOfJenaIsListedOrKnownToReachTheServer() throws Exception {
        var implementations = new TreeSet<String>();
        for (String iri : keys(FunctionRegistry.get())) {
            if (!listed.isRegistered(iri)) {
                assertThat(iri).startsWith("http://jena.");
                assertThat(iri.substring(iri.indexOf('#') + 1)).isIn(REFUSED);
            } else {
                implementations.add(FunctionRegistry.get().getFunction(iri).getClass().getName());
            }
        }
        for (Class<?> function : library("function/library", Function.class)) {
            assertThat(listed.isRegistered(AFN + function.getSimpleName())
                            || implementations.contains(function.getName())
                            || REFUSED.contains(function.getSimpleName())
                            // The base of fn:implicit-timezone, and the implementation of afn:system-timezone
                            || Set.of("FN_ImplicitTimezone", "AFN_SystemTimezone").contains(function.getSimpleName()))
                    .as(function.getName()).isTrue();
        }
        assertThat(library("function/library/leviathan", Function.class))
                .allMatch(function -> listed.isRegistered(LEVIATHAN + function.getSimpleName()));
        for (String name : REFUSED) {
            assertThat(listed.isRegistered(AFN + name)).as(name).isFalse();
            assertThat(listed.getFunctionFactory(AFN + name)).as(name).isNull();
        }
    }

    @Test
    void everyPropertyFunctionOfJenaIsListed() throws Exception {
        assertThat(library("pfunction/library", PropertyFunction.class)).isNotEmpty()
                .allMatch(function -> listedProperties.manages(APF + function.getSimpleName())
                        || listedProperties.manages("http://jena.apache.org/ARQ/list#"
                                + function.getSimpleName().substring("list".length()).toLowerCase(Locale.ROOT)));
        PropertyFunctionRegistry.get().keys().forEachRemaining(iri -> assertThat(
                listedProperties.manages(iri) || iri.startsWith("java:org.apache.jena.sparql.pfunction.library."))
                .as(iri).isTrue());
    }

    @ParameterizedTest
    @ValueSource(strings = {"<%s>(", "fn:apply(<%s>, "})
    void everyListedFunctionGivesTheResultThatJenaGives(String call) {
        DatasetGraph empty = DatasetGraphFactory.empty();
        var withoutAResult = new TreeSet<String>();
        var expectedWithoutAResult = new TreeSet<>(Set.of(ARQConstants.fnPrefix + "error"));
        if (call.startsWith("fn:apply")) {
            expectedWithoutAResult.addAll(FAILING_BELOW_APPLY);
        }
        try (var provider = JenaGraphProvider.createInMemory(SparqlRoutes.capabilities())) {
            for (String iri : keys(listed)) {
                var results = new ArrayList<String>();
                for (String arguments : ARGUMENTS) {
                    String start = call.replace("%s", iri);
                    String query = "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> PREFIX cdt: <" + CDT + ">"
                            + " PREFIX fn: <http://www.w3.org/2005/xpath-functions#> SELECT (STR("
                            + (arguments.isEmpty() ? start.replace(", ", "") : start + arguments) + ")) AS ?v) {}";
                    String expected = value(() -> {
                        try (var jena = QueryExec.dataset(empty)
                                .query(QueryFactory.create(query, Syntax.syntaxARQ)).build()) {
                            var value = jena.select().next().get("v");
                            return value == null ? null : value.getLiteralLexicalForm();
                        }
                    });
                    String actual = value(() -> select(provider, query));
                    if (VARYING.contains(iri.substring(iri.indexOf('#') + 1))) {
                        assertThat(kind(actual)).as(query + " gave " + actual).isEqualTo(kind(expected));
                    } else {
                        assertThat(actual).as(query).isEqualTo(expected);
                    }
                    if (actual != null && !actual.startsWith(STOPPED)) {
                        results.add(actual);
                    }
                }
                if (results.isEmpty()) {
                    withoutAResult.add(iri.replace("jena.hpl.hp.com", "jena.apache.org"));
                }
            }
        }
        assertThat(withoutAResult).containsExactlyInAnyOrderElementsOf(expectedWithoutAResult);
    }

    /** Jena sorts the values of {@code FOLD} with its own table, so only the same function may be named there. */
    @Test
    void theOrderOfAFoldTakesTheFunctionsThatAreTheSameInBothTables() {
        var refused = new TreeSet<String>();
        try (var provider = JenaGraphProvider.createInMemory(SparqlRoutes.capabilities())) {
            for (String iri : keys(listed)) {
                String name = iri.replace("http://jena.hpl.hp.com/", "http://jena.apache.org/");
                Class<?> jena = FunctionRegistry.get().getFunction(name).getClass();
                boolean same = listed.getFunction(iri).getClass() == jena;
                try {
                    select(provider, "SELECT (FOLD(?s ORDER BY <" + iri + ">(?s)) AS ?v) { VALUES ?s {} }");
                    assertThat(same).as(iri).isTrue();
                } catch (GraphProviderException e) {
                    assertThat(e.code()).as(iri).isEqualTo(Status.Code.PERMISSION_DENIED);
                    refused.add(name);
                }
            }
        }
        assertThat(refused).containsExactly("http://jena.apache.org/ARQ/function#eval", AFN + "sprintf",
                "http://www.w3.org/2005/xpath-functions#apply", ARQConstants.fnSparql + "now");
    }

    @Test
    void everyAggregateOfJenaStaysAvailable() {
        try (var provider = JenaGraphProvider.createInMemory(SparqlRoutes.capabilities())) {
            for (String namespace : List.of(AFN, "http://jena.apache.org/ARQ/function/aggregate#")) {
                for (String name : List.of("stdev", "stdev_samp", "stdev_pop", "variance", "var_samp", "var_pop")) {
                    assertThat(select(provider,
                            "SELECT (STR(<" + namespace + name + ">(?s)) AS ?v) { VALUES ?s { 1 3 } }"))
                            .as(name).isNotNull();
                }
            }
            for (String aggregate : List.of(
                    "COUNT(*)", "COUNT(DISTINCT *)", "COUNT(?s)", "COUNT(DISTINCT ?s)", "SUM(?s)", "SUM(DISTINCT ?s)",
                    "MIN(?s)", "MIN(DISTINCT ?s)", "MAX(?s)", "MAX(DISTINCT ?s)", "AVG(?s)",
                    "AVG(DISTINCT ?s)", "SAMPLE(?s)", "SAMPLE(DISTINCT ?s)", "GROUP_CONCAT(?s)",
                    "GROUP_CONCAT(DISTINCT ?s; separator=',')", "MEDIAN(?s)", "MEDIAN(DISTINCT ?s)", "MODE(?s)",
                    "FOLD(?s)", "FOLD(DISTINCT ?s)", "FOLD(?s, ?s)", "FOLD(?s ORDER BY ?s)",
                    "FOLD(?s, ?s ORDER BY ?s)")) {
                assertThat(select(provider, "SELECT (STR(" + aggregate + ") AS ?v) { VALUES ?s { 1 3 3 } }"))
                        .as(aggregate).isNotNull();
                provider.update(SparqlUpdateCall.of("INSERT { <s> <p> ?v } WHERE { SELECT (STR(" + aggregate
                        + ") AS ?v) { VALUES ?s { 1 3 3 } } }"), Cancellation.NONE);
            }
        }
    }

    /** TDB2 brings its own query engine. */
    @Test
    void aStoreOnDiskUsesTheSameTable(@TempDir Path directory) {
        String print = "BIND (CALL(IRI(CONCAT('" + AFN + "', 'print')), 'x') AS ?p)";
        String strlen = "BIND (STR(CALL(IRI(CONCAT('" + AFN + "', 'strlen')), 'four')) AS ?v)";
        String join = "?v <" + APF + "concat> ('a' 'b')";
        try (var provider = JenaGraphProvider.openTdb2(directory, SparqlRoutes.capabilities())) {
            assertThat(select(provider, "SELECT ?v { " + print + strlen + " FILTER (!BOUND(?p)) }")).isEqualTo("4");
            assertThat(select(provider, "SELECT ?v { " + join + " }")).isEqualTo("ab");
            provider.update(SparqlUpdateCall.of("INSERT { <s> <p> ?v } WHERE { " + print + strlen
                    + " FILTER (!BOUND(?p)) }"), Cancellation.NONE);
            assertThat(provider.readGraph(new GraphReadSelection.EntireDataset(), Cancellation.NONE).quads())
                    .containsExactly(new RdfQuad(null, new RdfTerm.Iri(SparqlText.DEFAULT_BASE + "s"),
                            new RdfTerm.Iri(SparqlText.DEFAULT_BASE + "p"), RdfTerm.Literal.string("4")));
        }
    }

    @Test
    void theFunctionTableOfTheHostProcessStaysAsItIs() {
        assertThat(FunctionRegistry.get().getFunctionFactory(AFN + "print")).isNotNull();
        assertThat(FunctionRegistry.get()).isNotSameAs(listed);
        ARQ.getContext().set(ARQ.symCustomFunctionScriptAllowList, "f");
        try {
            Context context = SparqlFunctions.contextFor(DatasetGraphFactory.empty());
            assertThat(context.isDefined(ARQ.symCustomFunctionScriptAllowList)).isFalse();
            assertThat(ARQ.getContext().<String>get(ARQ.symCustomFunctionScriptAllowList)).isEqualTo("f");
        } finally {
            ARQ.getContext().unset(ARQ.symCustomFunctionScriptAllowList);
        }
    }

    /** The function without a name stands for the case that an empty list of allowed names would still allow. */
    @ParameterizedTest
    @ValueSource(strings = {"f", ""})
    void aScriptIsDeniedAlsoIfTheHostProcessAllowsIt(String name) {
        String property = System.getProperty(ARQ.systemPropertyScripting);
        System.setProperty(ARQ.systemPropertyScripting, "true");
        ARQ.getContext().set(ARQ.symCustomFunctionScriptAllowList, "f");
        try (var provider = JenaGraphProvider.createInMemory(SparqlRoutes.capabilities())) {
            Context context = SparqlFunctions.contextFor(DatasetGraphFactory.empty());
            assertThatThrownBy(() -> new ScriptFunction().build(
                    "http://jena.apache.org/ARQ/jsFunction#" + name, ExprList.emptyList, context))
                    .isInstanceOf(ScriptDenyException.class);
            for (String caller : List.of("CALL", "<" + AFN + "eval>")) {
                String call = caller + "(IRI(CONCAT('http://jena.apache.org/ARQ/js', 'Function#" + name + "')), 1)";
                assertThat(select(provider, "SELECT (" + call + " AS ?v) {}")).as(call).isNull();
                provider.update(SparqlUpdateCall.of("INSERT { <s> <p> ?v } WHERE { BIND (" + call + " AS ?v) }"),
                        Cancellation.NONE);
            }
            assertThat(provider.readGraph(new GraphReadSelection.EntireDataset(), Cancellation.NONE).quads()).isEmpty();
        } finally {
            ARQ.getContext().unset(ARQ.symCustomFunctionScriptAllowList);
            if (property == null) {
                System.clearProperty(ARQ.systemPropertyScripting);
            } else {
                System.setProperty(ARQ.systemPropertyScripting, property);
            }
        }
    }

    @Test
    void jenaKeepsItsIriProviderAndLosesTheWorkingDirectory() {
        JenaDefaultBase.hideWorkingDirectory();
        assertThat(SystemIRIx.getProvider()).isInstanceOf(IRIProvider3986.class);
        assertThat(IRIs.getBaseStr()).isEqualTo("file:///relative-iri.invalid/");
        assertThat(IRIs.resolve("x")).isEqualTo("file:///relative-iri.invalid/x");
        SystemIRIx.setProvider(SystemIRIx.getProvider());
        assertThat(IRIs.getBaseStr()).isEqualTo("file:///relative-iri.invalid/");
    }

    private interface Evaluation {
        String run();
    }

    /** The value of an evaluation, or what stopped it. */
    private static String value(Evaluation evaluation) {
        try {
            return evaluation.run();
        } catch (GraphProviderException refused) {
            return STOPPED + (refused.getCause() == null ? refused : refused.getCause());
        } catch (RuntimeException failed) {
            return STOPPED + failed;
        }
    }

    private static String kind(String value) {
        return value == null ? "no value" : value.startsWith(STOPPED) ? "stopped" : "a value";
    }

    private static String select(JenaGraphProvider provider, String query) {
        var result = (SparqlQueryResult.Select) provider.query(SparqlQueryCall.of(
                query, SparqlDatasetRestriction.scoped(Set.of(), Set.of())), Cancellation.NONE);
        Map<String, RdfTerm> row = result.rows().isEmpty() ? Map.of() : result.rows().getFirst();
        return row.get("v") instanceof RdfTerm.Literal literal ? literal.lexicalForm() : null;
    }

    private static List<String> keys(FunctionRegistry registry) {
        var keys = new ArrayList<String>();
        registry.keys().forEachRemaining(keys::add);
        keys.sort(null);
        return keys;
    }

    /** The classes of one package of Jena that {@code type} covers and that have an instance. */
    private static List<Class<?>> library(String directory, Class<?> type) throws Exception {
        Path jar = Path.of(ARQ.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var classes = new ArrayList<Class<?>>();
        try (var files = FileSystems.newFileSystem(jar);
                var entries = Files.newDirectoryStream(
                        files.getPath("/org/apache/jena/sparql/" + directory), "*.class")) {
            for (Path entry : entries) {
                String name = entry.getFileName().toString();
                Class<?> found = Class.forName("org.apache.jena.sparql." + directory.replace('/', '.') + "."
                        + name.substring(0, name.length() - ".class".length()));
                if (type.isAssignableFrom(found) && !Modifier.isAbstract(found.getModifiers()) && !name.contains("$")) {
                    classes.add(found);
                }
            }
        }
        return classes;
    }
}
