package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphProviderException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.jena.graph.Node;
import org.apache.jena.query.ARQ;
import org.apache.jena.query.QueryBuildException;
import org.apache.jena.sparql.ARQConstants;
import org.apache.jena.sparql.algebra.optimize.Optimize;
import org.apache.jena.sparql.algebra.optimize.RewriteFactory;
import org.apache.jena.sparql.core.DatasetGraph;
import org.apache.jena.sparql.engine.binding.Binding;
import org.apache.jena.sparql.expr.E_Call;
import org.apache.jena.sparql.expr.E_Function;
import org.apache.jena.sparql.expr.Expr;
import org.apache.jena.sparql.expr.ExprFunctionN;
import org.apache.jena.sparql.expr.ExprList;
import org.apache.jena.sparql.expr.NodeValue;
import org.apache.jena.sparql.expr.aggregate.AggCustom;
import org.apache.jena.sparql.expr.aggregate.AggregateRegistry;
import org.apache.jena.sparql.expr.aggregate.Aggregator;
import org.apache.jena.sparql.function.Function;
import org.apache.jena.sparql.function.FunctionBase;
import org.apache.jena.sparql.function.FunctionEnv;
import org.apache.jena.sparql.function.FunctionFactory;
import org.apache.jena.sparql.function.FunctionRegistry;
import org.apache.jena.sparql.function.library.SystemVar;
import org.apache.jena.sparql.function.library.sprintf;
import org.apache.jena.sparql.function.scripting.ScriptFunction;
import org.apache.jena.sparql.pfunction.PropertyFunctionFactory;
import org.apache.jena.sparql.pfunction.PropertyFunctionRegistry;
import org.apache.jena.sparql.util.Context;
import org.apache.jena.sparql.util.MappedLoader;
import org.apache.jena.sparql.util.NodeFactoryExtra;
import org.apache.jena.sparql.vocabulary.ListPFunction;
import org.apache.jena.vocabulary.RDFS;
import org.apache.jena.vocabulary.XSD;

/**
 * The functions that a query or an update may call by IRI: those that compute their result from
 * their arguments and the dataset. SPARQL's own functions are keywords and are not listed here.
 *
 * <p>Jena also has functions that write to the standard output of the process, hold its thread or
 * read its time zone, and it runs any class on the class path that a {@code java:} IRI names. A
 * function that is not listed here does not exist for a query, even if the query computes its
 * name. A text that names such a function is refused before it runs.
 *
 * <p>That holds where Jena evaluates with the settings of the query. Where it does not, it uses its
 * own functions, so a text is refused if it does more there than call a listed function by its name.
 * {@link SparqlDatasetAuthorizer} knows these places.
 */
final class SparqlFunctions {
    private static final String CDT = "http://w3id.org/awslabs/neptune/SPARQL-CDTs/";
    private static final String LEVIATHAN = "http://www.dotnetrdf.org/leviathan#";
    /** Start of the namespaces of Jena before Jena 3. */
    private static final String OLD_JENA = "http://jena.hpl.hp.com/ARQ/";
    /** The namespace of {@code afn:}, then its name before Jena 3. */
    private static final List<String> AFN =
            List.of("http://jena.apache.org/ARQ/function#", OLD_JENA + "function#");
    /** The namespace of {@code apf:}, then its name before Jena 3. */
    private static final List<String> APF =
            List.of("http://jena.apache.org/ARQ/property#", OLD_JENA + "property#");

    private static final ListedFunctions FUNCTIONS = new ListedFunctions();
    private static final ListedPropertyFunctions PROPERTY_FUNCTIONS = new ListedPropertyFunctions();
    private static final Set<String> AGGREGATES = new HashSet<>();
    /** Functions whose first argument is the name of the function they call, as in {@code CALL}. */
    private static final Set<String> CALLERS = new HashSet<>();

    static {
        FUNCTIONS.allow(XSD.NS,
                "decimal", "integer", "long", "int", "short", "byte", "nonPositiveInteger", "negativeInteger",
                "nonNegativeInteger", "positiveInteger", "unsignedLong", "unsignedInt", "unsignedShort", "double",
                "float", "boolean", "duration", "dayTimeDuration", "yearMonthDuration", "string", "anyURI",
                "dateTime", "date", "time", "gYear", "gYearMonth", "gMonth", "gMonthDay", "gDay");
        FUNCTIONS.allow(ARQConstants.fnPrefix,
                "abs", "ceiling", "floor", "round", "round-half-to-even", "format-number",
                "numeric-mod", "numeric-integer-divide", "boolean", "not", "error", "apply",
                "concat", "substring", "string-length", "normalize-space", "normalize-unicode", "upper-case",
                "lower-case", "contains", "starts-with", "ends-with", "substring-before", "substring-after",
                "matches", "replace", "encode-for-uri", "collation-key",
                "dateTime", "year-from-dateTime", "month-from-dateTime", "day-from-dateTime", "hours-from-dateTime",
                "minutes-from-dateTime", "seconds-from-dateTime", "timezone-from-dateTime",
                "year-from-date", "month-from-date", "day-from-date", "timezone-from-date",
                "hours-from-time", "minutes-from-time", "seconds-from-time", "timezone-from-time",
                "years-from-duration", "months-from-duration", "days-from-duration", "hours-from-duration",
                "minutes-from-duration", "seconds-from-duration",
                "adjust-dateTime-to-timezone", "adjust-date-to-timezone", "adjust-time-to-timezone",
                "implicit-timezone",
                // Other spellings that Jena keeps
                "years-from-dateTime", "months-from-dateTime", "days-from-dateTime",
                "years-from-date", "months-from-date", "days-from-date");
        FUNCTIONS.allow(ARQConstants.mathPrefix,
                "pi", "exp", "exp10", "log", "log10", "pow", "sqrt",
                "sin", "cos", "tan", "asin", "acos", "atan", "atan2");
        // The functions and operators of SPARQL by IRI
        FUNCTIONS.allow(ARQConstants.fnSparql,
                "plus", "add", "subtract", "minus", "multiply", "divide", "unary-minus", "unary-plus",
                "equals", "not-equals", "greater-than", "greater-than-or-equals", "less-than", "less-than-or-equal",
                "and", "or", "not", "sameTerm", "sameValue",
                "abs", "ceil", "floor", "round", "rand",
                "str", "strlen", "substr", "ucase", "lcase", "strstarts", "strends", "contains", "strbefore",
                "strafter", "concat", "regex", "replace", "encode", "encode-for-uri", "langMatches",
                "iri", "uri", "bnode", "strdt", "strlang", "strlangdir", "uuid", "struuid",
                "isIRI", "isURI", "isBlank", "isLiteral", "isNumeric", "datatype", "lang", "langdir", "haslang",
                "haslangdir",
                "triple", "subject", "predicate", "object", "isTriple",
                "year", "month", "day", "hours", "minutes", "seconds", "timezone", "tz",
                "md5", "sha1", "sha224", "sha256", "sha384", "sha512");
        // "version" is that of Jena, which the capabilities of a provider state too.
        FUNCTIONS.allow(AFN,
                "bnode", "date", "e", "eval", "evenInteger", "langeq", "localname", "max", "min", "namespace",
                "now", "pi", "sha1sum", "sqrt", "strjoin", "strlen", "struuid", "substr", "substring",
                "timezone", "uuid", "version");
        for (String namespace : AFN) {
            FUNCTIONS.replace(namespace + "sprintf", iri -> new SprintfWithDatesAsText());
            CALLERS.add(namespace + "eval");
        }
        FUNCTIONS.replace(ARQConstants.fnSparql + "now", iri -> new Now());
        FUNCTIONS.allow(ARQConstants.ARQFunctionLibraryURI, "adjust-to-timezone", "collation");
        CALLERS.add(ARQConstants.fnPrefix + "apply");
        FUNCTIONS.allow(CDT,
                "List", "Map", "concat", "contains", "containsKey", "containsTerm", "get", "head", "keys", "merge",
                "put", "remove", "reverse", "size", "subseq", "tail");
        FUNCTIONS.allow(LEVIATHAN,
                "cartesian", "cos", "cos1", "cosec", "cosec1", "cot", "cot1", "cube", "degreesToRadians", "e",
                "factorial", "ln", "log", "md5hash", "pow", "pythagoras", "radiansToDegrees", "reciprocal", "rnd",
                "root", "sec", "sec1", "sha256hash", "sin", "sin1", "sq", "sqrt", "tan", "tan1", "ten");

        PROPERTY_FUNCTIONS.allow(APF,
                "alt", "assign", "bag", "blankNode", "bnode", "concat", "container", "seq", "splitIRI",
                "splitURI", "str", "strSplit");
        PROPERTY_FUNCTIONS.allow(ListPFunction.NS, "member", "index", "length");
        PROPERTY_FUNCTIONS.allow(RDFS.getURI(), "member");

        for (String namespace : Set.of(ARQConstants.ARQFunctionLibraryURI, ARQConstants.ARQAggregateLibraryURI)) {
            for (String name : Set.of("stdev", "stdev_samp", "stdev_pop", "variance", "var_samp", "var_pop")) {
                AGGREGATES.add(namespace + name);
            }
        }
    }

    private SparqlFunctions() {}

    /**
     * The settings that run one query or update over {@code dataset}: Jena's own, with these
     * functions, with a {@code NOW()} in UTC instead of the time zone of the process, and with
     * {@link SparqlOptimizer} and {@link SparqlExecutor}, unless the program that runs the provider
     * has set its own.
     */
    static Context contextFor(DatasetGraph dataset) {
        Context context = Context.setupContextForDataset(ARQ.getContext(), dataset);
        FunctionRegistry.set(context, FUNCTIONS);
        PropertyFunctionRegistry.set(context, PROPERTY_FUNCTIONS);
        // Script functions are not looked up in the registry. An empty text would allow the empty name.
        context.unset(ARQ.symCustomFunctionScriptAllowList);
        if (context.isUndef(ARQConstants.sysOptimizerFactory)
                && Optimize.getFactory() == Optimize.stdOptimizationFactory) {
            RewriteFactory optimizer = SparqlOptimizer::new;
            context.set(ARQConstants.sysOptimizerFactory, optimizer);
        }
        SparqlExecutor.use(context);
        context.set(ARQConstants.sysCurrentTime, NodeFactoryExtra.nowUTC());
        return context;
    }

    /**
     * Refuses {@code call} if it names a function that Jena has and that is not listed here. An
     * unknown name stays what it is in SPARQL, an error while the expression is evaluated. So is
     * a name that the query computes: the function table of {@link #contextFor} does not have it.
     */
    static void requireListed(ExprFunctionN call) {
        if (call instanceof E_Function function) {
            requireListed(function.getFunctionIRI());
        }
        boolean caller = isCaller(call);
        // The first argument of a caller is a name. If that names a caller too, so is the next one.
        for (Expr name : call.getArgs()) {
            if (!caller || !name.isConstant() || !name.getConstant().isIRI()) {
                return;
            }
            String iri = name.getConstant().asNode().getURI();
            requireListed(iri);
            caller = CALLERS.contains(iri);
        }
    }

    /**
     * Refuses {@code call} where Jena evaluates it without the settings of {@link #contextFor}, so
     * with its own function table and in the time zone of the process. Only a function that is the
     * same in both tables may be called there, and only if the text has its name.
     */
    static void requireListedWithoutSettings(ExprFunctionN call) {
        if (call instanceof E_Function function) {
            requireSameInBothTables(function.getFunctionIRI());
        }
        boolean caller = isCaller(call);
        for (Expr name : call.getArgs()) {
            if (!caller) {
                return;
            }
            if (!name.isConstant() || !name.getConstant().isIRI()) {
                throw refusedInFold("it calls a function whose name the query computes");
            }
            String iri = name.getConstant().asNode().getURI();
            requireSameInBothTables(iri);
            caller = CALLERS.contains(iri);
        }
    }

    private static void requireSameInBothTables(String function) {
        requireListed(function);
        if (FUNCTIONS.replaced.contains(function)) {
            throw refusedInFold("it calls <" + function + ">");
        }
    }

    static GraphProviderException refusedInFold(String reason) {
        return GraphProviderException.permissionDenied("SPARQL FOLD with this ORDER BY is refused: " + reason
                + ", and Jena sorts the values of FOLD with its own functions");
    }

    private static boolean isCaller(ExprFunctionN call) {
        return call instanceof E_Call || CALLERS.contains(call.getFunctionIRI());
    }

    /**
     * Refuses {@code predicate} where Jena evaluates it without the settings of {@link #contextFor},
     * if it names a class or a property function that is not listed here. Elsewhere it is data.
     */
    static void requireListedWithoutSettings(Node predicate) {
        String iri = predicate.getURI();
        if (!PROPERTY_FUNCTIONS.manages(iri)
                && (namesAClass(iri) || PropertyFunctionRegistry.get().isRegistered(iri))) {
            throw refused("property function", iri);
        }
    }

    /** Refuses {@code aggregator} if it is an aggregate of the host process, not one of Jena's own. */
    static void requireListed(Aggregator aggregator) {
        if (aggregator instanceof AggCustom custom
                && !AGGREGATES.contains(custom.getIRI())
                && AggregateRegistry.isRegistered(custom.getIRI())) {
            throw refused("aggregate", custom.getIRI());
        }
    }

    private static void requireListed(String function) {
        if (!FUNCTIONS.isRegistered(function)
                && (namesAClass(function)
                        || ScriptFunction.isScriptFunction(function)
                        || FunctionRegistry.get().isRegistered(function))) {
            throw refused("function", function);
        }
    }

    /** Whether Jena makes the name of a class of {@code iri}. Asking Jena would log an older name. */
    private static boolean namesAClass(String iri) {
        return iri.startsWith(OLD_JENA) || MappedLoader.mapDynamicURI(iri) != null;
    }

    private static GraphProviderException refused(String kind, String iri) {
        return GraphProviderException.permissionDenied("SPARQL " + kind + " <" + iri
                + "> is refused: it is not one of those that only compute from their arguments and the dataset");
    }

    /** Finds the listed functions only. Jena's own table loads a class for a name it does not have. */
    private static final class ListedFunctions extends FunctionRegistry {
        /** The names under which Jena's own table has another function. */
        private final Set<String> replaced = new HashSet<>();

        private void replace(String iri, FunctionFactory factory) {
            put(iri, factory);
            replaced.add(iri);
        }

        private void allow(String namespace, String... names) {
            allow(List.of(namespace), names);
        }

        /** Looks up the first namespace only: Jena logs a warning for each name in an older one. */
        private void allow(List<String> namespaces, String... names) {
            for (String name : names) {
                String iri = namespaces.getFirst() + name;
                FunctionFactory factory =
                        Objects.requireNonNull(FunctionRegistry.get().getFunctionFactory(iri), iri);
                namespaces.forEach(namespace -> put(namespace + name, factory));
            }
        }

        @Override
        public FunctionFactory getFunctionFactory(String iri) {
            return isRegistered(iri) ? super.getFunctionFactory(iri) : null;
        }
    }

    /**
     * {@code sparql:now} as {@code NOW()}. Jena reads the clock for it, in the time zone of the process.
     *
     * <p>Not a {@link FunctionBase} like {@code afn:now}: {@code fn:apply} calls one of those without
     * the {@link FunctionEnv}, which has the time.
     */
    private static final class Now implements Function {
        @Override
        public void build(String iri, ExprList args, Context context) {
            if (!args.isEmpty()) {
                throw new QueryBuildException("Function <" + iri + "> takes no arguments");
            }
        }

        @Override
        public NodeValue exec(Binding binding, ExprList args, String iri, FunctionEnv env) {
            return SystemVar.get(ARQConstants.sysCurrentTime, env);
        }
    }

    /** {@code afn:sprintf} that takes a date as its text. Jena formats it in the time zone of the process. */
    private static final class SprintfWithDatesAsText extends FunctionBase {
        private final sprintf jena = new sprintf();

        @Override
        public void checkBuild(String iri, ExprList args) {
            jena.checkBuild(iri, args);
        }

        @Override
        public NodeValue exec(List<NodeValue> args) {
            var values = new ArrayList<>(args);
            for (int i = 1; i < values.size(); i++) {
                if (values.get(i).hasDateTime()) {
                    values.set(i, NodeValue.makeString(values.get(i).asString()));
                }
            }
            return jena.exec(values);
        }
    }

    /** Finds the listed property functions only. Any other predicate is data, also a {@code java:} IRI. */
    private static final class ListedPropertyFunctions extends PropertyFunctionRegistry {
        private final Map<String, PropertyFunctionFactory> listed = new HashMap<>();

        private void allow(String namespace, String... names) {
            allow(List.of(namespace), names);
        }

        /** Looks up the first namespace only: Jena logs a warning for each name in an older one. */
        private void allow(List<String> namespaces, String... names) {
            PropertyFunctionRegistry standard = PropertyFunctionRegistry.get();
            for (String name : names) {
                String iri = namespaces.getFirst() + name;
                PropertyFunctionFactory factory = Objects.requireNonNull(standard.get(iri), iri);
                namespaces.forEach(namespace -> listed.put(namespace + name, factory));
                if (standard.isRegistered(iri)) {
                    put(iri, factory);
                }
            }
        }

        @Override
        public boolean manages(String iri) {
            return listed.containsKey(iri);
        }

        @Override
        public PropertyFunctionFactory get(String iri) {
            return listed.get(iri);
        }
    }
}
