package ai.protomolt.proto.graph;

import org.apache.jena.irix.IRIProvider;
import org.apache.jena.irix.IRIs;
import org.apache.jena.irix.IRIx;
import org.apache.jena.irix.SystemIRIx;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryException;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.Syntax;
import org.apache.jena.sys.JenaSystem;
import org.apache.jena.update.UpdateFactory;
import org.apache.jena.update.UpdateRequest;

/**
 * Parses SPARQL so that its relative IRIs never show where this process runs.
 *
 * <p>Jena resolves a relative IRI against the working directory of the process, both in a text
 * without a base and in the places that no base of a text reaches: a {@code BASE <file:x>}, the
 * function form of {@code IRI}, and the IRIs inside a composite literal ({@code cdt:List},
 * {@code cdt:Map}). Loading this class therefore replaces that default by {@link #DEFAULT_BASE}
 * for the whole process. A base in the text or in the call works as before.
 */
final class SparqlText {

    /** Base of the relative IRIs that no {@code BASE} and no call gives a base. Never resolves to a host. */
    static final String DEFAULT_BASE = "http://relative-iri.invalid/";

    private static final String FILE_SCHEME = "file";

    static {
        JenaSystem.init();
        if (IRIs.getSystemBase().hasScheme(FILE_SCHEME)) {
            replaceDefaultBase();
        }
    }

    private SparqlText() {}

    /** Loads this class, for a caller that hands RDF terms to Jena before it parses any SPARQL. */
    static void hideWorkingDirectory() {}

    /** Parses a query, resolving its relative IRIs against {@code baseIri} unless it is null or empty. */
    static Query parseQuery(String text, String baseIri) {
        var query = new Query() {
            @Override
            public void setBaseURI(String declared) {
                super.setBaseURI(absoluteBase(declared));
            }
        };
        return QueryFactory.parse(query, text, callBase(baseIri), Syntax.syntaxARQ);
    }

    /** Parses an update, resolving its relative IRIs against {@code baseIri} unless it is null or empty. */
    static UpdateRequest parseUpdate(String text, String baseIri) {
        var update = new UpdateRequest() {
            @Override
            public void setBaseURI(String declared) {
                super.setBaseURI(absoluteBase(declared));
            }
        };
        UpdateFactory.parse(update, text, callBase(baseIri), Syntax.syntaxARQ);
        return update;
    }

    private static String callBase(String baseIri) {
        return baseIri == null || baseIri.isEmpty() ? null : absoluteBase(baseIri);
    }

    /**
     * Returns {@code base}, with an empty host if it is a {@code file:} IRI without one.
     *
     * @throws QueryException if it is a {@code file:} IRI relative to a directory
     */
    private static String absoluteBase(String base) {
        if (!FILE_SCHEME.equalsIgnoreCase(IRIs.scheme(base))) {
            return base;
        }
        String path = base.substring(FILE_SCHEME.length() + 1);
        if (!path.startsWith("/")) {
            throw new QueryException("base IRI <" + base + "> is a file: IRI without an absolute path");
        }
        return path.startsWith("//") ? base : FILE_SCHEME + "://" + path;
    }

    /**
     * Jena has no setter for its default base, but it reads the default again from its own text
     * whenever the IRI provider changes. The provider in use stays: it is put back at once.
     */
    private static void replaceDefaultBase() {
        String workingDirectory = IRIs.getBaseStr();
        IRIProvider provider = SystemIRIx.getProvider();
        SystemIRIx.setProvider(new IRIProvider() {
            @Override
            public IRIx create(String iri) {
                return provider.create(iri.equals(workingDirectory) ? DEFAULT_BASE : iri);
            }

            @Override
            public void check(String iri) {
                provider.check(iri);
            }

            @Override
            public void strictMode(String scheme, boolean strict) {
                provider.strictMode(scheme, strict);
            }

            @Override
            public boolean isStrictMode(String scheme) {
                return provider.isStrictMode(scheme);
            }
        });
        SystemIRIx.setProvider(provider);
        if (!DEFAULT_BASE.equals(IRIs.getBaseStr())) {
            throw new IllegalStateException("Jena kept the working directory as its default base IRI");
        }
    }
}
