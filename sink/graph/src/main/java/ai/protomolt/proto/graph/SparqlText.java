package ai.protomolt.proto.graph;

import org.apache.jena.irix.IRIException;
import org.apache.jena.irix.IRIs;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.Syntax;

/**
 * Parses a query for the client and for the server, so that both find the same IRIs in it.
 *
 * <p>Relative IRIs resolve as Jena does it, but against {@link #DEFAULT_BASE} where Jena takes the
 * working directory of the process. Parsing changes nothing else in the process. What runs a query
 * also needs {@link JenaDefaultBase}.
 */
final class SparqlText {

    /**
     * Stands for the working directory. It is a {@code file:} IRI like that one, because Jena
     * completes {@code file:/data} to {@code file:///data} only for such a base.
     */
    static final String DEFAULT_BASE = "file:///relative-iri.invalid/";

    private SparqlText() {}

    /** Parses a query, resolving its relative IRIs against {@code baseIri} unless it is null or empty. */
    static Query parseQuery(String text, String baseIri) {
        var query = new Query() {
            @Override
            public void setBaseURI(String declared) {
                super.setBaseURI(absolute(declared));
            }
        };
        String base = baseIri == null || baseIri.isEmpty() ? DEFAULT_BASE : absolute(baseIri);
        return QueryFactory.parse(query, text, base, Syntax.syntaxARQ);
    }

    private static String absolute(String base) {
        try {
            return IRIs.resolve(DEFAULT_BASE, base);
        } catch (IRIException notAnIri) {
            // Jena has its own answer to such a base, which does not depend on the process.
            return base;
        }
    }
}
