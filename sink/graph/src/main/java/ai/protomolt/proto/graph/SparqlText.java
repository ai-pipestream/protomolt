package ai.protomolt.proto.graph;

import org.apache.jena.irix.IRIException;
import org.apache.jena.irix.IRIx;
import org.apache.jena.query.Query;
import org.apache.jena.query.QueryFactory;
import org.apache.jena.query.Syntax;

/**
 * Parses a query for the client and for the server, so that both find the same IRIs in it.
 *
 * <p>Relative IRIs resolve as Jena does it, but where Jena takes its own default base, the caller
 * says which one: the server the base that its updates have, see {@link JenaDefaultBase}, and the
 * client {@link #DEFAULT_BASE}, which our server has. Parsing changes nothing else in the process.
 */
final class SparqlText {

    /**
     * Stands for the working directory. It is a {@code file:} IRI like that one, because Jena
     * completes {@code file:/data} to {@code file:///data} only for such a base.
     */
    static final String DEFAULT_BASE = "file:///relative-iri.invalid/";

    private SparqlText() {}

    /**
     * Parses a query, resolving its relative IRIs against {@code baseIri}, or against
     * {@code defaultBase} if that is null or empty. A relative base resolves against {@code defaultBase}.
     */
    static Query parseQuery(String text, String baseIri, String defaultBase) {
        IRIx jenasOwn = IRIx.create(defaultBase);
        var query = new Query() {
            @Override
            public void setBaseURI(String declared) {
                super.setBaseURI(declared);
                if (declared != null) {
                    setBase(jenasOwn.resolve(declared));
                }
            }
        };
        String base = baseIri == null || baseIri.isEmpty() ? defaultBase : baseIri;
        try {
            query.setBase(jenasOwn.resolve(base));
        } catch (IRIException notAnIri) {
            // Jena has its own answer to such a base, which does not depend on the process.
        }
        return QueryFactory.parse(query, text, base, Syntax.syntaxARQ);
    }
}
