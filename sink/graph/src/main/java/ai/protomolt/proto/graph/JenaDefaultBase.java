package ai.protomolt.proto.graph;

import org.apache.jena.irix.IRIProvider;
import org.apache.jena.irix.IRIs;
import org.apache.jena.irix.IRIx;
import org.apache.jena.irix.SystemIRIx;
import org.apache.jena.sys.JenaSystem;

/**
 * Hides the working directory of a process that runs SPARQL.
 *
 * <p>Jena resolves a relative IRI against the working directory in the places that no base of a
 * text reaches: the function form of {@code IRI}, and the IRIs inside a composite literal
 * ({@code cdt:List}, {@code cdt:Map}). Loading this class therefore replaces that default by
 * {@link SparqlText#DEFAULT_BASE} for the whole process.
 */
final class JenaDefaultBase {

    static {
        JenaSystem.init();
        if (IRIs.getSystemBase().hasScheme("file")) {
            replaceDefaultBase();
        }
    }

    private JenaDefaultBase() {}

    /** Loads this class. */
    static void hideWorkingDirectory() {}

    /**
     * Jena has no setter for its default base, but it reads the default again from its own text
     * whenever the IRI provider changes. The provider in use stays: it is put back at once.
     */
    private static void replaceDefaultBase() {
        String workingDirectory = IRIs.getBaseStr();
        IRIProvider provider = SystemIRIx.getProvider();
        var withoutWorkingDirectory = new IRIProvider() {
            @Override
            public IRIx create(String iri) {
                return provider.create(iri.equals(workingDirectory) ? SparqlText.DEFAULT_BASE : iri);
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
        };
        try {
            SystemIRIx.setProvider(withoutWorkingDirectory);
        } finally {
            SystemIRIx.setProvider(provider);
        }
        if (!SparqlText.DEFAULT_BASE.equals(IRIs.getBaseStr())) {
            throw new IllegalStateException("Jena did not take " + SparqlText.DEFAULT_BASE + " as its default base IRI");
        }
    }
}
