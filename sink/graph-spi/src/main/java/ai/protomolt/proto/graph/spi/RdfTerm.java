package ai.protomolt.proto.graph.spi;

import ai.protomolt.proto.formats.Rfc3986;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Objects;

/**
 * Provider-neutral W3C RDF 1.1 and RDF 1.2 term hierarchy.
 * Preserves IRIs, blank-node labels, simple/datatype/language/directional literals,
 * numeric value encodings, and recursive RDF 1.2 triple terms without passing through
 * text serialization formats.
 */
public sealed interface RdfTerm
        permits RdfTerm.Iri, RdfTerm.BlankNode, RdfTerm.Literal, RdfTerm.TripleTerm {

    /** Standard XSD string datatype IRI. */
    String XSD_STRING = "http://www.w3.org/2001/XMLSchema#string";
    /** Standard RDF 1.1 language-tagged string datatype IRI. */
    String RDF_LANG_STRING = "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString";
    /** Standard RDF 1.2 directional language-tagged string datatype IRI. */
    String RDF_DIR_LANG_STRING = "http://www.w3.org/1999/02/22-rdf-syntax-ns#dirLangString";
    /** Standard XSD integer datatype IRI. */
    String XSD_INTEGER = "http://www.w3.org/2001/XMLSchema#integer";
    /** Standard XSD double datatype IRI. */
    String XSD_DOUBLE = "http://www.w3.org/2001/XMLSchema#double";
    /** Standard XSD decimal datatype IRI. */
    String XSD_DECIMAL = "http://www.w3.org/2001/XMLSchema#decimal";

    /** Returns true when this term uses an RDF 1.2 feature (triple terms or base direction). */
    boolean requiresRdf12();

    /** Estimated serialized byte footprint used for pre-flight budget enforcement. */
    int estimatedBytes();

    /** Base text direction for RDF 1.2 directional language-tagged literals. */
    enum BaseDirection {
        LTR("ltr"),
        RTL("rtl");

        private final String wireToken;

        BaseDirection(String wireToken) {
            this.wireToken = wireToken;
        }

        /** Lowercase W3C direction token ({@code ltr} or {@code rtl}). */
        public String wireToken() {
            return wireToken;
        }

        /** Parses a direction token strictly without regex. */
        public static BaseDirection fromToken(String token) {
            Objects.requireNonNull(token, "direction token");
            return switch (token) {
                case "ltr", "LTR" -> LTR;
                case "rtl", "RTL" -> RTL;
                default -> throw new IllegalArgumentException("Unsupported RDF 1.2 base direction: " + token);
            };
        }
    }

    /** Optional exact value-form payload preserved by PB_RDF numeric terms. */
    sealed interface NumericValue
            permits NumericValue.IntegerValue, NumericValue.DoubleValue, NumericValue.DecimalValue {
        record IntegerValue(long value) implements NumericValue {}
        record DoubleValue(double value) implements NumericValue {}
        record DecimalValue(long unscaledValue, int scale) implements NumericValue {}
    }

    /** Absolute IRI reference. */
    record Iri(String iri) implements RdfTerm {
        public Iri {
            Objects.requireNonNull(iri, "iri");
            if (!Rfc3986.isUri(iri)) {
                throw new IllegalArgumentException("RDF IRI must be an absolute RFC 3986 URI: " + iri);
            }
        }

        @Override
        public boolean requiresRdf12() {
            return false;
        }

        @Override
        public int estimatedBytes() {
            return iri.getBytes(StandardCharsets.UTF_8).length + 4;
        }
    }

    /** Scoped blank-node identifier preserved across frames of one stream. */
    record BlankNode(String label) implements RdfTerm {
        public BlankNode {
            Objects.requireNonNull(label, "label");
            if (label.isBlank()) {
                throw new IllegalArgumentException("Blank-node label must not be blank");
            }
        }

        @Override
        public boolean requiresRdf12() {
            return false;
        }

        @Override
        public int estimatedBytes() {
            return label.getBytes(StandardCharsets.UTF_8).length + 4;
        }
    }

    /**
     * RDF literal supporting simple strings, explicit datatypes, BCP-47 language tags,
     * RDF 1.2 base direction, and PB_RDF numeric value forms.
     */
    record Literal(
            String lexicalForm,
            String datatypeIri,
            String languageTag,
            BaseDirection baseDirection,
            NumericValue numericValue) implements RdfTerm {

        public Literal {
            Objects.requireNonNull(lexicalForm, "lexicalForm");
            languageTag = (languageTag == null || languageTag.isEmpty())
                    ? null
                    : validateLangTag(languageTag);
            if (baseDirection != null && languageTag == null) {
                throw new IllegalArgumentException("RDF 1.2 base direction requires a non-empty language tag");
            }
            if (languageTag != null) {
                String expectedDatatype = baseDirection != null ? RDF_DIR_LANG_STRING : RDF_LANG_STRING;
                if (datatypeIri != null && !datatypeIri.isEmpty() && !expectedDatatype.equals(datatypeIri)) {
                    throw new IllegalArgumentException(
                            "Language-tagged literal datatype mismatch: " + datatypeIri);
                }
                datatypeIri = expectedDatatype;
            } else if (datatypeIri == null || datatypeIri.isEmpty()) {
                datatypeIri = XSD_STRING;
            } else if (!Rfc3986.isUri(datatypeIri)) {
                throw new IllegalArgumentException("Literal datatype must be an absolute URI: " + datatypeIri);
            }
            if (RDF_DIR_LANG_STRING.equals(datatypeIri) && baseDirection == null) {
                throw new IllegalArgumentException("rdf:dirLangString literal requires baseDirection");
            }
        }

        /** Creates a plain {@code xsd:string} literal. */
        public static Literal string(String lexicalForm) {
            return new Literal(lexicalForm, XSD_STRING, null, null, null);
        }

        /** Creates a typed literal with an explicit datatype IRI. */
        public static Literal typed(String lexicalForm, String datatypeIri) {
            return new Literal(lexicalForm, datatypeIri, null, null, null);
        }

        /** Creates an RDF 1.1 language-tagged literal without base direction. */
        public static Literal lang(String lexicalForm, String languageTag) {
            return new Literal(lexicalForm, RDF_LANG_STRING, languageTag, null, null);
        }

        /** Creates an RDF 1.2 directional language-tagged literal. */
        public static Literal dirLang(String lexicalForm, String languageTag, BaseDirection direction) {
            Objects.requireNonNull(direction, "direction");
            return new Literal(lexicalForm, RDF_DIR_LANG_STRING, languageTag, direction, null);
        }

        /** Creates an integer literal backed by PB_RDF {@code valInteger}. */
        public static Literal ofInteger(long value) {
            return new Literal(Long.toString(value), XSD_INTEGER, null, null, new NumericValue.IntegerValue(value));
        }

        /** Creates a double literal backed by PB_RDF {@code valDouble}. */
        public static Literal ofDouble(double value) {
            return new Literal(Double.toString(value), XSD_DOUBLE, null, null, new NumericValue.DoubleValue(value));
        }

        /** Creates a decimal literal backed by PB_RDF {@code valDecimal}. */
        public static Literal ofDecimal(long unscaledValue, int scale) {
            java.math.BigDecimal decimal = java.math.BigDecimal.valueOf(unscaledValue, scale);
            return new Literal(
                    decimal.toPlainString(),
                    XSD_DECIMAL,
                    null,
                    null,
                    new NumericValue.DecimalValue(unscaledValue, scale));
        }

        @Override
        public boolean requiresRdf12() {
            return baseDirection != null || RDF_DIR_LANG_STRING.equals(datatypeIri);
        }

        @Override
        public int estimatedBytes() {
            return lexicalForm.getBytes(StandardCharsets.UTF_8).length
                    + datatypeIri.getBytes(StandardCharsets.UTF_8).length
                    + (languageTag != null ? languageTag.length() : 0) + 12;
        }

        private static String validateLangTag(String tag) {
            if (tag.isBlank()) {
                throw new IllegalArgumentException("Language tag must not be blank");
            }
            int subtagLen = 0;
            for (int i = 0; i < tag.length(); i++) {
                char c = tag.charAt(i);
                if (c == '-') {
                    if (subtagLen == 0 || i == tag.length() - 1) {
                        throw new IllegalArgumentException("Malformed language tag: " + tag);
                    }
                    subtagLen = 0;
                } else if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
                    subtagLen++;
                } else {
                    throw new IllegalArgumentException("Invalid character in language tag: " + tag);
                }
            }
            return tag.toLowerCase(Locale.ROOT);
        }
    }

    /** RDF 1.2 triple term {@code <<( s p o )>>}. */
    record TripleTerm(RdfTerm subject, RdfTerm predicate, RdfTerm object) implements RdfTerm {
        public TripleTerm {
            Objects.requireNonNull(subject, "subject");
            Objects.requireNonNull(predicate, "predicate");
            Objects.requireNonNull(object, "object");
            if (!(subject instanceof Iri || subject instanceof BlankNode)) {
                throw new IllegalArgumentException("TripleTerm subject must be an IRI or blank node");
            }
            if (!(predicate instanceof Iri)) {
                throw new IllegalArgumentException("TripleTerm predicate must be an IRI");
            }
        }

        @Override
        public boolean requiresRdf12() {
            return true;
        }

        @Override
        public int estimatedBytes() {
            return subject.estimatedBytes() + predicate.estimatedBytes() + object.estimatedBytes() + 6;
        }
    }
}
