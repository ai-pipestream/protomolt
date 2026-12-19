package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.GraphTargetSpec;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfPatchOperation;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RdfTerm;
import ai.protomolt.proto.graph.spi.RdfTerm.BaseDirection;
import ai.protomolt.proto.graph.spi.RdfTerm.NumericValue;
import ai.protomolt.proto.graph.spi.jena.v1.GraphTarget;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.Patch_Data_Add;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.Patch_Data_Del;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.Patch_Header;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.Patch_Prefix_Add;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.Patch_Prefix_Del;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_BNode;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Decimal;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_IRI;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Literal;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Patch_Row;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_PrefixName;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Quad;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Term;
import ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_Triple;
import java.math.BigDecimal;
import java.util.Map;
import java.util.Objects;
import org.apache.jena.datatypes.TypeMapper;
import org.apache.jena.graph.Node;
import org.apache.jena.graph.NodeFactory;
import org.apache.jena.graph.TextDirection;
import org.apache.jena.graph.Triple;
import org.apache.jena.sparql.core.Quad;

/**
 * Lossless binary RDF 1.1 and 1.2 conversion between {@link RdfTerm}, Apache Jena {@link Node},
 * and {@code PB_RDF} wire messages without passing through Turtle or JSON representations.
 */
public final class PbRdfCodec {
    private static final String LANGDIR_SEPARATOR = "--";

    private PbRdfCodec() {}

    /** Converts a provider-neutral {@link RdfTerm} into an Apache Jena {@link Node}. */
    public static Node toJenaNode(RdfTerm term) {
        Objects.requireNonNull(term, "term");
        return switch (term) {
            case RdfTerm.Iri iri -> NodeFactory.createURI(iri.iri());
            case RdfTerm.BlankNode bnode -> NodeFactory.createBlankNode(bnode.label());
            case RdfTerm.Literal lit -> literalToJenaNode(lit);
            case RdfTerm.TripleTerm tt -> NodeFactory.createTripleTerm(
                    Triple.create(toJenaNode(tt.subject()), toJenaNode(tt.predicate()), toJenaNode(tt.object())));
        };
    }

    private static Node literalToJenaNode(RdfTerm.Literal lit) {
        if (lit.baseDirection() != null) {
            TextDirection dir = lit.baseDirection() == BaseDirection.RTL
                    ? TextDirection.RTL
                    : TextDirection.LTR;
            return NodeFactory.createLiteralDirLang(lit.lexicalForm(), lit.languageTag(), dir);
        }
        if (lit.languageTag() != null) {
            return NodeFactory.createLiteralLang(lit.lexicalForm(), lit.languageTag());
        }
        if (RdfTerm.XSD_STRING.equals(lit.datatypeIri())) {
            return NodeFactory.createLiteralString(lit.lexicalForm());
        }
        return NodeFactory.createLiteralDT(
                lit.lexicalForm(), TypeMapper.getInstance().getSafeTypeByName(lit.datatypeIri()));
    }

    /** Converts an Apache Jena {@link Node} into a provider-neutral {@link RdfTerm}. */
    public static RdfTerm fromJenaNode(Node node) {
        Objects.requireNonNull(node, "node");
        if (node.isURI()) {
            return new RdfTerm.Iri(node.getURI());
        }
        if (node.isBlank()) {
            return new RdfTerm.BlankNode(node.getBlankNodeLabel());
        }
        if (node.isTripleTerm()) {
            Triple inner = node.getTriple();
            return new RdfTerm.TripleTerm(
                    fromJenaNode(inner.getSubject()),
                    fromJenaNode(inner.getPredicate()),
                    fromJenaNode(inner.getObject()));
        }
        if (node.isLiteral()) {
            return literalFromJenaNode(node);
        }
        throw GraphProviderException.invalidArgument("Unsupported Jena RDF node kind: " + node, null);
    }

    private static RdfTerm.Literal literalFromJenaNode(Node node) {
        String lex = node.getLiteralLexicalForm();
        TextDirection dir = node.getLiteralBaseDirection();
        String lang = node.getLiteralLanguage();
        if (dir != null) {
            BaseDirection mapped = dir == TextDirection.RTL ? BaseDirection.RTL : BaseDirection.LTR;
            return RdfTerm.Literal.dirLang(lex, lang, mapped);
        }
        if (lang != null && !lang.isEmpty()) {
            return RdfTerm.Literal.lang(lex, lang);
        }
        String dt = node.getLiteralDatatypeURI();
        if (dt == null || RdfTerm.XSD_STRING.equals(dt)) {
            return RdfTerm.Literal.string(lex);
        }
        NumericValue numeric = extractNumericValue(lex, dt);
        return new RdfTerm.Literal(lex, dt, null, null, numeric);
    }

    private static NumericValue extractNumericValue(String lex, String datatypeIri) {
        try {
            if (RdfTerm.XSD_INTEGER.equals(datatypeIri)) {
                return new NumericValue.IntegerValue(Long.parseLong(lex));
            }
            if (RdfTerm.XSD_DOUBLE.equals(datatypeIri)) {
                return new NumericValue.DoubleValue(Double.parseDouble(lex));
            }
            if (RdfTerm.XSD_DECIMAL.equals(datatypeIri)) {
                BigDecimal bd = new BigDecimal(lex);
                return new NumericValue.DecimalValue(bd.unscaledValue().longValueExact(), bd.scale());
            }
        } catch (NumberFormatException | ArithmeticException ignored) {
            // Large or non-canonical lexical forms stay lossless as typed lexical literals.
        }
        return null;
    }

    /** Converts a provider-neutral {@link RdfTriple} to a Jena {@link Triple}. */
    public static Triple toJenaTriple(RdfTriple triple) {
        return Triple.create(
                toJenaNode(triple.subject()),
                toJenaNode(triple.predicate()),
                toJenaNode(triple.object()));
    }

    /** Converts a Jena {@link Triple} to a provider-neutral {@link RdfTriple}. */
    public static RdfTriple fromJenaTriple(Triple triple) {
        return new RdfTriple(
                fromJenaNode(triple.getSubject()),
                fromJenaNode(triple.getPredicate()),
                fromJenaNode(triple.getObject()));
    }

    /** Converts a provider-neutral {@link RdfQuad} to a Jena {@link Quad}. */
    public static Quad toJenaQuad(RdfQuad quad) {
        Node g = quad.graph() == null ? Quad.defaultGraphIRI : toJenaNode(quad.graph());
        return Quad.create(g, toJenaNode(quad.subject()), toJenaNode(quad.predicate()), toJenaNode(quad.object()));
    }

    /** Converts a Jena {@link Quad} to a provider-neutral {@link RdfQuad}. */
    public static RdfQuad fromJenaQuad(Quad quad) {
        Node gNode = quad.getGraph();
        RdfTerm g = (gNode == null || Quad.isDefaultGraph(gNode)) ? null : fromJenaNode(gNode);
        return new RdfQuad(
                g,
                fromJenaNode(quad.getSubject()),
                fromJenaNode(quad.getPredicate()),
                fromJenaNode(quad.getObject()));
    }

    /** Encodes an {@link RdfTerm} into a wire {@link RDF_Term}. */
    public static RDF_Term toPbTerm(RdfTerm term) {
        if (term == null) {
            return RDF_Term.newBuilder()
                    .setAny(ai.protomolt.proto.graph.spi.jena.wire.PbRdf.RDF_ANY.getDefaultInstance())
                    .build();
        }
        return switch (term) {
            case RdfTerm.Iri iri -> RDF_Term.newBuilder()
                    .setIri(RDF_IRI.newBuilder().setIri(iri.iri()))
                    .build();
            case RdfTerm.BlankNode bnode -> RDF_Term.newBuilder()
                    .setBnode(RDF_BNode.newBuilder().setLabel(bnode.label()))
                    .build();
            case RdfTerm.Literal lit -> literalToPbTerm(lit);
            case RdfTerm.TripleTerm tt -> RDF_Term.newBuilder()
                    .setTripleTerm(RDF_Triple.newBuilder()
                            .setS(toPbTerm(tt.subject()))
                            .setP(toPbTerm(tt.predicate()))
                            .setO(toPbTerm(tt.object())))
                    .build();
        };
    }

    private static RDF_Term literalToPbTerm(RdfTerm.Literal lit) {
        if (lit.numericValue() != null) {
            return switch (lit.numericValue()) {
                case NumericValue.IntegerValue iv -> RDF_Term.newBuilder().setValInteger(iv.value()).build();
                case NumericValue.DoubleValue dv -> RDF_Term.newBuilder().setValDouble(dv.value()).build();
                case NumericValue.DecimalValue dec -> RDF_Term.newBuilder()
                        .setValDecimal(RDF_Decimal.newBuilder()
                                .setValue(dec.unscaledValue())
                                .setScale(dec.scale()))
                        .build();
            };
        }
        RDF_Literal.Builder builder = RDF_Literal.newBuilder().setLex(lit.lexicalForm());
        if (lit.baseDirection() != null) {
            builder.setLangdir(lit.languageTag() + LANGDIR_SEPARATOR + lit.baseDirection().wireToken());
        } else if (lit.languageTag() != null) {
            builder.setLangtag(lit.languageTag());
        } else if (RdfTerm.XSD_STRING.equals(lit.datatypeIri())) {
            builder.setSimple(true);
        } else {
            builder.setDatatype(lit.datatypeIri());
        }
        return RDF_Term.newBuilder().setLiteral(builder).build();
    }

    /** Decodes a wire {@link RDF_Term} into an {@link RdfTerm} (or {@code null} for {@code ANY}/{@code UNDEF}). */
    public static RdfTerm fromPbTerm(RDF_Term term, Map<String, String> prefixes) {
        if (term == null) {
            return null;
        }
        return switch (term.getTermCase()) {
            case IRI -> new RdfTerm.Iri(term.getIri().getIri());
            case BNODE -> new RdfTerm.BlankNode(term.getBnode().getLabel());
            case PREFIXNAME -> resolvePrefixName(term.getPrefixName(), prefixes);
            case LITERAL -> literalFromPb(term.getLiteral(), prefixes);
            case TRIPLETERM -> {
                RDF_Triple inner = term.getTripleTerm();
                yield new RdfTerm.TripleTerm(
                        requireConcrete(fromPbTerm(inner.getS(), prefixes), "tripleTerm.S"),
                        requireConcrete(fromPbTerm(inner.getP(), prefixes), "tripleTerm.P"),
                        requireConcrete(fromPbTerm(inner.getO(), prefixes), "tripleTerm.O"));
            }
            case VALINTEGER -> RdfTerm.Literal.ofInteger(term.getValInteger());
            case VALDOUBLE -> RdfTerm.Literal.ofDouble(term.getValDouble());
            case VALDECIMAL -> RdfTerm.Literal.ofDecimal(
                    term.getValDecimal().getValue(), term.getValDecimal().getScale());
            case ANY, UNDEFINED, TERM_NOT_SET -> null;
            case VARIABLE, REPEAT -> throw GraphProviderException.invalidArgument(
                    "Unexpected unresolved PB_RDF term kind on wire: " + term.getTermCase(), null);
        };
    }

    private static RdfTerm.Iri resolvePrefixName(RDF_PrefixName pname, Map<String, String> prefixes) {
        String base = prefixes != null ? prefixes.get(pname.getPrefix()) : null;
        if (base == null) {
            throw GraphProviderException.invalidArgument(
                    "Unbound PB_RDF prefix '" + pname.getPrefix() + "'", null);
        }
        return new RdfTerm.Iri(base + pname.getLocalName());
    }

    private static RdfTerm.Literal literalFromPb(RDF_Literal lit, Map<String, String> prefixes) {
        String lex = lit.getLex();
        return switch (lit.getLiteralKindCase()) {
            case SIMPLE, LITERALKIND_NOT_SET -> RdfTerm.Literal.string(lex);
            case LANGTAG -> RdfTerm.Literal.lang(lex, lit.getLangtag());
            case LANGDIR -> {
                String raw = lit.getLangdir();
                int sep = raw.indexOf(LANGDIR_SEPARATOR);
                if (sep <= 0 || sep + LANGDIR_SEPARATOR.length() >= raw.length()) {
                    throw GraphProviderException.invalidArgument(
                            "Malformed PB_RDF langdir token: " + raw, null);
                }
                String lang = raw.substring(0, sep);
                BaseDirection dir = BaseDirection.fromToken(raw.substring(sep + LANGDIR_SEPARATOR.length()));
                yield RdfTerm.Literal.dirLang(lex, lang, dir);
            }
            case DATATYPE -> RdfTerm.Literal.typed(lex, lit.getDatatype());
            case DTPREFIX -> RdfTerm.Literal.typed(lex, resolvePrefixName(lit.getDtPrefix(), prefixes).iri());
        };
    }

    /** Encodes an {@link RdfTriple} to {@link RDF_Triple}. */
    public static RDF_Triple toPbTriple(RdfTriple triple) {
        return RDF_Triple.newBuilder()
                .setS(toPbTerm(triple.subject()))
                .setP(toPbTerm(triple.predicate()))
                .setO(toPbTerm(triple.object()))
                .build();
    }

    /** Decodes an {@link RDF_Triple} to {@link RdfTriple}. */
    public static RdfTriple fromPbTriple(RDF_Triple triple, Map<String, String> prefixes) {
        return new RdfTriple(
                requireConcrete(fromPbTerm(triple.getS(), prefixes), "triple.S"),
                requireConcrete(fromPbTerm(triple.getP(), prefixes), "triple.P"),
                requireConcrete(fromPbTerm(triple.getO(), prefixes), "triple.O"));
    }

    /** Encodes an {@link RdfQuad} to {@link RDF_Quad}. */
    public static RDF_Quad toPbQuad(RdfQuad quad) {
        RDF_Quad.Builder builder = RDF_Quad.newBuilder()
                .setS(toPbTerm(quad.subject()))
                .setP(toPbTerm(quad.predicate()))
                .setO(toPbTerm(quad.object()));
        if (quad.graph() != null) {
            builder.setG(toPbTerm(quad.graph()));
        }
        return builder.build();
    }

    /** Decodes an {@link RDF_Quad} to {@link RdfQuad}. */
    public static RdfQuad fromPbQuad(RDF_Quad quad, Map<String, String> prefixes) {
        RdfTerm g = quad.hasG() ? fromPbTerm(quad.getG(), prefixes) : null;
        return new RdfQuad(
                g,
                requireConcrete(fromPbTerm(quad.getS(), prefixes), "quad.S"),
                requireConcrete(fromPbTerm(quad.getP(), prefixes), "quad.P"),
                requireConcrete(fromPbTerm(quad.getO(), prefixes), "quad.O"));
    }

    /** Encodes a {@link GraphTargetSpec} to {@link GraphTarget}. */
    public static GraphTarget toPbGraphTarget(GraphTargetSpec target) {
        if (target == null || target.isDefaultGraph()) {
            return GraphTarget.newBuilder().setDefaultGraph(true).build();
        }
        return GraphTarget.newBuilder().setGraphName(toPbTerm(target.graphName())).build();
    }

    /** Decodes a {@link GraphTarget} to {@link GraphTargetSpec}. */
    public static GraphTargetSpec fromPbGraphTarget(GraphTarget target) {
        if (target == null
                || target.getTargetCase() == GraphTarget.TargetCase.TARGET_NOT_SET
                || target.getDefaultGraph()) {
            return GraphTargetSpec.defaultGraph();
        }
        RdfTerm term = fromPbTerm(target.getGraphName(), Map.of());
        return term == null ? GraphTargetSpec.defaultGraph() : GraphTargetSpec.namedGraph(term);
    }

    /** Encodes an {@link RdfPatchOperation} to {@link RDF_Patch_Row}. */
    public static RDF_Patch_Row toPbPatchRow(RdfPatchOperation op) {
        return switch (op) {
            case RdfPatchOperation.AddQuad add -> {
                Patch_Data_Add.Builder b = Patch_Data_Add.newBuilder()
                        .setS(toPbTerm(add.quad().subject()))
                        .setP(toPbTerm(add.quad().predicate()))
                        .setO(toPbTerm(add.quad().object()));
                if (add.quad().graph() != null) {
                    b.setG(toPbTerm(add.quad().graph()));
                }
                yield RDF_Patch_Row.newBuilder().setDataAdd(b).build();
            }
            case RdfPatchOperation.DeleteQuad del -> {
                Patch_Data_Del.Builder b = Patch_Data_Del.newBuilder()
                        .setS(toPbTerm(del.quad().subject()))
                        .setP(toPbTerm(del.quad().predicate()))
                        .setO(toPbTerm(del.quad().object()));
                if (del.quad().graph() != null) {
                    b.setG(toPbTerm(del.quad().graph()));
                }
                yield RDF_Patch_Row.newBuilder().setDataDel(b).build();
            }
            case RdfPatchOperation.AddPrefix ap -> {
                Patch_Prefix_Add.Builder b = Patch_Prefix_Add.newBuilder()
                        .setPrefix(ap.prefix())
                        .setIriStr(ap.iri());
                if (ap.graph() != null) {
                    b.setGraphNode(toPbTerm(ap.graph()));
                }
                yield RDF_Patch_Row.newBuilder().setPrefixAdd(b).build();
            }
            case RdfPatchOperation.DeletePrefix dp -> {
                Patch_Prefix_Del.Builder b = Patch_Prefix_Del.newBuilder().setPrefix(dp.prefix());
                if (dp.graph() != null) {
                    b.setGraphNode(toPbTerm(dp.graph()));
                }
                yield RDF_Patch_Row.newBuilder().setPrefixDel(b).build();
            }
            case RdfPatchOperation.Header hdr -> RDF_Patch_Row.newBuilder()
                    .setHeader(Patch_Header.newBuilder()
                            .setName(hdr.name())
                            .setValue(toPbTerm(hdr.value())))
                    .build();
        };
    }

    /** Decodes an {@link RDF_Patch_Row} to an {@link RdfPatchOperation} (returns {@code null} for txn markers). */
    public static RdfPatchOperation fromPbPatchRow(RDF_Patch_Row row) {
        return switch (row.getRowCase()) {
            case DATAADD -> {
                Patch_Data_Add a = row.getDataAdd();
                RdfTerm g = a.hasG() ? fromPbTerm(a.getG(), Map.of()) : null;
                yield new RdfPatchOperation.AddQuad(new RdfQuad(
                        g,
                        requireConcrete(fromPbTerm(a.getS(), Map.of()), "patchAdd.s"),
                        requireConcrete(fromPbTerm(a.getP(), Map.of()), "patchAdd.p"),
                        requireConcrete(fromPbTerm(a.getO(), Map.of()), "patchAdd.o")));
            }
            case DATADEL -> {
                Patch_Data_Del d = row.getDataDel();
                RdfTerm g = d.hasG() ? fromPbTerm(d.getG(), Map.of()) : null;
                yield new RdfPatchOperation.DeleteQuad(new RdfQuad(
                        g,
                        requireConcrete(fromPbTerm(d.getS(), Map.of()), "patchDel.s"),
                        requireConcrete(fromPbTerm(d.getP(), Map.of()), "patchDel.p"),
                        requireConcrete(fromPbTerm(d.getO(), Map.of()), "patchDel.o")));
            }
            case PREFIXADD -> {
                Patch_Prefix_Add p = row.getPrefixAdd();
                RdfTerm g = p.hasGraphNode() ? fromPbTerm(p.getGraphNode(), Map.of()) : null;
                yield new RdfPatchOperation.AddPrefix(g, p.getPrefix(), p.getIriStr());
            }
            case PREFIXDEL -> {
                Patch_Prefix_Del p = row.getPrefixDel();
                RdfTerm g = p.hasGraphNode() ? fromPbTerm(p.getGraphNode(), Map.of()) : null;
                yield new RdfPatchOperation.DeletePrefix(g, p.getPrefix());
            }
            case HEADER -> new RdfPatchOperation.Header(
                    row.getHeader().getName(),
                    requireConcrete(fromPbTerm(row.getHeader().getValue(), Map.of()), "patchHeader.value"));
            case TXN, ROW_NOT_SET -> null;
        };
    }

    private static RdfTerm requireConcrete(RdfTerm term, String slot) {
        if (term == null) {
            throw GraphProviderException.invalidArgument("Missing concrete RDF term in " + slot, null);
        }
        return term;
    }
}
