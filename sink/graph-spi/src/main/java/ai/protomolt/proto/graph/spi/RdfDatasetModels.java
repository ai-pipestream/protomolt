package ai.protomolt.proto.graph.spi;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Provider-neutral RDF statement, graph selection, Graph Store write, and RDF Patch value types.
 */
public final class RdfDatasetModels {
    private RdfDatasetModels() {}

    /** One RDF triple {@code (subject, predicate, object)}. */
    public record RdfTriple(RdfTerm subject, RdfTerm predicate, RdfTerm object) {
        public RdfTriple {
            Objects.requireNonNull(subject, "subject");
            Objects.requireNonNull(predicate, "predicate");
            Objects.requireNonNull(object, "object");
            if (!(subject instanceof RdfTerm.Iri || subject instanceof RdfTerm.BlankNode)) {
                throw new IllegalArgumentException("Triple subject must be an IRI or blank node");
            }
            if (!(predicate instanceof RdfTerm.Iri)) {
                throw new IllegalArgumentException("Triple predicate must be an IRI");
            }
        }

        /** Returns true if any component term requires RDF 1.2 support. */
        public boolean requiresRdf12() {
            return subject.requiresRdf12() || predicate.requiresRdf12() || object.requiresRdf12();
        }

        /** Estimated wire size in bytes. */
        public int estimatedBytes() {
            return subject.estimatedBytes() + predicate.estimatedBytes() + object.estimatedBytes() + 6;
        }
    }

    /** One RDF quad {@code (graph, subject, predicate, object)}; {@code graph == null} selects the default graph. */
    public record RdfQuad(RdfTerm graph, RdfTerm subject, RdfTerm predicate, RdfTerm object) {
        public RdfQuad {
            if (graph != null && !(graph instanceof RdfTerm.Iri || graph instanceof RdfTerm.BlankNode)) {
                throw new IllegalArgumentException("Quad graph name must be an IRI, blank node, or null");
            }
            Objects.requireNonNull(subject, "subject");
            Objects.requireNonNull(predicate, "predicate");
            Objects.requireNonNull(object, "object");
            if (!(subject instanceof RdfTerm.Iri || subject instanceof RdfTerm.BlankNode)) {
                throw new IllegalArgumentException("Quad subject must be an IRI or blank node");
            }
            if (!(predicate instanceof RdfTerm.Iri)) {
                throw new IllegalArgumentException("Quad predicate must be an IRI");
            }
        }

        /** Returns true if any component term requires RDF 1.2 support. */
        public boolean requiresRdf12() {
            return (graph != null && graph.requiresRdf12())
                    || subject.requiresRdf12()
                    || predicate.requiresRdf12()
                    || object.requiresRdf12();
        }

        /** Converts the subject, predicate, and object into an {@link RdfTriple}. */
        public RdfTriple asTriple() {
            return new RdfTriple(subject, predicate, object);
        }

        /** Estimated wire size in bytes. */
        public int estimatedBytes() {
            return (graph != null ? graph.estimatedBytes() : 0)
                    + subject.estimatedBytes() + predicate.estimatedBytes() + object.estimatedBytes() + 8;
        }
    }

    /** Target graph selector distinguishing the default graph from a named graph. */
    public record GraphTargetSpec(boolean isDefaultGraph, RdfTerm graphName) {
        public GraphTargetSpec {
            if (isDefaultGraph && graphName != null) {
                throw new IllegalArgumentException("Default graph target cannot carry a graphName");
            }
            if (!isDefaultGraph) {
                Objects.requireNonNull(graphName, "Named graph target requires graphName");
                if (!(graphName instanceof RdfTerm.Iri || graphName instanceof RdfTerm.BlankNode)) {
                    throw new IllegalArgumentException("Named graph target must be an IRI or blank node");
                }
            }
        }

        /** Target the dataset default graph. */
        public static GraphTargetSpec defaultGraph() {
            return new GraphTargetSpec(true, null);
        }

        /** Target a named graph by absolute IRI. */
        public static GraphTargetSpec namedGraph(String iri) {
            return new GraphTargetSpec(false, new RdfTerm.Iri(iri));
        }

        /** Target a named graph by IRI or blank-node term. */
        public static GraphTargetSpec namedGraph(RdfTerm graphName) {
            return new GraphTargetSpec(false, graphName);
        }
    }

    /** Selection for {@link GraphProvider#readGraph}. */
    public sealed interface GraphReadSelection
            permits GraphReadSelection.TargetGraph, GraphReadSelection.EntireDataset, GraphReadSelection.QuadPattern {

        /** Read one graph; when {@code failIfAbsent} is true, absent named graphs throw {@code NOT_FOUND}. */
        record TargetGraph(GraphTargetSpec target, boolean failIfAbsent) implements GraphReadSelection {
            public TargetGraph {
                Objects.requireNonNull(target, "target");
            }
        }

        /** Stream all quads from the default and named graphs. */
        record EntireDataset() implements GraphReadSelection {}

        /** Match quads where null components act as wildcards ({@code ANY}). */
        record QuadPattern(RdfTerm graph, RdfTerm subject, RdfTerm predicate, RdfTerm object)
                implements GraphReadSelection {}
    }

    /**
     * Result of reading a graph or quad selection.
     * For a named-graph read with {@code failIfAbsent = false}, {@code exists = false}
     * distinguishes an absent named graph from an empty named graph ({@code exists = true, triples = []}).
     */
    public record GraphReadResult(
            boolean exists,
            List<RdfTriple> triples,
            List<RdfQuad> quads,
            Map<String, String> prefixes) {
        public GraphReadResult {
            triples = List.copyOf(Objects.requireNonNull(triples, "triples"));
            quads = List.copyOf(Objects.requireNonNull(quads, "quads"));
            prefixes = Map.copyOf(Objects.requireNonNull(prefixes, "prefixes"));
        }

        /** Absent named graph marker. */
        public static GraphReadResult absent() {
            return new GraphReadResult(false, List.of(), List.of(), Map.of());
        }
    }

    /** Graph Store write disposition matching W3C GSP POST, PUT, and DELETE semantics. */
    public enum GraphWriteDisposition {
        APPEND,
        REPLACE,
        CLEAR
    }

    /** Command to append, replace, or clear a graph or dataset. */
    public record GraphWriteCommand(
            GraphTargetSpec target,
            boolean entireDataset,
            GraphWriteDisposition disposition,
            List<RdfTriple> triples,
            List<RdfQuad> quads) {
        public GraphWriteCommand {
            if (entireDataset && target != null) {
                throw new IllegalArgumentException("entireDataset write cannot also specify a single graph target");
            }
            if (!entireDataset && target == null) {
                throw new IllegalArgumentException("Graph write requires either target or entireDataset");
            }
            Objects.requireNonNull(disposition, "disposition");
            triples = List.copyOf(Objects.requireNonNull(triples, "triples"));
            quads = List.copyOf(Objects.requireNonNull(quads, "quads"));
            if (disposition == GraphWriteDisposition.CLEAR && (!triples.isEmpty() || !quads.isEmpty())) {
                throw new IllegalArgumentException("CLEAR disposition cannot carry triples or quads");
            }
        }

        /** Replace one named graph atomically with {@code triples}. */
        public static GraphWriteCommand replaceNamedGraph(String graphIri, List<RdfTriple> triples) {
            return new GraphWriteCommand(
                    GraphTargetSpec.namedGraph(graphIri),
                    false,
                    GraphWriteDisposition.REPLACE,
                    triples,
                    List.of());
        }

        /** Append {@code triples} to one named graph. */
        public static GraphWriteCommand appendNamedGraph(String graphIri, List<RdfTriple> triples) {
            return new GraphWriteCommand(
                    GraphTargetSpec.namedGraph(graphIri),
                    false,
                    GraphWriteDisposition.APPEND,
                    triples,
                    List.of());
        }

        /** Remove one named graph (or clear the default graph). */
        public static GraphWriteCommand clearGraph(GraphTargetSpec target) {
            return new GraphWriteCommand(target, false, GraphWriteDisposition.CLEAR, List.of(), List.of());
        }
    }

    /** Summary returned by a completed graph write. */
    public record GraphWriteSummary(long quadCount, long prefixCount) {}

    /** Provider-neutral RDF Patch row operations corresponding to PB_RDF {@code RDF_Patch_Row}. */
    public sealed interface RdfPatchOperation
            permits RdfPatchOperation.AddQuad, RdfPatchOperation.DeleteQuad,
                    RdfPatchOperation.AddPrefix, RdfPatchOperation.DeletePrefix, RdfPatchOperation.Header {
        record AddQuad(RdfQuad quad) implements RdfPatchOperation {
            public AddQuad { Objects.requireNonNull(quad, "quad"); }
        }

        record DeleteQuad(RdfQuad quad) implements RdfPatchOperation {
            public DeleteQuad { Objects.requireNonNull(quad, "quad"); }
        }

        record AddPrefix(RdfTerm graph, String prefix, String iri) implements RdfPatchOperation {
            public AddPrefix {
                Objects.requireNonNull(prefix, "prefix");
                Objects.requireNonNull(iri, "iri");
            }
        }

        record DeletePrefix(RdfTerm graph, String prefix) implements RdfPatchOperation {
            public DeletePrefix { Objects.requireNonNull(prefix, "prefix"); }
        }

        record Header(String name, RdfTerm value) implements RdfPatchOperation {
            public Header {
                Objects.requireNonNull(name, "name");
                Objects.requireNonNull(value, "value");
            }
        }
    }
}
