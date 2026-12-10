package ai.protomolt.proto.graph.spi;

import ai.protomolt.proto.formats.Rfc3986;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * SPARQL 1.1 / 1.2 query, update, and caller-visible dataset restriction contracts.
 * Dataset restrictions are enforced before query evaluation so joins, aggregates,
 * and property paths never read triples outside the caller's authorized graph set.
 */
public final class SparqlContracts {
    private SparqlContracts() {}

    /**
     * Per-request dataset visibility boundary computed by ProtoMolt for a caller.
     * Protocol dataset fields override any {@code FROM} or {@code FROM NAMED} in the query text,
     * and queries naming graphs outside {@code authorizedGraphs()} fail with {@code PERMISSION_DENIED}.
     */
    public record SparqlDatasetRestriction(
            Set<String> defaultGraphIris,
            Set<String> namedGraphIris,
            boolean allowFederation) {

        public SparqlDatasetRestriction {
            defaultGraphIris = validateIris(defaultGraphIris, "defaultGraphIris");
            namedGraphIris = validateIris(namedGraphIris, "namedGraphIris");
        }

        /** Scoped caller dataset with {@code SERVICE} federation forbidden. */
        public static SparqlDatasetRestriction scoped(
                Set<String> defaultGraphIris, Set<String> namedGraphIris) {
            return new SparqlDatasetRestriction(defaultGraphIris, namedGraphIris, false);
        }

        /** Returns the union of authorized default and named graph IRIs visible to this request. */
        public Set<String> authorizedGraphs() {
            var union = new LinkedHashSet<String>(defaultGraphIris.size() + namedGraphIris.size());
            union.addAll(defaultGraphIris);
            union.addAll(namedGraphIris);
            return Collections.unmodifiableSet(union);
        }

        private static Set<String> validateIris(Set<String> iris, String field) {
            Objects.requireNonNull(iris, field);
            var copy = new LinkedHashSet<String>(iris.size());
            for (String iri : iris) {
                if (iri == null || !Rfc3986.isUri(iri)) {
                    throw new IllegalArgumentException(field + " requires absolute URIs, got: " + iri);
                }
                copy.add(iri);
            }
            return Collections.unmodifiableSet(copy);
        }
    }

    /** SPARQL Query request bound to a mandatory caller dataset restriction. */
    public record SparqlQueryCall(
            String query,
            String baseUri,
            SparqlDatasetRestriction restriction) {
        public SparqlQueryCall {
            Objects.requireNonNull(query, "query");
            if (query.isBlank()) {
                throw new IllegalArgumentException("SPARQL query must not be blank");
            }
            if (baseUri != null && !baseUri.isEmpty() && !Rfc3986.isUri(baseUri)) {
                throw new IllegalArgumentException("SPARQL baseUri must be an absolute URI: " + baseUri);
            }
            Objects.requireNonNull(restriction, "restriction");
        }

        /** Convenience constructor without an explicit base URI. */
        public static SparqlQueryCall of(String query, SparqlDatasetRestriction restriction) {
            return new SparqlQueryCall(query, null, restriction);
        }
    }

    /** SPARQL Update request with optional protocol {@code USING} / {@code USING NAMED} overrides. */
    public record SparqlUpdateCall(
            String update,
            String baseUri,
            List<String> usingGraphIris,
            List<String> usingNamedGraphIris) {
        public SparqlUpdateCall {
            Objects.requireNonNull(update, "update");
            if (update.isBlank()) {
                throw new IllegalArgumentException("SPARQL update must not be blank");
            }
            if (baseUri != null && !baseUri.isEmpty() && !Rfc3986.isUri(baseUri)) {
                throw new IllegalArgumentException("SPARQL baseUri must be an absolute URI: " + baseUri);
            }
            usingGraphIris = List.copyOf(Objects.requireNonNull(usingGraphIris, "usingGraphIris"));
            usingNamedGraphIris = List.copyOf(Objects.requireNonNull(usingNamedGraphIris, "usingNamedGraphIris"));
            for (String iri : usingGraphIris) {
                if (!Rfc3986.isUri(iri)) {
                    throw new IllegalArgumentException("Invalid usingGraphIri: " + iri);
                }
            }
            for (String iri : usingNamedGraphIris) {
                if (!Rfc3986.isUri(iri)) {
                    throw new IllegalArgumentException("Invalid usingNamedGraphIri: " + iri);
                }
            }
        }

        /** Convenience constructor without base URI or USING overrides. */
        public static SparqlUpdateCall of(String update) {
            return new SparqlUpdateCall(update, null, List.of(), List.of());
        }
    }

    /** Typed SPARQL Query result hierarchy (never JSON-in-protobuf strings). */
    public sealed interface SparqlQueryResult
            permits SparqlQueryResult.Select, SparqlQueryResult.Ask, SparqlQueryResult.Construct {

        /**
         * Tabular SELECT result. An empty SELECT result always preserves {@code variables}
         * from the header frame with an empty {@code rows} list.
         */
        record Select(List<String> variables, List<Map<String, RdfTerm>> rows) implements SparqlQueryResult {
            public Select {
                variables = List.copyOf(Objects.requireNonNull(variables, "variables"));
                Objects.requireNonNull(rows, "rows");
                rows = rows.stream()
                        .map(row -> Collections.unmodifiableMap(new LinkedHashMap<>(row)))
                        .toList();
            }
        }

        /** Boolean ASK result where {@code false} is an explicit result, distinct from absence or error. */
        record Ask(boolean answer) implements SparqlQueryResult {}

        /** Graph result from CONSTRUCT or DESCRIBE queries. */
        record Construct(List<RdfTriple> triples, Map<String, String> prefixes) implements SparqlQueryResult {
            public Construct {
                triples = List.copyOf(Objects.requireNonNull(triples, "triples"));
                prefixes = Map.copyOf(Objects.requireNonNull(prefixes, "prefixes"));
            }
        }
    }
}
