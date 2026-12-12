package ai.protomolt.proto.metric.spi;

import ai.protomolt.proto.cel.CelEnvironmentFactory;
import ai.protomolt.proto.metric.spi.CompiledMetricQuery.RowPredicate;
import ai.protomolt.proto.metric.spi.MetricMapping.FieldKind;
import com.google.protobuf.Descriptors.FileDescriptor;
import dev.cel.bundle.Cel;
import java.util.List;
import java.util.Set;

/**
 * Schema-aware CEL compiler and translator for metric row-security and query
 * filters.
 *
 * <p>Every CEL row filter is parsed and type-checked through
 * {@link CelEnvironmentFactory} against the target {@link MetricMapping}'s
 * declared members and backing protobuf descriptor before being lowered into an
 * engine-neutral {@link RowPredicate}. Both the synthetic row-context
 * {@link FileDescriptor} / {@link Cel} environment per {@link MetricMapping}
 * and compiled per-expression predicates (plus referenced member sets) are
 * cached in bounded thread-safe tables so member collection, access-policy
 * validation, and query compilation share one build and one CEL check. Any
 * unknown field or member, type mismatch, non-boolean result type, or
 * untranslatable construct is refused closed with {@link MetricRefusal}.
 */
public final class MetricRowPredicates {

    private MetricRowPredicates() {
    }

    /** Schema cache entry count, for bounded-eviction tests. */
    static int schemaCacheSize() {
        return MetricRowSchemaContext.schemaCacheSize();
    }

    /** Expression cache entry count on {@code mapping}, for bounded-eviction tests. */
    static int expressionCacheSize(MetricMapping mapping) {
        return MetricRowSchemaContext.expressionCacheSize(mapping);
    }

    /** Drops cached schemas and resets {@link MetricRowPredicateStats}, for deterministic tests. */
    static void resetCacheAndStats() {
        MetricRowSchemaContext.resetCacheAndStats();
    }

    /**
     * Resolved target of a field or member reference inside a CEL row filter.
     *
     * @param member the public member name (or proto field path when referencing
     *        an undeclared backing field)
     * @param fieldName the engine's physical flattened field name
     * @param fieldPath the dot-joined protobuf field path
     * @param kind the metric field kind
     * @param floating true when the backing numeric field is IEEE-754 float/double
     */
    public record ResolvedTarget(
            String member,
            String fieldName,
            String fieldPath,
            FieldKind kind,
            boolean floating) {
    }

    /**
     * Compiles and type-checks {@code expression} against {@code mapping},
     * returning the engine-neutral {@link RowPredicate}.
     *
     * @param mapping target metric mapping
     * @param expression CEL boolean row filter expression
     * @return compiled engine-neutral row predicate
     * @throws MetricRefusal if the expression is blank, fails CEL syntax or
     *         type checking, does not evaluate to {@code bool}, references an
     *         unknown or unsupported member/field, or uses an unsupported
     *         construct
     */
    public static RowPredicate compile(MetricMapping mapping, String expression) {
        if (mapping == null) {
            throw new IllegalArgumentException("mapping must not be null");
        }
        if (expression == null || expression.isBlank()) {
            throw new MetricRefusal(MetricRefusal.UNSUPPORTED_FILTER,
                    "CEL row filter on '" + mapping.subject() + "' must not be blank",
                    List.of());
        }
        MetricRowSchemaContext.CachedExpression resolved =
                MetricRowSchemaContext.forMapping(mapping).resolveExpression(mapping, expression);
        if (resolved.refusal() != null) {
            throw resolved.refusal().toException();
        }
        return resolved.predicate();
    }

    /**
     * Returns all public member names on {@code mapping} referenced by
     * {@code expression} (whether addressed by public member name or by
     * backing proto field path). Used by access-policy rewrites to ensure a
     * caller cannot probe a denied member through a CEL filter.
     *
     * @param mapping target metric mapping
     * @param expression CEL row filter expression
     * @return immutable set of referenced public member names
     */
    public static Set<String> referencedMembers(MetricMapping mapping, String expression) {
        if (expression == null || expression.isBlank()) {
            return Set.of();
        }
        if (mapping == null) {
            throw new IllegalArgumentException("mapping must not be null");
        }
        return MetricRowSchemaContext.forMapping(mapping)
                .resolveExpression(mapping, expression)
                .referencedMembers();
    }
}
