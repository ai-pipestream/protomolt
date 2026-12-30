package ai.protomolt.proto.validate;

import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.validate.model.FieldConstraints;
import ai.protomolt.proto.validate.model.MessageConstraints;
import ai.protomolt.proto.validate.spi.ConceptSchemeCatalog;
import ai.protomolt.proto.validate.spi.PostalCodeCatalog;
import ai.protomolt.proto.validate.spi.TaxonomyCatalog;
import ai.protomolt.proto.validate.spi.ValidationRuleSource;
import ai.protomolt.proto.validate.spi.ValidationRuleSources;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;

import java.time.Instant;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Validates protobuf messages against constraint annotations. The validator core
 * evaluates a neutral {@link FieldConstraints}/{@link MessageConstraints} model; the
 * mapping from a specific annotation dialect (Pipestream {@code validate.v1},
 * {@code buf.validate}, ...) onto that model lives behind {@link ValidationRuleSource}.
 * Standard constraints run in-process; custom rules use CEL with {@code this}.
 *
 * <p>By default the built-in Pipestream reader is used plus any {@link ValidationRuleSource}
 * discovered on the classpath via {@link java.util.ServiceLoader}. Every configured source
 * is consulted per field/message and all violations are merged.
 *
 * <p>The translated rule model is compiled once per message type and cached: regex patterns
 * and CEL programs are compiled eagerly when a descriptor's rules are first assembled, so
 * schema errors ({@link RuleCompilationException}) surface deterministically, even for
 * fields the validated message leaves unset. Value-dependent failures (a CEL runtime error,
 * undecodable bytes) throw {@link RuleEvaluationException} instead.
 *
 * <p>Presence semantics: standard rules run only when the field is present (proto3
 * semantics: non-zero/non-empty, or {@code hasField} for explicit presence). Repeated
 * and map fields are the exception: collection rules ({@code repeated.min_items},
 * {@code map.min_pairs}, ...) also apply when the collection is empty.
 *
 * <p>Violation paths use protobuf field names, {@code [i]} subscripts for repeated
 * elements, {@code ["key"]} subscripts for map entries, and a {@code #key} suffix for
 * violations against a map key itself.
 *
 * <p>This class exposes the public factory and validation entry points. Rule compilation and
 * schema preparation live in {@link RuleCompiler}, the descriptor and collection traversal in
 * {@link ValidationWalk}, catalog-backed rules in {@link CatalogChecks}, single-value standard
 * checks in {@link ValueChecks}, CEL bindings and failure classification in {@link CelValues},
 * and shared well-known conversions in {@link WellKnownValues}.
 */
public final class ProtoValidator {

    private final RuleCompiler compiler;
    private final CatalogChecks catalogs;

    /** Uses the default rule-source chain ({@link ValidationRuleSources#defaults()}). */
    public ProtoValidator(CelEvaluator fieldCel) {
        this(fieldCel, ValidationRuleSources.defaults());
    }

    /**
     * {@code fieldCel} evaluates field-level rules. Message-level rules cannot share it: their
     * environment types {@code this} as the message being validated, so it is built per message
     * type by {@link RuleCompiler}.
     */
    public ProtoValidator(CelEvaluator fieldCel, List<ValidationRuleSource> sources) {
        this(new RuleCompiler(fieldCel, sources),
                new CatalogChecks(
                        TaxonomyCatalog.empty(),
                        PostalCodeCatalog.empty(),
                        ConceptSchemeCatalog.empty()));
    }

    private ProtoValidator(RuleCompiler compiler, CatalogChecks catalogs) {
        this.compiler = Objects.requireNonNull(compiler, "compiler");
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
    }

    /**
     * Returns the type used to dispatch value constraints after unwrapping scalar wrappers.
     *
     * @param field scalar, message or repeated element descriptor
     * @return the scalar family for a well-known wrapper, otherwise the declared Java type
     */
    public static FieldDescriptor.JavaType validationType(FieldDescriptor field) {
        var type = field.getJavaType();
        return type == FieldDescriptor.JavaType.MESSAGE
                ? WellKnownValues.WRAPPER_TYPES.getOrDefault(field.getMessageType().getFullName(), type)
                : type;
    }

    /**
     * Default CEL environments: {@code this} is DYN for field rules and typed as the message
     * under validation for message rules. No taxonomies are mounted: a schema declaring a
     * {@code taxonomy} rule refuses fail-closed until a validator is built over a catalog.
     */
    public static ProtoValidator create() {
        return create(ValidationRuleSources.defaults());
    }

    /** As {@link #create()} but with an explicit rule-source chain. */
    public static ProtoValidator create(List<ValidationRuleSource> sources) {
        return create(sources, TaxonomyCatalog.empty());
    }

    /** As {@link #create()} but consulting {@code taxonomies} for {@code taxonomy} rules. */
    public static ProtoValidator create(TaxonomyCatalog taxonomies) {
        return create(ValidationRuleSources.defaults(), taxonomies);
    }

    /** As {@link #create()} but with an explicit rule-source chain and taxonomy catalog. */
    public static ProtoValidator create(
            List<ValidationRuleSource> sources, TaxonomyCatalog taxonomies) {
        return create(sources, taxonomies, PostalCodeCatalog.empty());
    }

    /**
     * As {@link #create()} but additionally consulting {@code postalCodes} for the
     * {@code google.type.PostalAddress} postal-code grammar check.
     */
    public static ProtoValidator create(
            List<ValidationRuleSource> sources,
            TaxonomyCatalog taxonomies,
            PostalCodeCatalog postalCodes) {
        return create(sources, taxonomies, postalCodes, ConceptSchemeCatalog.empty());
    }

    /**
     * As {@link #create(List, TaxonomyCatalog, PostalCodeCatalog)}
     * but additionally consulting {@code conceptSchemes} for {@code concept_schemes} rules.
     * Without it every bound scheme refuses ({@code concept.unmounted}).
     */
    public static ProtoValidator create(
            List<ValidationRuleSource> sources,
            TaxonomyCatalog taxonomies,
            PostalCodeCatalog postalCodes,
            ConceptSchemeCatalog conceptSchemes) {
        CatalogChecks catalogChecks = new CatalogChecks(taxonomies, postalCodes, conceptSchemes);
        RuleCompiler ruleCompiler = RuleCompiler.withDefaultCel(sources);
        return new ProtoValidator(ruleCompiler, catalogChecks);
    }

    /**
     * Builds a validator whose message-level CEL knows {@code descriptor}'s type
     * (field access like {@code this.age}).
     */
    public static ProtoValidator forMessageType(Descriptor descriptor) {
        return forMessageType(descriptor, ValidationRuleSources.defaults());
    }

    /** As {@link #forMessageType(Descriptor)} but with an explicit rule-source chain. */
    public static ProtoValidator forMessageType(
            Descriptor descriptor, List<ValidationRuleSource> sources) {
        Objects.requireNonNull(descriptor, "descriptor");
        // Declaring `this` as the concrete message type lets message-level CEL type-check field
        // access (this.foo), surfacing type/field mismatches as compilation errors. RuleCompiler
        // builds that environment per message type, covering nested messages too, so no
        // environment is pinned to `descriptor` here.
        return create(sources);
    }

    /**
     * Compiles rules for every message type reachable through ordinary message fields,
     * including map entries, regardless of candidate presence or ignore settings.
     * Bounds the graph before rule compilation. Control checks are cooperative between
     * graph/compilation steps; this is not a deadline for a single CEL compilation.
     * Any payload types and protobuf extensions require separate preparation by the host.
     * Unreferenced declarations are excluded; compiled rules are not pinned in cache.
     * Success is not an admission receipt and does not validate a candidate's values.
     */
    public void prepareSchema(
            Descriptor root, int maxMessageTypes, int maxFields, Runnable control) {
        compiler.prepareSchema(root, maxMessageTypes, maxFields, control);
    }

    public ValidationResult validate(Message message) {
        return validate(message, Instant.now());
    }

    /**
     * Uses one explicit instant for CEL now and relative timestamp rules throughout
     * the message. A host can retain this instant for reproducible checks; it must
     * also pin schemas, rule implementations and any external catalogs. This does
     * not resolve Any payloads or create admission evidence.
     */
    public ValidationResult validate(Message message, Instant evaluatedAt) {
        List<ValidationResult.Violation> violations = new ArrayList<>();
        validateInto(message, evaluatedAt, violations);
        return violations.isEmpty() ? ValidationResult.ok() : ValidationResult.failed(violations);
    }

    /**
     * Evaluates all applicable rules but retains at most one violation. Later rule
     * compilation or evaluation errors still propagate; this is not fail-fast
     * validation. Useful when a caller needs a bounded verdict rather than every
     * diagnostic. Rule execution and an individual diagnostic still need budgets.
     */
    public Optional<ValidationResult.Violation> firstViolation(
            Message message, Instant evaluatedAt) {
        var violations = new FirstViolation();
        validateInto(message, evaluatedAt, violations);
        return Optional.ofNullable(violations.first);
    }

    private void validateInto(
            Message message, Instant evaluatedAt, List<ValidationResult.Violation> violations) {
        Objects.requireNonNull(evaluatedAt, "evaluatedAt");
        Objects.requireNonNull(message, "message");
        new ValidationWalk(compiler, catalogs, evaluatedAt, violations).validate(message);
    }

    private static final class FirstViolation extends AbstractList<ValidationResult.Violation> {
        private ValidationResult.Violation first;

        @Override
        public boolean add(ValidationResult.Violation value) {
            Objects.requireNonNull(value);
            if (first != null) {
                return false;
            }
            first = value;
            return true;
        }

        @Override
        public int size() {
            return first == null ? 0 : 1;
        }

        @Override
        public ValidationResult.Violation get(int index) {
            Objects.checkIndex(index, size());
            return first;
        }
    }
}
