package ai.protomolt.proto.validate;

import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.validate.RuleCompiler.CompiledRules;
import ai.protomolt.proto.validate.model.CelConstraint;
import ai.protomolt.proto.validate.model.FieldConstraints;
import ai.protomolt.proto.validate.model.IgnoreMode;
import ai.protomolt.proto.validate.model.MapConstraints;
import ai.protomolt.proto.validate.model.MessageConstraints;
import ai.protomolt.proto.validate.model.RepeatedConstraints;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;

import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static ai.protomolt.proto.validate.CelValues.celListValue;
import static ai.protomolt.proto.validate.CelValues.celMapValue;
import static ai.protomolt.proto.validate.CelValues.celScalar;
import static ai.protomolt.proto.validate.CelValues.evalCel;
import static ai.protomolt.proto.validate.ValueChecks.applyFieldConstraints;
import static ai.protomolt.proto.validate.Violations.violation;

/**
 * Stateful single-pass descriptor walk over a candidate {@link Message}.
 *
 * <p>Decides presence, ignore modes, {@code skip_when} escape hatches, collection cardinality and
 * uniqueness, repeated/map element traversal, message-level CEL and {@code oneof} rules, and
 * bounded recursion into nested messages. Individual value checks delegate to {@link ValueChecks},
 * {@link CatalogChecks}, and {@link CelValues}.
 */
final class ValidationWalk {

    /** Maximum message nesting the recursive walk follows before failing the evaluation. */
    private static final int MAX_NESTING_DEPTH = 500;
    private static final int MAP_KEY_FIELD_NUMBER = 1;
    private static final int MAP_VALUE_FIELD_NUMBER = 2;
    private static final String MAP_KEY_SUFFIX = "#key";
    private static final String REQUIRED_RULE_ID = "required";
    private static final String MESSAGE_ONEOF_RULE_ID = "message.oneof";

    /**
     * Traversal coordinates for the current field or collection element: dotted/subscripted
     * violation path, nested message depth, and whether an enclosing map value sits above it.
     */
    record WalkFrame(String path, int depth, boolean underMap) {
        WalkFrame childField(String fieldName) {
            return new WalkFrame(path + "." + fieldName, depth + 1, underMap);
        }

        WalkFrame atPath(String elementPath) {
            return new WalkFrame(elementPath, depth, underMap);
        }

        WalkFrame enterMapValue(String entryPath) {
            return new WalkFrame(entryPath, depth, true);
        }
    }

    private final RuleCompiler compiler;
    private final CatalogChecks catalogs;
    private final Instant evaluatedAt;
    private final List<ValidationResult.Violation> violations;

    ValidationWalk(
            RuleCompiler compiler,
            CatalogChecks catalogs,
            Instant evaluatedAt,
            List<ValidationResult.Violation> violations) {
        this.compiler = compiler;
        this.catalogs = catalogs;
        this.evaluatedAt = evaluatedAt;
        this.violations = violations;
    }

    void validate(Message message) {
        Descriptor descriptor = message.getDescriptorForType();
        CompiledRules rules = compiler.rulesFor(descriptor);
        if (!skipFieldRules(message, descriptor, rules)) {
            for (FieldDescriptor field : descriptor.getFields()) {
                validateField(message, rules, field, new WalkFrame(field.getName(), 0, false));
            }
        }
        validateMessageRules(message, descriptor, rules, "");
    }

    /**
     * Whether the message declares the skip-when escape channel: any source's message constraints
     * may name a singular boolean field, and when that field is true the entire field walk,
     * including recursion into nested messages, is suspended. Message-level rules still run so
     * they can police the declaration itself (for example, requiring a reason).
     */
    private static boolean skipFieldRules(
            Message message, Descriptor descriptor, CompiledRules rules) {
        for (MessageConstraints constraints : rules.messages()) {
            if (!constraints.skipWhen().isEmpty()
                    && (Boolean) message.getField(
                            descriptor.findFieldByName(constraints.skipWhen()))) {
                return true;
            }
        }
        return false;
    }

    private void validateField(
            Message message,
            CompiledRules rules,
            FieldDescriptor field,
            WalkFrame frame) {
        List<FieldConstraints> constraints = rules.fields().get(field);
        IgnoreMode ignore = effectiveIgnore(constraints);
        if (ignore == IgnoreMode.ALWAYS) {
            return;
        }
        boolean hasField = isPresent(message, field);
        String path = frame.path();

        if (constraints.stream().anyMatch(FieldConstraints::required) && !hasField) {
            violations.add(new ValidationResult.Violation(
                    path, REQUIRED_RULE_ID, "value is required"));
            return;
        }

        // Fields that track presence (message, optional, oneof) and fields marked ignore-if-zero
        // are skipped when unpopulated. Implicit-presence scalars/collections are validated even
        // at their zero value, so min_items or bounds on a zero apply. Members of a message-level
        // oneof rule are treated as presence-tracking too: their field-level rules apply only
        // when populated.
        boolean skipWhenEmpty = field.hasPresence() || ignore == IgnoreMode.IF_ZERO_VALUE
                || rules.oneofMembers().contains(field.getName());
        if (skipWhenEmpty && !hasField) {
            return;
        }

        if (field.isMapField()) {
            validateMap(message, field, constraints, frame);
            // A field-level CEL rule on a map binds `this` to the whole map, evaluated once.
            Object celMap = celMapValue(message, field);
            for (FieldConstraints c : constraints) {
                runFieldCel(c, celMap, path);
            }
            return;
        }
        if (field.isRepeated()) {
            validateRepeated(message, field, constraints, frame);
            // A field-level CEL rule on a repeated field binds `this` to the whole list.
            Object celList = celListValue(message, field);
            for (FieldConstraints c : constraints) {
                runFieldCel(c, celList, path);
            }
            return;
        }

        Object value = message.getField(field);
        for (FieldConstraints c : constraints) {
            applyFieldConstraints(field, c, value, path, violations, evaluatedAt);
            catalogs.applyTaxonomy(c, value, path, violations);
            catalogs.applyConceptSchemes(field, c, value, frame, violations);
            runFieldCel(c, celScalar(field, value), path);
        }
        // A field declared inspect-only carries a document the receiver examines rather than a
        // value it consumes, so the walk stops at it after running its own field rules.
        if (value instanceof Message nested && !inspectOnly(constraints)) {
            validateChildren(nested, frame);
        }
    }

    /** Whether any source declares the field inspect-only. */
    private static boolean inspectOnly(List<FieldConstraints> constraints) {
        return constraints.stream().anyMatch(FieldConstraints::inspectOnly);
    }

    private void validateChildren(Message nested, WalkFrame frame) {
        if (frame.depth() >= MAX_NESTING_DEPTH) {
            throw new RuleEvaluationException(
                    "message nesting exceeds " + MAX_NESTING_DEPTH + " levels at " + frame.path());
        }
        Descriptor descriptor = nested.getDescriptorForType();
        CompiledRules rules = compiler.rulesFor(descriptor);
        if (!skipFieldRules(nested, descriptor, rules)) {
            for (FieldDescriptor child : descriptor.getFields()) {
                validateField(nested, rules, child, frame.childField(child.getName()));
            }
        }
        validateMessageRules(nested, descriptor, rules, frame.path());
    }

    private void validateRepeated(
            Message message,
            FieldDescriptor field,
            List<FieldConstraints> constraints,
            WalkFrame frame) {
        String path = frame.path();
        int count = message.getRepeatedFieldCount(field);
        for (FieldConstraints c : constraints) {
            RepeatedConstraints r = c.repeated().orElse(null);
            if (r == null) {
                continue;
            }
            if (r.minItems().isPresent() && count < r.minItems().getAsLong()) {
                violations.add(violation(path, "repeated.min_items",
                        "must contain at least " + r.minItems().getAsLong() + " item(s)"));
            }
            if (r.maxItems().isPresent() && count > r.maxItems().getAsLong()) {
                violations.add(violation(path, "repeated.max_items",
                        "must contain no more than " + r.maxItems().getAsLong() + " item(s)"));
            }
            if (r.unique()) {
                Set<Object> seen = new HashSet<>();
                for (int i = 0; i < count; i++) {
                    Object element = uniqueKey(message.getRepeatedField(field, i));
                    if (element != null && !seen.add(element)) {
                        // A single violation on the repeated field itself, not per duplicate item.
                        violations.add(violation(path, "repeated.unique",
                                "repeated value must contain unique items"));
                        break;
                    }
                }
            }
        }
        for (int i = 0; i < count; i++) {
            Object element = message.getRepeatedField(field, i);
            String elementPath = path + "[" + i + "]";
            WalkFrame elementFrame = frame.atPath(elementPath);
            boolean skipElement = false;
            for (FieldConstraints c : constraints) {
                FieldConstraints items = c.repeated().flatMap(RepeatedConstraints::items).orElse(null);
                if (items == null) {
                    continue;
                }
                if (skipValue(items, element, field)) {
                    // An item ignored by its own rule (IGNORE_ALWAYS) skips embedded validation.
                    skipElement = true;
                    continue;
                }
                applyFieldConstraints(field, items, element, elementPath, violations, evaluatedAt);
                runFieldCel(items, celScalar(field, element), elementPath);
            }
            if (!skipElement) {
                for (FieldConstraints c : constraints) {
                    // A taxonomy or concept_schemes binding on a repeated field binds every item.
                    catalogs.applyTaxonomy(c, element, elementPath, violations);
                    catalogs.applyConceptSchemes(field, c, element, elementFrame, violations);
                }
                if (element instanceof Message nested && !inspectOnly(constraints)) {
                    validateChildren(nested, elementFrame);
                }
            }
        }
    }

    /**
     * The identity used for {@code repeated.unique} duplicate detection, matching CEL numeric
     * equality: {@code -0.0} equals {@code 0.0}, and {@code NaN} equals nothing, so a NaN element
     * (returned as null) can never be a duplicate.
     */
    private static Object uniqueKey(Object element) {
        return switch (element) {
            // Preserve null so unpopulated selectors never throw or register as duplicates.
            case null -> null;
            case Double d -> Double.isNaN(d) ? null : (d == 0.0d ? Double.valueOf(0.0d) : d);
            case Float f -> Float.isNaN(f) ? null : (f == 0.0f ? Float.valueOf(0.0f) : f);
            default -> element;
        };
    }

    private void validateMap(
            Message message,
            FieldDescriptor field,
            List<FieldConstraints> constraints,
            WalkFrame frame) {
        String path = frame.path();
        int count = message.getRepeatedFieldCount(field);
        for (FieldConstraints c : constraints) {
            MapConstraints m = c.map().orElse(null);
            if (m == null) {
                continue;
            }
            if (m.minPairs().isPresent() && count < m.minPairs().getAsLong()) {
                violations.add(violation(path, "map.min_pairs",
                        "map must be at least " + m.minPairs().getAsLong() + " entries"));
            }
            if (m.maxPairs().isPresent() && count > m.maxPairs().getAsLong()) {
                violations.add(violation(path, "map.max_pairs",
                        "map must be at most " + m.maxPairs().getAsLong() + " entries"));
            }
        }
        Descriptor entryType = field.getMessageType();
        FieldDescriptor keyField = entryType.findFieldByNumber(MAP_KEY_FIELD_NUMBER);
        FieldDescriptor valueField = entryType.findFieldByNumber(MAP_VALUE_FIELD_NUMBER);
        for (int i = 0; i < count; i++) {
            Message entry = (Message) message.getRepeatedField(field, i);
            Object key = entry.getField(keyField);
            Object value = entry.getField(valueField);
            String entryPath = path + subscript(key);
            String keyPath = entryPath + MAP_KEY_SUFFIX;
            boolean skipEntryValue = false;
            for (FieldConstraints c : constraints) {
                MapConstraints m = c.map().orElse(null);
                if (m == null) {
                    continue;
                }
                FieldConstraints keyRules = m.keys().orElse(null);
                if (keyRules != null && !skipValue(keyRules, key, keyField)) {
                    applyFieldConstraints(keyField, keyRules, key, keyPath, violations, evaluatedAt);
                    runFieldCel(keyRules, celScalar(keyField, key), keyPath);
                }
                FieldConstraints valueRules = m.values().orElse(null);
                if (valueRules == null) {
                    continue;
                }
                if (skipValue(valueRules, value, valueField)) {
                    // A value ignored by its own rule (IGNORE_ALWAYS) skips embedded validation.
                    skipEntryValue = true;
                    continue;
                }
                applyFieldConstraints(
                        valueField, valueRules, value, entryPath, violations, evaluatedAt);
                runFieldCel(valueRules, celScalar(valueField, value), entryPath);
            }
            if (!skipEntryValue && value instanceof Message nested && !inspectOnly(constraints)) {
                // Map ancestors carry no occurrence identity for concept tags, so the walk below
                // marks itself as situated under a map value.
                validateChildren(nested, frame.enterMapValue(entryPath));
            }
        }
    }

    private static String subscript(Object key) {
        if (key instanceof String s) {
            // Escape backslash and quote so the quoted key round-trips unambiguously.
            return "[\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"]";
        }
        return "[" + key + "]";
    }

    /** Runs a field's CEL rules against an already CEL-converted {@code this} value. */
    private void runFieldCel(FieldConstraints constraints, Object celValue, String path) {
        if (constraints.cel().isEmpty()) {
            return;
        }
        // cel[N] and cel_expression[N] are indexed independently within their own repeated field;
        // predefined rules carry an explicit extension-shaped rule path instead.
        Map<String, Integer> next = new HashMap<>();
        CelEvaluator evaluator = compiler.fieldEvaluator();
        for (CelConstraint rule : constraints.cel()) {
            String rulePath = rule.rulePath();
            if (rulePath.isEmpty()) {
                int i = next.merge(rule.celField(), 1, Integer::sum) - 1;
                rulePath = rule.celField() + "[" + i + "]";
            }
            evalCel(evaluator, rule, celValue, path, rulePath, violations, evaluatedAt);
        }
    }

    private void validateMessageRules(
            Message message, Descriptor descriptor, CompiledRules rules, String path) {
        for (MessageConstraints constraints : rules.messages()) {
            // Message-level CEL rules report no FieldRules rule path, and top-level violations
            // carry an empty field path because the rule targets the message itself.
            CelEvaluator evaluator = compiler.messageEvaluator(descriptor);
            for (CelConstraint rule : constraints.cel()) {
                evalCel(evaluator, rule, message, path, "", violations, evaluatedAt);
            }
            for (MessageConstraints.Oneof oneof : constraints.oneofs()) {
                validateMessageOneof(message, descriptor, oneof, path);
            }
            for (String oneofName : constraints.requiredOneofs()) {
                validateRequiredOneof(message, descriptor, oneofName, path);
            }
        }
        if (CatalogChecks.POSTAL_ADDRESS_TYPE.equals(descriptor.getFullName())) {
            catalogs.applyPostalGrammar(message, descriptor, path, violations);
        }
    }

    /**
     * A real protobuf oneof marked {@code required}: exactly one member must be set. The violation
     * reports {@code required} on the oneof name itself (a bare {@code field_name} path element).
     */
    private void validateRequiredOneof(
            Message message, Descriptor descriptor, String oneofName, String path) {
        var oneof = descriptor.getRealOneofs().stream()
                .filter(o -> o.getName().equals(oneofName))
                .findFirst()
                .orElseThrow(() -> new RuleCompilationException(
                        "oneof " + oneofName + " not found in message " + descriptor.getFullName()));
        if (!message.hasOneof(oneof)) {
            String oneofPath = path.isEmpty() ? oneofName : path + "." + oneofName;
            violations.add(new ValidationResult.Violation(
                    oneofPath, REQUIRED_RULE_ID, "exactly one field is required in oneof"));
        }
    }

    /**
     * A message-level {@code oneof} rule: at most one member may be populated, and when
     * {@code required} at least one must be. Both failures report {@code message.oneof} on the
     * message path with the member list spelled out, matching protovalidate's wording.
     */
    private void validateMessageOneof(
            Message message, Descriptor descriptor, MessageConstraints.Oneof oneof, String path) {
        int populated = 0;
        for (String name : oneof.fields()) {
            FieldDescriptor fd = descriptor.findFieldByName(name);
            if (fd == null) {
                throw new RuleCompilationException(
                        "field " + name + " not found in message " + descriptor.getFullName());
            }
            if (isPresent(message, fd)) {
                populated++;
            }
        }
        String members = String.join(", ", oneof.fields());
        if (populated > 1) {
            violations.add(new ValidationResult.Violation(
                    path, MESSAGE_ONEOF_RULE_ID, "only one of " + members + " can be set"));
        } else if (oneof.required() && populated == 0) {
            violations.add(new ValidationResult.Violation(
                    path, MESSAGE_ONEOF_RULE_ID, "one of " + members + " must be set"));
        }
    }

    /** Whether an element (repeated item, map key/value) is skipped by its own ignore mode. */
    private static boolean skipValue(
            FieldConstraints constraints, Object value, FieldDescriptor field) {
        return switch (constraints.ignore()) {
            case ALWAYS -> true;
            case IF_ZERO_VALUE -> isZeroValue(value, field);
            case UNSPECIFIED -> false;
        };
    }

    private static boolean isZeroValue(Object value, FieldDescriptor field) {
        return switch (field.getJavaType()) {
            case INT -> (Integer) value == 0;
            case LONG -> (Long) value == 0L;
            case FLOAT -> (Float) value == 0f;
            case DOUBLE -> (Double) value == 0d;
            case BOOLEAN -> !((Boolean) value);
            case STRING -> ((String) value).isEmpty();
            case BYTE_STRING -> ((ByteString) value).isEmpty();
            case ENUM -> ((EnumValueDescriptor) value).getNumber() == 0;
            case MESSAGE -> false;
        };
    }

    /** The strongest ignore mode declared across a field's rule sources. */
    private static IgnoreMode effectiveIgnore(List<FieldConstraints> constraints) {
        IgnoreMode mode = IgnoreMode.UNSPECIFIED;
        for (FieldConstraints c : constraints) {
            if (c.ignore().ordinal() > mode.ordinal()) {
                mode = c.ignore();
            }
        }
        return mode;
    }

    private static boolean isPresent(Message message, FieldDescriptor field) {
        if (field.isRepeated()) {
            return message.getRepeatedFieldCount(field) > 0;
        }
        if (field.hasPresence()) {
            return message.hasField(field);
        }
        Object value = message.getField(field);
        return switch (field.getJavaType()) {
            case STRING -> value instanceof String s && !s.isEmpty();
            case BYTE_STRING -> value instanceof ByteString b && !b.isEmpty();
            case MESSAGE -> message.hasField(field);
            case ENUM -> ((EnumValueDescriptor) value).getNumber() != 0;
            case BOOLEAN -> (Boolean) value;
            case INT, LONG -> ((Number) value).longValue() != 0L;
            // Bitwise comparison so -0.0 counts as set (its raw bits differ from +0.0).
            case FLOAT, DOUBLE ->
                    Double.doubleToRawLongBits(((Number) value).doubleValue()) != 0L;
            default -> true;
        };
    }
}
