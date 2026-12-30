package ai.protomolt.proto.actions.toolkit;

import ai.protomolt.proto.actions.Reply;
import ai.protomolt.proto.meta.DescriptorMetadata;
import ai.protomolt.proto.search.index.spi.IndexMappingException;
import ai.protomolt.proto.search.index.spi.MapMode;
import ai.protomolt.proto.search.index.spi.ProtoOptionsIndexingHintSource;
import ai.protomolt.proto.search.index.spi.ResolvedFieldHint;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.RuleCompilationException;
import ai.protomolt.proto.validate.model.FieldConstraints;
import ai.protomolt.proto.validate.model.IgnoreMode;
import ai.protomolt.proto.validate.spi.ValidationRuleSource;
import ai.protomolt.proto.validate.spi.ValidationRuleSources;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.GenericDescriptor;
import com.google.protobuf.Message;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;

/** One descriptor walk per request. Reachability includes synthetic map entries, diagnostics exclude them. */
final class SchemaLint {
    private enum Severity { FATAL, ERROR, WARNING }

    private enum Rule {
        SOURCE("source.unresolved", Severity.FATAL, "Cannot resolve schema: %s"),
        TARGET("target.unknown", Severity.FATAL, "Unknown lint target: %s"),
        DESCRIPTION("meta.description", Severity.WARNING, "Add a meta.v1 description to this %s."),
        UNUSED("type.unused", Severity.WARNING, "This %s is unreachable from the entry types."),
        INDEX("index.missing", Severity.WARNING, "Declare an indexing hint for this searchable field."),
        DISABLED("index.disabled", Severity.ERROR, "This searchable field disables indexing."),
        INVALID_INDEX("index.invalid", Severity.ERROR, "Invalid index hint: %s"),
        INVALID_RULE("validation.invalid", Severity.ERROR, "Invalid field rule: %s"),
        BOUNDS("validation.bounds", Severity.ERROR, "The declared %s constraints cannot all hold.");

        final String id;
        final Severity severity;
        final String template;

        Rule(String id, Severity severity, String template) {
            this.id = id;
            this.severity = severity;
            this.template = template;
        }
    }

    private final Reply report;
    private final List<ValidationRuleSource> rules = ValidationRuleSources.defaults();
    private final ProtoOptionsIndexingHintSource hints = new ProtoOptionsIndexingHintSource();

    SchemaLint(Reply report) {
        this.report = report;
    }

    Message unresolved(String file, String reason) {
        issue(Rule.SOURCE, file.isBlank() ? "<schema>" : file, "/schema", reason);
        return report.build();
    }

    Message inspect(List<FileDescriptor> files, List<String> entries, List<String> searchableFields) {
        var declarations = new ArrayList<GenericDescriptor>();
        var roots = new ArrayDeque<GenericDescriptor>();
        for (var file : files) {
            for (var message : file.getMessageTypes()) {
                collect(message, declarations);
            }
            declarations.addAll(file.getEnumTypes());
            for (var service : file.getServices()) {
                for (var method : service.getMethods()) {
                    roots.add(method.getInputType());
                    roots.add(method.getOutputType());
                }
            }
        }
        // Libraries without an RPC surface may export any top-level type.
        if (entries.isEmpty() && roots.isEmpty()) {
            for (var file : files) {
                roots.addAll(file.getMessageTypes());
                roots.addAll(file.getEnumTypes());
            }
        }
        Set<String> missing = new TreeSet<>(entries);
        for (var type : declarations) {
            if (missing.remove(type.getFullName())) {
                roots.add(type);
            }
        }
        for (String name : missing) {
            issue(Rule.TARGET, "<request>", "/entryTypes", name);
        }
        Set<GenericDescriptor> used = reachable(roots);
        Set<String> searchable = new TreeSet<>(searchableFields);
        for (var type : declarations) {
            boolean messageType = type instanceof Descriptor;
            if (!used.contains(type)) {
                issue(Rule.UNUSED, type, messageType ? "message" : "enum");
            }
            if (type instanceof Descriptor message) {
                if (DescriptorMetadata.message(message).map(m -> m.getDescription().isBlank()).orElse(true)) {
                    issue(Rule.DESCRIPTION, message, "message");
                }
                for (var field : message.getFields()) {
                    inspectField(field, searchable.remove(field.getFullName()));
                }
            }
        }
        for (String name : searchable) {
            issue(Rule.TARGET, "<request>", "/searchableFields", name);
        }
        return report.build();
    }

    private static void collect(Descriptor message, List<GenericDescriptor> declarations) {
        if (message.getOptions().getMapEntry()) {
            return;
        }
        declarations.add(message);
        declarations.addAll(message.getEnumTypes());
        for (var nested : message.getNestedTypes()) {
            collect(nested, declarations);
        }
    }

    private static Set<GenericDescriptor> reachable(ArrayDeque<GenericDescriptor> pending) {
        var reached = new HashSet<GenericDescriptor>();
        while (!pending.isEmpty()) {
            var type = pending.removeFirst();
            if (reached.add(type) && type instanceof Descriptor message) {
                for (var field : message.getFields()) {
                    switch (field.getJavaType()) {
                        case MESSAGE -> pending.add(field.getMessageType());
                        case ENUM -> pending.add(field.getEnumType());
                        default -> { }
                    }
                }
            }
        }
        return reached;
    }

    private void inspectField(FieldDescriptor field, boolean searchable) {
        var meta = DescriptorMetadata.field(field);
        if (meta.map(m -> m.getDescription().isBlank()).orElse(true)) {
            issue(Rule.DESCRIPTION, field, "field");
        }
        if (searchable || meta.map(m -> m.getLabelsOrDefault("searchable", "").equals("true")).orElse(false)) {
            inspectIndex(field);
        }
        var applicable = new ArrayList<FieldConstraints>();
        for (var source : rules) {
            try {
                source.fieldConstraints(field).ifPresent(applicable::add);
            } catch (RuleCompilationException e) {
                issue(Rule.INVALID_RULE, field, e.getMessage());
            }
        }
        if (applicable.stream().noneMatch(c -> c.ignore() == IgnoreMode.ALWAYS)) {
            applicable.forEach(c -> bounds(field, c));
        }
    }

    private void inspectIndex(FieldDescriptor field) {
        Optional<ResolvedFieldHint> hint;
        try {
            hint = hints.resolve(field);
        } catch (IndexMappingException | IllegalArgumentException e) {
            issue(Rule.INVALID_INDEX, field, e.getMessage());
            return;
        }
        if (hint.isEmpty()) {
            issue(Rule.INDEX, field);
            return;
        }
        var resolved = hint.get();
        if (!resolved.indexed() || resolved.isSkip()
                || (field.isMapField() && resolved.mapMode() == MapMode.SKIP)) {
            issue(Rule.DISABLED, field);
        }
    }

    private void bounds(FieldDescriptor field, FieldConstraints c) {
        if (field.isMapField()) {
            c.map().ifPresent(m -> {
                size(field, "pair count", OptionalLong.empty(), m.minPairs(), m.maxPairs());
                var entry = field.getMessageType();
                m.keys().ifPresent(key -> scalarBounds(field, entry.findFieldByNumber(1), key, "key "));
                m.values().ifPresent(value -> scalarBounds(field, entry.findFieldByNumber(2), value, "value "));
            });
        } else if (field.isRepeated()) {
            c.repeated().ifPresent(r -> {
                size(field, "item count", OptionalLong.empty(), r.minItems(), r.maxItems());
                r.items().ifPresent(item -> scalarBounds(field, field, item, "item "));
            });
        } else {
            scalarBounds(field, field, c, "");
        }
    }

    // Report map key and value diagnostics against the declared field, never a synthetic entry.
    private void scalarBounds(FieldDescriptor location, FieldDescriptor scalar, FieldConstraints c, String target) {
        if (c.ignore() == IgnoreMode.ALWAYS) {
            return;
        }
        switch (ProtoValidator.validationType(scalar)) {
            case STRING -> c.string().ifPresent(s -> {
                size(location, target + "character count", s.len(), s.minLen(), s.maxLen());
                size(location, target + "UTF-8 byte count", s.lenBytes(), s.minBytes(), s.maxBytes());
            });
            case BYTE_STRING -> c.bytes().ifPresent(b ->
                    size(location, target + "byte count", b.len(), b.minLen(), b.maxLen()));
            default -> { }
        }
    }

    private void size(FieldDescriptor field, String unit, OptionalLong exact, OptionalLong min, OptionalLong max) {
        long low = Math.max(0, min.orElse(0));
        long high = max.orElse(Long.MAX_VALUE);
        if (low > high || exact.isPresent() && (exact.getAsLong() < low || exact.getAsLong() > high)) {
            issue(Rule.BOUNDS, field, unit);
        }
    }

    private void issue(Rule rule, GenericDescriptor element, String... args) {
        issue(rule, element.getFile().getName(), element.getFullName(), args);
    }

    private void issue(Rule rule, String file, String path, String... args) {
        report.append("issues").set("ruleId", rule.id).set("severity", "LINT_SEVERITY_" + rule.severity)
                .set("message", rule.template.formatted((Object[]) args)).set("file", file).set("path", path).build();
    }
}
