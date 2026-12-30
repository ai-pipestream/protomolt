package ai.protomolt.proto.actions.toolkit;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.actions.Fields;
import ai.protomolt.proto.actions.ProtoAction;
import ai.protomolt.proto.actions.Reply;
import ai.protomolt.proto.actions.SchemaResolver;
import ai.protomolt.proto.actions.Scopes;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Message;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Lints the selected declarations while keeping imports available for linking. */
final class LintSchemaAction implements ProtoAction {
    @Override public String name() { return "lint-schema"; }
    @Override public String requiredScope() { return Scopes.SCHEMA_READ; }
    @Override public String description() {
        return "Check a schema or registered file subject for missing descriptions, missing index hints, "
                + "unreachable types and conflicting validation rules. Returns typed issues with locations.";
    }
    @Override public Descriptor requestType() { return CatalogContract.request("LintSchemaRequest"); }
    @Override public Descriptor responseType() { return CatalogContract.response("LintSchemaResponse"); }

    @Override
    public Message execute(Message input, ActionContext context) throws ActionException {
        String subject = Fields.string(input, "subject");
        var lint = new SchemaLint(Reply.of(responseType()));
        List<FileDescriptor> files;
        if (Fields.has(input, "schema")) {
            Message source = Fields.message(input, "schema");
            String root = Fields.string(source, "root");
            if (Fields.map(source, "sources").keySet().stream().anyMatch(String::isBlank)) {
                return lint.unresolved("", "Every source must have an import path.");
            }
            SchemaResolver.ResolvedSchema schema;
            try {
                schema = SchemaResolver.resolve(input, "schema", context);
            } catch (ActionException failure) {
                if (!Set.of("invalid-input", "unknown-type", "compile-failed").contains(failure.code())) {
                    throw failure;
                }
                return lint.unresolved(root, failure.getMessage());
            }
            // Linked files are keyed by path. Check the original set before selecting a target.
            var paths = new HashSet<String>();
            for (var file : schema.descriptorSet().getFileList()) {
                if (file.getName().isBlank()) {
                    return lint.unresolved("", "Every descriptor must have an import path.");
                }
                if (!paths.add(file.getName())) {
                    return lint.unresolved(file.getName(), "Duplicate descriptor import path.");
                }
            }
            if (subject.isEmpty() && !Fields.string(source, "type").isEmpty()) {
                subject = schema.defaultMessage().getFile().getName();
            }
            files = select(schema.files(), subject.isEmpty() ? root : subject);
        } else if (!subject.isBlank()) {
            files = select(context.registry().registeredDescriptors().stream()
                    .map(Descriptor::getFile).distinct().toList(), subject);
        } else {
            return lint.unresolved("", "Supply a schema or a registered file subject.");
        }
        if (files.isEmpty()) {
            return lint.unresolved(subject, "No matching file in the schema or descriptor registry.");
        }
        if (!subject.isEmpty() && files.size() > 1) {
            return lint.unresolved(subject, "Multiple registered files have this import path.");
        }
        return lint.inspect(files, Fields.strings(input, "entryTypes"), Fields.strings(input, "searchableFields"));
    }

    private static List<FileDescriptor> select(List<FileDescriptor> files, String subject) {
        if (!subject.isEmpty()) {
            return files.stream().filter(file -> subject.equals(file.getName())).toList();
        }
        Set<String> imports = files.stream().flatMap(file -> file.getDependencies().stream())
                .map(FileDescriptor::getName).collect(Collectors.toSet());
        return files.stream().filter(file -> !imports.contains(file.getName()))
                .sorted(Comparator.comparing(FileDescriptor::getName)).toList();
    }
}
