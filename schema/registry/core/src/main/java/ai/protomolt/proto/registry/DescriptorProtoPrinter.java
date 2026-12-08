package ai.protomolt.proto.registry;

import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.Descriptors.OneofDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Deterministic {@code .proto} source renderer over linked {@link FileDescriptor}s.
 *
 * <p>Preserves syntax ({@code proto2}, {@code proto3}, {@code edition}), package declarations,
 * imports (including {@code import public}), standard and custom options resolved from the
 * descriptor universe, messages, nested types, map fields, {@code oneof}s, proto3 {@code optional}
 * fields, reserved ranges and names, extensions, enums, and gRPC services. Proto2 {@code group}
 * fields are rejected upstream by {@code BinaryDescriptorValidator} (the text toolchain cannot
 * parse {@code group} syntax back), so the renderer never receives them via supported flows.</p>
 */
public final class DescriptorProtoPrinter {

    private static final int PROTO_MAX_FIELD_NUMBER = 536_870_911;

    private DescriptorProtoPrinter() {
    }

    /**
     * Renders {@code file} to deterministic {@code .proto} text using {@code universe} to decode
     * custom option extensions.
     *
     * @param file     linked file descriptor to render
     * @param universe linked file descriptors supplying custom option extensions
     * @return compilable {@code .proto} source text
     */
    public static String print(FileDescriptor file, Collection<FileDescriptor> universe) {
        Objects.requireNonNull(file, "file");
        Objects.requireNonNull(universe, "universe");
        ExtensionRegistry registry = buildExtensionRegistry(universe);
        StringBuilder out = new StringBuilder(512);
        FileDescriptorProto proto = file.toProto();
        String syntax = effectiveSyntax(proto);

        appendSyntaxHeader(out, proto, syntax);
        if (!file.getPackage().isEmpty()) {
            out.append("\npackage ").append(file.getPackage()).append(";\n");
        }
        appendImports(out, proto);
        appendOptionStatements(out, "", proto.getOptions(), registry, Set.of());

        for (EnumDescriptor enumType : file.getEnumTypes()) {
            out.append('\n');
            appendEnum(out, "", enumType, registry);
        }
        for (Descriptor message : file.getMessageTypes()) {
            out.append('\n');
            appendMessage(out, "", message, syntax, registry);
        }
        appendExtensions(out, "", file.getExtensions(), syntax, registry);
        for (ServiceDescriptor service : file.getServices()) {
            out.append('\n');
            appendService(out, "", service, registry);
        }
        return out.toString();
    }

    private static String effectiveSyntax(FileDescriptorProto proto) {
        if ("editions".equals(proto.getSyntax())) {
            return "editions";
        }
        if ("proto3".equals(proto.getSyntax())) {
            return "proto3";
        }
        return "proto2";
    }

    private static void appendSyntaxHeader(
            StringBuilder out,
            FileDescriptorProto proto,
            String syntax) {
        if ("editions".equals(syntax) && proto.hasEdition()) {
            String editionName = proto.getEdition().name();
            String prefix = "EDITION_";
            String value = editionName.startsWith(prefix)
                    ? editionName.substring(prefix.length())
                    : editionName;
            out.append("edition = \"").append(value).append("\";\n");
            return;
        }
        out.append("syntax = \"").append(syntax).append("\";\n");
    }

    private static void appendImports(StringBuilder out, FileDescriptorProto proto) {
        if (proto.getDependencyCount() == 0) {
            return;
        }
        Set<Integer> publicIndices = new HashSet<>(proto.getPublicDependencyList());
        Set<Integer> weakIndices = new HashSet<>(proto.getWeakDependencyList());
        out.append('\n');
        for (int i = 0; i < proto.getDependencyCount(); i++) {
            out.append("import ");
            if (publicIndices.contains(i)) {
                out.append("public ");
            } else if (weakIndices.contains(i)) {
                out.append("weak ");
            }
            out.append('"').append(escapeText(proto.getDependency(i))).append("\";\n");
        }
    }

    private static void appendMessage(
            StringBuilder out,
            String indent,
            Descriptor message,
            String syntax,
            ExtensionRegistry registry) {
        if (message.getOptions().getMapEntry()) {
            return;
        }
        out.append(indent).append("message ").append(message.getName()).append(" {\n");
        String inner = indent + "  ";
        DescriptorProto proto = message.toProto();

        appendOptionStatements(out, inner, proto.getOptions(), registry, Set.of("map_entry"));
        appendMessageReserved(out, inner, proto);
        appendExtensionRanges(out, inner, proto);

        for (EnumDescriptor nestedEnum : message.getEnumTypes()) {
            appendEnum(out, inner, nestedEnum, registry);
        }
        for (Descriptor nestedMessage : message.getNestedTypes()) {
            if (!nestedMessage.getOptions().getMapEntry()) {
                appendMessage(out, inner, nestedMessage, syntax, registry);
            }
        }

        Set<OneofDescriptor> emittedOneofs = new HashSet<>();
        for (FieldDescriptor field : message.getFields()) {
            OneofDescriptor realOneof = field.getRealContainingOneof();
            if (realOneof != null) {
                if (emittedOneofs.add(realOneof)) {
                    appendOneof(out, inner, realOneof, syntax, registry);
                }
            } else {
                appendField(out, inner, field, syntax, registry);
            }
        }
        appendExtensions(out, inner, message.getExtensions(), syntax, registry);
        out.append(indent).append("}\n");
    }

    private static void appendOneof(
            StringBuilder out,
            String indent,
            OneofDescriptor oneof,
            String syntax,
            ExtensionRegistry registry) {
        out.append(indent).append("oneof ").append(oneof.getName()).append(" {\n");
        String inner = indent + "  ";
        appendOptionStatements(out, inner, oneof.toProto().getOptions(), registry, Set.of());
        for (FieldDescriptor field : oneof.getFields()) {
            appendField(out, inner, field, syntax, registry);
        }
        out.append(indent).append("}\n");
    }

    private static void appendField(
            StringBuilder out,
            String indent,
            FieldDescriptor field,
            String syntax,
            ExtensionRegistry registry) {
        if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                && field.getType() == FieldDescriptor.Type.GROUP) {
            // Unreachable via supported flows: BinaryDescriptorValidator rejects proto2 groups
            // because the text toolchain cannot parse 'group' syntax back. Dropping here would
            // silently lose fields, so any future caller that bypasses validation must handle
            // groups explicitly instead of extending this branch.
            return;
        }
        out.append(indent);
        if (field.isMapField()) {
            Descriptor entry = field.getMessageType();
            FieldDescriptor keyField = entry.findFieldByNumber(1);
            FieldDescriptor valueField = entry.findFieldByNumber(2);
            out.append("map<")
                    .append(typeName(keyField, field.getFile()))
                    .append(", ")
                    .append(typeName(valueField, field.getFile()))
                    .append("> ");
        } else {
            if (field.getRealContainingOneof() == null) {
                appendFieldLabel(out, field, syntax);
            }
            out.append(typeName(field, field.getFile())).append(' ');
        }
        out.append(field.getName()).append(" = ").append(field.getNumber());

        List<String> inlineOptions = collectFieldInlineOptions(field, syntax, registry);
        if (!inlineOptions.isEmpty()) {
            out.append(" [").append(String.join(", ", inlineOptions)).append(']');
        }
        out.append(";\n");
    }

    private static void appendFieldLabel(
            StringBuilder out,
            FieldDescriptor field,
            String syntax) {
        if (field.isRepeated()) {
            out.append("repeated ");
            return;
        }
        if ("proto2".equals(syntax)) {
            out.append(field.isRequired() ? "required " : "optional ");
        } else if ("proto3".equals(syntax) && field.toProto().getProto3Optional()) {
            out.append("optional ");
        }
    }

    private static List<String> collectFieldInlineOptions(
            FieldDescriptor field,
            String syntax,
            ExtensionRegistry registry) {
        List<String> items = new ArrayList<>();
        FieldDescriptorProto proto = field.toProto();
        if ("proto2".equals(syntax) && proto.hasDefaultValue() && !field.isRepeated()) {
            items.add("default = " + formatDefaultValue(field, proto.getDefaultValue()));
        }
        if (proto.hasJsonName() && !proto.getJsonName().equals(defaultJsonName(field.getName()))) {
            items.add("json_name = \"" + escapeText(proto.getJsonName()) + "\"");
        }
        items.addAll(formatOptionAssignments(proto.getOptions(), registry, Set.of()));
        return items;
    }

    private static void appendExtensions(
            StringBuilder out,
            String indent,
            List<FieldDescriptor> extensions,
            String syntax,
            ExtensionRegistry registry) {
        for (FieldDescriptor ext : extensions) {
            out.append(indent)
                    .append("extend ")
                    .append(ext.getContainingType().getFullName())
                    .append(" {\n");
            appendField(out, indent + "  ", ext, syntax, registry);
            out.append(indent).append("}\n");
        }
    }

    private static void appendEnum(
            StringBuilder out,
            String indent,
            EnumDescriptor enumType,
            ExtensionRegistry registry) {
        out.append(indent).append("enum ").append(enumType.getName()).append(" {\n");
        String inner = indent + "  ";
        EnumDescriptorProto proto = enumType.toProto();
        appendOptionStatements(out, inner, proto.getOptions(), registry, Set.of());
        appendEnumReserved(out, inner, proto);
        for (EnumValueDescriptor value : enumType.getValues()) {
            out.append(inner).append(value.getName()).append(" = ").append(value.getNumber());
            List<String> opts = formatOptionAssignments(
                    value.toProto().getOptions(), registry, Set.of());
            if (!opts.isEmpty()) {
                out.append(" [").append(String.join(", ", opts)).append(']');
            }
            out.append(";\n");
        }
        out.append(indent).append("}\n");
    }

    private static void appendService(
            StringBuilder out,
            String indent,
            ServiceDescriptor service,
            ExtensionRegistry registry) {
        out.append(indent).append("service ").append(service.getName()).append(" {\n");
        String inner = indent + "  ";
        appendOptionStatements(out, inner, service.toProto().getOptions(), registry, Set.of());
        for (MethodDescriptor method : service.getMethods()) {
            out.append(inner).append("rpc ").append(method.getName()).append('(');
            if (method.isClientStreaming()) {
                out.append("stream ");
            }
            out.append(qualifiedType(method.getInputType().getFullName(), service.getFile()))
                    .append(") returns (");
            if (method.isServerStreaming()) {
                out.append("stream ");
            }
            out.append(qualifiedType(method.getOutputType().getFullName(), service.getFile()))
                    .append(')');
            List<String> methodOpts = formatOptionAssignments(
                    method.toProto().getOptions(), registry, Set.of());
            if (methodOpts.isEmpty()) {
                out.append(";\n");
            } else {
                out.append(" {\n");
                for (String opt : methodOpts) {
                    out.append(inner).append("  option ").append(opt).append(";\n");
                }
                out.append(inner).append("}\n");
            }
        }
        out.append(indent).append("}\n");
    }

    private static void appendMessageReserved(
            StringBuilder out,
            String indent,
            DescriptorProto proto) {
        if (proto.getReservedRangeCount() > 0) {
            List<String> ranges = new ArrayList<>(proto.getReservedRangeCount());
            for (DescriptorProto.ReservedRange range : proto.getReservedRangeList()) {
                int inclusiveEnd = range.getEnd() - 1;
                if (range.getStart() == inclusiveEnd) {
                    ranges.add(Integer.toString(range.getStart()));
                } else if (inclusiveEnd >= PROTO_MAX_FIELD_NUMBER) {
                    ranges.add(range.getStart() + " to max");
                } else {
                    ranges.add(range.getStart() + " to " + inclusiveEnd);
                }
            }
            out.append(indent).append("reserved ").append(String.join(", ", ranges)).append(";\n");
        }
        if (proto.getReservedNameCount() > 0) {
            List<String> names = new ArrayList<>(proto.getReservedNameCount());
            for (String name : proto.getReservedNameList()) {
                names.add("\"" + escapeText(name) + "\"");
            }
            out.append(indent).append("reserved ").append(String.join(", ", names)).append(";\n");
        }
    }

    private static void appendExtensionRanges(
            StringBuilder out,
            String indent,
            DescriptorProto proto) {
        for (DescriptorProto.ExtensionRange range : proto.getExtensionRangeList()) {
            int inclusiveEnd = range.getEnd() - 1;
            out.append(indent).append("extensions ").append(range.getStart());
            if (inclusiveEnd > range.getStart()) {
                out.append(" to ")
                        .append(inclusiveEnd >= PROTO_MAX_FIELD_NUMBER
                                ? "max"
                                : Integer.toString(inclusiveEnd));
            }
            out.append(";\n");
        }
    }

    private static void appendEnumReserved(
            StringBuilder out,
            String indent,
            EnumDescriptorProto proto) {
        if (proto.getReservedRangeCount() > 0) {
            List<String> ranges = new ArrayList<>(proto.getReservedRangeCount());
            for (EnumDescriptorProto.EnumReservedRange range : proto.getReservedRangeList()) {
                if (range.getStart() == range.getEnd()) {
                    ranges.add(Integer.toString(range.getStart()));
                } else if (range.getEnd() == Integer.MAX_VALUE) {
                    ranges.add(range.getStart() + " to max");
                } else {
                    ranges.add(range.getStart() + " to " + range.getEnd());
                }
            }
            out.append(indent).append("reserved ").append(String.join(", ", ranges)).append(";\n");
        }
        if (proto.getReservedNameCount() > 0) {
            List<String> names = new ArrayList<>(proto.getReservedNameCount());
            for (String name : proto.getReservedNameList()) {
                names.add("\"" + escapeText(name) + "\"");
            }
            out.append(indent).append("reserved ").append(String.join(", ", names)).append(";\n");
        }
    }

    private static void appendOptionStatements(
            StringBuilder out,
            String indent,
            Message options,
            ExtensionRegistry registry,
            Set<String> ignoredFieldNames) {
        List<String> assignments = formatOptionAssignments(options, registry, ignoredFieldNames);
        if (assignments.isEmpty()) {
            return;
        }
        if (indent.isEmpty()) {
            out.append('\n');
        }
        for (String assignment : assignments) {
            out.append(indent).append("option ").append(assignment).append(";\n");
        }
    }

    private static List<String> formatOptionAssignments(
            Message options,
            ExtensionRegistry registry,
            Set<String> ignoredFieldNames) {
        if (options == null) {
            return List.of();
        }
        ByteString serialized = options.toByteString();
        if (serialized.isEmpty()) {
            return List.of();
        }
        Descriptor targetDescriptor = resolveOptionsDescriptor(
                options.getDescriptorForType(), registry);
        DynamicMessage decoded;
        try {
            decoded = DynamicMessage.parseFrom(targetDescriptor, serialized, registry);
        } catch (InvalidProtocolBufferException e) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        for (Map.Entry<FieldDescriptor, Object> entry : decoded.getAllFields().entrySet()) {
            FieldDescriptor field = entry.getKey();
            if (!field.isExtension() && ignoredFieldNames.contains(field.getName())) {
                continue;
            }
            String optionName = field.isExtension()
                    ? "(" + field.getFullName() + ")"
                    : field.getName();
            if (field.isRepeated()) {
                List<?> values = (List<?>) entry.getValue();
                for (Object item : values) {
                    out.add(optionName + " = " + formatOptionValue(field, item));
                }
            } else {
                out.add(optionName + " = " + formatOptionValue(field, entry.getValue()));
            }
        }
        return out;
    }

    private static Descriptor resolveOptionsDescriptor(
            Descriptor fallback,
            ExtensionRegistry registry) {
        // {@code FieldDescriptor.getContainingType()} on an extension returns the extended type,
        // never the lexical scope, so decoding against the options message itself is exact and a
        // registry lookup cannot yield a different descriptor.
        return fallback;
    }

    private static String formatOptionValue(FieldDescriptor field, Object value) {
        return switch (field.getType()) {
            case STRING -> "\"" + escapeText((String) value) + "\"";
            case BYTES -> "\"" + escapeBytes((ByteString) value) + "\"";
            case ENUM -> ((EnumValueDescriptor) value).getName();
            case UINT32, FIXED32 -> Integer.toUnsignedString((Integer) value);
            case UINT64, FIXED64 -> Long.toUnsignedString((Long) value);
            case MESSAGE -> formatMessageLiteral((Message) value);
            default -> String.valueOf(value);
        };
    }

    private static String formatMessageLiteral(Message message) {
        List<String> parts = new ArrayList<>();
        for (Map.Entry<FieldDescriptor, Object> entry : message.getAllFields().entrySet()) {
            FieldDescriptor field = entry.getKey();
            String key = field.isExtension() ? "[" + field.getFullName() + "]" : field.getName();
            if (field.isRepeated()) {
                for (Object item : (List<?>) entry.getValue()) {
                    parts.add(key + ": " + formatOptionValue(field, item));
                }
            } else {
                parts.add(key + ": " + formatOptionValue(field, entry.getValue()));
            }
        }
        return parts.isEmpty() ? "{}" : "{ " + String.join(", ", parts) + " }";
    }

    private static String formatDefaultValue(FieldDescriptor field, String rawDefault) {
        return switch (field.getType()) {
            case STRING -> "\"" + escapeText(rawDefault) + "\"";
            case BYTES -> "\"" + rawDefault + "\"";
            default -> rawDefault;
        };
    }

    private static String typeName(FieldDescriptor field, FileDescriptor enclosingFile) {
        return switch (field.getType()) {
            case DOUBLE -> "double";
            case FLOAT -> "float";
            case INT64 -> "int64";
            case UINT64 -> "uint64";
            case INT32 -> "int32";
            case FIXED64 -> "fixed64";
            case FIXED32 -> "fixed32";
            case BOOL -> "bool";
            case STRING -> "string";
            case BYTES -> "bytes";
            case UINT32 -> "uint32";
            case SFIXED32 -> "sfixed32";
            case SFIXED64 -> "sfixed64";
            case SINT32 -> "sint32";
            case SINT64 -> "sint64";
            case ENUM -> qualifiedType(field.getEnumType().getFullName(), enclosingFile);
            case MESSAGE, GROUP -> qualifiedType(field.getMessageType().getFullName(), enclosingFile);
        };
    }

    private static String qualifiedType(String fullName, FileDescriptor enclosingFile) {
        String pkg = enclosingFile.getPackage();
        if (!pkg.isEmpty() && fullName.startsWith(pkg + ".")) {
            String local = fullName.substring(pkg.length() + 1);
            if (local.indexOf('.') < 0) {
                return local;
            }
        }
        int dot = fullName.indexOf('.');
        String firstSegment = dot < 0 ? fullName : fullName.substring(0, dot);
        if (enclosingFile.findMessageTypeByName(firstSegment) != null
                || enclosingFile.findEnumTypeByName(firstSegment) != null) {
            return "." + fullName;
        }
        return fullName;
    }

    private static String defaultJsonName(String protoFieldName) {
        StringBuilder out = new StringBuilder(protoFieldName.length());
        boolean upperNext = false;
        for (int i = 0; i < protoFieldName.length(); i++) {
            char c = protoFieldName.charAt(i);
            if (c == '_') {
                upperNext = true;
            } else if (upperNext) {
                out.append(c >= 'a' && c <= 'z' ? (char) (c - 'a' + 'A') : c);
                upperNext = false;
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }

    private static ExtensionRegistry buildExtensionRegistry(Collection<FileDescriptor> universe) {
        ExtensionRegistry registry = ExtensionRegistry.newInstance();
        Set<String> seen = new HashSet<>();
        for (FileDescriptor file : universe) {
            collectExtensions(file, registry, seen);
        }
        return registry;
    }

    private static void collectExtensions(
            FileDescriptor file,
            ExtensionRegistry registry,
            Set<String> seen) {
        if (!seen.add(file.getName())) {
            return;
        }
        for (FileDescriptor dep : file.getDependencies()) {
            collectExtensions(dep, registry, seen);
        }
        for (FieldDescriptor ext : file.getExtensions()) {
            registry.add(ext);
        }
        for (Descriptor message : file.getMessageTypes()) {
            collectMessageExtensions(message, registry);
        }
    }

    private static void collectMessageExtensions(Descriptor message, ExtensionRegistry registry) {
        for (FieldDescriptor ext : message.getExtensions()) {
            registry.add(ext);
        }
        for (Descriptor nested : message.getNestedTypes()) {
            collectMessageExtensions(nested, registry);
        }
    }

    private static String escapeText(String value) {
        StringBuilder out = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\' -> out.append("\\\\");
                case '"' -> out.append("\\\"");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> out.append(c);
            }
        }
        return out.toString();
    }

    private static String escapeBytes(ByteString bytes) {
        StringBuilder out = new StringBuilder(bytes.size());
        for (int i = 0; i < bytes.size(); i++) {
            int b = bytes.byteAt(i) & 0xFF;
            switch (b) {
                case '\\' -> out.append("\\\\");
                case '"' -> out.append("\\\"");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (b >= 0x20 && b <= 0x7E) {
                        out.append((char) b);
                    } else {
                        out.append('\\')
                                .append((char) ('0' + ((b >> 6) & 7)))
                                .append((char) ('0' + ((b >> 3) & 7)))
                                .append((char) ('0' + (b & 7)));
                    }
                }
            }
        }
        return out.toString();
    }
}
