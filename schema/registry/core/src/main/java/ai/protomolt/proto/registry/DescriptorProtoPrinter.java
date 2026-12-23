package ai.protomolt.proto.registry;

import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.FeatureSet;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.DescriptorProtos.SymbolVisibility;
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

import java.util.ArrayDeque;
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
 * imports (including {@code import public} and {@code import option}), symbol visibility,
 * standard and custom options resolved from the descriptor universe, messages, nested types, map
 * fields, {@code oneof}s, proto3 {@code optional} fields, explicit defaults, reserved ranges and
 * names, extensions, enums, and gRPC services. Proto2 {@code group} fields and editions fields
 * with delimited encoding are refused with {@link IllegalArgumentException}, because the text
 * toolchain cannot parse {@code group} syntax back; so is an explicit default in a proto3 file,
 * which proto3 has no syntax for.</p>
 *
 * <p>Every message, enum, {@code extend} and rpc type, and every custom option name, is written
 * fully qualified with a leading dot. Protobuf resolves a partly qualified name from the
 * innermost scope outwards, so a shorter form could bind to a nested type of the same name.</p>
 *
 * <p>Options are decoded against the options message the set's extensions actually extend, found
 * by full name. When the set carries its own {@code google/protobuf/descriptor.proto}, its custom
 * options extend that copy rather than the bundled one, and decoding against the bundled one would
 * drop them. Options that do not decode, options no extension of the set defines, and enum option
 * values the enum does not name are refused with {@link IllegalArgumentException} rather than left
 * out of the text.</p>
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
     * @throws IllegalArgumentException if {@code file} carries content the text cannot hold: an
     *                                  option that does not decode or is not defined, a group or
     *                                  delimited field, or a default in a proto3 file
     */
    public static String print(FileDescriptor file, Collection<FileDescriptor> universe) {
        Objects.requireNonNull(universe, "universe");
        return print(file, buildExtensionRegistry(universe));
    }

    /**
     * Renders {@code file} with a registry built once by {@link #extensionsOf(Collection)}, for
     * callers that render every file of one universe.
     */
    static String print(FileDescriptor file, ExtensionRegistry registry) {
        Objects.requireNonNull(file, "file");
        Objects.requireNonNull(registry, "registry");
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
        if (proto.getDependencyCount() == 0 && proto.getOptionDependencyCount() == 0) {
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
        for (String optionImport : proto.getOptionDependencyList()) {
            out.append("import option \"").append(escapeText(optionImport)).append("\";\n");
        }
    }

    /** The keyword of an edition 2024 symbol visibility, or nothing when none is declared. */
    private static String visibilityPrefix(SymbolVisibility visibility) {
        return switch (visibility) {
            case VISIBILITY_UNSET -> "";
            case VISIBILITY_LOCAL -> "local ";
            case VISIBILITY_EXPORT -> "export ";
        };
    }

    private static void appendMessage(
            StringBuilder out,
            String indent,
            Descriptor message,
            String syntax,
            ExtensionRegistry registry) {
        DescriptorProto proto = message.toProto();
        out.append(indent).append(visibilityPrefix(proto.getVisibility()))
                .append("message ").append(message.getName()).append(" {\n");
        String inner = indent + "  ";

        appendOptionStatements(out, inner, proto.getOptions(), registry, Set.of("map_entry"));
        appendMessageReserved(out, inner, proto);
        appendExtensionRanges(out, inner, proto, registry);

        for (EnumDescriptor nestedEnum : message.getEnumTypes()) {
            appendEnum(out, inner, nestedEnum, registry);
        }
        for (Descriptor nestedMessage : message.getNestedTypes()) {
            if (!nestedMessage.getOptions().getMapEntry()) {
                appendMessage(out, inner, nestedMessage, syntax, registry);
            } else if (message.getFields().stream().noneMatch(field -> isMapOf(field, nestedMessage))) {
                throw new IllegalArgumentException("map entry '" + nestedMessage.getFullName()
                        + "' belongs to no map field, so the text cannot hold it");
            }
        }
        for (OneofDescriptor oneof : message.getOneofs()) {
            if (oneof.getFieldCount() == 0) {
                throw new IllegalArgumentException("oneof '" + oneof.getFullName()
                        + "' has no fields, which .proto text does not allow");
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
        if (field.getType() == FieldDescriptor.Type.GROUP) {
            // BinaryDescriptorValidator refuses these first; a caller that skips it must hear
            // about the field rather than read text that lacks it.
            throw new IllegalArgumentException(
                    "field '" + field.getFullName()
                            + "' is a group or has delimited encoding, which the text cannot hold");
        }
        out.append(indent);
        if (field.isMapField()) {
            Descriptor entry = field.getMessageType();
            requirePlainMapEntry(field, entry);
            FieldDescriptor keyField = entry.findFieldByNumber(1);
            FieldDescriptor valueField = entry.findFieldByNumber(2);
            out.append("map<")
                    .append(typeName(keyField))
                    .append(", ")
                    .append(typeName(valueField))
                    .append("> ");
        } else {
            if (field.getRealContainingOneof() == null) {
                appendFieldLabel(out, field, syntax);
            }
            out.append(typeName(field)).append(' ');
        }
        out.append(field.getName()).append(" = ").append(field.getNumber());

        List<String> inlineOptions = collectFieldInlineOptions(field, syntax, registry);
        if (!inlineOptions.isEmpty()) {
            out.append(" [").append(String.join(", ", inlineOptions)).append(']');
        }
        out.append(";\n");
    }

    private static boolean isMapOf(FieldDescriptor field, Descriptor entry) {
        return field.isMapField() && field.getMessageType() == entry;
    }

    /**
     * Refuses a map entry that says more than {@code map<key, value>} does. The compiler copies
     * the features of the map field to the key and the value, so those may be there.
     */
    private static void requirePlainMapEntry(FieldDescriptor field, Descriptor entry) {
        FieldOptions declared = field.toProto().getOptions(); // the linked options leave features out
        FieldOptions copied = declared.hasFeatures()
                ? FieldOptions.newBuilder().setFeatures(declared.getFeatures()).build()
                : FieldOptions.getDefaultInstance();
        DescriptorProto proto = entry.toProto();
        DescriptorProto.Builder plain = DescriptorProto.newBuilder()
                .setName(proto.getName())
                .setOptions(MessageOptions.newBuilder().setMapEntry(true));
        for (FieldDescriptorProto part : proto.getFieldList()) {
            FieldDescriptorProto.Builder kept = FieldDescriptorProto.newBuilder()
                    .setName(part.getNumber() == 1 ? "key" : "value")
                    .setNumber(part.getNumber())
                    .setType(part.getType());
            if (part.hasLabel()) {
                kept.setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL);
            }
            if (part.hasTypeName()) {
                kept.setTypeName(part.getTypeName());
            }
            if (part.hasJsonName()) {
                kept.setJsonName(defaultJsonName(kept.getName()));
            }
            if (part.hasOptions()) {
                kept.setOptions(part.getOptions().equals(copied) ? copied : FieldOptions.getDefaultInstance());
            }
            plain.addField(kept);
        }
        if (proto.getFieldCount() != 2 || !proto.equals(plain.build())) {
            throw new IllegalArgumentException("map entry '" + entry.getFullName()
                    + "' holds more than a key and a value type, which map field '"
                    + field.getFullName() + "' cannot say in text");
        }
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
        if (proto.hasDefaultValue()) {
            if ("proto3".equals(syntax)) {
                throw new IllegalArgumentException(
                        "field '" + field.getFullName()
                                + "' declares a default value, which proto3 does not allow");
            }
            items.add("default = " + formatDefaultValue(field));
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
                    .append("extend .")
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
        EnumDescriptorProto proto = enumType.toProto();
        out.append(indent).append(visibilityPrefix(proto.getVisibility()))
                .append("enum ").append(enumType.getName()).append(" {\n");
        String inner = indent + "  ";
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
            out.append(qualifiedType(method.getInputType().getFullName()))
                    .append(") returns (");
            if (method.isServerStreaming()) {
                out.append("stream ");
            }
            out.append(qualifiedType(method.getOutputType().getFullName()))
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
                requireRange("reserved", proto.getName(), range.getStart(), inclusiveEnd);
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
            DescriptorProto proto,
            ExtensionRegistry registry) {
        for (DescriptorProto.ExtensionRange range : proto.getExtensionRangeList()) {
            int inclusiveEnd = range.getEnd() - 1;
            requireRange("extension", proto.getName(), range.getStart(), inclusiveEnd);
            out.append(indent).append("extensions ").append(range.getStart());
            if (inclusiveEnd > range.getStart()) {
                out.append(" to ")
                        .append(inclusiveEnd >= PROTO_MAX_FIELD_NUMBER
                                ? "max"
                                : Integer.toString(inclusiveEnd));
            }
            List<String> options = formatOptionAssignments(range.getOptions(), registry, Set.of());
            if (!options.isEmpty()) {
                out.append(" [").append(String.join(", ", options)).append(']');
            }
            out.append(";\n");
        }
    }

    private static void requireRange(String kind, String owner, int first, int last) {
        if (last < first) {
            throw new IllegalArgumentException(
                    "an " + kind + " range of '" + owner + "' that starts at " + first + " is empty");
        }
    }

    private static void appendEnumReserved(
            StringBuilder out,
            String indent,
            EnumDescriptorProto proto) {
        if (proto.getReservedRangeCount() > 0) {
            List<String> ranges = new ArrayList<>(proto.getReservedRangeCount());
            for (EnumDescriptorProto.EnumReservedRange range : proto.getReservedRangeList()) {
                requireRange("reserved", proto.getName(), range.getStart(), range.getEnd());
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
            throw new IllegalArgumentException(
                    targetDescriptor.getFullName()
                            + " does not decode against the set's extensions: " + e.getMessage(),
                    e);
        }
        if (!decoded.getUnknownFields().isEmpty()) {
            throw new IllegalArgumentException(
                    targetDescriptor.getFullName()
                            + " carries options the set's extensions do not define; "
                            + "rendering would drop them");
        }
        List<String> out = new ArrayList<>();
        for (Map.Entry<FieldDescriptor, Object> entry : decoded.getAllFields().entrySet()) {
            FieldDescriptor field = entry.getKey();
            if (!field.isExtension()
                    && field.getNumber() == FieldOptions.UNINTERPRETED_OPTION_FIELD_NUMBER) {
                throw new IllegalArgumentException(
                        targetDescriptor.getFullName()
                                + " carries uninterpreted options, which a compiled set resolves "
                                + "and .proto text cannot name");
            }
            if (!field.isExtension() && ignoredFieldNames.contains(field.getName())) {
                continue;
            }
            String optionName = field.isExtension()
                    ? "(." + field.getFullName() + ")"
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

    /**
     * Returns the options message the registered extensions extend, matched by full name. The
     * options parsed into a {@code FileDescriptorProto} are always the bundled generated type, but
     * a set that carries its own {@code descriptor.proto} has its extensions extend that copy, and
     * the extension registry matches by descriptor identity. An extension of {@code FeatureSet},
     * which every options message holds, names the copy too: a set may define language features
     * such as {@code (pb.java)} and no option of its own. With neither in the set, the bundled
     * type is exact.
     */
    private static Descriptor resolveOptionsDescriptor(
            Descriptor bundled,
            ExtensionRegistry registry) {
        for (Descriptor extended : List.of(bundled, FeatureSet.getDescriptor())) {
            for (ExtensionRegistry.ExtensionInfo info
                    : registry.getAllImmutableExtensionsByExtendedType(extended.getFullName())) {
                Descriptor own = info.descriptor.getContainingType().getFile()
                        .findMessageTypeByName(bundled.getName());
                if (own != null) {
                    return own;
                }
            }
        }
        return bundled;
    }

    private static String formatOptionValue(FieldDescriptor field, Object value) {
        return switch (field.getType()) {
            case STRING -> "\"" + escapeText((String) value) + "\"";
            case BYTES -> "\"" + escapeBytes((ByteString) value) + "\"";
            case ENUM -> formatEnumValue(field, (EnumValueDescriptor) value);
            case UINT32, FIXED32 -> Integer.toUnsignedString((Integer) value);
            case UINT64, FIXED64 -> Long.toUnsignedString((Long) value);
            case MESSAGE -> formatMessageLiteral((Message) value);
            case DOUBLE -> formatFloating((Double) value);
            case FLOAT -> formatFloating(((Float) value).doubleValue());
            default -> String.valueOf(value);
        };
    }

    /** The value's name; an open enum yields a made-up name for a number it does not define. */
    private static String formatEnumValue(FieldDescriptor field, EnumValueDescriptor value) {
        if (field.getEnumType().findValueByNumber(value.getNumber()) == null) {
            throw new IllegalArgumentException(
                    "option '" + field.getFullName() + "' holds " + value.getNumber()
                            + ", which enum " + field.getEnumType().getFullName()
                            + " does not define");
        }
        return value.getName();
    }

    /** Writes {@code inf}, {@code -inf} and {@code nan} as {@code .proto} spells them. */
    private static String formatFloating(double value) {
        if (Double.isNaN(value)) {
            return "nan";
        }
        if (Double.isInfinite(value)) {
            return value > 0 ? "inf" : "-inf";
        }
        return String.valueOf(value);
    }

    private static String formatMessageLiteral(Message message) {
        if (!message.getUnknownFields().isEmpty()) {
            throw new IllegalArgumentException(
                    "an option value of type " + message.getDescriptorForType().getFullName()
                            + " carries fields the set does not define; "
                            + "rendering would drop them");
        }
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

    /**
     * Writes the default the linked field has. The stored spelling may be one that only the
     * descriptor library reads, or hold text beyond the value, so it is never copied.
     */
    private static String formatDefaultValue(FieldDescriptor field) {
        Object value = field.getDefaultValue();
        if (field.getType() == FieldDescriptor.Type.FLOAT && Float.isFinite((Float) value)) {
            return value.toString(); // the shortest spelling; widening it adds digits
        }
        return formatOptionValue(field, value);
    }

    private static String typeName(FieldDescriptor field) {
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
            case ENUM -> qualifiedType(field.getEnumType().getFullName());
            case MESSAGE, GROUP -> qualifiedType(field.getMessageType().getFullName());
        };
    }

    private static String qualifiedType(String fullName) {
        return "." + fullName;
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

    /**
     * The custom option extensions of {@code universe}, for
     * {@link #print(FileDescriptor, ExtensionRegistry)}.
     */
    static ExtensionRegistry extensionsOf(Collection<FileDescriptor> universe) {
        return buildExtensionRegistry(Objects.requireNonNull(universe, "universe"));
    }

    /** Collects the extensions of {@code universe} and everything it imports, iteratively. */
    private static ExtensionRegistry buildExtensionRegistry(Collection<FileDescriptor> universe) {
        ExtensionRegistry registry = ExtensionRegistry.newInstance();
        Set<String> seen = new HashSet<>();
        ArrayDeque<FileDescriptor> pending = new ArrayDeque<>(universe);
        while (!pending.isEmpty()) {
            FileDescriptor file = pending.pop();
            if (seen.add(file.getName())) {
                collectExtensions(file, registry);
                pending.addAll(file.getDependencies());
            }
        }
        return registry;
    }

    private static void collectExtensions(FileDescriptor file, ExtensionRegistry registry) {
        for (FieldDescriptor ext : file.getExtensions()) {
            register(registry, ext);
        }
        for (Descriptor message : file.getMessageTypes()) {
            collectMessageExtensions(message, registry);
        }
    }

    /**
     * Adds {@code ext}; a message-typed extension (such as {@code buf.validate.field}) needs a
     * default instance, without which {@link ExtensionRegistry#add(FieldDescriptor)} refuses it.
     */
    private static void register(ExtensionRegistry registry, FieldDescriptor ext) {
        if (ext.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
            registry.add(ext, DynamicMessage.getDefaultInstance(ext.getMessageType()));
        } else {
            registry.add(ext);
        }
    }

    private static void collectMessageExtensions(Descriptor message, ExtensionRegistry registry) {
        for (FieldDescriptor ext : message.getExtensions()) {
            register(registry, ext);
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
                default -> {
                    if (c < 0x20 || c == 0x7F) {
                        out.append('\\')
                                .append((char) ('0' + ((c >> 6) & 7)))
                                .append((char) ('0' + ((c >> 3) & 7)))
                                .append((char) ('0' + (c & 7)));
                    } else {
                        out.append(c);
                    }
                }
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
