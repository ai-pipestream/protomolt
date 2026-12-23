package ai.protomolt.proto.registry;

import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.Edition;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FieldOptions.OptionTargetType;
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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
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
 * toolchain cannot parse {@code group} syntax back.</p>
 *
 * <p>Every message, enum, {@code extend} and rpc type, and every custom option name, is written
 * fully qualified with a leading dot. Protobuf resolves a partly qualified name from the
 * innermost scope outwards, so a shorter form could bind to a nested type of the same name.</p>
 *
 * <p>The text compiles: a file that breaks one of protoc's rules is refused with
 * {@link IllegalArgumentException} by {@link ProtocSchemaRules} or, for its options, by
 * {@link ProtoOptionText}. protoc drops a few features from the descriptor sets it writes;
 * {@link ProtocSourceFeatures} adds those the text needs.</p>
 */
public final class DescriptorProtoPrinter {

    private DescriptorProtoPrinter() {
    }

    /**
     * Renders {@code file} to deterministic {@code .proto} text using {@code universe} to decode
     * custom option extensions.
     *
     * @param file     linked file descriptor to render
     * @param universe linked file descriptors supplying custom option extensions
     * @return compilable {@code .proto} source text
     * @throws IllegalArgumentException if {@code file} carries content the text cannot hold, such
     *                                  as an option that does not decode or is not defined or a
     *                                  group or delimited field, or if protoc would refuse the text
     */
    public static String print(FileDescriptor file, Collection<FileDescriptor> universe) {
        Objects.requireNonNull(universe, "universe");
        return print(file, new DescriptorUniverse(universe), true);
    }

    /**
     * Renders {@code file} as one of {@code universe}, for callers that render several.
     *
     * @param compiled whether protoc would be asked to compile the file rather than only import it
     */
    static String print(FileDescriptor file, DescriptorUniverse universe, boolean compiled) {
        Objects.requireNonNull(file, "file");
        ProtocSchemaRules.check(file, compiled);
        FileDescriptorProto proto = file.toProto();
        Edition edition = ProtocSchemaRules.editionOf(proto);
        ProtoOptionText options = new ProtoOptionText(universe, file, edition, compiled);
        StringBuilder out = new StringBuilder(512);

        appendSyntaxHeader(out, edition);
        if (!file.getPackage().isEmpty()) {
            out.append("\npackage ").append(file.getPackage()).append(";\n");
        }
        appendImports(out, proto);
        appendOptionStatements(out, "", options.assignments(file,
                OptionTargetType.TARGET_TYPE_FILE, ProtocSourceFeatures.fileOptions(file, edition)));

        for (EnumDescriptor enumType : file.getEnumTypes()) {
            out.append('\n');
            appendEnum(out, "", enumType, edition, options);
        }
        for (Descriptor message : file.getMessageTypes()) {
            out.append('\n');
            appendMessage(out, "", message, edition, options);
        }
        appendExtensions(out, "", file.getExtensions(), edition, options);
        for (ServiceDescriptor service : file.getServices()) {
            out.append('\n');
            appendService(out, "", service, options);
        }
        return out.toString();
    }

    private static void appendSyntaxHeader(StringBuilder out, Edition edition) {
        String value = isEditions(edition)
                ? ProtoOptionText.editionLiteral(edition) : ProtoOptionText.editionName(edition);
        out.append(isEditions(edition) ? "edition" : "syntax")
                .append(" = \"").append(value).append("\";\n");
    }

    private static boolean isEditions(Edition edition) {
        return edition.getNumber() >= Edition.EDITION_2023_VALUE;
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
            out.append(ProtoOptionText.quoted(proto.getDependencyBytes(i))).append(";\n");
        }
        for (int i = 0; i < proto.getOptionDependencyCount(); i++) {
            out.append("import option ")
                    .append(ProtoOptionText.quoted(proto.getOptionDependencyBytes(i))).append(";\n");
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
            Edition edition,
            ProtoOptionText options) {
        DescriptorProto proto = message.toProto();
        out.append(indent).append(visibilityPrefix(proto.getVisibility()))
                .append("message ").append(message.getName()).append(" {\n");
        String inner = indent + "  ";

        appendOptionStatements(out, inner, options.assignments(message,
                OptionTargetType.TARGET_TYPE_MESSAGE, ProtocSourceFeatures.messageOptions(message)));
        appendMessageReserved(out, inner, proto, edition);
        appendExtensionRanges(out, inner, message, options);

        for (EnumDescriptor nestedEnum : message.getEnumTypes()) {
            appendEnum(out, inner, nestedEnum, edition, options);
        }
        for (Descriptor nestedMessage : message.getNestedTypes()) {
            if (!nestedMessage.getOptions().getMapEntry()) {
                appendMessage(out, inner, nestedMessage, edition, options);
            } else if (message.getFields().stream().noneMatch(field -> isMapOf(field, nestedMessage))) {
                throw new IllegalArgumentException("map entry '" + nestedMessage.getFullName()
                        + "' belongs to no map field, so the text cannot hold it");
            }
        }
        Set<OneofDescriptor> emittedOneofs = new HashSet<>();
        for (FieldDescriptor field : message.getFields()) {
            OneofDescriptor realOneof = field.getRealContainingOneof();
            if (realOneof != null) {
                if (emittedOneofs.add(realOneof)) {
                    appendOneof(out, inner, realOneof, edition, options);
                }
            } else {
                appendField(out, inner, field, edition, options);
            }
        }
        appendExtensions(out, inner, message.getExtensions(), edition, options);
        out.append(indent).append("}\n");
    }

    private static void appendOneof(
            StringBuilder out,
            String indent,
            OneofDescriptor oneof,
            Edition edition,
            ProtoOptionText options) {
        out.append(indent).append("oneof ").append(oneof.getName()).append(" {\n");
        String inner = indent + "  ";
        appendOptionStatements(out, inner, options.assignments(oneof,
                OptionTargetType.TARGET_TYPE_ONEOF, ProtocSourceFeatures.oneofOptions(oneof)));
        for (FieldDescriptor field : oneof.getFields()) {
            appendField(out, inner, field, edition, options);
        }
        out.append(indent).append("}\n");
    }

    private static void appendField(
            StringBuilder out,
            String indent,
            FieldDescriptor field,
            Edition edition,
            ProtoOptionText options) {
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
                appendFieldLabel(out, field, edition);
            }
            out.append(typeName(field)).append(' ');
        }
        out.append(field.getName()).append(" = ").append(field.getNumber());

        List<String> inlineOptions = collectFieldInlineOptions(field, options);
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
                kept.setJsonName(ProtocNames.jsonName(kept.getName()));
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

    private static void appendFieldLabel(StringBuilder out, FieldDescriptor field, Edition edition) {
        if (field.isRepeated()) {
            out.append("repeated ");
        } else if (edition == Edition.EDITION_PROTO2) {
            out.append(field.isRequired() ? "required " : "optional ");
        } else if (edition == Edition.EDITION_PROTO3 && field.toProto().getProto3Optional()) {
            out.append("optional ");
        }
    }

    private static List<String> collectFieldInlineOptions(FieldDescriptor field, ProtoOptionText options) {
        List<String> items = new ArrayList<>();
        FieldDescriptorProto proto = field.toProto();
        if (proto.hasDefaultValue()) {
            items.add("default = " + formatDefaultValue(field));
        }
        if (proto.hasJsonName() && !proto.getJsonName().equals(ProtocNames.jsonName(field.getName()))) {
            items.add("json_name = " + ProtoOptionText.quoted(proto.getJsonNameBytes()));
        }
        items.addAll(options.assignments(field,
                OptionTargetType.TARGET_TYPE_FIELD, proto.getOptions()));
        return items;
    }

    private static void appendExtensions(
            StringBuilder out,
            String indent,
            List<FieldDescriptor> extensions,
            Edition edition,
            ProtoOptionText options) {
        for (FieldDescriptor ext : extensions) {
            out.append(indent)
                    .append("extend .")
                    .append(ext.getContainingType().getFullName())
                    .append(" {\n");
            appendField(out, indent + "  ", ext, edition, options);
            out.append(indent).append("}\n");
        }
    }

    private static void appendEnum(
            StringBuilder out,
            String indent,
            EnumDescriptor enumType,
            Edition edition,
            ProtoOptionText options) {
        EnumDescriptorProto proto = enumType.toProto();
        out.append(indent).append(visibilityPrefix(proto.getVisibility()))
                .append("enum ").append(enumType.getName()).append(" {\n");
        String inner = indent + "  ";
        appendOptionStatements(out, inner, options.assignments(enumType,
                OptionTargetType.TARGET_TYPE_ENUM, ProtocSourceFeatures.enumOptions(enumType)));
        appendEnumReserved(out, inner, proto, edition);
        for (EnumValueDescriptor value : enumType.getValues()) {
            out.append(inner).append(value.getName()).append(" = ").append(value.getNumber());
            List<String> opts = options.assignments(value,
                    OptionTargetType.TARGET_TYPE_ENUM_ENTRY, value.toProto().getOptions());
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
            ProtoOptionText options) {
        out.append(indent).append("service ").append(service.getName()).append(" {\n");
        String inner = indent + "  ";
        appendOptionStatements(out, inner, options.assignments(
                service,
                OptionTargetType.TARGET_TYPE_SERVICE, service.toProto().getOptions()));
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
            List<String> methodOpts = options.assignments(method,
                    OptionTargetType.TARGET_TYPE_METHOD, method.toProto().getOptions());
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
            DescriptorProto proto,
            Edition edition) {
        List<String> ranges = new ArrayList<>(proto.getReservedRangeCount());
        for (DescriptorProto.ReservedRange range : proto.getReservedRangeList()) {
            ranges.add(numberRange(range.getStart(), range.getEnd(), proto));
        }
        List<String> names = new ArrayList<>(proto.getReservedNameCount());
        for (int i = 0; i < proto.getReservedNameCount(); i++) {
            names.add(reservedName(proto.getReservedNameBytes(i), edition));
        }
        appendReserved(out, indent, ranges, names);
    }

    private static void appendExtensionRanges(
            StringBuilder out,
            String indent,
            Descriptor message,
            ProtoOptionText options) {
        DescriptorProto proto = message.toProto();
        for (DescriptorProto.ExtensionRange range : proto.getExtensionRangeList()) {
            out.append(indent).append("extensions ")
                    .append(numberRange(range.getStart(), range.getEnd(), proto));
            List<String> assignments = options.assignments(message,
                    OptionTargetType.TARGET_TYPE_EXTENSION_RANGE, range.getOptions());
            if (!assignments.isEmpty()) {
                out.append(" [").append(String.join(", ", assignments)).append(']');
            }
            out.append(";\n");
        }
    }

    /**
     * Writes a range of field numbers. The keyword {@code max} stands for the highest field number,
     * or for the highest type id in a message set; any other end is written as it is.
     *
     * @param end the first number after the range, as descriptors store it
     */
    private static String numberRange(int start, int end, DescriptorProto owner) {
        int last = end - 1;
        if (last == start) {
            return Integer.toString(start);
        }
        int max = owner.getOptions().getMessageSetWireFormat()
                ? Integer.MAX_VALUE - 1 : ProtocSchemaRules.MAX_FIELD_NUMBER;
        return start + " to " + (last == max ? "max" : Integer.toString(last));
    }

    private static void appendEnumReserved(
            StringBuilder out,
            String indent,
            EnumDescriptorProto proto,
            Edition edition) {
        List<String> ranges = new ArrayList<>(proto.getReservedRangeCount());
        for (EnumDescriptorProto.EnumReservedRange range : proto.getReservedRangeList()) {
            if (range.getStart() == range.getEnd()) {
                ranges.add(Integer.toString(range.getStart()));
            } else {
                ranges.add(range.getStart() + " to " + (range.getEnd() == Integer.MAX_VALUE
                        ? "max" : Integer.toString(range.getEnd())));
            }
        }
        List<String> names = new ArrayList<>(proto.getReservedNameCount());
        for (int i = 0; i < proto.getReservedNameCount(); i++) {
            names.add(reservedName(proto.getReservedNameBytes(i), edition));
        }
        appendReserved(out, indent, ranges, names);
    }

    /** Editions reserve bare identifiers, proto2 and proto3 string literals. */
    private static String reservedName(ByteString name, Edition edition) {
        return isEditions(edition) ? name.toStringUtf8() : ProtoOptionText.quoted(name);
    }

    private static void appendReserved(
            StringBuilder out,
            String indent,
            List<String> ranges,
            List<String> names) {
        for (List<String> reserved : List.of(ranges, names)) {
            if (!reserved.isEmpty()) {
                out.append(indent).append("reserved ").append(String.join(", ", reserved)).append(";\n");
            }
        }
    }

    private static void appendOptionStatements(StringBuilder out, String indent, List<String> assignments) {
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

    /**
     * Writes the default the linked field has. The stored spelling may be one that only the
     * descriptor library reads, or hold text beyond the value, so it is never copied. Only a string
     * is its own value, and may hold bytes that are not UTF-8.
     */
    private static String formatDefaultValue(FieldDescriptor field) {
        Object value = field.getDefaultValue();
        if (field.getType() == FieldDescriptor.Type.FLOAT && Float.isFinite((Float) value)) {
            return value.toString(); // the shortest spelling; widening it adds digits
        }
        if (field.getType() == FieldDescriptor.Type.STRING) {
            return ProtoOptionText.quoted(field.toProto().getDefaultValueBytes());
        }
        return ProtoOptionText.value(field, value);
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
}
