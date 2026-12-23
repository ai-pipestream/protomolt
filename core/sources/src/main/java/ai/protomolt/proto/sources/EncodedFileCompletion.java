package ai.protomolt.proto.sources;

import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto.ReservedRange;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto.EnumReservedRange;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.TextFormat;
import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.internal.parser.EnumElement;
import com.squareup.wire.schema.internal.parser.ExtendElement;
import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.OneOfElement;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ReservedElement;
import com.squareup.wire.schema.internal.parser.TypeElement;
import kotlin.ranges.IntRange;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Writes the declarations Wire's {@code SchemaEncoder} leaves out of a file or gets wrong: every
 * {@code reserved} number and name; the {@code json_name} of a field, which the encoder writes in
 * proto2 only and only when it is not the name of the field; and the default of a string or
 * bytes field, whose escapes it does not know.
 */
final class EncodedFileCompletion {

    /** What Wire reads the {@code max} of a range as, in an enum too. */
    private static final int WIRE_MAX = 536870911;
    private static final String WIRE_MAX_DIGITS = Integer.toString(WIRE_MAX);

    private final String content;

    private EncodedFileCompletion(String content) {
        this.content = content;
    }

    /**
     * Completes one file.
     *
     * @param source the file as it was written, in {@link ByteChars}; Wire prints a high number
     *               of a range as {@code max}, so the option-free twin will not do
     * @param content the text of the file
     */
    static FileDescriptorProto complete(
            ProtoFileElement source, String content, FileDescriptorProto encoded)
            throws ProtoCompilationException {
        FileDescriptorProto.Builder file = encoded.toBuilder();
        new EncodedFileCompletion(content).completeTypes(
                source.getTypes(), file.getMessageTypeBuilderList(), file.getEnumTypeBuilderList());
        completeFields(extensions(source.getExtendDeclarations()), file.getExtensionBuilderList());
        return file.build();
    }

    private void completeTypes(
            List<TypeElement> types,
            List<DescriptorProto.Builder> messages,
            List<EnumDescriptorProto.Builder> enums) throws ProtoCompilationException {
        Map<String, DescriptorProto.Builder> messagesByName = HashMap.newHashMap(messages.size());
        for (DescriptorProto.Builder message : messages) {
            messagesByName.put(message.getName(), message);
        }
        Map<String, EnumDescriptorProto.Builder> enumsByName = HashMap.newHashMap(enums.size());
        for (EnumDescriptorProto.Builder type : enums) {
            enumsByName.put(type.getName(), type);
        }
        for (TypeElement type : types) {
            if (type instanceof MessageElement message) {
                completeMessage(message, encoded(messagesByName, type));
            } else if (type instanceof EnumElement enumType) {
                completeEnum(enumType, encoded(enumsByName, type));
            }
        }
    }

    private static <B> B encoded(Map<String, B> byName, TypeElement type) throws ProtoCompilationException {
        B builder = byName.get(type.getName());
        if (builder == null) {
            throw new ProtoCompilationException("encoded descriptor for " + type.getLocation().getPath()
                    + " has no type named " + type.getName());
        }
        return builder;
    }

    private void completeMessage(MessageElement message, DescriptorProto.Builder encoded)
            throws ProtoCompilationException {
        for (ReservedElement reserved : message.getReserveds()) {
            for (Object value : reserved.getValues()) {
                switch (value) {
                    case String name -> encoded.addReservedNameBytes(ByteChars.bytes(name));
                    case Integer number -> encoded.addReservedRange(messageRange(reserved, number, number));
                    case IntRange range -> encoded.addReservedRange(
                            messageRange(reserved, range.getFirst(), range.getLast()));
                    default -> throw unknownValue(reserved, value);
                }
            }
        }
        List<FieldElement> fields = new ArrayList<>(message.getFields());
        for (OneOfElement oneOf : message.getOneOfs()) {
            fields.addAll(oneOf.getFields());
        }
        completeFields(fields, encoded.getFieldBuilderList());
        completeFields(extensions(message.getExtendDeclarations()), encoded.getExtensionBuilderList());
        completeTypes(message.getNestedTypes(),
                encoded.getNestedTypeBuilderList(), encoded.getEnumTypeBuilderList());
    }

    private void completeEnum(EnumElement type, EnumDescriptorProto.Builder encoded)
            throws ProtoCompilationException {
        for (ReservedElement reserved : type.getReserveds()) {
            for (Object value : reserved.getValues()) {
                switch (value) {
                    case String name -> encoded.addReservedNameBytes(ByteChars.bytes(name));
                    case Integer number -> encoded.addReservedRange(enumRange(reserved, number, number));
                    case IntRange range -> encoded.addReservedRange(
                            enumRange(reserved, range.getFirst(), range.getLast()));
                    default -> throw unknownValue(reserved, value);
                }
            }
        }
    }

    /** The end of a message's range is the number after the last one. */
    private static ReservedRange messageRange(ReservedElement reserved, int first, int last)
            throws ProtoCompilationException {
        if (last == Integer.MAX_VALUE) {
            throw new ProtoCompilationException("reserved range ends past the last field number at "
                    + reserved.getLocation());
        }
        return ReservedRange.newBuilder().setStart(first).setEnd(last + 1).build();
    }

    /** The end of an enum's range is the last number, and its {@code max} the last of all. */
    private EnumReservedRange enumRange(ReservedElement reserved, int first, int last) {
        boolean max = last == WIRE_MAX && !statement(reserved.getLocation()).contains(WIRE_MAX_DIGITS);
        return EnumReservedRange.newBuilder()
                .setStart(first)
                .setEnd(max ? Integer.MAX_VALUE : last)
                .build();
    }

    /** The source text from {@code location} to the end of the statement. */
    private String statement(Location location) {
        String read = ByteChars.of(content);
        int start = 0;
        for (int line = 1; line < location.getLine(); line++) {
            start = read.indexOf('\n', start) + 1;
        }
        start += location.getColumn() - 1;
        return read.substring(start, read.indexOf(';', start));
    }

    private static ProtoCompilationException unknownValue(ReservedElement reserved, Object value) {
        return new ProtoCompilationException("unknown reserved value " + value + " at "
                + reserved.getLocation());
    }

    private static List<FieldElement> extensions(List<ExtendElement> declarations) {
        List<FieldElement> fields = new ArrayList<>();
        for (ExtendElement extend : declarations) {
            fields.addAll(extend.getFields());
        }
        return fields;
    }

    /** Writes the JSON name and the text default of each field that declares one. */
    private static void completeFields(
            List<FieldElement> fields, List<FieldDescriptorProto.Builder> encoded)
            throws ProtoCompilationException {
        Map<String, FieldElement> declaring = new HashMap<>();
        for (FieldElement field : fields) {
            if (field.getJsonName() != null || hasTextDefault(field)) {
                declaring.put(field.getName(), field);
            }
        }
        if (declaring.isEmpty()) {
            return;
        }
        for (FieldDescriptorProto.Builder target : encoded) {
            FieldElement field = declaring.remove(target.getName());
            if (field == null) {
                continue;
            }
            if (field.getJsonName() != null) {
                target.setJsonNameBytes(ByteChars.bytes(field.getJsonName()));
            }
            if (hasTextDefault(field)) {
                ByteString value = ByteChars.bytes(field.getDefaultValue());
                // A descriptor holds the default of a bytes field in escaped form.
                target.setDefaultValueBytes(field.getType().equals("bytes")
                        ? ByteString.copyFromUtf8(TextFormat.escapeBytes(value)) : value);
            }
        }
        for (FieldElement missing : declaring.values()) {
            throw new ProtoCompilationException("encoded descriptor has no field named "
                    + missing.getName() + " (" + missing.getLocation() + ")");
        }
    }

    private static boolean hasTextDefault(FieldElement field) {
        return field.getDefaultValue() != null
                && (field.getType().equals("string") || field.getType().equals("bytes"));
    }
}
