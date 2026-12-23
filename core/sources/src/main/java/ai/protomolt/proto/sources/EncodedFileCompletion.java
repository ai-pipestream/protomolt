package ai.protomolt.proto.sources;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto.ReservedRange;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto.EnumReservedRange;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.squareup.wire.schema.internal.parser.EnumElement;
import com.squareup.wire.schema.internal.parser.ExtendElement;
import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.OneOfElement;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
import com.squareup.wire.schema.internal.parser.ReservedElement;
import com.squareup.wire.schema.internal.parser.TypeElement;
import kotlin.ranges.IntRange;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Writes the declarations Wire's {@code SchemaEncoder} leaves out of a file: every {@code reserved}
 * number and name, and the {@code json_name} of a field, which the encoder writes in proto2 only
 * and only when it is not the name of the field.
 */
final class EncodedFileCompletion {

    /** What Wire reads the {@code max} of a range as, in an enum too. */
    private static final int WIRE_MAX = 536870911;

    private final ProtoFileElement source;
    private final String content;
    /** Built when first needed, which is rare. */
    private DeclarationReader declarations;

    private EncodedFileCompletion(ProtoFileElement source, String content) {
        this.source = source;
        this.content = content;
    }

    /**
     * Completes one file.
     *
     * @param source the file as {@link LiteralStaging} wrote it. The reserved numbers come from it,
     *               because Wire prints a high end of a range as {@code max} in the twin
     * @param twin the option-free twin of the file, which has the JSON names {@code protoc} reads
     * @param content the text of {@code source}
     */
    static FileDescriptorProto complete(
            ProtoFileElement source, ProtoFileElement twin, String content, FileDescriptorProto encoded)
            throws ProtoCompilationException {
        FileDescriptorProto.Builder file = encoded.toBuilder();
        new EncodedFileCompletion(source, content).completeTypes(source.getTypes(), twin.getTypes(),
                file.getMessageTypeBuilderList(), file.getEnumTypeBuilderList());
        completeJsonNames(extensions(twin.getExtendDeclarations()), file.getExtensionBuilderList());
        return file.build();
    }

    private void completeTypes(
            List<TypeElement> types,
            List<TypeElement> twins,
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
        Map<String, TypeElement> twinsByName = HashMap.newHashMap(twins.size());
        for (TypeElement twin : twins) {
            twinsByName.put(twin.getName(), twin);
        }
        for (TypeElement type : types) {
            if (type instanceof MessageElement message) {
                completeMessage(message, (MessageElement) named(twinsByName, type), named(messagesByName, type));
            } else if (type instanceof EnumElement enumType) {
                completeEnum(enumType, named(enumsByName, type));
            }
        }
    }

    private static <T> T named(Map<String, T> byName, TypeElement type) throws ProtoCompilationException {
        T found = byName.get(type.getName());
        if (found == null) {
            throw new ProtoCompilationException("encoded descriptor for " + type.getLocation().getPath()
                    + " has no type named " + type.getName());
        }
        return found;
    }

    private void completeMessage(
            MessageElement message, MessageElement twin, DescriptorProto.Builder encoded)
            throws ProtoCompilationException {
        for (ReservedElement reserved : message.getReserveds()) {
            for (Object value : reserved.getValues()) {
                switch (value) {
                    case String name -> encoded.addReservedNameBytes(LiteralStaging.bytes(name));
                    case Integer number -> encoded.addReservedRange(messageRange(reserved, number, number));
                    case IntRange range -> encoded.addReservedRange(
                            messageRange(reserved, range.getFirst(), range.getLast()));
                    default -> throw unknownValue(reserved, value);
                }
            }
        }
        List<FieldElement> fields = new ArrayList<>(twin.getFields());
        for (OneOfElement oneOf : twin.getOneOfs()) {
            fields.addAll(oneOf.getFields());
        }
        completeJsonNames(fields, encoded.getFieldBuilderList());
        completeJsonNames(extensions(twin.getExtendDeclarations()), encoded.getExtensionBuilderList());
        completeTypes(message.getNestedTypes(), twin.getNestedTypes(),
                encoded.getNestedTypeBuilderList(), encoded.getEnumTypeBuilderList());
    }

    private void completeEnum(EnumElement type, EnumDescriptorProto.Builder encoded)
            throws ProtoCompilationException {
        for (ReservedElement reserved : type.getReserveds()) {
            for (Object value : reserved.getValues()) {
                switch (value) {
                    case String name -> encoded.addReservedNameBytes(LiteralStaging.bytes(name));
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
    private EnumReservedRange enumRange(ReservedElement reserved, int first, int last)
            throws ProtoCompilationException {
        boolean max = last == WIRE_MAX && declarations().endsAtMax(reserved);
        return EnumReservedRange.newBuilder()
                .setStart(first)
                .setEnd(max ? Integer.MAX_VALUE : last)
                .build();
    }

    private DeclarationReader declarations() throws ProtoCompilationException {
        if (declarations == null) {
            // Not the linked model: the reader needs the declarations in the order of the text.
            declarations = new DeclarationReader(source.getLocation().getPath(), content,
                    ProtoParser.Companion.parse(source.getLocation(), content));
        }
        return declarations;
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

    private static void completeJsonNames(
            List<FieldElement> fields, List<FieldDescriptorProto.Builder> encoded)
            throws ProtoCompilationException {
        Map<String, FieldElement> named = new HashMap<>();
        for (FieldElement field : fields) {
            if (field.getJsonName() != null) {
                named.put(field.getName(), field);
            }
        }
        if (named.isEmpty()) {
            return;
        }
        for (FieldDescriptorProto.Builder target : encoded) {
            FieldElement field = named.remove(target.getName());
            if (field != null) {
                target.setJsonName(field.getJsonName());
            }
        }
        for (FieldElement missing : named.values()) {
            throw new ProtoCompilationException("encoded descriptor has no field named "
                    + missing.getName() + " (" + missing.getLocation() + ")");
        }
    }
}
