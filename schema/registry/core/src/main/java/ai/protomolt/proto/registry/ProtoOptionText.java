package ai.protomolt.proto.registry;

import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.Edition;
import com.google.protobuf.DescriptorProtos.FeatureSet;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FieldOptions.FeatureSupport;
import com.google.protobuf.DescriptorProtos.FieldOptions.OptionTargetType;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.GenericDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static ai.protomolt.proto.registry.ProtocNames.refused;

/**
 * Writes the options and literals of one file as {@code .proto} text.
 *
 * <p>Options are decoded against the options message the set's extensions actually extend, found
 * by full name. When the set carries its own {@code google/protobuf/descriptor.proto}, its custom
 * options extend that copy rather than the bundled one, and decoding against the bundled one would
 * drop them. Options that do not decode, options no extension of the set defines, and enum option
 * values the enum does not name are refused with {@link IllegalArgumentException} rather than left
 * out of the text.</p>
 *
 * <p>So is an option protoc would refuse where it stands: one the edition of the file does not have
 * yet or no longer has, one the file does not import, and one that may not be set on this kind of
 * element. protoc checks the last rule only for files it is asked to compile, not for the files they
 * import.</p>
 */
final class ProtoOptionText {

    private static final String REPLACEMENT = "\uFFFD";
    private static final ByteString REPLACEMENT_BYTES = ByteString.copyFromUtf8(REPLACEMENT);

    private final ExtensionRegistry registry;
    private final Edition edition;
    private final boolean compiled;
    private final Set<String> extensionFiles;
    private final Map<Descriptor, Descriptor> ownOptions = new HashMap<>();

    /**
     * @param universe the files that define the custom options
     * @param file     the file whose options are written
     * @param edition  the edition of the file, with the legacy ones for proto2 and proto3
     * @param compiled whether protoc would be asked to compile the file rather than only import it
     */
    ProtoOptionText(
            DescriptorUniverse universe, FileDescriptor file, Edition edition, boolean compiled) {
        this.registry = universe.extensions();
        this.extensionFiles = universe.extensionFilesOf(file);
        this.edition = edition;
        this.compiled = compiled;
    }

    /**
     * Returns one {@code name = value} for each option set in {@code options}.
     *
     * @param owner the element that carries the options, or whose extension range does
     */
    List<String> assignments(GenericDescriptor owner, OptionTargetType target, Message options) {
        ByteString serialized = options.toByteString();
        if (serialized.isEmpty()) {
            return List.of();
        }
        Descriptor type = ownOptions.computeIfAbsent(
                options.getDescriptorForType(), this::resolveOptionsDescriptor);
        String where = ProtocNames.describe(owner) + ": " + type.getFullName();
        DynamicMessage decoded;
        try {
            decoded = DynamicMessage.parseFrom(type, serialized, registry);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException(
                    where + " does not decode against the set's extensions: " + e.getMessage(), e);
        }
        if (!decoded.getUnknownFields().isEmpty()) {
            throw new IllegalArgumentException(
                    where + " carries options the set's extensions do not define; "
                            + "rendering would drop them");
        }
        requireAllowed(owner, target, decoded);
        List<String> out = new ArrayList<>();
        for (Map.Entry<FieldDescriptor, Object> entry : decoded.getAllFields().entrySet()) {
            FieldDescriptor field = entry.getKey();
            if (!field.isExtension()
                    && field.getNumber() == FieldOptions.UNINTERPRETED_OPTION_FIELD_NUMBER) {
                throw new IllegalArgumentException(
                        where + " carries uninterpreted options, which a compiled set resolves "
                                + "and .proto text cannot name");
            }
            if (isWrittenByOtherMeans(field, entry.getValue())) {
                continue;
            }
            String name = field.isExtension() ? "(." + field.getFullName() + ")" : field.getName();
            if (field.isRepeated()) {
                for (Object item : (List<?>) entry.getValue()) {
                    out.add(name + " = " + value(field, item));
                }
            } else {
                out.add(name + " = " + value(field, entry.getValue()));
            }
        }
        requireUtf8(where, serialized, out);
        return out;
    }

    /**
     * {@code map_entry} follows from the {@code map} syntax. An empty feature set says nothing, and
     * protoc leaves one behind when it drops a source-only feature.
     */
    private static boolean isWrittenByOtherMeans(FieldDescriptor field, Object value) {
        return !field.isExtension()
                && ("map_entry".equals(field.getName())
                        || "features".equals(field.getName())
                                && ((Message) value).getAllFields().isEmpty()
                                && ((Message) value).getUnknownFields().isEmpty());
    }

    /**
     * Refuses a string option whose bytes are not UTF-8: protobuf-java reads such a string with
     * replacement characters, so the text would hold another value.
     */
    private static void requireUtf8(String where, ByteString serialized, List<String> assignments) {
        int read = 0;
        for (String assignment : assignments) {
            for (int at = assignment.indexOf(REPLACEMENT); at >= 0;
                    at = assignment.indexOf(REPLACEMENT, at + 1)) {
                read++;
            }
        }
        if (read == 0) {
            return;
        }
        int stored = 0;
        for (int i = 0; i + REPLACEMENT_BYTES.size() <= serialized.size(); i++) {
            if (serialized.byteAt(i) == REPLACEMENT_BYTES.byteAt(0)
                    && serialized.substring(i, i + REPLACEMENT_BYTES.size()).equals(REPLACEMENT_BYTES)) {
                stored++;
            }
        }
        if (stored < read) {
            throw new IllegalArgumentException(where + " carries a string that is not UTF-8");
        }
    }

    private void requireAllowed(GenericDescriptor owner, OptionTargetType target, Message options) {
        for (Map.Entry<FieldDescriptor, Object> entry : options.getAllFields().entrySet()) {
            FieldDescriptor field = entry.getKey();
            if (field.isExtension() && !extensionFiles.contains(field.getFile().getName())) {
                throw refused(owner, "sets (" + field.getFullName() + "), which is defined in '"
                        + field.getFile().getName() + "', a file that '" + owner.getFile().getName()
                        + "' does not import");
            }
            requireInEdition(owner, field.getFullName(), field.getOptions().hasFeatureSupport()
                    ? field.getOptions().getFeatureSupport() : null);
            List<OptionTargetType> targets = field.getOptions().getTargetsList();
            if (compiled && !targets.isEmpty() && !targets.contains(target)) {
                throw refused(owner, "sets " + field.getFullName()
                        + ", which protoc does not allow on this kind of element");
            }
            List<?> values = field.isRepeated()
                    ? (List<?>) entry.getValue() : List.of(entry.getValue());
            for (Object value : values) {
                if (value instanceof Message nested) {
                    requireAllowed(owner, target, nested);
                } else if (value instanceof EnumValueDescriptor named
                        && named.getOptions().hasFeatureSupport()) {
                    requireInEdition(owner, named.getFullName(), named.getOptions().getFeatureSupport());
                }
            }
        }
    }

    private void requireInEdition(GenericDescriptor owner, String option, FeatureSupport support) {
        if (support == null) {
            return;
        }
        if (edition.getNumber() < support.getEditionIntroduced().getNumber()) {
            throw refused(owner, "sets " + option + ", which "
                    + editionName(support.getEditionIntroduced()) + " introduced, in "
                    + editionName(edition));
        }
        if (support.hasEditionRemoved()
                && edition.getNumber() >= support.getEditionRemoved().getNumber()) {
            throw refused(owner, "sets " + option + ", which "
                    + editionName(support.getEditionRemoved()) + " removed, in " + editionName(edition));
        }
    }

    /** {@code proto2}, {@code proto3} or {@code edition 2024}. */
    static String editionName(Edition edition) {
        String name = editionLiteral(edition);
        return name.startsWith("PROTO") ? name.toLowerCase(Locale.ROOT) : "edition " + name;
    }

    /** The edition as {@code .proto} text writes it. */
    static String editionLiteral(Edition edition) {
        return edition.name().substring("EDITION_".length());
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
    private Descriptor resolveOptionsDescriptor(Descriptor bundled) {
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

    /** Writes one value of {@code field} as an option or a default holds it. */
    static String value(FieldDescriptor field, Object value) {
        return switch (field.getType()) {
            case STRING -> "\"" + escapeText((String) value) + "\"";
            case BYTES -> "\"" + escapeBytes((ByteString) value) + "\"";
            case ENUM -> enumValue(field, (EnumValueDescriptor) value);
            case UINT32, FIXED32 -> Integer.toUnsignedString((Integer) value);
            case UINT64, FIXED64 -> Long.toUnsignedString((Long) value);
            case MESSAGE -> messageLiteral((Message) value);
            case DOUBLE -> floating((Double) value);
            case FLOAT -> floating(((Float) value).doubleValue());
            default -> String.valueOf(value);
        };
    }

    /** The value's name; an open enum yields a made-up name for a number it does not define. */
    private static String enumValue(FieldDescriptor field, EnumValueDescriptor value) {
        if (field.getEnumType().findValueByNumber(value.getNumber()) == null) {
            throw new IllegalArgumentException(
                    "option '" + field.getFullName() + "' holds " + value.getNumber()
                            + ", which enum " + field.getEnumType().getFullName()
                            + " does not define");
        }
        return value.getName();
    }

    /** Writes {@code inf}, {@code -inf} and {@code nan} as {@code .proto} spells them. */
    private static String floating(double value) {
        if (Double.isNaN(value)) {
            return "nan";
        }
        if (Double.isInfinite(value)) {
            return value > 0 ? "inf" : "-inf";
        }
        return String.valueOf(value);
    }

    private static String messageLiteral(Message message) {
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
                    parts.add(key + ": " + value(field, item));
                }
            } else {
                parts.add(key + ": " + value(field, entry.getValue()));
            }
        }
        return parts.isEmpty() ? "{}" : "{ " + String.join(", ", parts) + " }";
    }

    /**
     * Writes a string of the descriptor in quotes. A name or default may hold bytes that are not
     * UTF-8, which protoc reads from escapes, so those are written as escapes again.
     */
    static String quoted(ByteString stored) {
        return "\"" + (stored.isValidUtf8() ? escapeText(stored.toStringUtf8()) : escapeBytes(stored))
                + "\"";
    }

    private static String escapeText(String value) {
        StringBuilder out = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x80) {
                appendEscaped(out, c);
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }

    private static String escapeBytes(ByteString bytes) {
        StringBuilder out = new StringBuilder(bytes.size());
        for (int i = 0; i < bytes.size(); i++) {
            appendEscaped(out, bytes.byteAt(i) & 0xFF);
        }
        return out.toString();
    }

    private static void appendEscaped(StringBuilder out, int c) {
        switch (c) {
            case '\\' -> out.append("\\\\");
            case '"' -> out.append("\\\"");
            case '\n' -> out.append("\\n");
            case '\r' -> out.append("\\r");
            case '\t' -> out.append("\\t");
            default -> {
                if (c >= 0x20 && c <= 0x7E) {
                    out.append((char) c);
                } else {
                    out.append('\\')
                            .append((char) ('0' + ((c >> 6) & 7)))
                            .append((char) ('0' + ((c >> 3) & 7)))
                            .append((char) ('0' + (c & 7)));
                }
            }
        }
    }
}
