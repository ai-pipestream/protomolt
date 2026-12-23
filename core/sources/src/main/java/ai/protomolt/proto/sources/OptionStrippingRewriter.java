package ai.protomolt.proto.sources;

import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.internal.parser.EnumConstantElement;
import com.squareup.wire.schema.internal.parser.EnumElement;
import com.squareup.wire.schema.internal.parser.ExtendElement;
import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.GroupElement;
import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.OneOfElement;
import com.squareup.wire.schema.internal.parser.OptionElement;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
import com.squareup.wire.schema.internal.parser.RpcElement;
import com.squareup.wire.schema.internal.parser.ServiceElement;
import com.squareup.wire.schema.internal.parser.TypeElement;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

/**
 * Renders a {@code .proto} source with every option statement removed, preserving everything
 * else (structure, defaults, json names, documentation).
 *
 * <p>This is the front half of the compiler's option strategy. Wire's {@code SchemaEncoder}
 * cannot be trusted with options at all: it keys an intermediate map by the option field's
 * <em>simple</em> name (colliding same-named extension families), and its option value coercion
 * has no map branch — any map-valued option (for example {@code labels} on the meta annotation
 * family) aborts the whole encode with {@code "not implemented: map<...>"}. The encoder is
 * therefore fed only option-free structure, and {@link LinkedOptionsRepair} re-encodes every
 * option payload from the original linked model.</p>
 *
 * <p>The rewrite is parser-driven, never textual: the source is parsed with Wire's
 * {@link ProtoParser}, option lists are dropped from the resulting element tree, and the tree is
 * rendered back with {@code toSchema()}. A parse failure is loud and names the source.</p>
 */
final class OptionStrippingRewriter {

    private final String path;
    /** The characters in the source that an escape could also produce: 0x80 to octal 777. */
    private final BitSet spelledOut = new BitSet();

    private OptionStrippingRewriter(String path, String content) {
        this.path = path;
        content.chars().filter(c -> c >= 0x80 && c <= 0x1FF).forEach(spelledOut::set);
    }

    /**
     * Returns {@code content} with every option statement removed.
     *
     * @param path source path, used for error messages and the parse location
     * @throws ProtoCompilationException if the source does not parse, the element tree holds a
     *     shape this rewriter does not know, or the bytes of a default cannot be told
     */
    static String strip(String path, String content) throws ProtoCompilationException {
        ProtoFileElement parsed;
        try {
            parsed = ProtoParser.Companion.parse(Location.Companion.get(path), content);
        } catch (RuntimeException e) {
            throw new ProtoCompilationException("Failed to parse " + path + " for option stripping"
                    + (e.getMessage() == null ? "" : ": " + e.getMessage()), e);
        }
        return new OptionStrippingRewriter(path, content).stripFile(parsed).toSchema();
    }

    private ProtoFileElement stripFile(ProtoFileElement file) throws ProtoCompilationException {
        List<TypeElement> types = new ArrayList<>();
        for (TypeElement type : file.getTypes()) {
            types.add(stripType(type));
        }
        return new ProtoFileElement(file.getLocation(), file.getPackageName(), file.getSyntax(),
                file.getImports(), file.getPublicImports(), file.getWeakImports(),
                types, stripServices(file.getServices()), stripExtends(file.getExtendDeclarations()),
                List.of());
    }

    private TypeElement stripType(TypeElement type) throws ProtoCompilationException {
        if (type instanceof MessageElement message) {
            return stripMessage(message);
        }
        if (type instanceof EnumElement enumElement) {
            return stripEnum(enumElement);
        }
        throw new ProtoCompilationException("unknown type element " + type.getClass().getName()
                + " (" + type.getName() + ") — extend the option-stripping rewriter");
    }

    private MessageElement stripMessage(MessageElement message) throws ProtoCompilationException {
        List<TypeElement> nested = new ArrayList<>();
        for (TypeElement type : message.getNestedTypes()) {
            nested.add(stripType(type));
        }
        return new MessageElement(message.getLocation(), message.getName(), message.getDocumentation(),
                nested, List.of(), message.getReserveds(), stripFields(message.getFields()),
                stripOneOfs(message.getOneOfs()), message.getExtensions(),
                stripGroups(message.getGroups()), stripExtends(message.getExtendDeclarations()));
    }

    private static EnumElement stripEnum(EnumElement enumElement) {
        List<EnumConstantElement> constants = new ArrayList<>();
        for (EnumConstantElement constant : enumElement.getConstants()) {
            constants.add(new EnumConstantElement(constant.getLocation(), constant.getName(),
                    constant.getTag(), constant.getDocumentation(), List.of()));
        }
        return new EnumElement(enumElement.getLocation(), enumElement.getName(),
                enumElement.getDocumentation(), structuralEnumOptions(enumElement),
                constants, enumElement.getReserveds());
    }

    /**
     * {@code allow_alias} is the one enum option that changes what links: without it the
     * stripped schema rejects duplicate constant tags. It stays; everything else is an option
     * payload and is restored from the linked model by the repair pass.
     */
    private static List<OptionElement> structuralEnumOptions(EnumElement enumElement) {
        List<OptionElement> kept = new ArrayList<>();
        for (OptionElement option : enumElement.getOptions()) {
            if (option.getName().equals("allow_alias")) {
                kept.add(option);
            }
        }
        return kept;
    }

    private static List<ServiceElement> stripServices(List<ServiceElement> services) {
        List<ServiceElement> stripped = new ArrayList<>();
        for (ServiceElement service : services) {
            List<RpcElement> rpcs = new ArrayList<>();
            for (RpcElement rpc : service.getRpcs()) {
                rpcs.add(new RpcElement(rpc.getLocation(), rpc.getName(), rpc.getDocumentation(),
                        rpc.getRequestType(), rpc.getResponseType(),
                        rpc.getRequestStreaming(), rpc.getResponseStreaming(), List.of()));
            }
            stripped.add(new ServiceElement(service.getLocation(), service.getName(),
                    service.getDocumentation(), rpcs, List.of()));
        }
        return stripped;
    }

    private List<ExtendElement> stripExtends(List<ExtendElement> extendsList) throws ProtoCompilationException {
        List<ExtendElement> stripped = new ArrayList<>();
        for (ExtendElement extend : extendsList) {
            stripped.add(new ExtendElement(extend.getLocation(), extend.getName(),
                    extend.getDocumentation(), stripFields(extend.getFields())));
        }
        return stripped;
    }

    private List<OneOfElement> stripOneOfs(List<OneOfElement> oneOfs) throws ProtoCompilationException {
        List<OneOfElement> stripped = new ArrayList<>();
        for (OneOfElement oneOf : oneOfs) {
            stripped.add(new OneOfElement(oneOf.getName(), oneOf.getDocumentation(),
                    stripFields(oneOf.getFields()), stripGroups(oneOf.getGroups()), List.of(),
                    oneOf.getLocation()));
        }
        return stripped;
    }

    private List<GroupElement> stripGroups(List<GroupElement> groups) throws ProtoCompilationException {
        List<GroupElement> stripped = new ArrayList<>();
        for (GroupElement group : groups) {
            stripped.add(new GroupElement(group.getLabel(), group.getLocation(), group.getName(),
                    group.getTag(), group.getDocumentation(), stripFields(group.getFields())));
        }
        return stripped;
    }

    private List<FieldElement> stripFields(List<FieldElement> fields) throws ProtoCompilationException {
        List<FieldElement> stripped = new ArrayList<>();
        for (FieldElement field : fields) {
            stripped.add(new FieldElement(field.getLocation(), field.getLabel(), field.getType(),
                    field.getName(), structuralDefault(field), field.getJsonName(), field.getTag(),
                    field.getDocumentation(), List.of()));
        }
        return stripped;
    }

    /**
     * Wire renders the default of a {@code bytes} field without quotes, and a descriptor holds it
     * escaped the way {@code protoc} does. Every other default renders as it was parsed.
     */
    private String structuralDefault(FieldElement field) throws ProtoCompilationException {
        String value = field.getDefaultValue();
        if (value == null || !field.getType().equals("bytes")) {
            return value;
        }
        String escaped = escapeBytes(defaultBytes(field.getName(), value));
        StringBuilder literal = new StringBuilder(escaped.length() + 2).append('"');
        for (int i = 0; i < escaped.length(); i++) {
            char c = escaped.charAt(i);
            if (c == '"' || c == '\\') {
                literal.append('\\');
            }
            literal.append(c);
        }
        return literal.append('"').toString();
    }

    /**
     * The bytes a parsed default stands for. Wire decodes the escape {@code \xe9} (one byte) and
     * the letter with that code point (two bytes in UTF-8) to the same character, so the value is
     * read as an escape when the source never spells the letter, and refused when it does.
     */
    private byte[] defaultBytes(String fieldName, String value) throws ProtoCompilationException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(value.length());
        int codePoint;
        for (int i = 0; i < value.length(); i += Character.charCount(codePoint)) {
            codePoint = value.codePointAt(i);
            boolean authored = codePoint > 0x1FF || spelledOut.get(codePoint);
            if (codePoint < 0x80 || (codePoint <= 0xFF && !authored)) {
                bytes.write(codePoint);
            } else if (codePoint > 0xFF && authored) {
                bytes.writeBytes(Character.toString(codePoint).getBytes(StandardCharsets.UTF_8));
            } else {
                throw new ProtoCompilationException("Cannot tell the bytes of the default of field "
                        + fieldName + " in " + path + ": write each byte above 0x7F as an escape,"
                        + " and keep the character with the same code out of the file");
            }
        }
        return bytes.toByteArray();
    }

    /** Escapes bytes as {@code protoc} writes them into {@code default_value}. */
    private static String escapeBytes(byte[] bytes) {
        StringBuilder out = new StringBuilder(bytes.length);
        for (byte b : bytes) {
            int c = b & 0xFF;
            switch (c) {
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                case '"', '\'', '\\' -> out.append('\\').append((char) c);
                default -> {
                    if (c >= 0x20 && c < 0x7F) {
                        out.append((char) c);
                    } else {
                        out.append('\\').append((char) ('0' + (c >> 6)))
                                .append((char) ('0' + (c >> 3 & 7))).append((char) ('0' + (c & 7)));
                    }
                }
            }
        }
        return out.toString();
    }
}
