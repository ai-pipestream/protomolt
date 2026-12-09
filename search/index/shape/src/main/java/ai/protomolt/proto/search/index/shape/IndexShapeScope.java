package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.cel.CelEnvironmentFactory;
import com.google.common.primitives.UnsignedLong;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import dev.cel.bundle.Cel;
import dev.cel.common.types.CelType;
import dev.cel.common.types.ListType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.StructTypeReference;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Compile-time variable typing, dotted field-path resolution, and canonical map-entry sorting
 * for {@link IndexShape} scopes.
 */
final class IndexShapeScope {

    static final String ROOT_VAR = "source";
    static final int MAP_KEY_NUMBER = 1;
    static final int MAP_VALUE_NUMBER = 2;

    /**
     * One variable bound in the scope (root {@code source}, a repeated element, a map entry,
     * or a synthetic {@code _index}, {@code _key}, or {@code _value} companion).
     */
    record VarBinding(
            String name,
            CelType celType,
            FieldDescriptorProto.Type protoType,
            Descriptor messageType,
            FieldDescriptor backingField,
            List<FieldDescriptor> lineageChain) {
    }

    /** Resolved path reading from a scope variable and zero or more nested field steps. */
    record ResolvedPath(
            VarBinding rootVar,
            List<FieldDescriptor> steps,
            FieldDescriptorProto.Type protoType,
            Descriptor messageType,
            boolean repeated,
            List<FieldDescriptor> contributingFields) {

        Object read(Map<String, Object> runtimeVars) {
            Object current = runtimeVars.get(rootVar.name());
            if (current == null) {
                return null;
            }
            for (int i = 0; i < steps.size(); i++) {
                if (!(current instanceof Message msg)) {
                    return null;
                }
                FieldDescriptor step = steps.get(i);
                boolean last = i == steps.size() - 1;
                if (step.isRepeated()) {
                    if (!last) {
                        return null;
                    }
                    List<?> list = (List<?>) msg.getField(step);
                    return list.isEmpty() ? null : normalizeList(step, list);
                }
                if (!msg.hasField(step)) {
                    if (last && !step.hasPresence()) {
                        // MapEntry key/value and proto3 scalars: read non-default or explicit map parts
                        if (msg.getDescriptorForType().getOptions().getMapEntry()) {
                            return normalizeValue(step, msg.getField(step));
                        }
                    }
                    return null;
                }
                Object raw = msg.getField(step);
                current = last ? normalizeValue(step, raw) : raw;
            }
            return current;
        }
    }

    private final String shapeId;
    private final Map<String, VarBinding> variables = new LinkedHashMap<>();

    IndexShapeScope(String shapeId, Descriptor sourceDescriptor) {
        this.shapeId = shapeId;
        variables.put(ROOT_VAR, new VarBinding(
                ROOT_VAR,
                StructTypeReference.create(sourceDescriptor.getFullName()),
                FieldDescriptorProto.Type.TYPE_MESSAGE,
                sourceDescriptor,
                null,
                List.of()));
    }

    private IndexShapeScope(String shapeId, Map<String, VarBinding> existing) {
        this.shapeId = shapeId;
        this.variables.putAll(existing);
    }

    IndexShapeScope copy() {
        return new IndexShapeScope(shapeId, variables);
    }

    boolean hasVariable(String name) {
        return variables.containsKey(name);
    }

    Map<String, Descriptor> messageVariables() {
        Map<String, Descriptor> out = new LinkedHashMap<>();
        for (VarBinding binding : variables.values()) {
            if (binding.messageType() != null) {
                out.put(binding.name(), binding.messageType());
            }
        }
        return out;
    }

    List<FieldDescriptor> lineageForVariable(String varName) {
        VarBinding binding = variables.get(varName);
        return binding == null ? List.of() : binding.lineageChain();
    }

    void bindRepeated(String alias, FieldDescriptor repeatedField, List<FieldDescriptor> chain) {
        registerUnique(alias, new VarBinding(
                alias,
                celElementTypeOf(repeatedField),
                protoElementTypeOf(repeatedField),
                repeatedField.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                        ? repeatedField.getMessageType() : null,
                repeatedField,
                chain));
        registerUnique(alias + "_index", new VarBinding(
                alias + "_index",
                SimpleType.INT,
                FieldDescriptorProto.Type.TYPE_INT64,
                null,
                null,
                chain));
    }

    void bindMap(String alias, FieldDescriptor mapField, List<FieldDescriptor> chain) {
        Descriptor entryType = mapField.getMessageType();
        FieldDescriptor keyField = entryType.findFieldByNumber(MAP_KEY_NUMBER);
        FieldDescriptor valField = entryType.findFieldByNumber(MAP_VALUE_NUMBER);
        List<FieldDescriptor> keyChain = append(chain, keyField);
        List<FieldDescriptor> valChain = append(chain, valField);

        registerUnique(alias, new VarBinding(
                alias,
                StructTypeReference.create(entryType.getFullName()),
                FieldDescriptorProto.Type.TYPE_MESSAGE,
                entryType,
                mapField,
                chain));
        registerUnique(alias + "_key", new VarBinding(
                alias + "_key",
                celElementTypeOf(keyField),
                protoElementTypeOf(keyField),
                null,
                keyField,
                keyChain));
        registerUnique(alias + "_value", new VarBinding(
                alias + "_value",
                celElementTypeOf(valField),
                protoElementTypeOf(valField),
                valField.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                        ? valField.getMessageType() : null,
                valField,
                valChain));
        registerUnique(alias + "_index", new VarBinding(
                alias + "_index",
                SimpleType.INT,
                FieldDescriptorProto.Type.TYPE_INT64,
                null,
                null,
                chain));
    }

    private void registerUnique(String varName, VarBinding binding) {
        if (variables.containsKey(varName)) {
            throw new IndexShapeException(
                    shapeId, varName, "Split binding collides with existing scope variable '" + varName + "'");
        }
        variables.put(varName, binding);
    }

    Cel buildCel() {
        CelEnvironmentFactory factory = CelEnvironmentFactory.builder();
        for (VarBinding binding : variables.values()) {
            if (binding.messageType() != null) {
                factory.addMessageVar(binding.name(), binding.messageType());
            } else {
                factory.addVar(binding.name(), binding.celType());
            }
        }
        return factory.build();
    }

    ResolvedPath resolvePath(String location, String rawPath, boolean allowRepeatedLeaf) {
        String trimmed = rawPath == null ? "" : rawPath.trim();
        if (trimmed.isEmpty()) {
            throw new IndexShapeException(shapeId, location, "field_path must not be blank");
        }
        List<String> segments = splitDots(location, trimmed);
        VarBinding root;
        int index;
        if (variables.containsKey(segments.getFirst())) {
            root = variables.get(segments.getFirst());
            index = 1;
        } else {
            root = variables.get(ROOT_VAR);
            index = 0;
        }

        if (index == segments.size()) {
            return new ResolvedPath(
                    root,
                    List.of(),
                    root.protoType(),
                    root.messageType(),
                    false,
                    root.lineageChain());
        }

        if (root.messageType() == null) {
            throw new IndexShapeException(
                    shapeId,
                    location,
                    "Cannot traverse field '" + segments.get(index)
                            + "' on scalar binding '" + root.name() + "'");
        }

        Descriptor current = root.messageType();
        List<FieldDescriptor> steps = new ArrayList<>(segments.size() - index);
        List<FieldDescriptor> contributors = new ArrayList<>(root.lineageChain());
        for (int i = index; i < segments.size(); i++) {
            String seg = segments.get(i);
            FieldDescriptor field = current.findFieldByName(seg);
            if (field == null) {
                throw new IndexShapeException(
                        shapeId,
                        location,
                        "Field '" + seg + "' does not exist on " + current.getFullName()
                                + " (resolving '" + trimmed + "')");
            }
            steps.add(field);
            contributors.add(field);
            boolean last = i == segments.size() - 1;
            if (!last) {
                if (field.isMapField()) {
                    throw new IndexShapeException(
                            shapeId,
                            location,
                            "Path '" + trimmed + "' traverses map field '" + seg
                                    + "' without an IndexSplitRule");
                }
                if (field.isRepeated()) {
                    throw new IndexShapeException(
                            shapeId,
                            location,
                            "Path '" + trimmed + "' traverses repeated field '" + seg
                                    + "' without an IndexSplitRule");
                }
                if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                    throw new IndexShapeException(
                            shapeId,
                            location,
                            "Path '" + trimmed + "' traverses non-message field '" + seg + "'");
                }
                current = field.getMessageType();
            }
        }

        FieldDescriptor leaf = steps.getLast();
        if (leaf.isMapField() && !allowRepeatedLeaf) {
            throw new IndexShapeException(
                    shapeId,
                    location,
                    "Path '" + trimmed + "' ends at map field '" + leaf.getName()
                            + "'; carve it with an IndexSplitRule");
        }
        if (leaf.isRepeated() && !allowRepeatedLeaf) {
            throw new IndexShapeException(
                    shapeId,
                    location,
                    "Path '" + trimmed + "' ends at repeated field '" + leaf.getName()
                            + "'; set repeated=true on IndexShapeField or add an IndexSplitRule");
        }
        return new ResolvedPath(
                root,
                List.copyOf(steps),
                protoElementTypeOf(leaf),
                leaf.getJavaType() == FieldDescriptor.JavaType.MESSAGE ? leaf.getMessageType() : null,
                leaf.isRepeated(),
                List.copyOf(contributors));
    }

    private List<String> splitDots(String location, String path) {
        List<String> parts = new ArrayList<>();
        int start = 0;
        while (true) {
            int dot = path.indexOf('.', start);
            String seg = dot < 0 ? path.substring(start) : path.substring(start, dot);
            if (seg.isEmpty() || hasWhitespace(seg)) {
                throw new IndexShapeException(
                        shapeId, location, "Malformed field path '" + path + "'");
            }
            parts.add(seg);
            if (dot < 0) {
                return parts;
            }
            start = dot + 1;
        }
    }

    private static boolean hasWhitespace(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (Character.isWhitespace(s.charAt(i))) {
                return true;
            }
        }
        return false;
    }

    static FieldDescriptorProto.Type protoElementTypeOf(FieldDescriptor field) {
        if (field.getJavaType() == FieldDescriptor.JavaType.ENUM) {
            return FieldDescriptorProto.Type.TYPE_STRING;
        }
        return field.getType().toProto();
    }

    static CelType celElementTypeOf(FieldDescriptor field) {
        CelType single = switch (field.getType()) {
            case STRING -> SimpleType.STRING;
            case BOOL -> SimpleType.BOOL;
            case BYTES -> SimpleType.BYTES;
            case FLOAT, DOUBLE -> SimpleType.DOUBLE;
            case INT32, INT64, SINT32, SINT64, SFIXED32, SFIXED64, ENUM -> SimpleType.INT;
            case UINT32, UINT64, FIXED32, FIXED64 -> SimpleType.UINT;
            case MESSAGE, GROUP -> {
                String fullName = field.getMessageType().getFullName();
                yield switch (fullName) {
                    case "google.protobuf.Timestamp" -> SimpleType.TIMESTAMP;
                    case "google.protobuf.Duration" -> SimpleType.DURATION;
                    default -> StructTypeReference.create(fullName);
                };
            }
        };
        return field.isRepeated() && !field.isMapField() ? ListType.create(single) : single;
    }

    static Object normalizeValue(FieldDescriptor field, Object raw) {
        if (raw == null) {
            return null;
        }
        if (raw instanceof EnumValueDescriptor ev) {
            return ev.getName();
        }
        return switch (field.getType()) {
            case UINT32, FIXED32 -> UnsignedLong.fromLongBits(Integer.toUnsignedLong((Integer) raw));
            case UINT64, FIXED64 -> UnsignedLong.fromLongBits((Long) raw);
            default -> raw;
        };
    }

    private static List<Object> normalizeList(FieldDescriptor field, List<?> raw) {
        List<Object> out = new ArrayList<>(raw.size());
        for (Object item : raw) {
            out.add(normalizeValue(field, item));
        }
        return out;
    }

    static List<Message> sortMapEntries(FieldDescriptor mapField, List<?> rawEntries) {
        FieldDescriptor keyField = mapField.getMessageType().findFieldByNumber(MAP_KEY_NUMBER);
        Map<Object, Message> deduplicated = new LinkedHashMap<>(rawEntries.size());
        for (Object item : rawEntries) {
            Message entry = (Message) item;
            deduplicated.put(entry.getField(keyField), entry);
        }
        Comparator<Object> keyOrder = canonicalKeyComparator(keyField);
        List<Map.Entry<Object, Message>> pairs = new ArrayList<>(deduplicated.entrySet());
        pairs.sort((a, b) -> keyOrder.compare(a.getKey(), b.getKey()));
        List<Message> sorted = new ArrayList<>(pairs.size());
        for (Map.Entry<Object, Message> pair : pairs) {
            sorted.add(pair.getValue());
        }
        return sorted;
    }

    static String formatMapKey(FieldDescriptor keyField, Object rawKey) {
        return switch (keyField.getType()) {
            case UINT32, FIXED32 -> Integer.toUnsignedString((Integer) rawKey);
            case UINT64, FIXED64 -> Long.toUnsignedString((Long) rawKey);
            default -> String.valueOf(rawKey);
        };
    }

    private static Comparator<Object> canonicalKeyComparator(FieldDescriptor keyField) {
        return switch (keyField.getType()) {
            case BOOL -> (a, b) -> Boolean.compare((Boolean) a, (Boolean) b);
            case INT32, SINT32, SFIXED32 -> (a, b) -> Integer.compare((Integer) a, (Integer) b);
            case UINT32, FIXED32 -> (a, b) -> Integer.compareUnsigned((Integer) a, (Integer) b);
            case INT64, SINT64, SFIXED64 -> (a, b) -> Long.compare((Long) a, (Long) b);
            case UINT64, FIXED64 -> (a, b) -> Long.compareUnsigned((Long) a, (Long) b);
            case STRING -> (a, b) -> Arrays.compareUnsigned(
                    ((String) a).getBytes(StandardCharsets.UTF_8),
                    ((String) b).getBytes(StandardCharsets.UTF_8));
            default -> throw new IllegalStateException("Unsupported map key type: " + keyField.getType());
        };
    }

    private static List<FieldDescriptor> append(List<FieldDescriptor> prefix, FieldDescriptor next) {
        List<FieldDescriptor> out = new ArrayList<>(prefix.size() + 1);
        out.addAll(prefix);
        out.add(next);
        return List.copyOf(out);
    }
}
