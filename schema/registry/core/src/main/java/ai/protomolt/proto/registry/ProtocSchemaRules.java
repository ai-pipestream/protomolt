package ai.protomolt.proto.registry;

import ai.protomolt.proto.formats.Formats;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.Edition;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumOptions;
import com.google.protobuf.DescriptorProtos.FeatureSet;
import com.google.protobuf.DescriptorProtos.FeatureSet.FieldPresence;
import com.google.protobuf.DescriptorProtos.FeatureSet.JsonFormat;
import com.google.protobuf.DescriptorProtos.FeatureSet.VisibilityFeature.DefaultSymbolVisibility;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileOptions;
import com.google.protobuf.DescriptorProtos.SymbolVisibility;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.GenericDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.Descriptors.OneofDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.ToIntFunction;

import static ai.protomolt.proto.registry.ProtocNames.refused;

/**
 * The rules protoc has for a {@code .proto} file beyond those protobuf-java checks when it links a
 * descriptor. A descriptor that breaks one links and can be written as text, but the text does not
 * compile or describes something else, such as a required proto3 field without its label.
 *
 * <p>The rules are those of protoc 37: its descriptor builder, its parser for what text cannot say,
 * and its command line. The last ones, such as the reserved field numbers 19000 to 19999, protoc
 * applies only to files it is asked to compile. A set may therefore hold an imported file that
 * breaks them, and {@code compiled} tells which case applies.</p>
 *
 * <p>A broken rule is an {@link IllegalArgumentException} that names the element. What protoc only
 * warns about is accepted. Options are checked where they are written, by {@link ProtoOptionText},
 * names by {@link ProtocSourceFeatures}, and clashes between names by {@link ProtocSymbolTable}.</p>
 */
final class ProtocSchemaRules {

    static final int MAX_FIELD_NUMBER = 536_870_911;

    private static final int FIRST_PROTOBUF_NUMBER = 19_000;
    private static final int LAST_PROTOBUF_NUMBER = 19_999;
    private static final int MAX_FIELDS_PER_MESSAGE = 65_535;
    private static final int MAX_NESTING = 31;
    private static final int MAX_PACKAGE_LENGTH = 511;
    private static final int MAX_PACKAGE_DOTS = 100;

    /** The messages a proto3 file may extend. */
    private static final Set<String> OPTION_MESSAGES = Set.of(
            "google.protobuf.FileOptions", "google.protobuf.MessageOptions",
            "google.protobuf.FieldOptions", "google.protobuf.EnumOptions",
            "google.protobuf.EnumValueOptions", "google.protobuf.ServiceOptions",
            "google.protobuf.MethodOptions", "google.protobuf.OneofOptions",
            "google.protobuf.ExtensionRangeOptions");

    private final FileDescriptor file;
    private final FileDescriptorProto proto;
    private final Edition edition;
    private final boolean compiled;
    private final Map<String, FieldDescriptor> extensionNumbers = new HashMap<>();

    private ProtocSchemaRules(FileDescriptor file, boolean compiled) {
        this.file = file;
        this.proto = file.toProto();
        this.edition = editionOf(proto);
        this.compiled = compiled;
    }

    /**
     * Returns the edition of {@code file}, with the legacy ones for proto2 and proto3.
     *
     * @throws IllegalArgumentException if the syntax is none protoc knows, or the edition is
     *                                  missing, is not one protoc accepts, or contradicts the syntax
     */
    static Edition editionOf(FileDescriptorProto file) {
        String syntax = file.getSyntax();
        if ("editions".equals(syntax)) {
            return switch (file.getEdition()) {
                case EDITION_2023, EDITION_2024, EDITION_2026 -> file.getEdition();
                default -> throw new IllegalArgumentException("'" + file.getName() + "' has syntax "
                        + "\"editions\" and " + (file.hasEdition()
                                ? file.getEdition() + ", which is not a supported edition"
                                : "names no edition this registry knows"));
            };
        }
        Edition legacy = switch (syntax) {
            case "", "proto2" -> Edition.EDITION_PROTO2;
            case "proto3" -> Edition.EDITION_PROTO3;
            default -> throw new IllegalArgumentException(
                    "'" + file.getName() + "' has the unknown syntax \"" + syntax + "\"");
        };
        if (file.hasEdition() && file.getEdition() != legacy) {
            throw new IllegalArgumentException("'" + file.getName() + "' has syntax \"" + syntax
                    + "\" and names " + file.getEdition() + ", which needs syntax \"editions\"");
        }
        return legacy;
    }

    /**
     * Checks {@code file} against protoc's rules.
     *
     * @param compiled whether protoc would be asked to compile the file rather than only import it
     * @throws IllegalArgumentException if protoc would refuse the file
     */
    static void check(FileDescriptor file, boolean compiled) {
        new ProtocSchemaRules(file, compiled).checkFile();
    }

    private boolean isEditions() {
        return edition.getNumber() >= Edition.EDITION_2023_VALUE;
    }

    // ---- files ----------------------------------------------------------------------------------

    private void checkFile() {
        FileOptions options = proto.getOptions();
        ProtocFeatureRules.checkDeclared(file, options.getFeatures(), edition);
        checkPackage();
        checkImports();
        if (isEditions()) {
            if (options.getFeatures().getFieldPresence() == FieldPresence.LEGACY_REQUIRED) {
                throw refused(file, "makes every field required by default");
            }
            if (options.getJavaStringCheckUtf8()) {
                throw refused(file, "sets java_string_check_utf8, which editions do not have");
            }
        }
        JsonFormat json = ProtocFeatureRules.jsonFormat(
                options.getFeatures(), ProtocFeatureRules.defaultJsonFormat(edition));
        for (Descriptor message : file.getMessageTypes()) {
            checkMessage(message, 1, json);
        }
        for (EnumDescriptor enumType : file.getEnumTypes()) {
            checkEnum(enumType);
        }
        for (FieldDescriptor extension : file.getExtensions()) {
            checkField(extension);
        }
        for (ServiceDescriptor service : file.getServices()) {
            checkService(service);
        }
    }

    private void checkPackage() {
        String name = file.getPackage();
        int dots = 0;
        for (int i = 0; i < name.length(); i++) {
            if (name.charAt(i) == '.') {
                dots++;
            }
        }
        if (name.length() > MAX_PACKAGE_LENGTH || dots > MAX_PACKAGE_DOTS) {
            throw refused(file, "has the package '" + name + "', which is too long or too deep");
        }
    }

    private void checkImports() {
        if (proto.getOptionDependencyCount() > 0 && edition.getNumber() < Edition.EDITION_2024_VALUE) {
            throw refused(file, "imports '" + proto.getOptionDependency(0)
                    + "' for its options only, which edition 2024 introduced");
        }
        if (proto.getWeakDependencyCount() > 0) {
            String weak = proto.getDependency(proto.getWeakDependency(0));
            if (edition.getNumber() >= Edition.EDITION_2024_VALUE) {
                throw refused(file, "has the weak import '" + weak + "', which edition 2024 removed");
            }
            for (int index : proto.getWeakDependencyList()) {
                if (proto.getPublicDependencyList().contains(index)) {
                    throw refused(file, "imports '" + proto.getDependency(index)
                            + "' as both public and weak");
                }
            }
        }
        if (!isLite(file)) {
            for (FileDescriptor dependency : file.getDependencies()) {
                if (isLite(dependency)) {
                    throw refused(file, "is not lite and imports '" + dependency.getName()
                            + "', which has optimize_for = LITE_RUNTIME");
                }
            }
        }
    }

    private static boolean isLite(FileDescriptor file) {
        return file.getOptions().getOptimizeFor() == FileOptions.OptimizeMode.LITE_RUNTIME;
    }

    /** A type of another file must be visible outside that file. */
    private void requireVisible(
            GenericDescriptor element,
            FileDescriptor owner,
            String type,
            SymbolVisibility visibility,
            boolean nested) {
        if (owner != file && !ProtocSourceFeatures.isVisibleToImporters(owner, visibility, nested)) {
            throw refused(element, "uses '" + type + "', which is local to '" + owner.getName() + "'");
        }
    }

    private void requireVisible(GenericDescriptor element, Descriptor type) {
        requireVisible(element, type.getFile(), type.getFullName(), type.toProto().getVisibility(),
                type.getContainingType() != null);
    }

    private void checkVisibility(
            GenericDescriptor element, SymbolVisibility visibility, boolean nestedExport) {
        if (visibility != SymbolVisibility.VISIBILITY_UNSET
                && edition.getNumber() < Edition.EDITION_2024_VALUE) {
            throw refused(element, "has a visibility keyword, which edition 2024 introduced");
        }
        if (nestedExport && proto.getOptions().getFeatures().getDefaultSymbolVisibility()
                == DefaultSymbolVisibility.STRICT) {
            throw refused(element, "is nested and exported although the file is STRICT");
        }
    }

    // ---- messages -------------------------------------------------------------------------------

    private void checkMessage(Descriptor message, int depth, JsonFormat inherited) {
        DescriptorProto declared = message.toProto();
        if (depth > MAX_NESTING) {
            throw refused(message, "is nested deeper than " + MAX_NESTING + " messages");
        }
        ProtocFeatureRules.checkDeclared(message, declared.getOptions().getFeatures(), edition);
        checkVisibility(message, declared.getVisibility(), message.getContainingType() != null
                && declared.getVisibility() == SymbolVisibility.VISIBILITY_EXPORT);
        checkNumbers(message, declared);
        checkReservedNames(message, declared.getReservedNameList(), message.getFields());
        checkOneofs(message);
        if (declared.getOptions().getMessageSetWireFormat()) {
            checkMessageSet(message);
        }
        if (edition == Edition.EDITION_PROTO3 && declared.getExtensionRangeCount() > 0) {
            throw refused(message, "declares an extension range, which proto3 does not have");
        }
        JsonFormat json = ProtocFeatureRules.jsonFormat(declared.getOptions().getFeatures(), inherited);
        if (!declared.getOptions().getDeprecatedLegacyJsonFieldConflicts()) {
            checkJsonNames(message.getFields(), json);
        }
        Set<Descriptor> mapEntries = null;
        for (FieldDescriptor field : message.getFields()) {
            checkField(field);
            if (field.isMapField()) {
                mapEntries = mapEntries == null ? new HashSet<>() : mapEntries;
                if (!mapEntries.add(field.getMessageType())) {
                    throw refused(field, "shares its map entry with another field");
                }
            }
        }
        for (FieldDescriptor extension : message.getExtensions()) {
            checkField(extension);
        }
        for (EnumDescriptor nested : message.getEnumTypes()) {
            checkEnum(nested);
        }
        for (Descriptor nested : message.getNestedTypes()) {
            checkMessage(nested, depth + 1, json);
        }
    }

    private void checkMessageSet(Descriptor message) {
        if (edition == Edition.EDITION_PROTO3) {
            throw refused(message, "is a message set, which proto3 does not have");
        }
        if (!message.getFields().isEmpty()) {
            throw refused(message, "is a message set and has the field '"
                    + message.getFields().getFirst().getName() + "'");
        }
    }

    /** A range of numbers with an exclusive end, which an {@code int} may not hold. */
    private record Range(String kind, int start, long end) {

        @Override
        public String toString() {
            return kind + " range " + start + " to " + (end - 1);
        }
    }

    private void checkNumbers(Descriptor message, DescriptorProto declared) {
        if (message.getFields().size() > MAX_FIELDS_PER_MESSAGE) {
            throw refused(message, "has more than " + MAX_FIELDS_PER_MESSAGE + " fields");
        }
        if (declared.getReservedRangeCount() == 0 && declared.getExtensionRangeCount() == 0) {
            return;
        }
        List<Range> ranges = new ArrayList<>();
        for (DescriptorProto.ReservedRange range : declared.getReservedRangeList()) {
            ranges.add(new Range("reserved", range.getStart(), range.getEnd()));
        }
        long last = declared.getOptions().getMessageSetWireFormat() ? Integer.MAX_VALUE : MAX_FIELD_NUMBER;
        for (DescriptorProto.ExtensionRange range : declared.getExtensionRangeList()) {
            if (range.getEnd() - 1L > last) {
                throw refused(message, "has an extension range above " + last);
            }
            ranges.add(new Range("extension", range.getStart(), range.getEnd()));
        }
        for (Range range : ranges) {
            if (range.start() <= 0) {
                throw refused(message, "has the " + range + ", which starts below 1");
            }
        }
        checkRanges(message, ranges, message.getFields(),
                FieldDescriptor::getNumber, FieldDescriptor::getName);
    }

    /** No two ranges may overlap, and no member may have a number inside one. */
    private static <T> void checkRanges(
            GenericDescriptor element,
            List<Range> ranges,
            List<T> members,
            ToIntFunction<T> number,
            Function<T, String> name) {
        if (ranges.isEmpty()) {
            return;
        }
        for (Range range : ranges) {
            if (range.start() >= range.end()) {
                throw refused(element, "has a " + range.kind() + " range that starts at "
                        + range.start() + " and is empty");
            }
        }
        List<Range> sorted = new ArrayList<>(ranges);
        sorted.sort(Comparator.comparingInt(Range::start));
        for (int i = 1; i < sorted.size(); i++) {
            if (sorted.get(i).start() < sorted.get(i - 1).end()) {
                throw refused(element, "has the " + sorted.get(i) + ", which overlaps the "
                        + sorted.get(i - 1));
            }
        }
        for (T member : members) {
            int value = number.applyAsInt(member);
            int low = 0;
            int high = sorted.size() - 1;
            while (low <= high) {
                int middle = (low + high) >>> 1;
                Range range = sorted.get(middle);
                if (value < range.start()) {
                    high = middle - 1;
                } else if (value >= range.end()) {
                    low = middle + 1;
                } else {
                    throw refused(element, "gives '" + name.apply(member) + "' the number " + value
                            + " of its " + range);
                }
            }
        }
    }

    private void checkReservedNames(
            GenericDescriptor element,
            List<String> reserved,
            Collection<? extends GenericDescriptor> members) {
        if (reserved.isEmpty()) {
            return;
        }
        Set<String> names = new HashSet<>();
        for (String name : reserved) {
            if (!names.add(name)) {
                throw refused(element, "reserves the name '" + name + "' twice");
            }
            if (isEditions() && !Formats.isIdentifier(name)) {
                throw refused(element, "reserves '" + name
                        + "', which is no identifier, so an editions file cannot name it");
            }
        }
        for (GenericDescriptor member : members) {
            if (names.contains(member.getName())) {
                throw refused(element, "uses the name '" + member.getName() + "' that it reserves");
            }
        }
    }

    private void checkOneofs(Descriptor message) {
        for (OneofDescriptor oneof : message.getOneofs()) {
            if (oneof.getFieldCount() == 0) {
                throw refused(oneof, "has no fields");
            }
            ProtocFeatureRules.checkDeclared(
                    oneof, oneof.toProto().getOptions().getFeatures(), edition);
        }
        if (message.getOneofs().isEmpty()) {
            for (FieldDescriptor field : message.getFields()) {
                requireOwnOneof(field, null);
            }
            return;
        }
        OneofDescriptor current = null;
        Set<OneofDescriptor> ended = new HashSet<>();
        for (FieldDescriptor field : message.getFields()) {
            OneofDescriptor oneof = field.getContainingOneof();
            if (oneof != current) {
                if (current != null) {
                    ended.add(current);
                }
                if (ended.contains(oneof)) {
                    throw refused(message, "has the field '" + field.getName() + "' of oneof '"
                            + oneof.getName() + "' apart from the other fields of the oneof");
                }
                current = oneof;
            }
            if (oneof != null
                    && field.toProto().getLabel() != FieldDescriptorProto.Label.LABEL_OPTIONAL) {
                throw refused(field, "is in a oneof and has a label");
            }
            requireOwnOneof(field, oneof);
        }
    }

    private static void requireOwnOneof(FieldDescriptor field, OneofDescriptor oneof) {
        if (field.toProto().getProto3Optional() && (oneof == null || oneof.getFieldCount() != 1)) {
            throw refused(field, "is proto3 optional and has no oneof of its own");
        }
    }

    /**
     * Two fields may not have one JSON name. Field masks ignore {@code json_name}, so the default
     * names are compared as well. The legacy JSON format turns a conflict that involves a default
     * name into a warning.
     */
    private static void checkJsonNames(List<FieldDescriptor> fields, JsonFormat json) {
        if (fields.isEmpty()) {
            return;
        }
        Map<String, FieldDescriptor> byName = HashMap.newHashMap(fields.size());
        boolean declared = false;
        for (FieldDescriptor field : fields) {
            String name = ProtocNames.jsonName(field.getName());
            FieldDescriptor other = byName.putIfAbsent(name, field);
            if (other != null && json != JsonFormat.LEGACY_BEST_EFFORT) {
                throw sameJsonName(field, name, other);
            }
            declared |= field.toProto().hasJsonName() && !field.toProto().getJsonName().equals(name);
        }
        if (declared) {
            checkDeclaredJsonNames(fields, json);
        }
    }

    private static void checkDeclaredJsonNames(List<FieldDescriptor> fields, JsonFormat json) {
        Map<String, FieldDescriptor> byName = HashMap.newHashMap(fields.size());
        for (FieldDescriptor field : fields) {
            boolean custom = hasOwnJsonName(field);
            String name = custom
                    ? field.toProto().getJsonName() : ProtocNames.jsonName(field.getName());
            if (custom && name.startsWith("[") && name.endsWith("]")) {
                throw refused(field, "has the JSON name '" + name
                        + "', which reads as an extension");
            }
            FieldDescriptor other = byName.putIfAbsent(name, field);
            if (other == null) {
                continue;
            }
            boolean bothCustom = custom && hasOwnJsonName(other);
            if (bothCustom || json != JsonFormat.LEGACY_BEST_EFFORT && (custom || hasOwnJsonName(other))) {
                throw sameJsonName(field, name, other);
            }
        }
    }

    private static IllegalArgumentException sameJsonName(
            FieldDescriptor field, String name, FieldDescriptor other) {
        return refused(field, "has the JSON name '" + name + "' of '" + other.getName() + "'");
    }

    private static boolean hasOwnJsonName(FieldDescriptor field) {
        return field.toProto().hasJsonName()
                && !field.toProto().getJsonName().equals(ProtocNames.jsonName(field.getName()));
    }

    // ---- fields ---------------------------------------------------------------------------------

    private void checkField(FieldDescriptor field) {
        FieldDescriptorProto declared = field.toProto();
        FieldOptions options = declared.getOptions();
        ProtocFeatureRules.checkDeclared(field, options.getFeatures(), edition);
        checkNumber(field);
        if (field.isExtension()) {
            checkExtension(field, declared);
        }
        if (declared.getProto3Optional()
                && (edition != Edition.EDITION_PROTO3 || field.isRepeated())) {
            throw refused(field, "is proto3 optional and " + (field.isRepeated()
                    ? "repeated" : "in a file that is not proto3"));
        }
        if (declared.getJsonName().indexOf('\0') >= 0) {
            throw refused(field, "has a JSON name with a null character");
        }
        checkTypeOptions(field, options);
        if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
            requireVisible(field, field.getMessageType());
            if (field.getMessageType().getOptions().getMapEntry()) {
                checkMap(field);
            }
        } else if (field.getJavaType() == FieldDescriptor.JavaType.ENUM) {
            EnumDescriptor type = field.getEnumType();
            requireVisible(field, type.getFile(), type.getFullName(), type.toProto().getVisibility(),
                    type.getContainingType() != null);
        }
        if (edition == Edition.EDITION_PROTO3) {
            checkProto3Field(field);
        } else if (isEditions()) {
            ProtocFeatureRules.checkEditionsField(field);
            if (options.hasCtype() && edition.getNumber() >= Edition.EDITION_2024_VALUE) {
                throw refused(field, "sets ctype, which edition 2024 removed");
            }
        }
        ProtocFeatureRules.checkSupport(field);
    }

    private void checkNumber(FieldDescriptor field) {
        int number = field.getNumber();
        if (!field.isExtension() && number > MAX_FIELD_NUMBER) {
            throw refused(field, "has the number " + number + ", which is above " + MAX_FIELD_NUMBER);
        }
        if (compiled && number >= FIRST_PROTOBUF_NUMBER && number <= LAST_PROTOBUF_NUMBER) {
            throw refused(field, "has the number " + number + ", which protobuf keeps for itself ("
                    + FIRST_PROTOBUF_NUMBER + " to " + LAST_PROTOBUF_NUMBER + ")");
        }
    }

    private void checkExtension(FieldDescriptor field, FieldDescriptorProto declared) {
        Descriptor extended = field.getContainingType();
        requireVisible(field, extended);
        if (declared.getLabel() == FieldDescriptorProto.Label.LABEL_REQUIRED) {
            throw refused(field, "is an extension, which cannot be required");
        }
        if (declared.hasOneofIndex()) {
            throw refused(field, "is an extension, which cannot be in a oneof");
        }
        if (hasOwnJsonName(field)) {
            throw refused(field, "is an extension, which cannot have a JSON name of its own");
        }
        if (isLite(file) && !isLite(extended.getFile())) {
            throw refused(field, "is in a lite file and extends '" + extended.getFullName()
                    + "', which is not lite");
        }
        FieldDescriptor other = extensionNumbers.putIfAbsent(
                extended.getFullName() + " " + field.getNumber(), field);
        if (other != null) {
            throw refused(field, "has the number of extension '" + other.getFullName() + "'");
        }
        if (extended.getOptions().getMessageSetWireFormat() && (field.isRepeated()
                || field.isRequired() || field.getType() != FieldDescriptor.Type.MESSAGE)) {
            throw refused(field, "extends a message set and is not an optional message");
        }
    }

    private static void checkTypeOptions(FieldDescriptor field, FieldOptions options) {
        if (options.getLazy() || options.getUnverifiedLazy()) {
            if (field.getType() != FieldDescriptor.Type.MESSAGE) {
                throw refused(field, "is lazy and is not a message");
            }
            if (options.getUnverifiedLazy() && field.isExtension()) {
                throw refused(field, "is an extension, which cannot be unverified_lazy");
            }
        }
        if (options.getJstype() != FieldOptions.JSType.JS_NORMAL) {
            switch (field.getType()) {
                case INT64, UINT64, SINT64, FIXED64, SFIXED64 -> { }
                default -> throw refused(field, "sets jstype and is not a 64-bit integer");
            }
        }
    }

    /** Checks what the {@code map} syntax fixes about the entry message and the field. */
    private static void checkMap(FieldDescriptor field) {
        Descriptor entry = field.getMessageType();
        if (!field.isRepeated() || field.isExtension()
                || entry.getContainingType() != field.getContainingType()
                || !entry.getName().equals(ProtocNames.mapEntryName(field.getName()))) {
            throw refused(field, "uses the map entry '" + entry.getFullName()
                    + "', which only the map field it belongs to can use");
        }
        if (field.getContainingOneof() != null) {
            throw refused(field, "is a map in a oneof");
        }
        FieldDescriptor key = entry.findFieldByNumber(1);
        FieldDescriptor value = entry.findFieldByNumber(2);
        if (key == null || value == null) {
            throw refused(field, "is a map whose entry has no key or no value");
        }
        switch (key.getType()) {
            case FLOAT, DOUBLE, BYTES, MESSAGE, GROUP, ENUM -> throw refused(
                    field, "is a map with a key that is not an integer, bool or string");
            default -> { }
        }
        if (value.getJavaType() == FieldDescriptor.JavaType.ENUM
                && value.getEnumType().getValues().getFirst().getNumber() != 0) {
            throw refused(field, "is a map to '" + value.getEnumType().getFullName()
                    + "', whose first value is not 0");
        }
    }

    private static void checkProto3Field(FieldDescriptor field) {
        if (field.isExtension() && !OPTION_MESSAGES.contains(field.getContainingType().getFullName())) {
            throw refused(field, "extends '" + field.getContainingType().getFullName()
                    + "'; proto3 can only extend options");
        }
        if (field.isRequired()) {
            throw refused(field, "is required, which proto3 does not have");
        }
        if (field.toProto().hasDefaultValue()) {
            throw refused(field, "declares a default value, which proto3 does not allow");
        }
        if (ProtocFeatureRules.isClosedEnum(field)) {
            throw refused(field, "has the closed enum '" + field.getEnumType().getFullName()
                    + "' as its type, which proto3 does not allow");
        }
    }

    // ---- enums and services ---------------------------------------------------------------------

    private void checkEnum(EnumDescriptor enumType) {
        EnumDescriptorProto declared = enumType.toProto();
        EnumOptions options = declared.getOptions();
        ProtocFeatureRules.checkDeclared(enumType, options.getFeatures(), edition);
        checkVisibility(enumType, declared.getVisibility(), declared.getVisibility()
                == SymbolVisibility.VISIBILITY_EXPORT && enumType.getContainingType() != null
                && !isNamespace(enumType.getContainingType()));
        List<EnumValueDescriptor> values = enumType.getValues();
        if (!enumType.isClosed() && values.getFirst().getNumber() != 0) {
            throw refused(enumType, "is open and its first value is not 0");
        }
        List<Range> ranges = new ArrayList<>();
        for (EnumDescriptorProto.EnumReservedRange range : declared.getReservedRangeList()) {
            ranges.add(new Range("reserved", range.getStart(), range.getEnd() + 1L));
        }
        checkRanges(enumType, ranges, values,
                EnumValueDescriptor::getNumber, EnumValueDescriptor::getName);
        checkReservedNames(enumType, declared.getReservedNameList(), values);
        checkAliases(enumType, options, values);
        checkLabels(enumType, options);
        for (EnumValueDescriptor value : values) {
            ProtocFeatureRules.checkDeclared(value, value.toProto().getOptions().getFeatures(), edition);
            if ("option".equals(value.getName()) || "reserved".equals(value.getName())) {
                throw refused(value, "has a name that starts another statement in an enum");
            }
        }
    }

    private static void checkAliases(
            EnumDescriptor enumType, EnumOptions options, List<EnumValueDescriptor> values) {
        Map<Integer, EnumValueDescriptor> byNumber = new HashMap<>();
        boolean aliased = false;
        for (EnumValueDescriptor value : values) {
            EnumValueDescriptor other = byNumber.putIfAbsent(value.getNumber(), value);
            if (other != null) {
                aliased = true;
                if (!options.getAllowAlias()) {
                    throw refused(enumType, "gives '" + value.getName() + "' the number "
                            + value.getNumber() + " of '" + other.getName() + "' without allow_alias");
                }
            }
        }
        if (options.hasAllowAlias() && !aliased) {
            throw refused(enumType, "sets allow_alias and has no alias");
        }
    }

    /** Values with different numbers must stay apart when a generator shortens their names. */
    private void checkLabels(EnumDescriptor enumType, EnumOptions options) {
        if (edition == Edition.EDITION_PROTO2 && options.getDeprecatedLegacyJsonFieldConflicts()) {
            return;
        }
        Map<String, EnumValueDescriptor> byLabel = new HashMap<>();
        for (EnumValueDescriptor value : enumType.getValues()) {
            EnumValueDescriptor other = byLabel.putIfAbsent(
                    ProtocNames.enumLabel(enumType.getName(), value.getName()), value);
            if (other != null && other.getNumber() != value.getNumber()) {
                throw refused(enumType, "has the values '" + other.getName() + "' and '" + value.getName()
                        + "', which differ only in case, underscores or the name of the enum");
            }
        }
    }

    /** A local message that reserves every number may export its enums even in a strict file. */
    private static boolean isNamespace(Descriptor message) {
        DescriptorProto declared = message.toProto();
        return message.getContainingType() == null
                && declared.getVisibility() != SymbolVisibility.VISIBILITY_EXPORT
                && declared.getReservedRangeCount() == 1
                && declared.getReservedRange(0).getStart() == 1
                && declared.getReservedRange(0).getEnd() == MAX_FIELD_NUMBER + 1;
    }

    private void checkService(ServiceDescriptor service) {
        ProtocFeatureRules.checkDeclared(
                service, service.toProto().getOptions().getFeatures(), edition);
        FileOptions options = proto.getOptions();
        if (isLite(file) && (options.getCcGenericServices() || options.getJavaGenericServices())) {
            throw refused(service, "is in a lite file with generic services");
        }
        for (MethodDescriptor method : service.getMethods()) {
            ProtocFeatureRules.checkDeclared(
                    method, method.toProto().getOptions().getFeatures(), edition);
            requireVisible(method, method.getInputType());
            requireVisible(method, method.getOutputType());
        }
    }
}
