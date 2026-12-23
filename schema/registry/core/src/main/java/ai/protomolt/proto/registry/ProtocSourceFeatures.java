package ai.protomolt.proto.registry;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.Edition;
import com.google.protobuf.DescriptorProtos.EnumOptions;
import com.google.protobuf.DescriptorProtos.FeatureSet;
import com.google.protobuf.DescriptorProtos.FeatureSet.EnforceNamingStyle;
import com.google.protobuf.DescriptorProtos.FeatureSet.ProtoLimitsFeature.EnforceProtoLimits;
import com.google.protobuf.DescriptorProtos.FeatureSet.VisibilityFeature.DefaultSymbolVisibility;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileOptions;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.DescriptorProtos.OneofOptions;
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

import static ai.protomolt.proto.registry.ProtocNames.refused;

/**
 * The features a file must state in its text although its descriptor does not carry them.
 *
 * <p>{@code enforce_naming_style}, {@code default_symbol_visibility} and
 * {@code enforce_proto_limits} exist only in source: protoc checks them and drops them from the
 * descriptor sets it writes. A file that opted out of a check therefore arrives without the opt-out,
 * and its text would not compile. This class adds the opt-out the file must have had. What it adds
 * depends only on the file itself, so a file gets the same text in every set.</p>
 *
 * <p>A feature the descriptor does carry is left alone, and is refused when the file breaks it.</p>
 */
final class ProtocSourceFeatures {

    private static final int MAX_FIELDS_PER_MESSAGE = 1_500;
    private static final int MAX_ONEOFS_PER_MESSAGE = 1_000;
    private static final int MAX_FIELDS_PER_ONEOF = 1_200;
    private static final int MAX_VALUES_PER_ENUM = 1_700;

    private final FileDescriptor file;
    private boolean breaksDefaultStyle;

    private ProtocSourceFeatures(FileDescriptor file) {
        this.file = file;
    }

    /** Returns the options of {@code file} with the features its text needs. */
    static FileOptions fileOptions(FileDescriptor file, Edition edition) {
        FileOptions options = file.toProto().getOptions();
        if (edition.getNumber() < Edition.EDITION_2024_VALUE) {
            return options;
        }
        ProtocSourceFeatures features = new ProtocSourceFeatures(file);
        features.checkNames();
        boolean export = !options.getFeatures().hasDefaultSymbolVisibility()
                && leavesVisibilityOpen(file, edition);
        if (!features.breaksDefaultStyle && !export) {
            return options;
        }
        FileOptions.Builder completed = options.toBuilder();
        if (features.breaksDefaultStyle) {
            completed.getFeaturesBuilder().setEnforceNamingStyle(EnforceNamingStyle.STYLE_LEGACY);
        }
        if (export) {
            completed.getFeaturesBuilder().setDefaultSymbolVisibility(DefaultSymbolVisibility.EXPORT_ALL);
        }
        return completed.build();
    }

    /**
     * Whether a type of the file could have been visible to other files only because the file said
     * so. Edition 2024 hides nested types and edition 2026 every type that has no keyword; the
     * descriptor does not tell which default the file chose, so the text exports them all.
     */
    private static boolean leavesVisibilityOpen(FileDescriptor file, Edition edition) {
        boolean hidesAll = edition.getNumber() >= Edition.EDITION_2026_VALUE;
        for (EnumDescriptor top : file.getEnumTypes()) {
            if (hidesAll && top.toProto().getVisibility() == SymbolVisibility.VISIBILITY_UNSET) {
                return true;
            }
        }
        for (Descriptor top : file.getMessageTypes()) {
            if (hidesAll && top.toProto().getVisibility() == SymbolVisibility.VISIBILITY_UNSET
                    || leavesNestedOpen(top, hidesAll)) {
                return true;
            }
        }
        return false;
    }

    private static boolean leavesNestedOpen(Descriptor message, boolean strict) {
        for (EnumDescriptor nested : message.getEnumTypes()) {
            if (isOpen(nested.toProto().getVisibility(), strict)) {
                return true;
            }
        }
        for (Descriptor nested : message.getNestedTypes()) {
            DescriptorProto proto = nested.toProto();
            if (!proto.getOptions().getMapEntry()
                    && (isOpen(proto.getVisibility(), strict) || leavesNestedOpen(nested, strict))) {
                return true;
            }
        }
        return false;
    }

    /** The strict default of edition 2026 does not even let a nested type be exported by keyword. */
    private static boolean isOpen(SymbolVisibility nested, boolean strict) {
        return nested == SymbolVisibility.VISIBILITY_UNSET
                || strict && nested == SymbolVisibility.VISIBILITY_EXPORT;
    }

    /** Whether files that import {@code file} may use a type of it that has {@code visibility}. */
    static boolean isVisibleToImporters(
            FileDescriptor file, SymbolVisibility visibility, boolean nested) {
        if (visibility != SymbolVisibility.VISIBILITY_UNSET) {
            return visibility == SymbolVisibility.VISIBILITY_EXPORT;
        }
        FeatureSet features = file.toProto().getOptions().getFeatures();
        if (!features.hasDefaultSymbolVisibility()) {
            return true; // from edition 2024 on the text exports what the descriptor leaves open
        }
        return switch (features.getDefaultSymbolVisibility()) {
            case EXPORT_TOP_LEVEL -> !nested;
            case LOCAL_ALL, STRICT -> false;
            case EXPORT_ALL, DEFAULT_SYMBOL_VISIBILITY_UNKNOWN -> true;
        };
    }

    // ---- naming style ---------------------------------------------------------------------------

    private void checkNames() {
        FileDescriptorProto proto = file.toProto();
        EnforceNamingStyle style = declared(proto.getOptions().getFeatures(), null);
        if (!file.getPackage().isEmpty()) {
            require(style, file,
                    ProtocNames.lowerSnakeCaseFault(file.getPackage()));
        }
        for (Descriptor message : file.getMessageTypes()) {
            checkMessage(message, style);
        }
        for (EnumDescriptor enumType : file.getEnumTypes()) {
            checkEnum(enumType, style);
        }
        for (FieldDescriptor extension : file.getExtensions()) {
            checkField(extension, style);
        }
        for (ServiceDescriptor service : file.getServices()) {
            EnforceNamingStyle own = declared(service.toProto().getOptions().getFeatures(), style);
            require(own, service,
                    ProtocNames.titleCaseFault(service.getName()));
            for (MethodDescriptor method : service.getMethods()) {
                require(declared(method.toProto().getOptions().getFeatures(), own),
                        method,
                        ProtocNames.titleCaseFault(method.getName()));
            }
        }
    }

    private void checkMessage(Descriptor message, EnforceNamingStyle inherited) {
        EnforceNamingStyle style = declared(message.toProto().getOptions().getFeatures(), inherited);
        require(style, message,
                ProtocNames.titleCaseFault(message.getName()));
        for (OneofDescriptor oneof : message.getRealOneofs()) {
            EnforceNamingStyle own = declared(oneof.toProto().getOptions().getFeatures(), style);
            requireFieldName(own, oneof, message);
        }
        for (FieldDescriptor field : message.getFields()) {
            OneofDescriptor oneof = field.getRealContainingOneof();
            checkField(field, oneof == null
                    ? style : declared(oneof.toProto().getOptions().getFeatures(), style));
        }
        for (FieldDescriptor extension : message.getExtensions()) {
            checkField(extension, style);
        }
        for (EnumDescriptor nested : message.getEnumTypes()) {
            checkEnum(nested, style);
        }
        for (Descriptor nested : message.getNestedTypes()) {
            checkMessage(nested, style);
        }
    }

    private void checkField(FieldDescriptor field, EnforceNamingStyle inherited) {
        requireFieldName(declared(field.toProto().getOptions().getFeatures(), inherited),
                field, field.getContainingType());
    }

    private void checkEnum(EnumDescriptor enumType, EnforceNamingStyle inherited) {
        EnforceNamingStyle style = declared(enumType.toProto().getOptions().getFeatures(), inherited);
        require(style, enumType,
                ProtocNames.titleCaseFault(enumType.getName()));
        for (EnumValueDescriptor value : enumType.getValues()) {
            require(declared(value.toProto().getOptions().getFeatures(), style),
                    value,
                    ProtocNames.upperSnakeCaseFault(value.getName()));
        }
    }

    private void requireFieldName(
            EnforceNamingStyle style, GenericDescriptor element, Descriptor message) {
        String fault = ProtocNames.lowerSnakeCaseFault(element.getName());
        boolean collisions = style == null
                ? file.toProto().getEdition().getNumber() >= Edition.EDITION_2026_VALUE
                : style == EnforceNamingStyle.STYLE2026;
        require(style, element, fault == null && collisions
                ? ProtocNames.collisionFault(element.getName(), message) : fault);
    }

    /** @param style the style the descriptor names for the element, or null when it names none */
    private void require(EnforceNamingStyle style, GenericDescriptor element, String fault) {
        if (fault == null || style == EnforceNamingStyle.STYLE_LEGACY) {
            return;
        }
        if (style == null) {
            breaksDefaultStyle = true;
            return;
        }
        throw refused(element, "has a name that " + fault + ", but the file enforces " + style);
    }

    private static EnforceNamingStyle declared(FeatureSet features, EnforceNamingStyle inherited) {
        return features.hasEnforceNamingStyle() ? features.getEnforceNamingStyle() : inherited;
    }

    // ---- size limits of edition 2026 ------------------------------------------------------------

    /** Returns the options of {@code message}, opted out of the size limits when it exceeds them. */
    static MessageOptions messageOptions(Descriptor message) {
        MessageOptions options = message.toProto().getOptions();
        if (message.getFields().size() <= MAX_FIELDS_PER_MESSAGE
                && message.getRealOneofs().size() <= MAX_ONEOFS_PER_MESSAGE
                || !needsOptOut(message.getFile(), message, message)) {
            return options;
        }
        MessageOptions.Builder completed = options.toBuilder();
        completed.getFeaturesBuilder().setEnforceProtoLimits(EnforceProtoLimits.LEGACY_NO_EXPLICIT_LIMITS);
        return completed.build();
    }

    static OneofOptions oneofOptions(OneofDescriptor oneof) {
        OneofOptions options = oneof.toProto().getOptions();
        if (oneof.getFieldCount() <= MAX_FIELDS_PER_ONEOF
                || isOptedOut(options.getFeatures(), oneof)
                || !needsOptOut(oneof.getFile(), oneof, oneof.getContainingType())) {
            return options;
        }
        OneofOptions.Builder completed = options.toBuilder();
        completed.getFeaturesBuilder().setEnforceProtoLimits(EnforceProtoLimits.LEGACY_NO_EXPLICIT_LIMITS);
        return completed.build();
    }

    static EnumOptions enumOptions(EnumDescriptor enumType) {
        EnumOptions options = enumType.toProto().getOptions();
        if (enumType.getValues().size() <= MAX_VALUES_PER_ENUM
                || isOptedOut(options.getFeatures(), enumType)
                || !needsOptOut(enumType.getFile(), enumType, enumType.getContainingType())) {
            return options;
        }
        EnumOptions.Builder completed = options.toBuilder();
        completed.getFeaturesBuilder().setEnforceProtoLimits(EnforceProtoLimits.LEGACY_NO_EXPLICIT_LIMITS);
        return completed.build();
    }

    private static boolean needsOptOut(FileDescriptor file, GenericDescriptor element, Descriptor scope) {
        if (file.toProto().getEdition().getNumber() < Edition.EDITION_2026_VALUE) {
            return false;
        }
        for (Descriptor outer = scope; outer != null; outer = outer.getContainingType()) {
            if (isOptedOut(outer.toProto().getOptions().getFeatures(), element)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isOptedOut(FeatureSet features, GenericDescriptor element) {
        if (!features.hasEnforceProtoLimits()) {
            return false;
        }
        if (features.getEnforceProtoLimits() == EnforceProtoLimits.LEGACY_NO_EXPLICIT_LIMITS) {
            return true;
        }
        throw refused(element, "is larger than " + features.getEnforceProtoLimits() + " allows");
    }
}
