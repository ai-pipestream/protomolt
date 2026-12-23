package ai.protomolt.proto.registry;

import com.google.protobuf.DescriptorProtos.Edition;
import com.google.protobuf.DescriptorProtos.EnumValueOptions;
import com.google.protobuf.DescriptorProtos.FeatureSet;
import com.google.protobuf.DescriptorProtos.FeatureSet.FieldPresence;
import com.google.protobuf.DescriptorProtos.FeatureSet.JsonFormat;
import com.google.protobuf.DescriptorProtos.FeatureSet.RepeatedFieldEncoding;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions.FeatureSupport;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.GenericDescriptor;

import static ai.protomolt.proto.registry.ProtocNames.refused;

/**
 * protoc's rules for editions features: where a feature may stand, which values it may have, and
 * what a definition of one must say. A broken rule is an {@link IllegalArgumentException} that names
 * the element.
 */
final class ProtocFeatureRules {

    private ProtocFeatureRules() {
    }

    /** Features exist only in editions, and none may be set to its {@code UNKNOWN} value. */
    static void checkDeclared(GenericDescriptor element, FeatureSet features, Edition edition) {
        if (features == FeatureSet.getDefaultInstance()) {
            return;
        }
        if (edition.getNumber() < Edition.EDITION_2023_VALUE && features.getSerializedSize() > 0) {
            throw refused(element, "sets features, which only editions have");
        }
        features.getAllFields().forEach((feature, value) -> {
            if (value instanceof EnumValueDescriptor named && named.getNumber() == 0) {
                throw refused(element, "sets feature " + feature.getName() + " to " + named.getName());
            }
        });
    }

    /** The JSON format that applies to an element that declares {@code features}. */
    static JsonFormat jsonFormat(FeatureSet features, JsonFormat inherited) {
        return features.hasJsonFormat() ? features.getJsonFormat() : inherited;
    }

    static JsonFormat defaultJsonFormat(Edition edition) {
        return edition == Edition.EDITION_PROTO2 ? JsonFormat.LEGACY_BEST_EFFORT : JsonFormat.ALLOW;
    }

    /** The rules a field of an editions file has beyond those of every field. */
    static void checkEditionsField(FieldDescriptor field) {
        FieldDescriptorProto proto = field.toProto();
        if (proto.getLabel() == FieldDescriptorProto.Label.LABEL_REQUIRED) {
            throw refused(field, "has the label required, which editions replace by field_presence = LEGACY_REQUIRED");
        }
        if (proto.getOptions().hasPacked()) {
            throw refused(field, "sets packed, which editions replace by repeated_field_encoding");
        }
        if (!field.isRepeated() && !field.hasPresence()) {
            if (proto.hasDefaultValue()) {
                throw refused(field, "has implicit presence and declares a default value");
            }
            if (isClosedEnum(field)) {
                throw refused(field, "has implicit presence and the closed enum '"
                        + field.getEnumType().getFullName() + "' as its type");
            }
        }
        if (field.isExtension() && field.isRequired()) {
            throw refused(field, "is an extension, which cannot be required");
        }
        if (!field.getContainingType().getOptions().getMapEntry()) {
            // The key and value of a map carry a copy of the features of the map field.
            checkFieldFeatures(field, proto.getOptions().getFeatures());
        }
    }

    private static void checkFieldFeatures(FieldDescriptor field, FeatureSet features) {
        if (features.hasFieldPresence()) {
            String kind = field.getContainingOneof() != null ? "a oneof member"
                    : field.isRepeated() ? "repeated"
                    : field.isExtension() ? "an extension"
                    : field.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                            && features.getFieldPresence() == FieldPresence.IMPLICIT ? "a message" : null;
            if (kind != null) {
                throw refused(field, "is " + kind
                        + " and cannot set field_presence = " + features.getFieldPresence());
            }
        }
        if (features.hasRepeatedFieldEncoding()) {
            if (!field.isRepeated()) {
                throw refused(field, "is not repeated and cannot set repeated_field_encoding");
            }
            if (features.getRepeatedFieldEncoding() == RepeatedFieldEncoding.PACKED && !field.isPackable()) {
                throw refused(field, "has a type that cannot be packed");
            }
        }
        if (features.hasUtf8Validation() && !holdsString(field)) {
            throw refused(field, "is not a string and cannot set utf8_validation");
        }
        if (features.hasMessageEncoding()
                && (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE || field.isMapField())) {
            throw refused(field, "is not a message field and cannot set message_encoding");
        }
    }

    private static boolean holdsString(FieldDescriptor field) {
        if (!field.isMapField()) {
            return field.getType() == FieldDescriptor.Type.STRING;
        }
        for (FieldDescriptor part : field.getMessageType().getFields()) {
            if (part.getType() == FieldDescriptor.Type.STRING) {
                return true;
            }
        }
        return false;
    }

    static boolean isClosedEnum(FieldDescriptor field) {
        return field.getJavaType() == FieldDescriptor.JavaType.ENUM && field.getEnumType().isClosed();
    }

    /** The editions a field and the values of its enum say they exist in must make sense. */
    static void checkSupport(FieldDescriptor field) {
        if (!field.getOptions().hasFeatureSupport()) {
            return;
        }
        FeatureSupport own = field.getOptions().getFeatureSupport();
        checkSupport(ProtocNames.describe(field), own);
        if (field.getJavaType() != FieldDescriptor.JavaType.ENUM) {
            return;
        }
        for (EnumValueDescriptor value : field.getEnumType().getValues()) {
            EnumValueOptions options = value.getOptions();
            if (!options.hasFeatureSupport()) {
                continue;
            }
            FeatureSupport merged = own.toBuilder().mergeFrom(options.getFeatureSupport()).build();
            String named = "enum value '" + value.getFullName() + "' of " + ProtocNames.describe(field);
            checkSupport(named, merged);
            if (merged.getEditionIntroduced().getNumber() < own.getEditionIntroduced().getNumber()
                    || own.hasEditionRemoved()
                            && merged.getEditionRemoved().getNumber() > own.getEditionRemoved().getNumber()
                    || own.hasEditionDeprecated() && merged.getEditionDeprecated().getNumber()
                            > own.getEditionDeprecated().getNumber()) {
                throw new IllegalArgumentException(
                        named + " has a feature_support that goes beyond the one of the field");
            }
        }
    }

    private static void checkSupport(String element, FeatureSupport support) {
        int introduced = support.getEditionIntroduced().getNumber();
        int deprecated = support.getEditionDeprecated().getNumber();
        int removed = support.getEditionRemoved().getNumber();
        String fault = null;
        if (support.hasEditionDeprecated() && deprecated < introduced) {
            fault = "was deprecated before it was introduced";
        } else if (support.hasEditionDeprecated() != support.hasDeprecationWarning()) {
            fault = "needs both a deprecation edition and a deprecation warning, or neither";
        } else if (support.hasEditionRemoved() && deprecated >= removed) {
            fault = "was deprecated after it was removed";
        } else if (support.hasEditionRemoved() && removed < introduced) {
            fault = "was removed before it was introduced";
        } else if (support.hasEditionRemoved() && introduced != removed && !support.hasRemovalError()
                || !support.hasEditionRemoved() && support.hasRemovalError()) {
            fault = "needs both a removal edition and a removal error, or neither";
        }
        if (fault != null) {
            throw new IllegalArgumentException(element + " has a feature_support that " + fault);
        }
    }
}
