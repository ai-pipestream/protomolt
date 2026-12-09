package ai.protomolt.proto.meta;

import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.StabilityTier;
import ai.protomolt.proto.validate.ValidateProto;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnknownFieldSet;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Canonical classification of ProtoMolt protobuf field and message options into
 * {@link PropagationClass#PROPAGATION_CLASS_TRANSFERABLE},
 * {@link PropagationClass#PROPAGATION_CLASS_CONTEXTUAL},
 * {@link PropagationClass#PROPAGATION_CLASS_DERIVED}, and
 * {@link PropagationClass#PROPAGATION_CLASS_PROHIBITED}.
 *
 * <p>Synthesized and merged descriptors consult this catalog so transferable governance
 * annotations (sensitivity, validation constraints, indexing hints, descriptive labels)
 * travel intact with one-to-one field copies while contextual annotations (ownership,
 * stability tier, LLM prompt instructions, mesh roles, metric bindings, repository links)
 * remain bound to their declaring schema context.</p>
 */
@ApiStability(StabilityTier.STABLE)
public final class OptionPropagationCatalog {

    /** Field option extension number for {@code ai.protomolt.proto.index.hints.v1.index}. */
    public static final int EXT_INDEX_FIELD_HINT = 59100471;
    /** Message option extension number for {@code ai.protomolt.proto.index.hints.v1.index_message}. */
    public static final int EXT_INDEX_MESSAGE_HINT = 59100472;
    /** Field option extension number for {@code ai.protomolt.proto.validate.v1.field}. */
    public static final int EXT_VALIDATE_FIELD = 59100481;
    /** Message option extension number for {@code ai.protomolt.proto.validate.v1.message}. */
    public static final int EXT_VALIDATE_MESSAGE = 59100482;
    /** Field option extension number for {@code ai.protomolt.proto.meta.v1.field}. */
    public static final int EXT_META_FIELD = 59100491;
    /** Message option extension number for {@code ai.protomolt.proto.meta.v1.message}. */
    public static final int EXT_META_MESSAGE = 59100492;
    /** Field option extension number for {@code ai.protomolt.proto.meta.v1.field_stability}. */
    public static final int EXT_FIELD_STABILITY = 59100495;
    /** Message option extension number for {@code ai.protomolt.proto.quality.v1.quality}. */
    public static final int EXT_QUALITY_MESSAGE = 59100501;
    /** Message option extension number for {@code ai.protomolt.proto.projection.v1.sources}. */
    public static final int EXT_PROJECTION_SOURCES = 59100511;
    /** Field option extension number for {@code ai.protomolt.proto.projection.v1.from}. */
    public static final int EXT_PROJECTION_FROM = 59100512;
    /** Field option extension number for {@code ai.protomolt.proto.projection.v1.default_from}. */
    public static final int EXT_PROJECTION_DEFAULT_FROM = 59100513;
    /** Field option extension number for {@code ai.protomolt.proto.llm.v1.field}. */
    public static final int EXT_LLM_FIELD = 59100521;
    /** Field option extension number for {@code ai.protomolt.proto.mesh.v1.field}. */
    public static final int EXT_MESH_FIELD = 59100531;
    /** Field option extension number for {@code ai.protomolt.proto.metric.v1.metric}. */
    public static final int EXT_METRIC_FIELD = 59100541;
    /** Field option extension number for {@code ai.protomolt.proto.repo.v2.link}. */
    public static final int EXT_REPO_LINK_FIELD = 59100551;
    /** Field option extension number for {@code ai.protomolt.proto.meta.v1.field_propagation}. */
    public static final int EXT_FIELD_PROPAGATION = 59100561;
    /** Message option extension number for {@code ai.protomolt.proto.meta.v1.message_propagation}. */
    public static final int EXT_MESSAGE_PROPAGATION = 59100562;
    /** Field option extension number for upstream {@code buf.validate.field}. */
    public static final int EXT_PROTOVALIDATE_FIELD =
            build.buf.validate.ValidateProto.field.getNumber();

    private static final ExtensionRegistry KNOWN_EXTENSIONS = buildExtensionRegistry();

    private OptionPropagationCatalog() {
    }

    private static ExtensionRegistry buildExtensionRegistry() {
        ExtensionRegistry registry = ExtensionRegistry.newInstance();
        DescriptorMetadata.registerExtensions(registry);
        ValidateProto.registerAllExtensions(registry);
        build.buf.validate.ValidateProto.registerAllExtensions(registry);
        return registry;
    }

    static ExtensionRegistry knownExtensions() {
        return KNOWN_EXTENSIONS;
    }

    /**
     * Classifies a {@code google.protobuf.FieldOptions} extension number according to its
     * default propagation behavior across schema boundaries.
     *
     * @param extensionNumber the field option extension tag number
     * @return the default propagation classification for that option family
     */
    public static PropagationClass classifyFieldExtension(int extensionNumber) {
        if (extensionNumber == EXT_INDEX_FIELD_HINT
                || extensionNumber == EXT_VALIDATE_FIELD
                || extensionNumber == EXT_PROTOVALIDATE_FIELD
                || extensionNumber == EXT_META_FIELD) {
            return PropagationClass.PROPAGATION_CLASS_TRANSFERABLE;
        }
        if (extensionNumber == EXT_PROJECTION_FROM
                || extensionNumber == EXT_PROJECTION_DEFAULT_FROM) {
            return PropagationClass.PROPAGATION_CLASS_DERIVED;
        }
        return PropagationClass.PROPAGATION_CLASS_CONTEXTUAL;
    }

    /**
     * Classifies an individual attribute of {@link FieldMeta} ({@code meta.v1.field}).
     *
     * @param attributeName the {@code FieldMeta} proto field name
     * @return {@code TRANSFERABLE} for descriptive/sensitivity attributes, or
     *         {@code CONTEXTUAL} for ownership and source JSON wire naming
     */
    public static PropagationClass classifyFieldMetaAttribute(String attributeName) {
        Objects.requireNonNull(attributeName, "attributeName");
        return switch (attributeName) {
            case "sensitivity", "description", "display_name", "labels" ->
                    PropagationClass.PROPAGATION_CLASS_TRANSFERABLE;
            case "owner", "json_name" ->
                    PropagationClass.PROPAGATION_CLASS_CONTEXTUAL;
            default -> throw new IllegalArgumentException(
                    "Unknown FieldMeta attribute '" + attributeName + "'");
        };
    }

    /**
     * Resolves the effective sensitivity class of {@code field}: the field's own declared
     * {@code meta.v1.field.sensitivity} when non-blank, otherwise the containing message's
     * {@code meta.v1.message.sensitivity}, normalized via {@link SensitivityLattice#normalize}.
     *
     * @param field the field descriptor to inspect
     * @return normalized sensitivity class, or {@code ""} when unclassified
     */
    public static String effectiveSensitivity(FieldDescriptor field) {
        Objects.requireNonNull(field, "field");
        String fieldLevel = DescriptorMetadata.field(field)
                .map(FieldMeta::getSensitivity)
                .map(SensitivityLattice::normalize)
                .orElse("");
        if (!fieldLevel.isEmpty()) {
            return fieldLevel;
        }
        Descriptor containing = field.getContainingType();
        if (containing == null) {
            return "";
        }
        return effectiveMessageSensitivity(containing);
    }

    /**
     * Resolves the declared sensitivity class of a message descriptor, normalized.
     *
     * @param message the message descriptor to inspect
     * @return normalized message sensitivity class, or {@code ""} when unclassified
     */
    public static String effectiveMessageSensitivity(Descriptor message) {
        Objects.requireNonNull(message, "message");
        return DescriptorMetadata.message(message)
                .map(MessageMeta::getSensitivity)
                .map(SensitivityLattice::normalize)
                .orElse("");
    }

    /**
     * Resolves the effective {@link PropagationClass} of {@code field}. An explicit
     * {@link FieldPropagation#getClassification()} wins; otherwise the containing message's
     * {@link MessagePropagation#getDefaultFieldClassification()} applies, defaulting to
     * {@link PropagationClass#PROPAGATION_CLASS_TRANSFERABLE}.
     *
     * @param field the field descriptor to inspect
     * @return the effective propagation classification (never {@code UNSPECIFIED} or {@code UNRECOGNIZED})
     */
    public static PropagationClass effectiveClassification(FieldDescriptor field) {
        Objects.requireNonNull(field, "field");
        Optional<FieldPropagation> fieldProp = DescriptorMetadata.fieldPropagation(field);
        if (fieldProp.isPresent()) {
            PropagationClass explicit = fieldProp.get().getClassification();
            if (explicit == PropagationClass.UNRECOGNIZED) {
                throw new IllegalArgumentException(
                        "Unrecognized PropagationClass on " + field.getFullName());
            }
            if (explicit != PropagationClass.PROPAGATION_CLASS_UNSPECIFIED) {
                return explicit;
            }
        }
        Descriptor containing = field.getContainingType();
        if (containing != null) {
            Optional<MessagePropagation> msgProp = DescriptorMetadata.messagePropagation(containing);
            if (msgProp.isPresent()) {
                PropagationClass msgDefault = msgProp.get().getDefaultFieldClassification();
                if (msgDefault == PropagationClass.UNRECOGNIZED) {
                    throw new IllegalArgumentException(
                            "Unrecognized default PropagationClass on " + containing.getFullName());
                }
                if (msgDefault != PropagationClass.PROPAGATION_CLASS_UNSPECIFIED) {
                    return msgDefault;
                }
            }
        }
        return PropagationClass.PROPAGATION_CLASS_TRANSFERABLE;
    }

    /**
     * Extracts a clean {@link FieldOptions} carrying only the {@code TRANSFERABLE} options
     * of {@code sourceField} for a synthesized one-to-one target field, stripping
     * {@code CONTEXTUAL} attributes ({@code owner}, {@code json_name}, {@code field_stability},
     * {@code llm.v1}, {@code mesh.v1}, {@code metric.v1}, {@code repo.v2.link}) and
     * {@code DERIVED} provenance options.
     *
     * @param sourceField the source field descriptor
     * @return transferable field options ready to attach to a synthesized field
     */
    public static FieldOptions transferableFieldOptions(FieldDescriptor sourceField) {
        Objects.requireNonNull(sourceField, "sourceField");
        FieldOptions reparsed = reparseFieldOptions(sourceField.getOptions());
        FieldOptions.Builder out = FieldOptions.newBuilder();

        String sensitivity = effectiveSensitivity(sourceField);
        Optional<FieldMeta> sourceMeta = DescriptorMetadata.field(sourceField);
        if (sourceMeta.isPresent() || !sensitivity.isEmpty()) {
            FieldMeta.Builder metaBuilder = FieldMeta.newBuilder();
            if (sourceMeta.isPresent()) {
                FieldMeta meta = sourceMeta.get();
                if (!meta.getDescription().isEmpty()) {
                    metaBuilder.setDescription(meta.getDescription());
                }
                if (!meta.getDisplayName().isEmpty()) {
                    metaBuilder.setDisplayName(meta.getDisplayName());
                }
                if (!meta.getLabelsMap().isEmpty()) {
                    metaBuilder.putAllLabels(meta.getLabelsMap());
                }
            }
            if (!sensitivity.isEmpty()) {
                metaBuilder.setSensitivity(sensitivity);
            }
            FieldMeta builtMeta = metaBuilder.build();
            if (!builtMeta.equals(FieldMeta.getDefaultInstance())) {
                out.setExtension(MetadataProto.field, builtMeta);
            }
        }
        if (reparsed.hasExtension(ValidateProto.field)) {
            out.setExtension(ValidateProto.field, reparsed.getExtension(ValidateProto.field));
        }
        if (reparsed.hasExtension(build.buf.validate.ValidateProto.field)) {
            out.setExtension(
                    build.buf.validate.ValidateProto.field,
                    reparsed.getExtension(build.buf.validate.ValidateProto.field));
        }
        copyRawExtensionIfPresent(sourceField.getOptions(), EXT_INDEX_FIELD_HINT, out);
        return out.build();
    }

    static FieldOptions reparseFieldOptions(FieldOptions options) {
        try {
            return FieldOptions.parseFrom(options.toByteString(), KNOWN_EXTENSIONS);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Malformed FieldOptions protobuf bytes", e);
        }
    }

    static void copyRawExtensionIfPresent(
            FieldOptions rawOptions, int extensionNumber, FieldOptions.Builder target) {
        try {
            UnknownFieldSet rawUnknowns = UnknownFieldSet.parseFrom(rawOptions.toByteString());
            UnknownFieldSet.Field field = rawUnknowns.getField(extensionNumber);
            if (!field.getLengthDelimitedList().isEmpty()) {
                UnknownFieldSet.Builder unknownBuilder = UnknownFieldSet.newBuilder(target.getUnknownFields());
                unknownBuilder.mergeField(extensionNumber, field);
                target.setUnknownFields(unknownBuilder.build());
            }
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Malformed FieldOptions bytes", e);
        }
    }

    static Optional<ByteString> lastRawLengthDelimitedExtension(
            FieldOptions rawOptions, int extensionNumber) {
        try {
            UnknownFieldSet rawUnknowns = UnknownFieldSet.parseFrom(rawOptions.toByteString());
            Map<Integer, UnknownFieldSet.Field> map = rawUnknowns.asMap();
            UnknownFieldSet.Field field = map.get(extensionNumber);
            if (field == null || field.getLengthDelimitedList().isEmpty()) {
                return Optional.empty();
            }
            var list = field.getLengthDelimitedList();
            return Optional.of(list.get(list.size() - 1));
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Malformed FieldOptions bytes", e);
        }
    }
}
