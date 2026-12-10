package ai.protomolt.proto.search.index.shape;

import ai.protomolt.proto.formats.Formats;
import ai.protomolt.proto.meta.FieldMeta;
import ai.protomolt.proto.meta.FieldPropagation;
import ai.protomolt.proto.meta.MetadataProto;
import ai.protomolt.proto.meta.PropagationClass;
import ai.protomolt.proto.meta.PropagationProto;
import ai.protomolt.proto.search.index.hints.FieldIndexHint;
import ai.protomolt.proto.search.index.hints.IndexFieldType;
import ai.protomolt.proto.search.index.hints.IndexingHintsProto;
import ai.protomolt.proto.search.index.spi.CatalogIndexingHintSource;
import ai.protomolt.proto.search.index.spi.IndexMapping;
import ai.protomolt.proto.search.index.spi.IndexMappingException;
import ai.protomolt.proto.search.index.spi.IndexMappingFactory;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Synthesizes a linked protobuf record {@link Descriptor} and {@link IndexMapping} for a
 * compiled {@link IndexShape}.
 */
final class IndexShapeRecordSchema {

    private static final String SYNTHETIC_PACKAGE = "ai.protomolt.proto.search.index.shape.generated.v1";

    record PlannedRecordField(
            String indexFieldName,
            String protoFieldName,
            FieldDescriptorProto.Type protoType,
            Descriptor messageType,
            boolean repeated,
            FieldIndexHint hint,
            String effectiveSensitivity,
            PropagationClass propagationClass) {
    }

    record BuiltSchema(
            Descriptor recordDescriptor,
            IndexMapping indexMapping,
            Map<String, String> indexToProtoFieldNames) {
    }

    private IndexShapeRecordSchema() {
    }

    static BuiltSchema build(String shapeId, List<PlannedRecordField> fields) {
        String messageName = sanitizeMessageName(shapeId);
        DescriptorProto.Builder msg = DescriptorProto.newBuilder().setName(messageName);
        Map<String, FileDescriptor> dependencies = new LinkedHashMap<>();
        dependencies.put(IndexingHintsProto.getDescriptor().getName(), IndexingHintsProto.getDescriptor());
        dependencies.put(MetadataProto.getDescriptor().getName(), MetadataProto.getDescriptor());
        dependencies.put(PropagationProto.getDescriptor().getName(), PropagationProto.getDescriptor());

        int fieldNumber = 1;
        msg.addField(lineageKeywordField(CompiledIndexShape.RECORD_ID_FIELD, fieldNumber++));
        msg.addField(lineageKeywordField(CompiledIndexShape.PARENT_DOC_ID_FIELD, fieldNumber++));
        msg.addField(lineageKeywordField(CompiledIndexShape.SHAPE_ID_FIELD, fieldNumber++));

        Map<String, String> indexToProto = new LinkedHashMap<>();
        for (PlannedRecordField planned : fields) {
            FieldDescriptorProto.Builder fb = FieldDescriptorProto.newBuilder()
                    .setName(planned.protoFieldName())
                    .setNumber(fieldNumber++)
                    .setLabel(planned.repeated()
                            ? FieldDescriptorProto.Label.LABEL_REPEATED
                            : FieldDescriptorProto.Label.LABEL_OPTIONAL)
                    .setType(planned.protoType());
            if (planned.messageType() != null) {
                fb.setTypeName("." + planned.messageType().getFullName());
                addFileClosure(planned.messageType().getFile(), dependencies);
            }

            FieldOptions.Builder opts = FieldOptions.newBuilder();
            FieldIndexHint.Builder hintBuilder = planned.hint() == null
                    ? FieldIndexHint.newBuilder()
                    : planned.hint().toBuilder();
            hintBuilder.setName(planned.indexFieldName());
            opts.setExtension(IndexingHintsProto.index, hintBuilder.build());

            if (!planned.effectiveSensitivity().isEmpty()) {
                opts.setExtension(
                        MetadataProto.field,
                        FieldMeta.newBuilder()
                                .setSensitivity(planned.effectiveSensitivity())
                                .build());
            }
            opts.setExtension(
                    PropagationProto.fieldPropagation,
                    FieldPropagation.newBuilder()
                            .setClassification(planned.propagationClass())
                            .setDerivedOutput(
                                    planned.propagationClass() == PropagationClass.PROPAGATION_CLASS_DERIVED)
                            .build());
            fb.setOptions(opts.build());
            msg.addField(fb);
            indexToProto.put(planned.indexFieldName(), planned.protoFieldName());
        }

        FileDescriptorProto fileProto = FileDescriptorProto.newBuilder()
                .setName("ai/protomolt/proto/search/index/shape/generated/v1/"
                        + messageName.toLowerCase(Locale.ROOT) + ".proto")
                .setSyntax("proto3")
                .setPackage(SYNTHETIC_PACKAGE)
                .addAllDependency(dependencies.keySet())
                .addMessageType(msg)
                .build();

        FileDescriptor linkedFile;
        try {
            linkedFile = FileDescriptor.buildFrom(
                    fileProto, dependencies.values().toArray(FileDescriptor[]::new));
        } catch (DescriptorValidationException e) {
            throw new IndexShapeException(
                    shapeId, "", "Failed to link synthesized IndexShape record descriptor: " + e.getMessage(), e);
        }

        Descriptor recordDesc = linkedFile.findMessageTypeByName(messageName);
        IndexMapping mapping;
        try {
            mapping = IndexMappingFactory.defaults(new CatalogIndexingHintSource()).create(recordDesc);
        } catch (IndexMappingException e) {
            throw new IndexShapeException(shapeId, e.path(), e.getMessage(), e);
        }
        return new BuiltSchema(recordDesc, mapping, Map.copyOf(indexToProto));
    }

    static String allocateProtoFieldName(String indexFieldName, Set<String> usedProtoNames) {
        if (Formats.isIdentifier(indexFieldName) && usedProtoNames.add(indexFieldName)) {
            return indexFieldName;
        }
        StringBuilder sb = new StringBuilder("f_");
        for (int i = 0; i < indexFieldName.length(); i++) {
            char c = indexFieldName.charAt(i);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9') || c == '_') {
                sb.append(Character.toLowerCase(c));
            } else {
                sb.append('_');
            }
        }
        String base = sb.toString();
        String candidate = base;
        int suffix = 2;
        while (!usedProtoNames.add(candidate)) {
            candidate = base + "_" + suffix++;
        }
        return candidate;
    }

    static Set<String> initialReservedProtoNames() {
        Set<String> set = new LinkedHashSet<>();
        set.add(CompiledIndexShape.RECORD_ID_FIELD);
        set.add(CompiledIndexShape.PARENT_DOC_ID_FIELD);
        set.add(CompiledIndexShape.SHAPE_ID_FIELD);
        return set;
    }

    private static FieldDescriptorProto lineageKeywordField(String name, int number) {
        FieldOptions opts = FieldOptions.newBuilder()
                .setExtension(
                        IndexingHintsProto.index,
                        FieldIndexHint.newBuilder()
                                .setType(IndexFieldType.INDEX_FIELD_TYPE_KEYWORD)
                                .setStored(true)
                                .setIndexed(true)
                                .setName(name)
                                .build())
                .build();
        return FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .setType(FieldDescriptorProto.Type.TYPE_STRING)
                .setOptions(opts)
                .build();
    }

    private static void addFileClosure(FileDescriptor file, Map<String, FileDescriptor> out) {
        if (out.containsKey(file.getName())) {
            return;
        }
        for (FileDescriptor dep : file.getDependencies()) {
            addFileClosure(dep, out);
        }
        out.put(file.getName(), file);
    }

    private static String sanitizeMessageName(String shapeId) {
        StringBuilder out = new StringBuilder("IndexShapeRecord_");
        for (int i = 0; i < shapeId.length(); i++) {
            char c = shapeId.charAt(i);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
                out.append(c);
            } else {
                out.append('_');
            }
        }
        return out.toString();
    }
}
