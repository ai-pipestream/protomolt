package ai.protomolt.proto.repo.admission;

import ai.protomolt.proto.repo.v1.DocumentPart;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Package-private structural, path, and nested-payload helpers for
 * {@link DocumentCandidateAdmission}. Kept separate from the public entry point
 * to preserve file and method size limits.
 */
final class DocumentCandidateSupport {
    private static final int MAX_FRAGMENT_DEPTH = 64;

    private DocumentCandidateSupport() {}

    /**
     * Validates that a fragment or part-concept key matches the expected cardinality
     * for its {@link DocumentPart} and contains no blank elements.
     *
     * @param part the physical document part
     * @param key the part selector key (empty except for CHUNKS and EMBEDDINGS)
     * @param requireDefined whether {@code DOCUMENT_PART_UNSPECIFIED} and {@code UNRECOGNIZED}
     *        must be refused immediately
     * @throws IllegalArgumentException when {@code requireDefined} is true and {@code part}
     *         is undefined/unrecognized, the key cardinality differs, or any key element is
     *         null or blank
     */
    static void validatePartKey(DocumentPart part, List<String> key, boolean requireDefined) {
        if (requireDefined
                && (part == DocumentPart.DOCUMENT_PART_UNSPECIFIED || part == DocumentPart.UNRECOGNIZED)) {
            throw new IllegalArgumentException("candidate part must be defined, got " + part);
        }
        int expected = switch (part) {
            case DOCUMENT_PART_CHUNKS -> 1;
            case DOCUMENT_PART_EMBEDDINGS -> 2;
            default -> 0;
        };
        if (key.size() != expected) {
            throw new IllegalArgumentException(
                    part + " fragment takes " + expected + " key values, got " + key.size());
        }
        if (key.stream().anyMatch(value -> value == null || value.isBlank())) {
            throw new IllegalArgumentException(part + " fragment key is blank");
        }
    }

    /** Checks the link declarations reachable from a type; a broken one refuses the content. */
    static void requireLinks(DocumentLinks.SchemaChecks checks, Descriptor type, String where) {
        try {
            checks.declares(type);
        } catch (DocumentLinks.SchemaRefused refused) {
            throw new DocumentCandidateAdmission.ContentRefused(
                    "link schema of " + where + ": " + refused.getMessage(), refused);
        }
    }

    /** The occurrence path of an accepted root payload: its own boundary, the first step of every nested path. */
    static List<DocumentSchemaOccurrences.Step> rootOccurrence(
            List<DocumentSchemaOccurrences.Occurrence> occurrences) {
        for (var occurrence : occurrences) {
            if (occurrence.path().size() == 1) {
                return occurrence.path();
            }
        }
        throw new IllegalStateException("accepted payload has no root occurrence");
    }

    /**
     * Supplies the already-decoded nested Any values of one root for the link and tag walks,
     * each decoded by {@link DocumentPayloadCheck} with the exact schema admission resolved
     * for that occurrence. An Any is found by its occurrence path, never by its bytes:
     * identical bytes elsewhere, typed or opaque, lend it nothing. An attested opaque
     * occurrence has no resolved schema at its path, so it is not decoded and its links and
     * tags are not read.
     */
    static DocumentLinks.Unpacker nestedPayloads(
            DocumentPayloadCheck payload,
            DocumentSchemaDefinitions definitions,
            Runnable control) {
        record Resolved(DocumentSchemaOccurrences.Boundary boundary, DynamicMessage decoded) {}
        var resolved = new HashMap<List<DocumentSchemaOccurrences.Step>, Resolved>();
        var decodedByPath = payload.decodedOccurrences();
        for (var occurrence : payload.occurrences()) {
            var path = occurrence.path();
            if (!(path.getLast() instanceof DocumentSchemaOccurrences.Boundary boundary)) {
                throw new IllegalStateException("occurrence path does not end at an Any boundary");
            }
            var schema = definitions.schemas.get(
                    new DocumentPayloadCheck.SchemaKey(boundary.typeUrl(), boundary.artifactSha256()));
            if (schema == null) {
                throw new IllegalStateException("occurrence schema was not selected");
            }
            var decoded = decodedByPath.get(path);
            if (decoded == null) {
                throw new IllegalStateException("occurrence payload was not decoded");
            }
            resolved.put(List.copyOf(path.subList(0, path.size() - 1)), new Resolved(boundary, decoded));
        }
        return (at, typeUrl, value) -> {
            control.run();
            var found = resolved.get(at);
            if (found == null) {
                return Optional.empty();
            }
            var boundary = found.boundary();
            if (!boundary.typeUrl().equals(typeUrl)
                    || boundary.valueSizeBytes() != value.size()
                    || !boundary.valueSha256().equals(DocumentSchemaOccurrences.sha256(value, control))) {
                throw new IllegalStateException("An admitted Any occurrence does not match the value at its path");
            }
            return Optional.of(new DocumentLinks.Entered(found.decoded(), boundary));
        };
    }

    /** The field path of an Any root: its access steps named against the container type. */
    static String rootPath(Descriptor container, List<DocumentSchemaOccurrences.Step> access) {
        var path = new StringBuilder();
        var current = container;
        FieldDescriptor field = null;
        for (var step : access) {
            switch (step) {
                case DocumentSchemaOccurrences.Field named -> {
                    field = current == null ? null : current.findFieldByNumber(named.number());
                    if (field == null) {
                        throw new IllegalStateException("Any root access names an undeclared field " + named.number());
                    }
                    if (!path.isEmpty()) {
                        path.append('.');
                    }
                    path.append(field.getName());
                    current = nextMessageType(field);
                }
                case DocumentSchemaOccurrences.Index index -> path.append('[').append(index.index()).append(']');
                case DocumentSchemaOccurrences.MapKey key -> {
                    path.append(DocumentLinks.subscript(key.value()));
                    current = mapValueMessageType(field);
                }
                case DocumentSchemaOccurrences.Boundary boundary ->
                        throw new IllegalStateException("Any root access crosses a boundary");
            }
        }
        if (path.isEmpty()) {
            throw new IllegalStateException("Any root access is empty");
        }
        return path.toString();
    }

    /**
     * The container-rooted field path of a payload rule failure under an Any root:
     * the root access path, any intermediate nested Any occurrence steps (entering
     * each Any boundary without a segment of its own), and the violating field path.
     */
    static String failurePath(
            Descriptor container,
            List<DocumentSchemaOccurrences.Step> access,
            DocumentPayloadAssessment.Failure failure,
            Map<DocumentPayloadCheck.SchemaKey, DocumentSchemaBinding> schemas) {
        var path = new StringBuilder(rootPath(container, access));
        Descriptor current = null;
        FieldDescriptor field = null;
        for (var step : failure.occurrence()) {
            switch (step) {
                case DocumentSchemaOccurrences.Boundary boundary -> {
                    var schema = schemas.get(
                            new DocumentPayloadCheck.SchemaKey(boundary.typeUrl(), boundary.artifactSha256()));
                    current = schema == null ? null : schema.type();
                    field = null;
                }
                case DocumentSchemaOccurrences.Field named -> {
                    field = current == null ? null : current.findFieldByNumber(named.number());
                    if (field == null) {
                        throw new IllegalStateException("Any occurrence names an undeclared field " + named.number());
                    }
                    path.append('.').append(field.getName());
                    current = nextMessageType(field);
                }
                case DocumentSchemaOccurrences.Index index -> path.append('[').append(index.index()).append(']');
                case DocumentSchemaOccurrences.MapKey key -> {
                    path.append(DocumentLinks.subscript(key.value()));
                    current = mapValueMessageType(field);
                }
            }
        }
        if (!failure.fieldPath().isEmpty()) {
            path.append('.').append(failure.fieldPath());
        }
        return path.toString();
    }

    /** Walks a decoded fragment; any unknown field is a field no registered container version names here. */
    static void requireNoUnknownFields(
            Message message,
            DocumentPart part,
            String path,
            int depth,
            Runnable active) {
        active.run();
        if (depth > MAX_FRAGMENT_DEPTH) {
            throw new IllegalArgumentException("fragment exceeds structural depth");
        }
        if (!message.getUnknownFields().asMap().isEmpty()) {
            throw DocumentCandidateAdmission.SchemaMissing.unknownField(part, path);
        }
        // Any values are their payload schema's concern, checked separately.
        if (message.getDescriptorForType().getFullName().equals("google.protobuf.Any")) {
            return;
        }
        for (var entry : message.getAllFields().entrySet()) {
            var field = entry.getKey();
            if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            String child = path.isEmpty() ? field.getName() : path + "." + field.getName();
            if (field.isRepeated()) {
                for (var element : (List<?>) entry.getValue()) {
                    requireNoUnknownFields((Message) element, part, child, depth + 1, active);
                }
            } else {
                requireNoUnknownFields((Message) entry.getValue(), part, child, depth + 1, active);
            }
        }
    }

    private static Descriptor nextMessageType(FieldDescriptor field) {
        return field.getJavaType() == FieldDescriptor.JavaType.MESSAGE && !field.isMapField()
                ? field.getMessageType() : null;
    }

    private static Descriptor mapValueMessageType(FieldDescriptor field) {
        var value = field == null ? null : field.getMessageType().findFieldByName("value");
        return value != null && value.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                ? value.getMessageType() : null;
    }
}
