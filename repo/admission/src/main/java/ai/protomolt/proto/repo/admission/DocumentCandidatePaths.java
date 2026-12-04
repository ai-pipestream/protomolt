package ai.protomolt.proto.repo.admission;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;

/** Occurrence and payload paths used by candidate admission. */
final class DocumentCandidatePaths {

    private DocumentCandidatePaths() {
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
    static DocumentLinks.Unpacker nestedPayloads(DocumentPayloadCheck payload,
            DocumentSchemaDefinitions definitions, Runnable control) {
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
            if (!boundary.typeUrl().equals(typeUrl) || boundary.valueSizeBytes() != value.size()
                    || !boundary.valueSha256().equals(DocumentSchemaOccurrences.sha256(value, control))) {
                throw new IllegalStateException("An admitted Any occurrence does not match the value at its path");
            }
            return Optional.of(new DocumentLinks.Entered(found.decoded(), boundary));
        };
    }

    /** The field path of an Any root: its access steps named against the container type. */
    static String rootPath(Descriptor container,
            List<DocumentSchemaOccurrences.Step> access) {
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
                    current = field.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                            && !field.isMapField() ? field.getMessageType() : null;
                }
                case DocumentSchemaOccurrences.Index index -> path.append('[').append(index.index()).append(']');
                case DocumentSchemaOccurrences.MapKey key -> {
                    path.append(DocumentLinks.subscript(key.value()));
                    var value = field == null ? null : field.getMessageType().findFieldByName("value");
                    current = value != null && value.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                            ? value.getMessageType() : null;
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
    static String failurePath(Descriptor container,
            List<DocumentSchemaOccurrences.Step> access,
            DocumentPayloadAssessment.Failure failure,
            java.util.Map<DocumentPayloadCheck.SchemaKey, DocumentSchemaBinding> schemas) {
        var path = new StringBuilder(rootPath(container, access));
        Descriptor current = null;
        FieldDescriptor field = null;
        for (var step : failure.occurrence()) {
            switch (step) {
                case DocumentSchemaOccurrences.Boundary boundary -> {
                    var schema = schemas.get(new DocumentPayloadCheck.SchemaKey(
                            boundary.typeUrl(), boundary.artifactSha256()));
                    current = schema == null ? null : schema.type();
                    field = null;
                }
                case DocumentSchemaOccurrences.Field named -> {
                    field = current == null ? null : current.findFieldByNumber(named.number());
                    if (field == null) {
                        throw new IllegalStateException("Any occurrence names an undeclared field " + named.number());
                    }
                    path.append('.').append(field.getName());
                    current = field.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                            && !field.isMapField() ? field.getMessageType() : null;
                }
                case DocumentSchemaOccurrences.Index index -> path.append('[').append(index.index()).append(']');
                case DocumentSchemaOccurrences.MapKey key -> {
                    path.append(DocumentLinks.subscript(key.value()));
                    var value = field == null ? null : field.getMessageType().findFieldByName("value");
                    current = value != null && value.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                            ? value.getMessageType() : null;
                }
            }
        }
        if (!failure.fieldPath().isEmpty()) {
            path.append('.').append(failure.fieldPath());
        }
        return path.toString();
    }
}
