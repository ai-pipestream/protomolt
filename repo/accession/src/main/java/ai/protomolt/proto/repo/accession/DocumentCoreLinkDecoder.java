package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.descriptors.ClosedDescriptorSet;
import ai.protomolt.proto.descriptors.MessageWireBudget;
import ai.protomolt.proto.repo.admission.DocumentAdmissionReservations;
import ai.protomolt.proto.repo.admission.DocumentCandidateAdmission;
import ai.protomolt.proto.repo.admission.DocumentLinks;
import ai.protomolt.proto.repo.admission.DocumentRetainedDefinitions;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.catalog.Catalog;
import ai.protomolt.proto.repo.codec.DocumentFragmentConfinement;
import ai.protomolt.proto.repo.codec.DocumentPartCodec;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.RepositoryAnyResolution;
import ai.protomolt.proto.repo.v1.RepositoryOccurrenceKeyType;
import ai.protomolt.proto.repo.v1.RepositoryOccurrenceMapKey;
import ai.protomolt.proto.repo.v1.RepositoryResolvedSchema;
import ai.protomolt.proto.repo.v1.RepositorySchemaAssetReference;
import ai.protomolt.proto.repo.v1.RepositorySchemaOccurrenceStep;
import ai.protomolt.proto.repo.v2.DocumentLink;
import ai.protomolt.proto.repo.v2.LinkField;
import ai.protomolt.proto.repo.v2.OccurrenceLocator;
import ai.protomolt.proto.repo.v2.OpaqueOccurrence;
import ai.protomolt.proto.repo.v2.PartSchemaBinding;
import ai.protomolt.proto.repo.v2.ResolvedOccurrence;
import ai.protomolt.proto.repo.v2.StoredManifest;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Decodes a revision's retained CORE fragment and extracts its {@link DocumentLinks.Link}
 * values without re-evaluating candidate validation rules or concept tags. Every recorded
 * resolved and opaque {@link Any} occurrence in CORE is verified against the stored bytes.
 */
final class DocumentCoreLinkDecoder {
    private static final String ANY_FULL_NAME = Any.getDescriptor().getFullName();
    private static final int MAX_RETAINED_ARTIFACTS = 64;
    private static final int MAX_CORE_DEPTH = 64;
    private static final int MAX_CORE_NODES = 1_000_000;
    private static final int MAX_TYPE_URL_LENGTH = 4096;
    private static final int MAX_PAYLOAD_SCHEMA_TYPES = 4096;
    private static final int MAX_PAYLOAD_SCHEMA_FIELDS = 65536;

    private DocumentCoreLinkDecoder() {}

    /**
     * Decodes a revision's verified CORE bytes under its retained schemas and returns
     * its links in field order.
     */
    static List<DocumentLinks.Link> decode(
            StoredManifest stored,
            ByteString bytes,
            Catalog catalog,
            DocumentSchemaAdmission.Limits limits,
            DocumentAdmissionReservations reservations) {
        var validation = stored.getValidation();
        var binding = validation.getPartSchemasList().stream()
                .filter(schema -> schema.getPart().equals(DocumentSaves.CORE_SELECTOR)).findFirst()
                .orElseThrow(() -> new AccessionException(Status.Code.DATA_LOSS, "Part has no retained schema binding", null));
        var recorded = validation.getResolvedOccurrencesList().stream()
                .filter(occurrence -> occurrence.getOccurrence().getPart().equals(DocumentSaves.CORE_SELECTOR)).toList();
        var recordedOpaque = validation.getOpaqueOccurrencesList().stream()
                .filter(occurrence -> occurrence.getOccurrence().getPart().equals(DocumentSaves.CORE_SELECTOR)).toList();
        var leases = new ArrayList<DocumentAdmissionReservations.Lease>();
        var retained = trackedReader(catalog, limits, reservations, leases);
        try {
            var schemas = loadSchemas(binding, recorded, retained, limits);
            var parsed = parseCoreFragment(bytes, schemas.containerType(), stored.getAddress().getDocId(), limits);
            var state = createWalkState(schemas.byTypeUrl(), recordedOpaque, limits);
            state.links.addAll(DocumentLinks.extract(parsed, ""));
            var structuredField = schemas.containerType().findFieldByNumber(Document.STRUCTURED_DATA_FIELD_NUMBER);
            if (structuredField != null && parsed.hasField(structuredField)) {
                var at = new ArrayList<RepositorySchemaOccurrenceStep>();
                at.add(RepositorySchemaOccurrenceStep.newBuilder()
                        .setFieldNumber(Document.STRUCTURED_DATA_FIELD_NUMBER).build());
                walkCoreAny(
                        (Message) parsed.getField(structuredField),
                        new WalkCursor(structuredField.getName(), at, 0, null),
                        state);
            }
            if (!state.foundResolved.equals(new HashSet<>(recorded)))
                throw DocumentReads.lost("Stored part's Any occurrences differ from the retained record", null);
            if (!state.foundOpaque.equals(state.expectedOpaque))
                throw DocumentReads.lost("Stored part's opaque occurrences differ from the retained record", null);
            return List.copyOf(state.links);
        } catch (DocumentSchemaAdmission.DataLoss | DocumentCandidateAdmission.HostFailure
                 | IOException | IllegalArgumentException | UnsupportedOperationException failure) {
            if (failure instanceof ClosedDescriptorSet.LimitExceededException
                    || failure instanceof MessageWireBudget.LimitExceededException)
                throw new AccessionException(Status.Code.RESOURCE_EXHAUSTED,
                        "Retained schema budget exhausted: " + failure.getMessage(), null, failure);
            throw DocumentReads.lost("Stored part does not decode with its retained schema: " + failure.getMessage(), failure);
        } finally {
            for (var lease : leases) lease.close();
        }
    }

    private static DocumentRetainedDefinitions.Reader trackedReader(
            Catalog catalog,
            DocumentSchemaAdmission.Limits limits,
            DocumentAdmissionReservations reservations,
            List<DocumentAdmissionReservations.Lease> leases) {
        var artifacts = new HashMap<String, ByteString>();
        var retainedBytes = new long[1];
        return hash -> {
            var cached = artifacts.get(hash);
            if (cached != null) return Optional.of(cached);
            var loaded = catalog.artifact(hash);
            if (loaded.isEmpty()) return Optional.empty();
            var artifact = loaded.get();
            if (!artifact.isEmpty()) {
                if (artifacts.size() >= MAX_RETAINED_ARTIFACTS
                        || artifact.size() > limits.maxRetainedBytes() - retainedBytes[0])
                    throw new AccessionException(Status.Code.RESOURCE_EXHAUSTED,
                            "Retained schema budget exhausted: retained artifact union exceeds limit", null);
                leases.add(Objects.requireNonNull(reservations.reserve(artifact.size()), "reservation lease"));
                retainedBytes[0] += artifact.size();
                artifacts.put(hash, artifact);
            }
            return loaded;
        };
    }

    private static LoadedCoreSchemas loadSchemas(
            PartSchemaBinding binding,
            List<ResolvedOccurrence> recorded,
            DocumentRetainedDefinitions.Reader retained,
            DocumentSchemaAdmission.Limits limits) {
        var container = DocumentRetainedDefinitions.definition(binding.getFragmentSchema(), retained);
        var containerType = DocumentCandidateAdmission.containerType(container);
        var byReference = new HashMap<RepositorySchemaAssetReference, RetainedSchema>();
        var byTypeUrl = new HashMap<String, RetainedSchema>();
        for (var occurrence : recorded) {
            var schema = byReference.get(occurrence.getSchema());
            if (schema == null) {
                if (byReference.size() + 1 >= limits.maxBindings())
                    throw new AccessionException(Status.Code.RESOURCE_EXHAUSTED,
                            "Retained schema budget exhausted: schema binding count exceeds limit", null);
                var definition = DocumentRetainedDefinitions.definition(occurrence.getSchema(), retained);
                schema = new RetainedSchema(
                        occurrence.getSchema(), definition, DocumentCandidateAdmission.containerType(definition));
                byReference.put(occurrence.getSchema(), schema);
            }
            var previous = byTypeUrl.putIfAbsent(occurrence.getSchema().getTypeUrl(), schema);
            if (previous != null && !previous.definition().equals(schema.definition()))
                throw DocumentReads.lost("The revision retains two schemas for " + occurrence.getSchema().getTypeUrl(), null);
        }
        return new LoadedCoreSchemas(containerType, byTypeUrl);
    }

    private static DynamicMessage parseCoreFragment(
            ByteString bytes,
            Descriptors.Descriptor containerType,
            String docId,
            DocumentSchemaAdmission.Limits limits) throws IOException {
        if (bytes.size() > limits.maxFragmentBytes())
            throw new AccessionException(Status.Code.RESOURCE_EXHAUSTED,
                    "Retained schema budget exhausted: candidate fragments exceed byte limit", null);
        new MessageWireBudget(limits.maxWireValues(), limits.maxWireDepth(), () -> {}).check(bytes, containerType);
        var input = bytes.newCodedInput();
        input.setRecursionLimit(limits.maxWireDepth());
        var parsed = DynamicMessage.getDefaultInstance(containerType).getParserForType().parseFrom(input);
        input.checkLastTagWas(0);
        if (input.getTotalBytesRead() != bytes.size())
            throw new InvalidProtocolBufferException("Fragment was not completely consumed");
        requireCoreLayout(containerType);
        requireValidCoreContainer(parsed, "", 0, new int[1]);
        DocumentFragmentConfinement.requireConfined(
                parsed, ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CORE, docId);
        DocumentLinks.requireLinkSchema(containerType);
        return parsed;
    }

    private static CoreLinkWalkState createWalkState(
            Map<String, RetainedSchema> byTypeUrl,
            List<OpaqueOccurrence> recordedOpaque,
            DocumentSchemaAdmission.Limits limits) {
        var attestedOpaque = new HashMap<List<RepositorySchemaOccurrenceStep>, OpaqueOccurrence>();
        var expectedOpaque = new HashSet<DocumentCandidateAdmission.OpaqueFound>();
        for (var occurrence : recordedOpaque) {
            var steps = List.copyOf(occurrence.getOccurrence().getStepsList());
            attestedOpaque.put(steps, occurrence);
            expectedOpaque.add(new DocumentCandidateAdmission.OpaqueFound(
                    ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CORE,
                    steps, occurrence.getTypeUrl(), occurrence.getSha256(), occurrence.getLength()));
        }
        return new CoreLinkWalkState(byTypeUrl, attestedOpaque, expectedOpaque, limits);
    }

    private record LoadedCoreSchemas(
            Descriptors.Descriptor containerType,
            Map<String, RetainedSchema> byTypeUrl) {}

    private record RetainedSchema(
            RepositorySchemaAssetReference reference,
            DocumentSchemaAdmission.Definition definition,
            Descriptors.Descriptor type) {}

    private record WalkCursor(
            String prefix,
            ArrayList<RepositorySchemaOccurrenceStep> at,
            int depth,
            Descriptors.FieldDescriptor underMap) {}

    private static final class CoreLinkWalkState {
        private final Map<String, RetainedSchema> byTypeUrl;
        private final Map<List<RepositorySchemaOccurrenceStep>, OpaqueOccurrence> attestedOpaque;
        private final Set<DocumentCandidateAdmission.OpaqueFound> expectedOpaque;
        private final DocumentSchemaAdmission.Limits limits;
        private final MessageWireBudget wireBudget;
        private final Set<ResolvedOccurrence> foundResolved = new HashSet<>();
        private final Set<DocumentCandidateAdmission.OpaqueFound> foundOpaque = new HashSet<>();
        private final List<DocumentLinks.Link> links = new ArrayList<>();
        private final Set<Descriptors.Descriptor> preparedSchemas = Collections.newSetFromMap(new IdentityHashMap<>());
        private final Map<Descriptors.Descriptor, Boolean> declaresLinks = new IdentityHashMap<>();
        private final Map<Descriptors.FieldDescriptor, LinkField> linkFields = new IdentityHashMap<>();
        private long decodedRemaining;
        private long schemaFields;
        private long anyCount;

        CoreLinkWalkState(
                Map<String, RetainedSchema> byTypeUrl,
                Map<List<RepositorySchemaOccurrenceStep>, OpaqueOccurrence> attestedOpaque,
                Set<DocumentCandidateAdmission.OpaqueFound> expectedOpaque,
                DocumentSchemaAdmission.Limits limits) {
            this.byTypeUrl = byTypeUrl;
            this.attestedOpaque = attestedOpaque;
            this.expectedOpaque = expectedOpaque;
            this.limits = limits;
            this.wireBudget = new MessageWireBudget(limits.maxWireValues(), limits.maxWireDepth(), () -> {});
            this.decodedRemaining = limits.maxDecodedBytes();
        }

        /** Checks and memoizes whether {@code type} declares any {@link DocumentLink} fields. */
        boolean declaresLinks(Descriptors.Descriptor type) {
            var known = declaresLinks.get(type);
            if (known != null) return known;
            boolean result = DocumentLinks.declaresLinks(type);
            declaresLinks.put(type, result);
            return result;
        }

        /** Resolves and memoizes the {@link LinkField} option declared on {@code field}. */
        LinkField linkField(Descriptors.FieldDescriptor field) {
            var cached = linkFields.get(field);
            if (cached != null) return cached;
            var resolved = DocumentLinks.linkField(field).orElseThrow(() ->
                    new IllegalArgumentException(field.getFullName() + ": a " + DocumentLinks.LINK_TYPE + " field needs the link option"));
            linkFields.put(field, resolved);
            return resolved;
        }

        /** Verifies structural descriptor limits for {@code root} and its reachable message types once per decode. */
        void prepareSchema(Descriptors.Descriptor root) {
            if (preparedSchemas.contains(root)) return;
            var pending = new ArrayList<Descriptors.Descriptor>();
            addSchemaType(root, pending);
            for (int i = 0; i < pending.size(); i++) {
                var type = pending.get(i);
                if (type.toProto().getExtensionRangeCount() != 0)
                    throw new UnsupportedOperationException("payload schema needs extension resolution");
                schemaFields += type.getFields().size();
                if (schemaFields > MAX_PAYLOAD_SCHEMA_FIELDS)
                    throw new IllegalArgumentException("schema field count exceeds limit");
                for (var field : type.getFields()) {
                    if (field.isMapField()) requireMapEntryDescriptor(field.getMessageType());
                    if (field.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE)
                        addSchemaType(field.getMessageType(), pending);
                }
            }
        }

        private void addSchemaType(Descriptors.Descriptor type, ArrayList<Descriptors.Descriptor> pending) {
            if (preparedSchemas.contains(type)) return;
            if (preparedSchemas.size() == MAX_PAYLOAD_SCHEMA_TYPES)
                throw new IllegalArgumentException("schema message count exceeds limit");
            preparedSchemas.add(type);
            pending.add(type);
        }
    }

    private static void walkCoreAny(Message any, WalkCursor cursor, CoreLinkWalkState state) throws IOException {
        requireAnyEnvelope(any);
        var anyType = any.getDescriptorForType();
        var typeUrl = (String) any.getField(anyType.findFieldByNumber(1));
        var value = (ByteString) any.getField(anyType.findFieldByNumber(2));
        var currentSteps = List.copyOf(cursor.at());
        var opaque = state.attestedOpaque.get(currentSteps);
        if (opaque != null) {
            if (!opaque.getTypeUrl().equals(typeUrl))
                throw new IllegalArgumentException("Attested opaque type at CORE is "
                        + opaque.getTypeUrl() + " but the envelope is " + typeUrl);
            state.foundOpaque.add(new DocumentCandidateAdmission.OpaqueFound(
                    ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CORE,
                    currentSteps, typeUrl, DocumentPartCodec.sha256Hex(value), value.size()));
            return;
        }
        var schema = resolveAnySchema(typeUrl, value, cursor.depth(), state);
        var decoded = decodeAnyPayload(value, schema.type(), cursor.depth(), state);
        if (cursor.underMap() != null && state.declaresLinks(schema.type()))
            throw new IllegalArgumentException(cursor.underMap().getFullName() + ": a link cannot sit under a map value");
        var valueSha256 = DocumentPartCodec.sha256Hex(value);
        var boundary = RepositorySchemaOccurrenceStep.newBuilder()
                .setAnyBoundary(RepositoryAnyResolution.newBuilder()
                        .setTypeUrl(typeUrl)
                        .setValueSha256(valueSha256)
                        .setValueSizeBytes(value.size())
                        .setResolved(RepositoryResolvedSchema.newBuilder()
                                .setSchema(schema.definition().metadata().getSchema())
                                .setArtifactSha256(schema.reference().getDescriptorSha256())))
                .build();
        cursor.at().add(boundary);
        var resolved = ResolvedOccurrence.newBuilder()
                .setOccurrence(OccurrenceLocator.newBuilder()
                        .setPart(DocumentSaves.CORE_SELECTOR)
                        .addAllSteps(cursor.at()))
                .setSchema(schema.reference())
                .setPayloadSha256(valueSha256)
                .setPayloadLength(value.size())
                .build();
        if (!state.foundResolved.add(resolved))
            throw new IllegalArgumentException("duplicate schema occurrence path");
        try {
            walkCorePayload(decoded, cursor, state);
        } finally {
            cursor.at().removeLast();
        }
    }

    private static void requireAnyEnvelope(Message any) {
        if (!any.getUnknownFields().asMap().isEmpty())
            throw new IllegalArgumentException("unsupported Any envelope fields");
        var anyType = any.getDescriptorForType();
        var urlField = anyType.findFieldByNumber(1);
        var valueField = anyType.findFieldByNumber(2);
        if (anyType.getFields().size() != 2 || urlField == null || valueField == null
                || !urlField.getName().equals("type_url") || !valueField.getName().equals("value")
                || urlField.isRepeated() || valueField.isRepeated()
                || urlField.isRequired() || valueField.isRequired()
                || urlField.getContainingOneof() != null || valueField.getContainingOneof() != null
                || urlField.hasDefaultValue() || valueField.hasDefaultValue()
                || urlField.getType() != Descriptors.FieldDescriptor.Type.STRING
                || valueField.getType() != Descriptors.FieldDescriptor.Type.BYTES)
            throw new IllegalArgumentException("invalid Any envelope descriptor");
    }

    private static RetainedSchema resolveAnySchema(
            String typeUrl, ByteString value, int depth, CoreLinkWalkState state) {
        if (typeUrl.isEmpty() || typeUrl.length() > MAX_TYPE_URL_LENGTH)
            throw new IllegalArgumentException("invalid Any type URL");
        if (depth > state.limits.maxWireDepth())
            throw new IllegalArgumentException("aggregate payload depth exceeds limit");
        if (state.decodedRemaining < 1 || value.size() > state.decodedRemaining)
            throw new AccessionException(Status.Code.RESOURCE_EXHAUSTED,
                    "Retained schema budget exhausted: candidate decoded payload budget exhausted", null);
        var schema = state.byTypeUrl.get(typeUrl);
        if (schema == null)
            throw new IllegalArgumentException("No registered schema for " + typeUrl);
        String suffix = "/" + schema.type().getFullName();
        if (!typeUrl.endsWith(suffix) || typeUrl.length() <= suffix.length())
            throw new IllegalArgumentException("accepted type URL does not identify the bound schema");
        state.decodedRemaining -= value.size();
        state.prepareSchema(schema.type());
        return schema;
    }

    private static DynamicMessage decodeAnyPayload(
            ByteString value, Descriptors.Descriptor type, int depth, CoreLinkWalkState state) throws IOException {
        state.wireBudget.check(value, type);
        var input = value.newCodedInput();
        input.setRecursionLimit(state.limits.maxWireDepth() - depth);
        var decoded = DynamicMessage.parseFrom(type, input);
        input.checkLastTagWas(0);
        if (input.getTotalBytesRead() != value.size())
            throw new InvalidProtocolBufferException("incomplete payload decode");
        return decoded;
    }

    private static void walkCorePayload(Message message, WalkCursor cursor, CoreLinkWalkState state) throws IOException {
        if (cursor.depth() > state.limits.maxWireDepth())
            throw new IllegalArgumentException("aggregate payload depth exceeds limit");
        if (!message.getUnknownFields().asMap().isEmpty())
            throw new IllegalArgumentException("unknown candidate fields cannot receive typed archival evidence");
        var type = message.getDescriptorForType();
        if (type.getFullName().equals(ANY_FULL_NAME)) {
            if (++state.anyCount > state.limits.maxWireValues())
                throw new IllegalArgumentException("Any occurrence limit exceeded");
            walkCoreAny(message, new WalkCursor(cursor.prefix(), cursor.at(), cursor.depth() + 1, cursor.underMap()), state);
            return;
        }
        for (var entry : message.getAllFields().entrySet()) {
            var field = entry.getKey();
            if (field.getJavaType() != Descriptors.FieldDescriptor.JavaType.MESSAGE) continue;
            var path = cursor.prefix().isEmpty() ? field.getName() : cursor.prefix() + "." + field.getName();
            if (field.isMapField()) {
                walkMapField(field, (List<?>) entry.getValue(), path, cursor, state);
            } else {
                walkMessageField(field, entry.getValue(), path, cursor, state);
            }
        }
    }

    private static void walkMapField(
            Descriptors.FieldDescriptor field,
            List<?> items,
            String path,
            WalkCursor cursor,
            CoreLinkWalkState state) throws IOException {
        var keyField = field.getMessageType().findFieldByNumber(1);
        var valueField = field.getMessageType().findFieldByNumber(2);
        var keys = new HashSet<>();
        cursor.at().add(RepositorySchemaOccurrenceStep.newBuilder().setFieldNumber(field.getNumber()).build());
        try {
            for (var item : items) {
                var mapEntry = (Message) item;
                if (cursor.depth() + 1 > state.limits.maxWireDepth())
                    throw new IllegalArgumentException("aggregate payload depth exceeds limit");
                if (!mapEntry.getUnknownFields().asMap().isEmpty())
                    throw new IllegalArgumentException("unknown candidate fields cannot receive typed archival evidence");
                var key = mapEntry.getField(keyField);
                if (!keys.add(key))
                    throw new IllegalArgumentException("duplicate map keys cannot receive typed archival evidence");
                if (valueField.getJavaType() == Descriptors.FieldDescriptor.JavaType.MESSAGE
                        && mapEntry.hasField(valueField)) {
                    cursor.at().add(RepositorySchemaOccurrenceStep.newBuilder()
                            .setMapKey(mapKeyStep(keyField.getType(), key)).build());
                    try {
                        walkCorePayload(
                                (Message) mapEntry.getField(valueField),
                                new WalkCursor(path, cursor.at(), cursor.depth() + 2,
                                        cursor.underMap() != null ? cursor.underMap() : field),
                                state);
                    } finally {
                        cursor.at().removeLast();
                    }
                }
            }
        } finally {
            cursor.at().removeLast();
        }
    }

    private static void walkMessageField(
            Descriptors.FieldDescriptor field,
            Object rawValue,
            String path,
            WalkCursor cursor,
            CoreLinkWalkState state) throws IOException {
        boolean isLink = field.getMessageType().getFullName().equals(DocumentLinks.LINK_TYPE);
        var values = field.isRepeated() ? (List<?>) rawValue : List.of(rawValue);
        cursor.at().add(RepositorySchemaOccurrenceStep.newBuilder().setFieldNumber(field.getNumber()).build());
        try {
            LinkField declared = isLink ? state.linkField(field) : null;
            for (int i = 0; i < values.size(); i++) {
                var value = (Message) values.get(i);
                if (field.isRepeated())
                    cursor.at().add(RepositorySchemaOccurrenceStep.newBuilder().setRepeatedIndex(i).build());
                try {
                    if (isLink) {
                        if (cursor.depth() + 1 > state.limits.maxWireDepth())
                            throw new IllegalArgumentException("aggregate payload depth exceeds limit");
                        state.links.add(new DocumentLinks.Link(
                                path, field.isRepeated() ? i : 0, field.isRepeated(),
                                declared, DocumentLinks.value(field, value)));
                    } else {
                        walkCorePayload(
                                value,
                                new WalkCursor(field.isRepeated() ? path + "[" + i + "]" : path,
                                        cursor.at(), cursor.depth() + 1, cursor.underMap()),
                                state);
                    }
                } finally {
                    if (field.isRepeated()) cursor.at().removeLast();
                }
            }
        } finally {
            cursor.at().removeLast();
        }
    }

    private static void requireCoreLayout(Descriptors.Descriptor type) {
        var compiled = Document.getDescriptor();
        if (!type.getFullName().equals(compiled.getFullName()))
            throw new IllegalArgumentException("containing schema differs from supported Document layout");
        var field = type.findFieldByNumber(Document.STRUCTURED_DATA_FIELD_NUMBER);
        if (field == null) return;
        var expected = compiled.findFieldByNumber(Document.STRUCTURED_DATA_FIELD_NUMBER);
        if (field.getType() != expected.getType() || field.isRepeated() != expected.isRepeated()
                || field.isMapField() != expected.isMapField()
                || !field.getMessageType().getFullName().equals(expected.getMessageType().getFullName()))
            throw new IllegalArgumentException("containing schema differs from supported Document layout at "
                    + type.getFullName() + " field " + Document.STRUCTURED_DATA_FIELD_NUMBER);
    }

    private static void requireValidCoreContainer(Message message, String path, int depth, int[] visited) {
        if (depth > MAX_CORE_DEPTH)
            throw new IllegalArgumentException("Document nesting exceeds 64 levels at " + path);
        if (++visited[0] > MAX_CORE_NODES)
            throw new IllegalArgumentException("Document exceeds 1,000,000 nodes");
        if (!message.getUnknownFields().asMap().isEmpty())
            throw new IllegalArgumentException(DocumentSchemaAdmission.UNKNOWN_DOCUMENT_FIELDS);
        if (message.getDescriptorForType().getFullName().equals(ANY_FULL_NAME)) {
            if (!path.equals("structured_data"))
                throw new IllegalArgumentException("An Any at " + path + " is not allowed");
            return;
        }
        for (var entry : message.getAllFields().entrySet()) {
            var field = entry.getKey();
            if (field.getJavaType() != Descriptors.FieldDescriptor.JavaType.MESSAGE) continue;
            String childPath = path.isEmpty() ? field.getName() : path + "." + field.getName();
            if (field.isRepeated()) {
                for (var child : (List<?>) entry.getValue())
                    requireValidCoreContainer((Message) child, childPath, depth + 1, visited);
            } else {
                requireValidCoreContainer((Message) entry.getValue(), childPath, depth + 1, visited);
            }
        }
    }

    private static void requireMapEntryDescriptor(Descriptors.Descriptor entry) {
        var key = entry.findFieldByNumber(1);
        var value = entry.findFieldByNumber(2);
        if (entry.getFields().size() != 2 || key == null || value == null
                || !key.getName().equals("key") || !value.getName().equals("value")
                || key.isRepeated() || value.isRepeated() || key.isRequired() || value.isRequired()
                || key.getContainingOneof() != null || valueFieldHasInvalidConstraints(value)
                || key.hasDefaultValue() || value.hasDefaultValue())
            throw new IllegalArgumentException("invalid map entry descriptor");
        switch (key.getType()) {
            case STRING, BOOL, INT32, SINT32, SFIXED32, UINT32, FIXED32,
                    INT64, SINT64, SFIXED64, UINT64, FIXED64 -> {}
            default -> throw new IllegalArgumentException("invalid map entry descriptor key type");
        }
    }

    private static boolean valueFieldHasInvalidConstraints(Descriptors.FieldDescriptor value) {
        return value.getContainingOneof() != null;
    }

    private static RepositoryOccurrenceMapKey mapKeyStep(Descriptors.FieldDescriptor.Type type, Object value) {
        var result = RepositoryOccurrenceMapKey.newBuilder();
        switch (type) {
            case STRING -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_STRING).setStringValue((String) value);
            case BOOL -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_BOOL).setBoolValue((Boolean) value);
            case INT32 -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_INT32).setSignedValue((Integer) value);
            case SINT32 -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_SINT32).setSignedValue((Integer) value);
            case SFIXED32 -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_SFIXED32).setSignedValue((Integer) value);
            case UINT32 -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_UINT32).setUnsignedValue(Integer.toUnsignedLong((Integer) value));
            case FIXED32 -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_FIXED32).setUnsignedValue(Integer.toUnsignedLong((Integer) value));
            case INT64 -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_INT64).setSignedValue((Long) value);
            case SINT64 -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_SINT64).setSignedValue((Long) value);
            case SFIXED64 -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_SFIXED64).setSignedValue((Long) value);
            case UINT64 -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_UINT64).setUnsignedValue((Long) value);
            case FIXED64 -> result.setType(RepositoryOccurrenceKeyType.REPOSITORY_OCCURRENCE_KEY_TYPE_FIXED64).setUnsignedValue((Long) value);
            default -> throw new IllegalArgumentException("unsupported map key type");
        }
        return result.build();
    }
}
