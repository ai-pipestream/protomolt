package ai.protomolt.proto.graph.worker;

import ai.protomolt.proto.descriptors.ClosedDescriptorSet;
import ai.protomolt.proto.descriptors.MessageFingerprints;
import ai.protomolt.proto.graph.SnapshotProjector;
import ai.protomolt.proto.graph.SnapshotProjector.View;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.worker.RetainedRevisionReader.DocumentReadPort;
import ai.protomolt.proto.repo.admission.DocumentConcepts;
import ai.protomolt.proto.repo.admission.DocumentRetainedDefinitions;
import ai.protomolt.proto.repo.v1.RepositoryOccurrenceMapKey;
import ai.protomolt.proto.repo.v1.RepositorySchemaOccurrenceStep;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.GetSchemaDescriptorRequest;
import ai.protomolt.proto.repo.v2.PartData;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartSchemaBinding;
import ai.protomolt.proto.repo.v2.ResolvedOccurrence;
import ai.protomolt.proto.repo.v2.RevisionSelector;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.SourceRevision;
import ai.protomolt.proto.types.ConceptsProto;
import ai.protomolt.proto.validate.ValidateProto;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.ReadWrite;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.rdf.model.ResourceFactory;

/**
 * Remote-only fallback concept projector used when a worker has {@code DocumentService}
 * {@code GetSchemaDescriptor} access without direct SQL catalog metadata-artifact access.
 * Reconstructs descriptors strictly from the revision's retained {@code descriptor_sha256}
 * closures without consulting any live schema registry.
 */
final class RetainedDescriptorConceptProjector {
    private static final String DCTERMS_SUBJECT = "http://purl.org/dc/terms/subject";

    private RetainedDescriptorConceptProjector() {}

    record FallbackInput(
            SourceRevision source,
            String mappingVersion,
            Map<String, String> relationPredicates,
            List<PartData> parts,
            DocumentManifest manifest) {}

    static void projectConcepts(
            Dataset scratch,
            DocumentReadPort readPort,
            FallbackInput input,
            RevisionValidation validation,
            Cancellation cancellation) {
        SourceRevision source = input.source();
        String mappingVersion = input.mappingVersion();
        Map<String, String> relationPredicates = input.relationPredicates();
        List<PartData> parts = input.parts();
        DocumentManifest manifest = input.manifest();
        ExtensionRegistry extensions = ExtensionRegistry.newInstance();
        ConceptsProto.registerAllExtensions(extensions);
        ValidateProto.registerAllExtensions(extensions);

        RevisionSelector exact = RevisionSelector.newBuilder().setRevision(source.getRevision()).build();
        var descriptorCache = new LinkedHashMap<String, List<FileDescriptor>>();
        Function<String, List<FileDescriptor>> loadFiles = digest -> descriptorCache.computeIfAbsent(digest, d -> {
            ByteString bytes = readPort.getSchemaDescriptor(GetSchemaDescriptorRequest.newBuilder()
                    .setAddress(source.getAddress())
                    .setRevision(exact)
                    .setDescriptorSha256(d)
                    .build());
            return ClosedDescriptorSet.load(
                    bytes,
                    new ClosedDescriptorSet.Limits(
                            DocumentRetainedDefinitions.MAX_DESCRIPTOR_BYTES, 256, 4096, 64));
        });

        Model model = ModelFactory.createDefaultModel();
        try {
            String rootIri = SnapshotProjector.sourceIri(source);
            Resource root = buildConceptRoot(
                    model, source, rootIri, mappingVersion, relationPredicates, validation);

            for (PartData part : parts) {
                cancellation.check();
                PartSchemaBinding binding = validation.getPartSchemasList().stream()
                        .filter(b -> b.getPart().equals(part.getSelector()))
                        .findFirst()
                        .orElseThrow();
                PartManifestEntry entry = manifest.getPartsList().stream()
                        .filter(e -> e.getSelector().equals(part.getSelector()))
                        .findFirst()
                        .orElseThrow();

                Descriptor rootDesc = findMessageType(
                        loadFiles.apply(binding.getFragmentSchema().getDescriptorSha256()),
                        typeNameFromUrl(binding.getFragmentSchema().getTypeUrl()));
                DynamicMessage rootMsg = parseDynamic(rootDesc, part.getData(), extensions);

                var tags = new ArrayList<>(
                        DocumentConcepts.extract(rootMsg, "", cancellation::check));
                for (ResolvedOccurrence occ : validation.getResolvedOccurrencesList()) {
                    if (!occ.getOccurrence().getPart().equals(part.getSelector())) {
                        continue;
                    }
                    Any rawAny = locateAny(rootMsg, occ.getOccurrence().getStepsList(), loadFiles, extensions);
                    Descriptor occDesc = findMessageType(
                            loadFiles.apply(occ.getSchema().getDescriptorSha256()),
                            typeNameFromUrl(occ.getSchema().getTypeUrl()));
                    DynamicMessage occMsg = parseDynamic(occDesc, rawAny.getValue(), extensions);
                    String prefix = fieldPrefixForSteps(rootDesc, occ.getOccurrence().getStepsList());
                    tags.addAll(DocumentConcepts.extract(occMsg, prefix, cancellation::check));
                }

                writePartConceptTriples(model, root, source, entry, binding, tags);
            }

            scratch.begin(ReadWrite.WRITE);
            try {
                scratch.addNamedModel(SnapshotProjector.graphIri(source.getAddress(), View.CONCEPTS), model);
                scratch.commit();
            } finally {
                scratch.end();
            }
        } finally {
            model.close();
        }
    }

    static Any locateAny(
            Message rootMessage,
            List<RepositorySchemaOccurrenceStep> steps,
            Function<String, List<FileDescriptor>> descriptorLoader,
            ExtensionRegistry extensions) {
        Object current = rootMessage;
        FieldDescriptor pendingCollectionField = null;

        for (int i = 0; i < steps.size(); i++) {
            RepositorySchemaOccurrenceStep step = steps.get(i);
            switch (step.getStepCase()) {
                case FIELD_NUMBER -> {
                    Message msg = (Message) current;
                    FieldDescriptor fd = msg.getDescriptorForType().findFieldByNumber(step.getFieldNumber());
                    if (fd == null) {
                        throw new GraphProviderException(
                                Status.Code.DATA_LOSS, "Missing field number " + step.getFieldNumber());
                    }
                    if (fd.isRepeated()) {
                        pendingCollectionField = fd;
                    } else {
                        current = msg.getField(fd);
                        pendingCollectionField = null;
                    }
                }
                case REPEATED_INDEX -> {
                    if (pendingCollectionField == null) {
                        throw new GraphProviderException(
                                Status.Code.DATA_LOSS, "Repeated index step without preceding repeated field");
                    }
                    Message msg = (Message) current;
                    current = msg.getRepeatedField(pendingCollectionField, step.getRepeatedIndex());
                    pendingCollectionField = null;
                }
                case MAP_KEY -> {
                    if (pendingCollectionField == null || !pendingCollectionField.isMapField()) {
                        throw new GraphProviderException(
                                Status.Code.DATA_LOSS, "Map key step without preceding map field");
                    }
                    Message msg = (Message) current;
                    current = selectMapEntryValue(msg, pendingCollectionField, step.getMapKey());
                    pendingCollectionField = null;
                }
                case ANY_BOUNDARY -> {
                    Any nestedAny = toAny((Message) current);
                    if (i == steps.size() - 1) {
                        return nestedAny;
                    }
                    if (descriptorLoader == null) {
                        throw new GraphProviderException(
                                Status.Code.DATA_LOSS, "Nested Any occurrence requires descriptorLoader");
                    }
                    var resolved = step.getAnyBoundary().getResolved();
                    Descriptor desc = findMessageType(
                            descriptorLoader.apply(resolved.getArtifactSha256()),
                            resolved.getSchema().getTypeName());
                    current = parseDynamic(desc, nestedAny.getValue(), extensions);
                }
                case STEP_NOT_SET -> throw new GraphProviderException(
                        Status.Code.DATA_LOSS, "Empty occurrence step");
            }
        }
        return toAny((Message) current);
    }

    private static Message selectMapEntryValue(
            Message holder, FieldDescriptor mapField, RepositoryOccurrenceMapKey key) {
        Object expectedKey = switch (key.getValueCase()) {
            case STRING_VALUE -> key.getStringValue();
            case BOOL_VALUE -> key.getBoolValue();
            case SIGNED_VALUE -> key.getSignedValue();
            case UNSIGNED_VALUE -> key.getUnsignedValue();
            case VALUE_NOT_SET -> throw new GraphProviderException(
                    Status.Code.DATA_LOSS, "Unset map key value");
        };
        for (Object entryObj : (List<?>) holder.getField(mapField)) {
            Message entry = (Message) entryObj;
            FieldDescriptor kField = entry.getDescriptorForType().findFieldByNumber(1);
            FieldDescriptor vField = entry.getDescriptorForType().findFieldByNumber(2);
            Object actualKey = entry.getField(kField);
            if (keysEqual(expectedKey, actualKey)) {
                return (Message) entry.getField(vField);
            }
        }
        throw new GraphProviderException(Status.Code.DATA_LOSS, "Missing map entry for key " + expectedKey);
    }

    private static boolean keysEqual(Object expected, Object actual) {
        if (expected instanceof Number n1 && actual instanceof Number n2) {
            return n1.longValue() == n2.longValue();
        }
        return expected.equals(actual);
    }

    private static String fieldPrefixForSteps(
            Descriptor rootDesc, List<RepositorySchemaOccurrenceStep> steps) {
        StringBuilder sb = new StringBuilder();
        Descriptor cursor = rootDesc;
        for (RepositorySchemaOccurrenceStep step : steps) {
            if (step.hasFieldNumber() && cursor != null) {
                FieldDescriptor fd = cursor.findFieldByNumber(step.getFieldNumber());
                if (fd != null) {
                    if (fd.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                            && Any.getDescriptor().getFullName().equals(fd.getMessageType().getFullName())) {
                        if (!sb.isEmpty()) {
                            sb.append('.');
                        }
                        sb.append(fd.getName());
                        cursor = null;
                    } else {
                        if (!sb.isEmpty()) {
                            sb.append('.');
                        }
                        sb.append(fd.getName());
                        cursor = fd.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                                ? (fd.isMapField()
                                        ? fd.getMessageType().findFieldByNumber(2).getMessageType()
                                        : fd.getMessageType())
                                : null;
                    }
                }
            } else if (step.hasRepeatedIndex()) {
                sb.append('[').append(step.getRepeatedIndex()).append(']');
            } else if (step.hasMapKey() && step.getMapKey().hasStringValue()) {
                sb.append("[\"").append(step.getMapKey().getStringValue()).append("\"]");
            }
        }
        return sb.toString();
    }

    private static Resource buildConceptRoot(
            Model model,
            SourceRevision source,
            String rootIri,
            String mappingVersion,
            Map<String, String> relationPredicates,
            RevisionValidation validation) {
        Resource root = model.createResource(rootIri);
        root.addProperty(
                        ResourceFactory.createProperty(SnapshotProjector.NS + "document"),
                        model.createResource(SnapshotProjector.documentIri(source.getAddress())))
                .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "revision"), source.getRevision())
                .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "mappingVersion"), mappingVersion)
                .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "kind"), View.CONCEPTS.kind())
                .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "candidateSha256"), validation.getCandidateSha256())
                .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "validationStatus"), validation.getStatus().name());
        addBinaryLiteral(root, "sourceProto", source);
        for (ResolvedOccurrence occ : validation.getResolvedOccurrencesList()) {
            addBinaryLiteral(root, "resolvedOccurrenceProto", occ);
        }
        relationPredicates.forEach((rel, iri) -> root.addProperty(
                ResourceFactory.createProperty(SnapshotProjector.NS + "relationMapping"),
                model.createResource(SnapshotProjector.NS + "relation:" + base64Url(rel))
                        .addProperty(
                                ResourceFactory.createProperty(SnapshotProjector.NS + "predicate"),
                                model.createResource(iri))));
        return root;
    }

    private static void writePartConceptTriples(
            Model model,
            Resource root,
            SourceRevision source,
            PartManifestEntry entry,
            PartSchemaBinding binding,
            List<DocumentConcepts.Tag> tags) {
        Resource partNode = model.createResource(
                root.getURI() + ":part:" + entry.getSelector().getPartValue());
        root.addProperty(ResourceFactory.createProperty(SnapshotProjector.NS + "part"), partNode);
        addBinaryLiteral(partNode, "partSchemaProto", binding);
        partNode.addLiteral(
                ResourceFactory.createProperty(SnapshotProjector.NS + "partSha256"), entry.getSha256());
        for (DocumentConcepts.Tag tag : tags) {
            Resource concept = model.createResource(SnapshotProjector.NS + "concept:"
                    + base64Url(source.getAddress().getAccountId()) + ":"
                    + base64Url(tag.schemeId()) + ":" + base64Url(tag.conceptId()));
            concept.addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "schemeId"), tag.schemeId())
                    .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "conceptId"), tag.conceptId());
            root.addProperty(model.createProperty(DCTERMS_SUBJECT), concept);
            Resource occNode = model.createResource(
                    partNode.getURI() + ":tag:" + base64Url(tag.fieldPath()) + ":" + tag.ordinal());
            partNode.addProperty(ResourceFactory.createProperty(SnapshotProjector.NS + "occurrence"), occNode);
            occNode.addProperty(ResourceFactory.createProperty(SnapshotProjector.NS + "concept"), concept)
                    .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "fieldPath"), tag.fieldPath())
                    .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "ordinal"), tag.ordinal())
                    .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "repeated"), tag.repeated())
                    .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "schemeId"), tag.schemeId())
                    .addLiteral(ResourceFactory.createProperty(SnapshotProjector.NS + "conceptId"), tag.conceptId());
        }
    }

    private static Descriptor findMessageType(List<FileDescriptor> files, String fullName) {
        for (FileDescriptor fd : files) {
            for (Descriptor top : fd.getMessageTypes()) {
                Descriptor found = findNested(top, fullName);
                if (found != null) {
                    return found;
                }
            }
        }
        throw new GraphProviderException(
                Status.Code.DATA_LOSS, "Message type missing from retained descriptor set: " + fullName);
    }

    private static Descriptor findNested(Descriptor current, String fullName) {
        if (current.getFullName().equals(fullName)) {
            return current;
        }
        for (Descriptor nested : current.getNestedTypes()) {
            Descriptor found = findNested(nested, fullName);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static DynamicMessage parseDynamic(
            Descriptor descriptor, ByteString bytes, ExtensionRegistry extensions) {
        try {
            return DynamicMessage.parseFrom(descriptor, bytes, extensions);
        } catch (InvalidProtocolBufferException ex) {
            throw new GraphProviderException(
                    Status.Code.DATA_LOSS, "Failed decoding retained message " + descriptor.getFullName(), ex);
        }
    }

    private static Any toAny(Message msg) {
        if (msg instanceof Any a) {
            return a;
        }
        try {
            return Any.parseFrom(msg.toByteString());
        } catch (InvalidProtocolBufferException ex) {
            throw new GraphProviderException(Status.Code.DATA_LOSS, "Malformed google.protobuf.Any", ex);
        }
    }

    static String typeNameFromUrl(String typeUrl) {
        int slash = typeUrl.lastIndexOf('/');
        return slash >= 0 ? typeUrl.substring(slash + 1) : typeUrl;
    }

    private static void addBinaryLiteral(Resource resource, String propName, Message msg) {
        resource.addLiteral(
                ResourceFactory.createProperty(SnapshotProjector.NS + propName),
                Base64.getEncoder().encodeToString(MessageFingerprints.deterministicBytes(msg)));
    }

    private static String base64Url(String text) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }
}
