package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.repo.admission.DocumentCandidateAdmission;
import ai.protomolt.proto.repo.codec.DocumentPartCodec;
import ai.protomolt.proto.repo.codec.PartLayout;
import ai.protomolt.proto.repo.codec.PartLayouts;
import ai.protomolt.proto.repo.codec.PartObject;
import ai.protomolt.proto.repo.codec.SegmentationDigests;
import ai.protomolt.proto.repo.semantic.v1.EmbeddingSetKey;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.ChangeKind;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.OccurrenceLocator;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.StoragePlacement;
import ai.protomolt.proto.repo.v2.StoredPartEntry;
import ai.protomolt.proto.repo.v2.UnchangedPolicy;
import ai.protomolt.proto.repo.v2.ValidationMode;
import ai.protomolt.proto.repo.v2.WriteAction;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Validates command structure, part selectors, target addresses, deterministic part
 * splitting, and PUT/EMPTY/DELETE manifest transitions for document saves.
 */
final class SaveRequestParts {
    private static final String DOCUMENT_PART_PREFIX = "DOCUMENT_PART_";
    private static final String INTAKE_GRAPH_PREFIX = "intake:";

    private static final Map<DocumentPart, ai.protomolt.proto.repo.v1.DocumentPart> PARTS = Map.of(
            DocumentPart.DOCUMENT_PART_CORE, ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CORE,
            DocumentPart.DOCUMENT_PART_BLOBS, ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_BLOBS,
            DocumentPart.DOCUMENT_PART_PARSED, ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_PARSED);

    static final PartSelector CORE_SELECTOR = PartSelector.newBuilder()
            .setPart(DocumentPart.DOCUMENT_PART_CORE)
            .build();
    static final PartSelector BLOBS_SELECTOR = PartSelector.newBuilder()
            .setPart(DocumentPart.DOCUMENT_PART_BLOBS)
            .build();

    /** Codec order: CORE, BLOBS, CHUNKS by segmentation ID, PARSED, EMBEDDINGS by key, IDs in unsigned UTF-8 order. */
    static final Comparator<PartSelector> CODEC_ORDER = (left, right) -> {
        int order = Integer.compare(rank(left), rank(right));
        if (order != 0) {
            return order;
        }
        var leftKey = key(left);
        var rightKey = key(right);
        for (int i = 0; i < Math.min(leftKey.size(), rightKey.size()); i++) {
            int cmp = SegmentationDigests.compareUtf8(leftKey.get(i), rightKey.get(i));
            if (cmp != 0) {
                return cmp;
            }
        }
        return Integer.compare(leftKey.size(), rightKey.size());
    };

    private SaveRequestParts() {}

    /** Split fragments together with extracted raw blob bytes and stripped stored BLOBS fragment. */
    record SplitPayload(
            Map<PartSelector, ByteString> fragments,
            Map<PartSelector, ByteString> storedFragments,
            BlobBag storedBlobBag,
            List<RawBlobs.Raw> rawBlobs) {}

    /**
     * Rejects unknown protobuf fields anywhere on a command envelope while leaving
     * {@code SaveDocumentRequest.document} content to schema admission.
     */
    static void requireNoUnknownCommandFields(Message root) {
        var pending = new ArrayDeque<Message>();
        pending.add(root);
        while (!pending.isEmpty()) {
            var message = pending.removeFirst();
            if (!message.getUnknownFields().asMap().isEmpty()) {
                throw SaveOutcomes.malformedException(
                        "Unsupported field in the command: " + message.getDescriptorForType().getName());
            }
            for (var entry : message.getAllFields().entrySet()) {
                var field = entry.getKey();
                if (message instanceof SaveDocumentRequest
                        && field.getNumber() == SaveDocumentRequest.DOCUMENT_FIELD_NUMBER) {
                    continue;
                }
                if (field.getJavaType() != Descriptors.FieldDescriptor.JavaType.MESSAGE) {
                    continue;
                }
                if (field.isRepeated()) {
                    for (var child : (List<?>) entry.getValue()) {
                        pending.add((Message) child);
                    }
                } else {
                    pending.add((Message) entry.getValue());
                }
            }
        }
    }

    /** Validates write, source, lineage, attestation, and placement selectors in request order. */
    static Map<PartSelector, WriteAction> selectors(SaveDocumentRequest request) {
        var writes = new LinkedHashMap<PartSelector, WriteAction>();
        for (var write : request.getWritesList()) {
            var selector = supported(write.getSelector());
            if (writes.put(selector, write.getAction()) != null) {
                throw SaveOutcomes.malformedException("Duplicate write selector " + describe(selector));
            }
        }
        var sourced = new HashSet<PartSelector>();
        for (var source : request.getSourcesList()) {
            var selector = supported(source.getSelector());
            if (writes.containsKey(selector) || !sourced.add(selector)) {
                throw SaveOutcomes.malformedException("Selector " + describe(selector) + " is named twice");
            }
            DocumentReads.requireAddress(source.getFromAddress());
            if (!source.getFromAddress().getDocId().equals(targetDocId(request))) {
                throw SaveOutcomes.malformedException("A source part must come from a document with the same doc_id");
            }
        }
        for (var lineage : request.getDerivedFromList()) {
            DocumentReads.requireAddress(lineage.getAddress());
        }
        validateAttestationsAndPlacement(request, writes, sourced);
        return writes;
    }

    private static void validateAttestationsAndPlacement(
            SaveDocumentRequest request,
            Map<PartSelector, WriteAction> writes,
            HashSet<PartSelector> sourced) {
        if (!request.getOpaqueAttestationsList().isEmpty()
                && request.getValidationMode() != ValidationMode.VALIDATION_MODE_OPAQUE_ALLOWED) {
            throw SaveOutcomes.malformedException("Opaque attestations require VALIDATION_MODE_OPAQUE_ALLOWED");
        }
        var attestedLocators = new HashSet<OccurrenceLocator>();
        for (var attestation : request.getOpaqueAttestationsList()) {
            attestedSupported(attestation.getOccurrence().getPart());
            if (attestation.hasCarriedFrom()) {
                attestedSupported(attestation.getCarriedFrom().getOccurrence().getPart());
            }
            if (!attestedLocators.add(attestation.getOccurrence())) {
                throw SaveOutcomes.malformedException("Duplicate opaque attestation occurrence");
            }
        }
        if (request.getStoragePlacement() == StoragePlacement.STORAGE_PLACEMENT_SELECTED_DRIVE) {
            if (request.getDrive().isBlank() || request.getUnchanged() != UnchangedPolicy.UNCHANGED_POLICY_UNSPECIFIED) {
                throw SaveOutcomes.malformedException(
                        "Selected-drive placement requires an explicit drive and a new accession");
            }
            if (writes.isEmpty() && sourced.isEmpty() && !request.getExpected().hasRevision()) {
                throw SaveOutcomes.malformedException("Placement-only saves require an existing expected revision");
            }
        } else if (writes.isEmpty() && sourced.isEmpty()) {
            throw SaveOutcomes.malformedException("A save writes or sources at least one part");
        }
    }

    private static String targetDocId(SaveDocumentRequest request) {
        return request.getTarget().hasAddress()
                ? request.getTarget().getAddress().getDocId()
                : request.getDocument().getDocId();
    }

    /** Verifies the selector names a part, segmentation, or embedding set. */
    static PartSelector supported(PartSelector selector) {
        return switch (selector.getSelectorCase()) {
            case PART, SEGMENTATION_ID, EMBEDDING_SET -> selector;
            default -> throw SaveOutcomes.malformedException(
                    "A selector names a part, a segmentation or an embedding set");
        };
    }

    /** Opaque attestations name occurrences in CORE, BLOBS, or PARSED parts only. */
    static void attestedSupported(PartSelector selector) {
        if (selector.getSelectorCase() != PartSelector.SelectorCase.PART || !PARTS.containsKey(selector.getPart())) {
            throw SaveOutcomes.malformedException("An opaque attestation names a CORE, BLOBS or PARSED part");
        }
    }

    /** Checks structure bounds and normalizes {@code doc_id} from an explicit target address. */
    static Document normalizedDocument(SaveDocumentRequest request) {
        var document = request.getDocument();
        if (document.getSearchMetadata().getSemanticResultsCount() > 0) {
            throw SaveOutcomes.malformedException(
                    "Legacy semantic results are not supported by this server; write segmentations and embedding sets");
        }
        try {
            DocumentCandidateAdmission.requireStructure(document);
        } catch (DocumentCandidateAdmission.ContentRefused refused) {
            throw SaveOutcomes.malformedException(refused.getMessage());
        }
        if (request.getTarget().hasAddress()) {
            var docId = request.getTarget().getAddress().getDocId();
            if (!document.getDocId().isEmpty() && !document.getDocId().equals(docId)) {
                throw SaveOutcomes.malformedException("Document doc_id differs from the target address");
            }
            document = document.toBuilder().setDocId(docId).build();
        }
        return document;
    }

    /** Resolves an explicit target address or derives the intake call number from ownership. */
    static NodeAddress resolveAddress(SaveDocumentRequest request, Document document) {
        if (request.getTarget().hasAddress()) {
            DocumentReads.requireAddress(request.getTarget().getAddress());
            ExternalRecordAuthority.requireMutation(request.getTarget().getAddress());
            return request.getTarget().getAddress();
        }
        if (!document.hasOwnership() || document.getOwnership().getAccountId().isBlank()) {
            throw SaveOutcomes.malformedException(
                    "An intake datasource target needs document ownership with an account");
        }
        var account = document.getOwnership().getAccountId();
        var datasource = request.getTarget().getUseDatasourceId();
        if (!document.getOwnership().getDatasourceId().equals(datasource)) {
            throw SaveOutcomes.malformedException("The target datasource differs from the document's ownership");
        }
        return intakeAddress(account, datasource, document.getDocId());
    }

    /** Returns the canonical node address an intake datasource target resolves to. */
    static NodeAddress intakeAddress(String account, String datasource, String docId) {
        var address = NodeAddress.newBuilder()
                .setDocId(docId)
                .setGraphAddressId(datasource)
                .setAccountId(account)
                .setGraphId(INTAKE_GRAPH_PREFIX + account)
                .build();
        DocumentReads.requireAddress(address);
        return address;
    }

    /** Splits a unary save document and extracts inline raw blobs from any BLOBS fragment. */
    static SplitPayload splitUnary(
            Document document,
            Descriptors.Descriptor documentType,
            Map<PartSelector, WriteAction> writes) {
        var fragments = splitParts(document, documentType, writes, null);
        var storedFragments = new LinkedHashMap<>(fragments);
        BlobBag storedBlobBag = null;
        List<RawBlobs.Raw> rawBlobs = List.of();
        if (fragments.containsKey(BLOBS_SELECTOR)) {
            var extracted = RawBlobs.extract(fragments.get(BLOBS_SELECTOR));
            storedFragments.put(BLOBS_SELECTOR, extracted.stored());
            storedBlobBag = extracted.bag();
            rawBlobs = extracted.blobs();
        }
        return new SplitPayload(fragments, storedFragments, storedBlobBag, rawBlobs);
    }

    /**
     * Splits the request document using the registered {@code Document} descriptor and
     * refuses content for any part not listed as PUT (or provided via a streamed part).
     */
    static Map<PartSelector, ByteString> splitParts(
            Document request,
            Descriptors.Descriptor documentType,
            Map<PartSelector, WriteAction> writes,
            PartSelector streamedPart) {
        final Message document = decodeForSplit(request, documentType);
        final PartLayout layout;
        try {
            layout = PartLayouts.document(documentType);
        } catch (IllegalArgumentException host) {
            throw new AccessionException(
                    Status.Code.INTERNAL,
                    "The registered Document lacks a part field: " + host.getMessage(),
                    null,
                    host);
        }
        var fragments = new LinkedHashMap<PartSelector, ByteString>();
        final List<PartObject> splits;
        try {
            splits = DocumentPartCodec.splitDeterministic(document, layout);
        } catch (IllegalArgumentException duplicate) {
            throw SaveOutcomes.malformedException(duplicate.getMessage());
        }
        for (var part : splits) {
            var selector = selector(part);
            var bytes = ByteString.copyFrom(part.bytes());
            if (selector.equals(streamedPart)) {
                if (selector.equals(CORE_SELECTOR) && !coreHasContent(bytes, documentType, layout)) {
                    continue;
                }
                throw SaveOutcomes.malformedException(
                        "Streamed part " + describe(selector) + " must not also carry inline content in document");
            }
            boolean put = writes.get(selector) == WriteAction.WRITE_ACTION_PUT;
            if (!put && !(selector.equals(CORE_SELECTOR) && !coreHasContent(bytes, documentType, layout))) {
                throw SaveOutcomes.malformedException(
                        "Content for " + describe(selector) + " is present but the part is not written");
            }
            if (put) {
                fragments.put(selector, bytes);
            }
        }
        for (var write : writes.entrySet()) {
            if (write.getValue() == WriteAction.WRITE_ACTION_PUT
                    && !write.getKey().equals(streamedPart)
                    && !fragments.containsKey(write.getKey())) {
                throw SaveOutcomes.malformedException(
                        "PUT " + describe(write.getKey()) + " has no content; write EMPTY instead");
            }
        }
        return fragments;
    }

    private static Message decodeForSplit(Document request, Descriptors.Descriptor documentType) {
        if (documentType == Document.getDescriptor()) {
            return request;
        }
        try {
            return DynamicMessage.parseFrom(documentType, request.toByteString());
        } catch (InvalidProtocolBufferException impossible) {
            throw new IllegalStateException("A parsed request document failed to parse again", impossible);
        }
    }

    /**
     * Applies PUT, EMPTY, and DELETE part write actions onto the candidate part table
     * and enforces that the resulting revision retains a PRESENT CORE part.
     */
    static void applyWriteActions(
            SaveDocumentRequest request,
            long revision,
            Map<PartSelector, ByteString> storedFragments,
            SaveAuthorityGate.ComposedCandidate composed) {
        for (var write : request.getWritesList()) {
            var selector = write.getSelector();
            var previous = composed.parts().get(selector);
            composed.carried().remove(selector);
            var entry = PartManifestEntry.newBuilder()
                    .setSelector(selector)
                    .setWrittenInRevision(revision)
                    .setOwner(request.getOwner());
            switch (write.getAction()) {
                case WRITE_ACTION_PUT -> {
                    var bytes = storedFragments.get(selector);
                    entry.setState(PartState.PART_STATE_PRESENT)
                            .setSizeBytes(bytes.size())
                            .setSha256(SaveOutcomes.sha256(bytes));
                    boolean wasPresent =
                            previous != null && previous.getEntry().getState() == PartState.PART_STATE_PRESENT;
                    composed.kinds().put(
                            selector,
                            wasPresent ? ChangeKind.CHANGE_KIND_REPLACED : ChangeKind.CHANGE_KIND_ADDED);
                }
                case WRITE_ACTION_EMPTY -> {
                    entry.setState(PartState.PART_STATE_EMPTY);
                    composed.kinds().put(selector, ChangeKind.CHANGE_KIND_EMPTIED);
                }
                case WRITE_ACTION_DELETE -> {
                    entry.setState(PartState.PART_STATE_DELETED).setDeletedReason(write.getDeletedReason());
                    composed.kinds().put(selector, ChangeKind.CHANGE_KIND_DELETED);
                }
                default -> throw SaveOutcomes.malformedException("Unsupported write action");
            }
            composed.parts().put(selector, StoredPartEntry.newBuilder().setEntry(entry).build());
        }
        if (!composed.parts().containsKey(CORE_SELECTOR)
                || composed.parts().get(CORE_SELECTOR).getEntry().getState() != PartState.PART_STATE_PRESENT) {
            throw SaveOutcomes.malformedException("A document revision needs a PRESENT CORE part");
        }
    }

    /**
     * Checks whether a split CORE fragment carries content beyond {@code doc_id} and
     * emptied parent containers of keyed or chunked parts.
     */
    private static boolean coreHasContent(
            ByteString core,
            Descriptors.Descriptor documentType,
            PartLayout layout) {
        var fragment = parseCore(core, documentType);
        if (!fragment.getUnknownFields().asMap().isEmpty()) {
            return true;
        }
        var parents = layout.nestedParents();
        for (var entry : fragment.getAllFields().entrySet()) {
            var field = entry.getKey();
            if (field.equals(layout.identityField())) {
                continue;
            }
            if (parents.contains(field)
                    && entry.getValue() instanceof Message parent
                    && parent.getAllFields().isEmpty()
                    && parent.getUnknownFields().asMap().isEmpty()) {
                continue;
            }
            return true;
        }
        return false;
    }

    private static PartSelector selector(PartObject part) {
        return switch (part.part()) {
            case DOCUMENT_PART_CORE -> CORE_SELECTOR;
            case DOCUMENT_PART_BLOBS -> BLOBS_SELECTOR;
            case DOCUMENT_PART_PARSED -> PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_PARSED).build();
            case DOCUMENT_PART_CHUNKS -> {
                if (part.keyValues().size() != 1) {
                    throw SaveOutcomes.malformedException("Legacy semantic results are not supported by this server");
                }
                yield PartSelector.newBuilder().setSegmentationId(part.keyValues().getFirst()).build();
            }
            case DOCUMENT_PART_EMBEDDINGS -> PartSelector.newBuilder()
                    .setEmbeddingSet(EmbeddingSetKey.newBuilder()
                            .setSegmentationId(part.keyValues().get(0))
                            .setEmbeddingSetId(part.keyValues().get(1)))
                    .build();
            default -> throw SaveOutcomes.malformedException("Unsupported document part " + part.part());
        };
    }

    /** Decodes admitted CORE bytes using the host's registered Document descriptor. */
    static Message parseCore(ByteString core, Descriptors.Descriptor documentType) {
        try {
            return documentType == Document.getDescriptor()
                    ? Document.parseFrom(core)
                    : DynamicMessage.parseFrom(documentType, core);
        } catch (InvalidProtocolBufferException impossible) {
            throw new IllegalStateException("An admitted CORE fragment failed to parse", impossible);
        }
    }

    static ai.protomolt.proto.repo.v1.DocumentPart v1(DocumentPart part) {
        var mapped = PARTS.get(part);
        if (mapped == null) {
            throw new AccessionException(Status.Code.DATA_LOSS, "Stored part " + part + " is not supported", null);
        }
        return mapped;
    }

    static DocumentPart v2(ai.protomolt.proto.repo.v1.DocumentPart part) {
        return PARTS.entrySet().stream()
                .filter(entry -> entry.getValue() == part)
                .map(Map.Entry::getKey)
                .findFirst()
                .orElse(DocumentPart.DOCUMENT_PART_CORE);
    }

    /** Builds the admission fragment descriptor and bytes for a stored or written part. */
    static DocumentCandidateAdmission.Fragment fragment(PartSelector selector, ByteString bytes) {
        return switch (selector.getSelectorCase()) {
            case PART -> new DocumentCandidateAdmission.Fragment(v1(selector.getPart()), bytes);
            case SEGMENTATION_ID -> new DocumentCandidateAdmission.Fragment(
                    ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CHUNKS,
                    List.of(selector.getSegmentationId()),
                    bytes);
            case EMBEDDING_SET -> new DocumentCandidateAdmission.Fragment(
                    ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_EMBEDDINGS,
                    List.of(
                            selector.getEmbeddingSet().getSegmentationId(),
                            selector.getEmbeddingSet().getEmbeddingSetId()),
                    bytes);
            default -> throw new AccessionException(Status.Code.DATA_LOSS, "Stored part has no selector", null);
        };
    }

    private static int rank(PartSelector selector) {
        return switch (selector.getSelectorCase()) {
            case SEGMENTATION_ID -> DocumentPart.DOCUMENT_PART_CHUNKS_VALUE;
            case EMBEDDING_SET -> DocumentPart.DOCUMENT_PART_EMBEDDINGS_VALUE;
            default -> selector.getPartValue();
        };
    }

    private static List<String> key(PartSelector selector) {
        return switch (selector.getSelectorCase()) {
            case SEGMENTATION_ID -> List.of(selector.getSegmentationId());
            case EMBEDDING_SET -> List.of(
                    selector.getEmbeddingSet().getSegmentationId(),
                    selector.getEmbeddingSet().getEmbeddingSetId());
            default -> List.of();
        };
    }

    /** Formats a part selector for user-facing diagnostic messages. */
    static String describe(PartSelector selector) {
        return switch (selector.getSelectorCase()) {
            case SEGMENTATION_ID -> "CHUNKS " + selector.getSegmentationId();
            case EMBEDDING_SET -> "EMBEDDINGS " + selector.getEmbeddingSet().getSegmentationId() + "/"
                    + selector.getEmbeddingSet().getEmbeddingSetId();
            default -> selector.getPart().name().replace(DOCUMENT_PART_PREFIX, "");
        };
    }
}
