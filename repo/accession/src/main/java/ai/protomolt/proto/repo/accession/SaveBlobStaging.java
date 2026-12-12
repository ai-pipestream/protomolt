package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.repo.admission.DocumentSemanticAdmission;
import ai.protomolt.proto.repo.codec.DocumentPartCodec;
import ai.protomolt.proto.repo.codec.PartObject;
import ai.protomolt.proto.repo.semantic.v1.EmbeddingSet;
import ai.protomolt.proto.repo.semantic.v1.EmbeddingSetKey;
import ai.protomolt.proto.repo.semantic.v1.Segmentation;
import ai.protomolt.proto.repo.stack.Stack;
import ai.protomolt.proto.repo.stack.StackDataLoss;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v2.*;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Evaluates composed semantic segmentations and embedding sets, finalizes CHUNKS digests,
 * resolves carried raw blob bindings, checks drive durability, stages part and blob objects
 * to stacks with base-revision deduplication, and cleans up unreferenced upload objects.
 */
final class SaveBlobStaging {
    private static final System.Logger LOG = System.getLogger(DocumentSaves.class.getName());
    private static final String RULE_TEMPORARY_REFERENCE = "storage-temporary-reference";

    private final DocumentSaves.Drives drives;

    /**
     * Creates a blob, segmentation, and stack staging collaborator backed by the host drives.
     *
     * @param drives the host drive table and durability classifier
     */
    SaveBlobStaging(DocumentSaves.Drives drives) {
        this.drives = Objects.requireNonNull(drives, "drives");
    }

    /** Composed part state required to verify semantic segmentations and embedding sets. */
    record SemanticInput(
            Descriptors.Descriptor documentType,
            Map<PartSelector, StoredPartEntry> parts,
            Map<PartSelector, WriteAction> writes,
            Map<PartSelector, ByteString> storedFragments,
            Map<PartSelector, ByteString> sourcedBytes) {}

    /** Fragment and raw-blob buffers carried into candidate durability checks and staging. */
    record BlobInputs(
            Map<PartSelector, ByteString> storedFragments,
            BlobBag storedBlobBag,
            List<RawBlobs.Raw> rawBlobs,
            List<BlobObjectRef> preUploadedBlobs,
            List<BlobObjectRef> carriedBlobs) {}

    /** Additional references and buffers required when staging candidate objects to a stack. */
    record StagingExtras(BlobInputs blobs, List<StackRef> opaqueSourceRefs) {}

    /** Resolved target stack or a recorded durability/promotion rejection. */
    record DurabilityCheck(Stack resolvedStack, Predicate<String> temporary, SaveOutcomes.Rejection rejection) {}

    /** Newly uploaded stack references and purge-fenced carried stack references. */
    record StagedObjects(List<StackRef> newObjects, List<StackRef> carriedObjects) {}

    private record ContentIdentity(String sha256, long length) {}

    private record PresentSemantic(
            Map<PartSelector, StoredPartEntry> present,
            Map<String, Segmentation> segmentations,
            Map<String, Boolean> verify,
            Map<String, String> carriedDigests,
            Map<EmbeddingSetKey, EmbeddingSet> embeddingSets) {}

    /**
     * Composes semantic parts, reads carried parts only where rules require their text or
     * segment IDs, runs {@link DocumentSemanticAdmission}, and finalizes CHUNKS digests.
     */
    Optional<SaveOutcomes.Rejection> validateSemantic(SemanticInput input) {
        var present = new LinkedHashMap<PartSelector, StoredPartEntry>();
        for (var entry : input.parts().entrySet()) {
            if (!entry.getKey().hasPart() && entry.getValue().getEntry().getState() == PartState.PART_STATE_PRESENT) {
                present.put(entry.getKey(), entry.getValue());
            }
        }
        if (present.isEmpty()) {
            return Optional.empty();
        }
        var carriedBindings = new LinkedHashMap<EmbeddingSetKey, String>();
        var collected = collectSemanticInputs(input, present, carriedBindings);
        var view = buildSemanticView(input, collected.segmentations(), collected.verify());
        var candidate = new DocumentSemanticAdmission.Candidate(
                collected.segmentations().values().stream()
                        .map(seg -> new DocumentSemanticAdmission.PresentSegmentation(
                                seg, collected.verify().get(seg.getSegmentationId())))
                        .toList(),
                collected.carriedDigests(),
                List.copyOf(collected.embeddingSets().values()),
                carriedBindings,
                view);
        return switch (DocumentSemanticAdmission.check(candidate)) {
            case DocumentSemanticAdmission.Rejected rejected -> Optional.of(mapSemanticRejection(rejected));
            case DocumentSemanticAdmission.Accepted accepted -> {
                finalizeSemanticEntries(input, collected, accepted);
                yield Optional.empty();
            }
        };
    }

    private PresentSemantic collectSemanticInputs(
            SemanticInput input,
            Map<PartSelector, StoredPartEntry> present,
            Map<EmbeddingSetKey, String> carriedBindings) {
        var changedParts = new HashSet<ai.protomolt.proto.repo.v1.DocumentPart>();
        for (var selector : input.writes().keySet()) {
            if (selector.hasPart()) {
                changedParts.add(SaveRequestParts.v1(selector.getPart()));
            }
        }
        for (var selector : input.sourcedBytes().keySet()) {
            if (selector.hasPart()) {
                changedParts.add(SaveRequestParts.v1(selector.getPart()));
            }
        }
        var segmentations = new LinkedHashMap<String, Segmentation>();
        var verify = new HashMap<String, Boolean>();
        var carriedDigests = new LinkedHashMap<String, String>();
        var embeddingSets = new LinkedHashMap<EmbeddingSetKey, EmbeddingSet>();
        var carriedChunks = new LinkedHashMap<String, StoredPartEntry>();
        for (var entry : present.entrySet()) {
            var selector = entry.getKey();
            var bytes = input.storedFragments().containsKey(selector)
                    ? input.storedFragments().get(selector) : input.sourcedBytes().get(selector);
            if (selector.hasSegmentationId()) {
                if (bytes != null) {
                    segmentations.put(selector.getSegmentationId(), segmentation(bytes));
                    verify.put(selector.getSegmentationId(), true);
                } else {
                    carriedChunks.put(selector.getSegmentationId(), entry.getValue());
                }
            } else if (bytes != null) {
                embeddingSets.put(selector.getEmbeddingSet(), embeddingSet(bytes));
            } else {
                carriedBindings.put(selector.getEmbeddingSet(), storedDigest(entry.getValue()));
            }
        }
        for (var chunk : carriedChunks.entrySet()) {
            var id = chunk.getKey();
            boolean bound = embeddingSets.keySet().stream().anyMatch(key -> key.getSegmentationId().equals(id));
            if (!bound && changedParts.isEmpty()) {
                carriedDigests.put(id, storedDigest(chunk.getValue()));
                continue;
            }
            var segmentation = segmentation(readVerified(chunk.getValue().getRef()));
            if (!segmentation.getSegmentationId().equals(id)) {
                throw new AccessionException(Status.Code.DATA_LOSS, "Stored CHUNKS object carries another segmentation", null);
            }
            var source = segmentation.getSource();
            segmentations.put(id, segmentation);
            verify.put(id, source.hasFieldPath()
                    && changedParts.contains(DocumentSemanticAdmission.sourcePart(source.getFieldPath())));
        }
        return new PresentSemantic(present, segmentations, verify, carriedDigests, embeddingSets);
    }

    private DynamicMessage.Builder buildSemanticView(
            SemanticInput input, Map<String, Segmentation> segmentations, Map<String, Boolean> verify) {
        var view = DynamicMessage.newBuilder(input.documentType());
        var neededParts = new HashSet<ai.protomolt.proto.repo.v1.DocumentPart>();
        for (var segmentation : segmentations.values()) {
            if (verify.get(segmentation.getSegmentationId()) && segmentation.getSource().hasFieldPath()) {
                neededParts.add(DocumentSemanticAdmission.sourcePart(segmentation.getSource().getFieldPath()));
            }
        }
        for (var part : neededParts) {
            if (part == ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CHUNKS
                    || part == ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_EMBEDDINGS) {
                continue;
            }
            var selector = PartSelector.newBuilder().setPart(SaveRequestParts.v2(part)).build();
            var bytes = input.storedFragments().containsKey(selector)
                    ? input.storedFragments().get(selector) : input.sourcedBytes().get(selector);
            var entry = input.parts().get(selector);
            if (bytes == null && entry != null && entry.getEntry().getState() == PartState.PART_STATE_PRESENT && entry.hasRef()) {
                bytes = readVerified(entry.getRef());
            }
            if (bytes == null) {
                continue;
            }
            try {
                view.mergeFrom(bytes);
            } catch (InvalidProtocolBufferException corrupt) {
                throw new AccessionException(Status.Code.DATA_LOSS, "Stored " + part + " part does not decode", null, corrupt);
            }
        }
        return view;
    }

    private static SaveOutcomes.Rejection mapSemanticRejection(DocumentSemanticAdmission.Rejected rejected) {
        var violations = rejected.violations().stream().map(v -> FieldViolation.newBuilder()
                .setPart(v.embeddingSetId().isEmpty()
                        ? PartSelector.newBuilder().setSegmentationId(v.segmentationId()).build()
                        : PartSelector.newBuilder().setEmbeddingSet(EmbeddingSetKey.newBuilder()
                                .setSegmentationId(v.segmentationId()).setEmbeddingSetId(v.embeddingSetId())).build())
                .setFieldPath(v.fieldPath()).setRuleId(v.ruleId()).setMessage(v.message()).build()).toList();
        var reason = rejected.kind() == DocumentSemanticAdmission.Kind.SEGMENTATION_MISMATCH
                ? RejectionReason.REJECTION_REASON_SEGMENTATION_MISMATCH : RejectionReason.REJECTION_REASON_VALIDATION_FAILED;
        var message = rejected.kind() == DocumentSemanticAdmission.Kind.SEGMENTATION_MISMATCH
                ? "An embedding set does not bind to its segmentation in the composed document"
                : "A segmentation failed validation against the composed document";
        return new SaveOutcomes.Rejection(reason, message, violations);
    }

    private static void finalizeSemanticEntries(
            SemanticInput input, PresentSemantic collected, DocumentSemanticAdmission.Accepted accepted) {
        var prototype = DynamicMessage.getDefaultInstance(input.documentType());
        for (var entry : collected.present().entrySet()) {
            var selector = entry.getKey();
            var stored = entry.getValue();
            if (selector.hasSegmentationId()) {
                var id = selector.getSegmentationId();
                var digest = accepted.digests().get(id);
                if (input.storedFragments().containsKey(selector)) {
                    var bytes = withSegmentation(input.storedFragments().get(selector),
                            accepted.finalized().get(id), selector, prototype);
                    input.storedFragments().put(selector, bytes);
                    var builder = stored.toBuilder();
                    builder.getEntryBuilder().setSizeBytes(bytes.size())
                            .setSha256(SaveOutcomes.sha256(bytes)).setSegmentationDigest(digest);
                    input.parts().put(selector, builder.build());
                } else if (!stored.getEntry().getSegmentationDigest().equals(digest)) {
                    throw new AccessionException(Status.Code.DATA_LOSS,
                            "Stored segmentation " + id + " digest differs from its content", null);
                }
            } else if (input.storedFragments().containsKey(selector) || input.sourcedBytes().containsKey(selector)) {
                var builder = stored.toBuilder();
                builder.getEntryBuilder().setSegmentationDigest(
                        collected.embeddingSets().get(selector.getEmbeddingSet()).getSegmentationDigest());
                input.parts().put(selector, builder.build());
            }
        }
    }

    private static Segmentation segmentation(ByteString fragment) {
        try {
            var document = Document.parseFrom(fragment);
            if (document.getSearchMetadata().getSegmentationsCount() != 1) {
                throw new AccessionException(Status.Code.DATA_LOSS,
                        "CHUNKS object does not hold exactly one segmentation", null);
            }
            return document.getSearchMetadata().getSegmentations(0);
        } catch (InvalidProtocolBufferException corrupt) {
            throw new AccessionException(Status.Code.DATA_LOSS, "CHUNKS object does not decode", null, corrupt);
        }
    }

    private static EmbeddingSet embeddingSet(ByteString fragment) {
        try {
            var document = Document.parseFrom(fragment);
            if (document.getSearchMetadata().getEmbeddingSetsCount() != 1) {
                throw new AccessionException(Status.Code.DATA_LOSS,
                        "EMBEDDINGS object does not hold exactly one embedding set", null);
            }
            return document.getSearchMetadata().getEmbeddingSets(0);
        } catch (InvalidProtocolBufferException corrupt) {
            throw new AccessionException(Status.Code.DATA_LOSS, "EMBEDDINGS object does not decode", null, corrupt);
        }
    }

    private static String storedDigest(StoredPartEntry entry) {
        var digest = entry.getEntry().getSegmentationDigest();
        if (digest.isEmpty()) {
            throw new AccessionException(Status.Code.DATA_LOSS,
                    "Stored " + SaveRequestParts.describe(entry.getEntry().getSelector())
                            + " entry records no segmentation digest", null);
        }
        return digest;
    }

    private static ByteString withSegmentation(
            ByteString fragment, Segmentation finalized, PartSelector selector, Message prototype) {
        try {
            var document = Document.parseFrom(fragment).toBuilder();
            document.getSearchMetadataBuilder().setSegmentations(0, finalized);
            var part = PartObject.keyed(ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CHUNKS,
                    List.of(selector.getSegmentationId()), document.build().toByteArray(), "");
            return ByteString.copyFrom(DocumentPartCodec.deterministic(part, prototype).bytes());
        } catch (InvalidProtocolBufferException impossible) {
            throw new IllegalStateException("A written CHUNKS fragment failed to parse again", impossible);
        }
    }

    /**
     * Resolves expected-revision bindings for BLOBS PUT entries that carry neither inline
     * bytes nor a streamed upload, verifying any declared size and SHA-256 facts.
     */
    static List<BlobObjectRef> carriedBlobs(
            BlobBag storedBlobBag,
            List<RawBlobs.Raw> rawBlobs,
            List<BlobObjectRef> preUploadedBlobs,
            Optional<StoredManifest> base) {
        if (storedBlobBag == null) {
            return List.of();
        }
        var bound = new HashSet<String>();
        rawBlobs.forEach(raw -> bound.add(raw.blobId()));
        preUploadedBlobs.forEach(ref -> bound.add(ref.getBlobId()));
        var unbound = RawBlobs.unbound(storedBlobBag, bound);
        if (unbound.isEmpty()) {
            return List.of();
        }
        var previous = new HashMap<String, BlobObjectRef>();
        base.ifPresent(stored -> stored.getPartsList().stream()
                .filter(part -> part.getEntry().getSelector().equals(SaveRequestParts.BLOBS_SELECTOR))
                .forEach(part -> part.getBlobRefsList().forEach(ref -> previous.put(ref.getBlobId(), ref))));
        var carried = new ArrayList<BlobObjectRef>(unbound.size());
        for (var blob : unbound) {
            var ref = previous.get(blob.getBlobId());
            if (ref == null) {
                throw SaveOutcomes.malformedException("Blob " + blob.getBlobId()
                        + " has no inline data and names no raw blob of the expected revision;"
                        + " a raw file is sent inline, uploaded, or carried forward by its blob_id");
            }
            RawBlobs.requireDeclaredFacts(blob, ref.getRef().getLength(), ref.getRef()::getSha256);
            carried.add(ref);
        }
        return carried;
    }

    /**
     * Checks whether every write in the save is a PUT whose fragment and raw-blob content
     * identities match the expected revision, with no sources, lineage, or attestations.
     */
    static boolean unchanged(SaveDocumentRequest request, Optional<StoredManifest> base, BlobInputs blobs) {
        if (base.isEmpty() || base.get().getTombstone() || request.getSourcesCount() > 0
                || request.getDerivedFromCount() > 0 || request.getOpaqueAttestationsCount() > 0) {
            return false;
        }
        var stored = new HashMap<PartSelector, StoredPartEntry>();
        base.get().getPartsList().forEach(part -> stored.put(part.getEntry().getSelector(), part));
        for (var write : request.getWritesList()) {
            if (write.getAction() != WriteAction.WRITE_ACTION_PUT) {
                return false;
            }
            var previous = stored.get(write.getSelector());
            var bytes = blobs.storedFragments().get(write.getSelector());
            if (previous == null || previous.getEntry().getState() != PartState.PART_STATE_PRESENT
                    || previous.getEntry().getSizeBytes() != bytes.size()
                    || !previous.getEntry().getSha256().equals(SaveOutcomes.sha256(bytes))) {
                return false;
            }
            if (write.getSelector().equals(SaveRequestParts.BLOBS_SELECTOR) && !sameBlobIdentities(previous, blobs)) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameBlobIdentities(StoredPartEntry previous, BlobInputs blobs) {
        var bound = new HashMap<String, ContentIdentity>();
        previous.getBlobRefsList().forEach(ref -> bound.put(
                ref.getBlobId(), new ContentIdentity(ref.getRef().getSha256(), ref.getRef().getLength())));
        var next = new HashMap<String, ContentIdentity>();
        blobs.rawBlobs().forEach(raw -> next.put(
                raw.blobId(), new ContentIdentity(SaveOutcomes.sha256(raw.data()), raw.data().size())));
        for (var ref : blobs.preUploadedBlobs()) {
            next.put(ref.getBlobId(), new ContentIdentity(ref.getRef().getSha256(), ref.getRef().getLength()));
        }
        for (var ref : blobs.carriedBlobs()) {
            next.put(ref.getBlobId(), new ContentIdentity(ref.getRef().getSha256(), ref.getRef().getLength()));
        }
        return bound.equals(next);
    }

    /** Checks selected-drive promotion durability before unchanged detection. */
    DurabilityCheck checkPromotionTarget(
            SaveDocumentRequest request, String account, List<BlobObjectRef> preUploadedBlobs) {
        var classifications = new HashMap<String, Boolean>();
        Predicate<String> temporary = stackId -> classifyForSave(classifications, stackId, preUploadedBlobs);
        boolean promotion = request.getStoragePlacement() == StoragePlacement.STORAGE_PLACEMENT_SELECTED_DRIVE;
        Stack resolvedStack = promotion ? drives.resolve(account, request.getDrive()) : null;
        if (promotion && temporary.test(resolvedStack.stackId())) {
            var rejection = SaveOutcomes.Rejection.of(
                    RejectionReason.REJECTION_REASON_VALIDATION_FAILED,
                    "Selected-drive placement cannot target temporary drive '" + request.getDrive()
                            + "'; its objects expire, so a durable destination is required");
            return new DurabilityCheck(resolvedStack, temporary, rejection);
        }
        return new DurabilityCheck(resolvedStack, temporary, null);
    }

    /** Refuses ordinary durable saves that inherit references residing on temporary stacks. */
    DurabilityCheck checkInheritedDurability(
            SaveDocumentRequest request,
            String account,
            DurabilityCheck prior,
            Map<PartSelector, StoredPartEntry> parts,
            List<BlobObjectRef> carriedBlobs) {
        var stack = prior.resolvedStack() == null ? drives.resolve(account, request.getDrive()) : prior.resolvedStack();
        boolean promotion = request.getStoragePlacement() == StoragePlacement.STORAGE_PLACEMENT_SELECTED_DRIVE;
        if (promotion || prior.temporary().test(stack.stackId())) {
            return new DurabilityCheck(stack, prior.temporary(), null);
        }
        var temporarySelectors = new LinkedHashSet<PartSelector>();
        var temporaryStacks = new LinkedHashSet<String>();
        for (var part : parts.values()) {
            if (part.hasRef() && !part.getRef().getStackId().equals(stack.stackId())
                    && prior.temporary().test(part.getRef().getStackId())) {
                temporarySelectors.add(part.getEntry().getSelector());
                temporaryStacks.add(part.getRef().getStackId());
            }
            for (var blob : part.getBlobRefsList()) {
                if (!blob.getRef().getStackId().equals(stack.stackId())
                        && prior.temporary().test(blob.getRef().getStackId())) {
                    temporarySelectors.add(part.getEntry().getSelector());
                    temporaryStacks.add(blob.getRef().getStackId());
                }
            }
        }
        for (var blob : carriedBlobs) {
            if (!blob.getRef().getStackId().equals(stack.stackId()) && prior.temporary().test(blob.getRef().getStackId())) {
                temporarySelectors.add(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_BLOBS).build());
                temporaryStacks.add(blob.getRef().getStackId());
            }
        }
        if (temporaryStacks.isEmpty()) {
            return new DurabilityCheck(stack, prior.temporary(), null);
        }
        var violations = temporarySelectors.stream().map(selector -> FieldViolation.newBuilder()
                .setPart(selector).setRuleId(RULE_TEMPORARY_REFERENCE)
                .setMessage("References a temporary stack whose objects expire: " + temporaryStacks).build()).toList();
        var rejection = new SaveOutcomes.Rejection(
                RejectionReason.REJECTION_REASON_VALIDATION_FAILED,
                "The save carries or sources bytes on temporary stack(s) " + temporaryStacks
                        + " whose objects expire; an ordinary durable save cannot inherit them."
                        + " Use STORAGE_PLACEMENT_SELECTED_DRIVE with an explicit durable drive to copy them first",
                violations);
        return new DurabilityCheck(stack, prior.temporary(), rejection);
    }

    /** Uploads new blobs and fragments, materializes placement copies, and collects carried refs. */
    StagedObjects stageObjects(
            SaveDocumentRequest request,
            Stack stack,
            Optional<StoredManifest> base,
            SaveAuthorityGate.ComposedCandidate composed,
            StagingExtras extras) {
        var blobs = extras.blobs();
        var newObjects = new ArrayList<StackRef>();
        var blobRefs = new ArrayList<BlobObjectRef>();
        for (var uploaded : blobs.preUploadedBlobs()) {
            newObjects.add(uploaded.getRef());
            blobRefs.add(uploaded);
        }
        var reusable = new HashMap<ContentIdentity, StackRef>();
        base.ifPresent(stored -> stored.getPartsList().forEach(part -> {
            if (part.hasRef()) {
                rememberReusable(stack, reusable, part.getRef());
            }
            part.getBlobRefsList().forEach(blob -> rememberReusable(stack, reusable, blob.getRef()));
        }));
        for (var raw : blobs.rawBlobs()) {
            var ref = putOrReuse(stack, raw.data(), reusable, newObjects);
            blobRefs.add(BlobObjectRef.newBuilder().setBlobId(raw.blobId()).setRef(ref).build());
        }
        for (var ref : blobRefs) {
            composed.newBindings().add(new DocumentSaves.BindingKey(SaveRequestParts.BLOBS_SELECTOR, ref.getBlobId()));
        }
        blobRefs.addAll(blobs.carriedBlobs());
        if (!blobRefs.isEmpty() && blobs.storedBlobBag() != null) {
            blobRefs = new ArrayList<>(RawBlobs.orderRefs(blobs.storedBlobBag(), blobRefs));
        }
        for (var write : request.getWritesList()) {
            if (write.getAction() != WriteAction.WRITE_ACTION_PUT) {
                continue;
            }
            var selector = write.getSelector();
            var ref = putOrReuse(stack, blobs.storedFragments().get(selector), reusable, newObjects);
            var entry = composed.parts().get(selector).toBuilder().setRef(ref);
            if (selector.equals(SaveRequestParts.BLOBS_SELECTOR)) {
                entry.addAllBlobRefs(blobRefs);
            }
            composed.parts().put(selector, entry.build());
        }
        var placementSources = request.getStoragePlacement() == StoragePlacement.STORAGE_PLACEMENT_SELECTED_DRIVE
                ? DocumentPlacement.materialize(composed.parts(), stack, drives::byId, newObjects) : List.<StackRef>of();
        var carriedObjects = collectCarriedObjects(composed.parts(), newObjects, placementSources, extras.opaqueSourceRefs());
        return new StagedObjects(newObjects, carriedObjects);
    }

    private static List<StackRef> collectCarriedObjects(
            Map<PartSelector, StoredPartEntry> parts,
            List<StackRef> newObjects,
            List<StackRef> placementSources,
            List<StackRef> opaqueSourceRefs) {
        var carriedObjects = new ArrayList<StackRef>(placementSources);
        for (var part : parts.values()) {
            if (part.hasRef() && !newObjects.contains(part.getRef())) {
                carriedObjects.add(part.getRef());
            }
            for (var blob : part.getBlobRefsList()) {
                if (!newObjects.contains(blob.getRef())) {
                    carriedObjects.add(blob.getRef());
                }
            }
        }
        for (var ref : opaqueSourceRefs) {
            if (!newObjects.contains(ref) && !carriedObjects.contains(ref)) {
                carriedObjects.add(ref);
            }
        }
        return carriedObjects;
    }

    private boolean classifyForSave(
            Map<String, Boolean> classifications, String stackId, List<BlobObjectRef> preUploadedBlobs) {
        try {
            return classifications.computeIfAbsent(stackId, drives::temporary);
        } catch (RuntimeException unavailable) {
            for (var uploaded : preUploadedBlobs) {
                try {
                    var cleanup = deleteUnreferenced(drives.byId(uploaded.getRef().getStackId()), uploaded.getRef());
                    if (cleanup != null && cleanup != unavailable) {
                        unavailable.addSuppressed(cleanup);
                    }
                } catch (RuntimeException cleanup) {
                    if (cleanup != unavailable) {
                        unavailable.addSuppressed(cleanup);
                    }
                }
            }
            throw unavailable;
        }
    }

    private static void rememberReusable(Stack stack, Map<ContentIdentity, StackRef> reusable, StackRef ref) {
        if (ref.getStackId().equals(stack.stackId())) {
            reusable.putIfAbsent(new ContentIdentity(ref.getSha256(), ref.getLength()), ref);
        }
    }

    private static StackRef putOrReuse(
            Stack stack, ByteString bytes, Map<ContentIdentity, StackRef> reusable, List<StackRef> newObjects) {
        var expectedSha256 = SaveOutcomes.sha256(bytes);
        var existing = reusable.get(new ContentIdentity(expectedSha256, bytes.size()));
        if (existing != null) {
            return existing;
        }
        var ref = put(stack, bytes, expectedSha256);
        newObjects.add(ref);
        rememberReusable(stack, reusable, ref);
        return ref;
    }

    private static StackRef put(Stack stack, ByteString bytes, String expectedSha256) {
        final StackRef ref;
        try {
            ref = stack.put(bytes.newInput(), bytes.size());
        } catch (IOException failure) {
            throw new AccessionException(Status.Code.UNAVAILABLE, "Stack write failed", null, failure);
        }
        if (!ref.getSha256().equals(expectedSha256) || ref.getLength() != bytes.size()) {
            throw new IllegalStateException("Stack digest differs from the bytes written");
        }
        return ref;
    }

    /** Reads and verifies all bytes of a referenced stack object. */
    ByteString readVerified(StackRef ref) {
        try (var stream = drives.byId(ref.getStackId()).open(ref)) {
            return ByteString.readFrom(stream);
        } catch (StackDataLoss loss) {
            throw new AccessionException(Status.Code.DATA_LOSS, loss.getMessage(), null, loss);
        } catch (IOException failure) {
            throw new AccessionException(Status.Code.UNAVAILABLE, "Stack read failed", null, failure);
        }
    }

    /** Best-effort deletion of an unreferenced upload object, returning any failure encountered. */
    static Exception deleteUnreferenced(Stack stack, StackRef ref) {
        try {
            stack.delete(ref);
            return null;
        } catch (IOException | RuntimeException cleanupFailure) {
            LOG.log(System.Logger.Level.WARNING,
                    () -> "Failed to delete unreferenced upload object stack_id="
                            + ref.getStackId() + " key=" + ref.getKey(),
                    cleanupFailure);
            return cleanupFailure;
        }
    }

    /** Runs {@code action} and attaches {@code cleanupFailure} as suppressed on any thrown exception. */
    static <T> T withCleanupSuppressed(Exception cleanupFailure, Supplier<T> action) {
        try {
            return action.get();
        } catch (RuntimeException | Error primary) {
            if (cleanupFailure != null && primary != cleanupFailure) {
                primary.addSuppressed(cleanupFailure);
            }
            throw primary;
        }
    }
}
