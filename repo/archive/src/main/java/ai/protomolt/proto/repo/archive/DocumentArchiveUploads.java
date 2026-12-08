package ai.protomolt.proto.repo.archive;

import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.CORE_AND_BLOBS;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.carriedStub;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.effectiveFilename;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.owner;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.put;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.requireValid;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.requireValidView;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.revision;

import ai.protomolt.proto.asset.characterize.ByteWindows;
import ai.protomolt.proto.asset.v1.Classification;
import ai.protomolt.proto.asset.v1.FormatFact;
import ai.protomolt.proto.asset.v1.ObjectStoreOrigin;
import ai.protomolt.proto.repo.archive.DocumentArchiveSupport.CoreFacts;
import ai.protomolt.proto.repo.archive.DocumentArchiveSupport.CoreUpdate;
import ai.protomolt.proto.repo.archive.DocumentArchiveSupport.OperationIntent;
import ai.protomolt.proto.repo.archive.DocumentArchiveSupport.Recorded;
import ai.protomolt.proto.repo.archive.v1.RenditionDescriptor;
import ai.protomolt.proto.repo.archive.v1.RenditionManifestEntry;
import ai.protomolt.proto.repo.archive.v1.UploadRenditionHeader;
import ai.protomolt.proto.repo.archive.v1.UploadRenditionResponse;
import ai.protomolt.proto.repo.archive.v1.VersionManifest;
import ai.protomolt.proto.repo.archive.v1.WriteAttribution;
import ai.protomolt.proto.repo.sink.v1.SinkDestination;
import ai.protomolt.proto.repo.v1.Blob;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.Blobs;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.Accession;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentResponse;
import ai.protomolt.proto.repo.v2.StreamedPart;
import ai.protomolt.proto.repo.v2.UnchangedPolicy;
import ai.protomolt.proto.repo.v2.UploadHeader;
import ai.protomolt.proto.repo.v2.ValidationMode;
import com.google.protobuf.ByteString;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;

/**
 * Streamed rendition upload planning ({@code UploadRendition}), inline and trailer
 * classification resolution, recorded byte verification, and upload receipt construction.
 */
final class DocumentArchiveUploads {

    private final DocumentArchiveSupport support;

    DocumentArchiveUploads(DocumentArchiveSupport support) {
        this.support = support;
    }

    /** Resolution of an {@code UploadRendition} header frame. */
    sealed interface UploadStart permits Replay, Verify, Pending {}

    /** An earlier identical upload's recorded outcome; no bytes are uploaded. */
    record Replay(UploadRenditionResponse response) implements UploadStart {}

    /**
     * A recorded outcome under a supplied operation ID whose header named no
     * {@code expected_sha256}; incoming bytes are hashed and checked before replay.
     */
    record Verify(UploadRenditionResponse response) implements UploadStart {}

    /**
     * The v2 upload header builder and completion state for a live upload stream.
     */
    record Pending(
            OperationIntent operation,
            RenditionDescriptor rendition,
            boolean needsWindows,
            boolean checkBytes,
            BiFunction<ByteWindows, String, UploadHeader> headerBuilder) implements UploadStart {
        UploadHeader header(ByteWindows windows) {
            return headerBuilder.apply(windows, "");
        }

        UploadHeader header(ByteWindows windows, String contentSha256) {
            return headerBuilder.apply(windows, contentSha256);
        }

        Optional<PartSelector> encodedPartSelector() {
            return rendition.getName().equals(ArchiveCoordinates.PARSED)
                    ? Optional.of(ArchiveCoordinates.PARSED_PART)
                    : Optional.empty();
        }
    }

    /** Provenance fields attached to a streamed repository-sink upload. */
    record SinkProvenanceMetadata(
            Map<String, Value> blobMetadataFields, Map<String, String> systemSearchMetadata) {}

    /** Package-private customization for {@link RepositorySink} streamed uploads. */
    record SinkUploadCustomization(
            boolean createOnly,
            String contentSha256Override,
            CoreUpdate coreUpdate,
            DocumentSecurity explicitSecurity,
            SinkProvenanceMetadata provenance) {
        static SinkUploadCustomization of(
                SinkDestination destination,
                String contentSha256Override,
                Map<String, Value> blobMetadataFields,
                Map<String, String> systemSearchMetadata) {
            return new SinkUploadCustomization(
                    destination.getCreateOnly(),
                    contentSha256Override,
                    new CoreUpdate(
                            destination.getTitle(),
                            destination.getContentType(),
                            destination.getSourceUri(),
                            null,
                            destination.getMetadataMap()),
                    destination.hasSecurity() ? destination.getSecurity() : null,
                    new SinkProvenanceMetadata(blobMetadataFields, systemSearchMetadata));
        }
    }

    private record UploadPlanContext(
            ArchiveBinding binding,
            OperationIntent operation,
            Optional<GetDocumentResponse> current,
            ExpectedRevision expected,
            SinkUploadCustomization sink) {}

    private record UploadHeaderSpec(
            UploadRenditionHeader header,
            FormatFact declared,
            ObjectStoreOrigin origin,
            boolean primaryUpload) {}

    static void requireRecordedBytes(UploadRenditionResponse recorded, String sha256, long sizeBytes) {
        if (!recorded.getSha256().equals(sha256) || recorded.getSizeBytes() != sizeBytes) {
            throw ArchiveErrors.alreadyExists("operation_id", recorded.getOperationId()
                    + " is recorded for an upload of other bytes (SHA-256 " + recorded.getSha256() + ", "
                    + recorded.getSizeBytes() + " bytes)");
        }
    }

    UploadStart startUpload(UploadRenditionHeader header, SinkUploadCustomization sink) {
        requireValid(header);
        if (sink != null && !sink.coreUpdate().metadata().isEmpty()) {
            ArchiveClassifications.requireUserMetadataKeys(sink.coreUpdate().metadata());
        }
        FormatFact declared = ArchiveClassifications.declared(header.hasDeclared(), header.getDeclared());
        ObjectStoreOrigin origin = ArchiveClassifications.origin(header.hasOrigin(), header.getOrigin());
        ArchiveBinding binding = support.binding(header.getAddress());
        NodeAddress address = ArchiveCoordinates.address(header.getAddress());
        RenditionDescriptor rendition = header.getRendition();
        boolean parsed = rendition.getName().equals(ArchiveCoordinates.PARSED);
        if (!header.getFilename().isEmpty() && !rendition.getName().equals(ArchiveCoordinates.ORIGINAL)) {
            throw ArchiveErrors.invalid("filename", "describes only the original rendition");
        }
        if (parsed && !rendition.getSubKey().isEmpty()) {
            throw ArchiveErrors.invalid("rendition.sub_key",
                    "the parsed rendition is the document's PARSED part and takes no sub-key");
        }
        String contentSha256 = sink != null && !sink.contentSha256Override().isEmpty()
                ? sink.contentSha256Override()
                : ArchiveOperationKeys.uploadContentSha256(header);
        String operationId = ArchiveOperationKeys.operationId(header, contentSha256);
        boolean derivedLastWriteWins = header.getOperationId().isEmpty()
                && header.getExpectedVersion() == 0
                && (sink == null || !sink.createOnly());
        OperationIntent intent = new OperationIntent(address, operationId, contentSha256, derivedLastWriteWins);
        Optional<Recorded> recorded = support.recordedOutcome(intent);
        boolean checkBytes = header.getExpectedSha256().isEmpty();
        if (recorded.isPresent()) {
            UploadRenditionResponse replay =
                    uploadResponse(recorded.get().revision(), rendition, operationId, true);
            return checkBytes ? new Verify(replay) : new Replay(replay);
        }

        Optional<GetDocumentResponse> current = support.readCurrent(address);
        List<Blob> currentBlobs = current
                .map(read -> read.getDocument().getBlobBag().getBlobs().getBlobList())
                .orElse(List.of());
        boolean primaryUpload = !parsed && ArchiveClassifications.isPrimaryUpload(currentBlobs, rendition);
        ExpectedRevision expected = sink != null && sink.createOnly()
                ? ExpectedRevision.newBuilder().setNone(true).build()
                : header.getExpectedVersion() > 0
                        ? ExpectedRevision.newBuilder().setRevision(header.getExpectedVersion()).build()
                        : support.lastWriteWins(address, current);
        UploadPlanContext plan = new UploadPlanContext(binding, intent, current, expected, sink);
        UploadHeaderSpec spec = new UploadHeaderSpec(header, declared, origin, primaryUpload);
        BiFunction<ByteWindows, String, UploadHeader> headerBuilder =
                (windows, uploadedSha256) -> buildUploadHeader(plan, spec, windows, uploadedSha256);
        return new Pending(intent, rendition, primaryUpload, checkBytes, headerBuilder);
    }

    private UploadHeader buildUploadHeader(
            UploadPlanContext plan, UploadHeaderSpec spec, ByteWindows windows, String uploadedSha256) {
        UploadRenditionHeader header = spec.header();
        SinkUploadCustomization sink = plan.sink();
        RenditionDescriptor rendition = header.getRendition();
        boolean parsed = rendition.getName().equals(ArchiveCoordinates.PARSED);
        Classification classification = resolveUploadClassification(plan, spec, windows, uploadedSha256);
        Document.Builder document = support.core(
                plan.binding(),
                header.getAddress(),
                plan.current(),
                sink != null ? sink.coreUpdate() : CoreUpdate.empty(),
                new CoreFacts(spec.declared(), spec.origin(), classification));
        if (sink != null && sink.explicitSecurity() != null) {
            document.getOwnershipBuilder().setSecurity(sink.explicitSecurity());
        }
        applySystemSearchMetadata(document, parsed, sink);

        SaveDocumentRequest.Builder save = SaveDocumentRequest.newBuilder()
                .setOperationId(plan.operation().operationId())
                .setTarget(DocumentTarget.newBuilder().setAddress(plan.operation().address()))
                .setExpected(plan.expected())
                .addWrites(put(ArchiveCoordinates.CORE))
                .setOwner(owner(plan.binding(), header.getWrittenBy()))
                .setValidationMode(ValidationMode.VALIDATION_MODE_TYPED)
                .setUnchanged(UnchangedPolicy.UNCHANGED_POLICY_RECORD_OUTCOME)
                .setDrive(plan.binding().drive())
                .putMetadata(DocumentArchive.CONTENT_SHA256_METADATA, plan.operation().contentSha256());
        UploadHeader.Builder upload = UploadHeader.newBuilder()
                .setDeclaredLength(header.getSizeBytes())
                .setExpectedSha256(header.getExpectedSha256());
        if (parsed) {
            save.addWrites(put(ArchiveCoordinates.PARSED_PART));
            upload.setEncodedPart(StreamedPart.newBuilder().setSelector(ArchiveCoordinates.PARSED_PART));
        } else {
            String blobId = ArchiveCoordinates.blobId(rendition.getName(), rendition.getSubKey());
            List<Blob> currentBlobs = plan.current()
                    .map(read -> read.getDocument().getBlobBag().getBlobs().getBlobList())
                    .orElse(List.of());
            document.setBlobBag(buildStreamedBlobBag(currentBlobs, header, sink, blobId));
            save.addWrites(put(ArchiveCoordinates.BLOBS));
            upload.setBlobId(blobId);
        }
        save.setDocument(document);
        upload.setSave(save);
        return upload.build();
    }

    private static void applySystemSearchMetadata(
            Document.Builder document, boolean parsed, SinkUploadCustomization sink) {
        Map<String, String> systemMeta =
                sink != null ? sink.provenance().systemSearchMetadata() : Map.of();
        if (parsed) {
            if (systemMeta.isEmpty()) {
                document.getSearchMetadataBuilder()
                        .removeMetadata(RepositorySinkProvenanceCodec.PARSED_PROVENANCE_METADATA_KEY)
                        .removeMetadata(RepositorySinkProvenanceCodec.PARSED_RETAINED_DESCRIPTORS_METADATA_KEY)
                        .removeMetadata(RepositorySinkProvenanceCodec.PARSED_RETAINED_MESSAGE_TYPE_METADATA_KEY);
            } else {
                document.getSearchMetadataBuilder().putAllMetadata(systemMeta);
            }
        } else if (!systemMeta.isEmpty()) {
            document.getSearchMetadataBuilder().putAllMetadata(systemMeta);
        }
    }

    private static BlobBag buildStreamedBlobBag(
            List<Blob> currentBlobs,
            UploadRenditionHeader header,
            SinkUploadCustomization sink,
            String blobId) {
        RenditionDescriptor rendition = header.getRendition();
        Blobs.Builder blobs = Blobs.newBuilder();
        Blob.Builder streamed = Blob.newBuilder().setBlobId(blobId);
        if (!rendition.getMediaType().isEmpty()) {
            streamed.setMimeType(rendition.getMediaType());
        }
        if (!rendition.getSchemaSubject().isEmpty()) {
            streamed.setSchemaSubject(rendition.getSchemaSubject());
        }
        if (!header.getFilename().isEmpty()) {
            streamed.setFilename(header.getFilename());
        }
        if (sink != null && !sink.provenance().blobMetadataFields().isEmpty()) {
            streamed.setMetadata(Struct.newBuilder().putAllFields(sink.provenance().blobMetadataFields()));
        }
        boolean placed = false;
        for (Blob blob : currentBlobs) {
            if (blob.getBlobId().equals(blobId)) {
                if (header.getFilename().isEmpty() && blob.hasFilename()) {
                    streamed.setFilename(blob.getFilename());
                }
                blobs.addBlob(streamed);
                placed = true;
            } else {
                blobs.addBlob(carriedStub(blob));
            }
        }
        if (!placed) {
            blobs.addBlob(streamed);
        }
        return BlobBag.newBuilder().setBlobs(blobs).build();
    }

    private Classification resolveUploadClassification(
            UploadPlanContext plan,
            UploadHeaderSpec spec,
            ByteWindows uploadedWindows,
            String uploadedSha256) {
        Optional<GetDocumentResponse> current = plan.current();
        List<Blob> currentBlobs = current
                .map(read -> read.getDocument().getBlobBag().getBlobs().getBlobList())
                .orElse(List.of());
        UploadRenditionHeader header = spec.header();
        FormatFact declared = spec.declared();
        ObjectStoreOrigin origin = spec.origin();
        boolean primaryUpload = spec.primaryUpload();

        Optional<Classification> stored = current.flatMap(ArchiveClassifications::storedClassification);
        FormatFact effectiveDeclared = declared != null
                ? declared
                : stored.filter(Classification::hasDeclared).map(Classification::getDeclared).orElse(null);
        ObjectStoreOrigin effectiveOrigin = origin != null
                ? origin
                : stored.filter(Classification::hasOrigin).map(Classification::getOrigin).orElse(null);
        String filename = effectiveFilename(header.getFilename(), currentBlobs);
        WriteAttribution attribution = header.hasWrittenBy() ? header.getWrittenBy() : null;

        if (primaryUpload && uploadedWindows != null && uploadedWindows.head().length > 0) {
            String blobId = ArchiveCoordinates.blobId(
                    header.getRendition().getName(), header.getRendition().getSubKey());
            String knownSha = !header.getExpectedSha256().isEmpty()
                    ? header.getExpectedSha256()
                    : !uploadedSha256.isEmpty() ? uploadedSha256
                    : (uploadedWindows.sizeBytes() == uploadedWindows.head().length
                            ? RenditionReads.sha256Hex(ByteString.copyFrom(uploadedWindows.head()))
                            : "");
            boolean primaryUnchanged = filename.equals(effectiveFilename("", currentBlobs))
                    && !knownSha.isEmpty()
                    && currentBlobs.stream()
                            .filter(b -> b.getBlobId().equals(blobId))
                            .anyMatch(b -> b.getSizeBytes() == header.getSizeBytes()
                                    && b.getChecksum().equalsIgnoreCase(knownSha));
            Classification resolved = ArchiveClassifications.classify(
                    effectiveDeclared,
                    effectiveOrigin,
                    uploadedWindows,
                    filename,
                    attribution,
                    support.clock().instant());
            return ArchiveClassifications.preserveIfUnchanged(resolved, stored, primaryUnchanged);
        }
        if (declared == null && origin == null && stored.isPresent() && !primaryUpload) {
            return stored.get();
        }
        String uploadedBlobId = header.getRendition().getName().equals(ArchiveCoordinates.PARSED)
                ? ""
                : ArchiveCoordinates.blobId(header.getRendition().getName(), header.getRendition().getSubKey());
        List<Blob> remainingBlobs = primaryUpload
                ? currentBlobs.stream().filter(b -> !b.getBlobId().equals(uploadedBlobId)).toList()
                : currentBlobs;
        Optional<Blob> existingPrimary = ArchiveClassifications.primaryBlob(remainingBlobs);
        ByteWindows windows = existingPrimary.isPresent() && current.isPresent()
                ? support.readBlobWindows(
                        plan.operation().address(),
                        current.get().getManifest().getRevision(),
                        existingPrimary.get().getBlobId())
                : null;
        Classification resolved = ArchiveClassifications.classify(
                effectiveDeclared,
                effectiveOrigin,
                windows,
                filename,
                attribution,
                support.clock().instant());
        return ArchiveClassifications.preserveIfUnchanged(resolved, stored, !primaryUpload);
    }

    UploadRenditionResponse finishUpload(
            Pending pending, SaveDocumentResponse saved, String sentSha256, long sentBytes) {
        OperationIntent operation = pending.operation();
        if (saved.getReplayed() && operation.derivedLastWriteWins()) {
            // v2 replayed another attempt of this operation that committed after our lookup.
            support.requireStillCurrent(
                    operation.address(), operation.operationId(), saved.getAccession().getRevision());
        }
        Accession accession = saved.getAccession();
        String rootChecksum = accession.getValidation().getCandidateSha256();
        if (!saved.getReplayed() && !rootChecksum.isEmpty()) {
            Optional<PartSelector> encodedPartSelector = pending.encodedPartSelector();
            if (encodedPartSelector.isPresent()) {
                PartSelector selector = encodedPartSelector.get();
                PartManifestEntry part = accession.getManifest().getPartsList().stream()
                        .filter(p -> p.getSelector().equals(selector))
                        .findFirst()
                        .orElseThrow(() -> ArchiveErrors.dataLoss(
                                "Committed upload has no streamed part in its manifest", null));
                sentSha256 = part.getSha256();
                sentBytes = part.getSizeBytes();
            }
            UploadRenditionResponse response = UploadRenditionResponse.newBuilder()
                    .setVersion(accession.getRevision())
                    .setSha256(sentSha256)
                    .setSizeBytes(sentBytes)
                    .setRootChecksum(rootChecksum)
                    .setOperationId(operation.operationId())
                    .setReplayed(false)
                    .build();
            requireValidView(response);
            return response;
        }
        GetDocumentResponse committed = support.read(
                operation.address(), revision(accession.getRevision()), CORE_AND_BLOBS);
        return uploadResponse(committed, pending.rendition(), operation.operationId(), saved.getReplayed());
    }

    UploadRenditionResponse uploadResponse(
            GetDocumentResponse revision,
            RenditionDescriptor rendition,
            String operationId,
            boolean replayed) {
        VersionManifest manifest = support.views().manifest(revision);
        RenditionManifestEntry row = manifest.getRenditionsList().stream()
                .filter(candidate -> candidate.getRendition().getName().equals(rendition.getName())
                        && candidate.getRendition().getSubKey().equals(rendition.getSubKey()))
                .findFirst()
                .orElseThrow(() -> ArchiveErrors.dataLoss("Revision " + manifest.getVersion()
                        + " recorded for this upload lists no rendition "
                        + ArchiveCoordinates.blobId(rendition.getName(), rendition.getSubKey()), null));
        return UploadRenditionResponse.newBuilder()
                .setVersion(manifest.getVersion())
                .setSha256(row.getSha256())
                .setSizeBytes(row.getSizeBytes())
                .setRootChecksum(manifest.getRootChecksum())
                .setOperationId(operationId)
                .setReplayed(replayed)
                .build();
    }
}
