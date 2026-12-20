package ai.protomolt.proto.repo.archive;

import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.CORE_AND_BLOBS;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.carriedStub;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.current;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.effectiveFilename;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.owner;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.put;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.requireValid;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.revision;

import ai.protomolt.proto.asset.characterize.ByteWindows;
import ai.protomolt.proto.asset.v1.Classification;
import ai.protomolt.proto.asset.v1.FormatFact;
import ai.protomolt.proto.asset.v1.ObjectStoreOrigin;
import ai.protomolt.proto.repo.archive.DocumentArchiveSupport.CoreFacts;
import ai.protomolt.proto.repo.archive.DocumentArchiveSupport.CoreUpdate;
import ai.protomolt.proto.repo.archive.DocumentArchiveSupport.OperationIntent;
import ai.protomolt.proto.repo.archive.DocumentArchiveSupport.Recorded;
import ai.protomolt.proto.repo.archive.v1.ClassifyEntryRequest;
import ai.protomolt.proto.repo.archive.v1.ClassifyEntryResponse;
import ai.protomolt.proto.repo.archive.v1.PutEntryRequest;
import ai.protomolt.proto.repo.archive.v1.PutEntryResponse;
import ai.protomolt.proto.repo.archive.v1.RenditionContent;
import ai.protomolt.proto.repo.archive.v1.RenditionDescriptor;
import ai.protomolt.proto.repo.archive.v1.VersionManifest;
import ai.protomolt.proto.repo.archive.v1.WriteAttribution;
import ai.protomolt.proto.repo.v1.Blob;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.Blobs;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentResponse;
import ai.protomolt.proto.repo.v2.UnchangedPolicy;
import ai.protomolt.proto.repo.v2.ValidationMode;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.StatusRuntimeException;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Unary archive entry writes ({@code PutEntry}) and format classification updates
 * ({@code ClassifyEntry}) translated into v2 {@code SaveDocument} calls.
 */
final class DocumentArchiveWrites {

    private final DocumentArchiveSupport support;

    DocumentArchiveWrites(DocumentArchiveSupport support) {
        this.support = support;
    }

    private record PutClassificationContext(
            NodeAddress address,
            Optional<GetDocumentResponse> current,
            Map<String, RenditionContent> written,
            PutEntryRequest request,
            boolean filenameChange) {}

    PutEntryResponse putEntry(PutEntryRequest request) {
        requireValid(request);
        ArchiveClassifications.requireUserMetadataKeys(request.getMetadataMap());
        FormatFact declared = ArchiveClassifications.declared(request.hasDeclared(), request.getDeclared());
        ObjectStoreOrigin origin = ArchiveClassifications.origin(request.hasOrigin(), request.getOrigin());
        ArchiveBinding binding = support.binding(request.getAddress());
        NodeAddress address = ArchiveCoordinates.address(request.getAddress());
        Map<String, RenditionContent> written = writtenRenditions(request);
        String contentSha256 = ArchiveOperationKeys.putEntryContentSha256(request);
        String operationId = ArchiveOperationKeys.operationId(request, contentSha256);

        boolean derivedLastWriteWins = request.getOperationId().isEmpty() && request.getExpectedVersion() == 0;
        OperationIntent intent = new OperationIntent(address, operationId, contentSha256, derivedLastWriteWins);
        Optional<Recorded> recorded = support.recordedOutcome(intent);
        if (recorded.isPresent()) {
            return putResponse(recorded.get().revision(), operationId, recorded.get().unchanged(), true);
        }

        Optional<GetDocumentResponse> current = support.readCurrent(address);
        ExpectedRevision expected = request.getExpectedVersion() > 0
                ? ExpectedRevision.newBuilder().setRevision(request.getExpectedVersion()).build()
                : support.lastWriteWins(address, current);

        Document.Builder document = buildPutDocument(
                binding, current, written, request, new CoreFacts(declared, origin, null));
        RenditionContent parsed = written.get(ArchiveCoordinates.PARSED);

        SaveDocumentRequest.Builder save = SaveDocumentRequest.newBuilder()
                .setOperationId(operationId)
                .setTarget(DocumentTarget.newBuilder().setAddress(address))
                .setExpected(expected)
                .setDocument(document)
                .addWrites(put(ArchiveCoordinates.CORE))
                .setOwner(owner(binding, request.getWrittenBy()))
                .setValidationMode(ValidationMode.VALIDATION_MODE_TYPED)
                .setUnchanged(UnchangedPolicy.UNCHANGED_POLICY_RECORD_OUTCOME)
                .setDrive(binding.drive())
                .putMetadata(DocumentArchive.CONTENT_SHA256_METADATA, contentSha256);
        if (document.hasBlobBag()) {
            save.addWrites(put(ArchiveCoordinates.BLOBS));
        }
        if (parsed != null) {
            save.addWrites(put(ArchiveCoordinates.PARSED_PART));
        }
        SaveDocumentResponse saved;
        try {
            saved = support.documents().saveDocument(save.build());
        } catch (StatusRuntimeException failure) {
            Recorded winner = support.afterLostRace(intent, failure);
            return putResponse(winner.revision(), operationId, winner.unchanged(), true);
        }
        if (saved.getReplayed() && derivedLastWriteWins) {
            // v2 replayed another attempt of this operation that committed after our lookup.
            support.requireStillCurrent(address, operationId, saved.getAccession().getRevision());
        }
        GetDocumentResponse committed = support.read(
                address, revision(saved.getAccession().getRevision()), CORE_AND_BLOBS);
        return putResponse(committed, operationId, saved.getUnchanged(), saved.getReplayed());
    }

    private Document.Builder buildPutDocument(
            ArchiveBinding binding,
            Optional<GetDocumentResponse> current,
            Map<String, RenditionContent> written,
            PutEntryRequest request,
            CoreFacts declaredAndOrigin) {
        NodeAddress address = ArchiveCoordinates.address(request.getAddress());
        List<Blob> currentBlobs = current
                .map(read -> read.getDocument().getBlobBag().getBlobs().getBlobList())
                .orElse(List.of());
        boolean blobsChange = written.keySet().stream().anyMatch(id -> !id.equals(ArchiveCoordinates.PARSED));
        boolean originalPresent = written.containsKey(ArchiveCoordinates.ORIGINAL)
                || currentBlobs.stream().anyMatch(blob -> blob.getBlobId().equals(ArchiveCoordinates.ORIGINAL));
        if (!request.getFilename().isEmpty() && !originalPresent) {
            throw ArchiveErrors.invalid("filename", "describes the original file, but the entry has no "
                    + ArchiveCoordinates.ORIGINAL + " rendition written or carried");
        }
        boolean filenameChange = !request.getFilename().isEmpty() && currentBlobs.stream()
                .filter(blob -> blob.getBlobId().equals(ArchiveCoordinates.ORIGINAL))
                .noneMatch(blob -> blob.getFilename().equals(request.getFilename()));
        Classification classification = resolvePutClassification(
                new PutClassificationContext(address, current, written, request, filenameChange),
                declaredAndOrigin.declared(),
                declaredAndOrigin.origin());
        CoreUpdate update = new CoreUpdate(
                request.getTitle(),
                request.getContentType(),
                request.getSourceUri(),
                request.hasSourceModifiedAt() ? request.getSourceModifiedAt() : null,
                request.getMetadataMap());
        Document.Builder document = support.core(
                binding,
                request.getAddress(),
                current,
                update,
                new CoreFacts(declaredAndOrigin.declared(), declaredAndOrigin.origin(), classification));
        if (request.hasSecurity()) {
            document.getOwnershipBuilder().setSecurity(request.getSecurity());
        }
        if (blobsChange || (filenameChange && !written.containsKey(ArchiveCoordinates.ORIGINAL))) {
            document.setBlobBag(BlobBag.newBuilder().setBlobs(blobs(currentBlobs, written, request.getFilename())));
        }
        RenditionContent parsed = written.get(ArchiveCoordinates.PARSED);
        if (parsed != null) {
            document.putAllParserResults(parsedFragment(parsed, request.getAddress().getEntryId())
                    .getParserResultsMap());
            document.getSearchMetadataBuilder()
                    .removeMetadata(RepositorySinkProvenanceCodec.PARSED_PROVENANCE_METADATA_KEY)
                    .removeMetadata(RepositorySinkProvenanceCodec.PARSED_RETAINED_DESCRIPTORS_METADATA_KEY)
                    .removeMetadata(RepositorySinkProvenanceCodec.PARSED_RETAINED_MESSAGE_TYPE_METADATA_KEY);
        }
        return document;
    }

    private Classification resolvePutClassification(
            PutClassificationContext context, FormatFact declared, ObjectStoreOrigin origin) {
        Optional<GetDocumentResponse> current = context.current();
        List<Blob> currentBlobs = current
                .map(read -> read.getDocument().getBlobBag().getBlobs().getBlobList())
                .orElse(List.of());
        Map<String, RenditionContent> written = context.written();
        PutEntryRequest request = context.request();
        boolean filenameChange = context.filenameChange();

        Optional<Classification> stored = current.flatMap(ArchiveClassifications::storedClassification);
        FormatFact effectiveDeclared = declared != null
                ? declared
                : stored.filter(Classification::hasDeclared).map(Classification::getDeclared).orElse(null);
        ObjectStoreOrigin effectiveOrigin = origin != null
                ? origin
                : stored.filter(Classification::hasOrigin).map(Classification::getOrigin).orElse(null);
        String effectiveFilename = effectiveFilename(request.getFilename(), currentBlobs);
        Optional<String> previousPrimaryId = ArchiveClassifications.primaryBlobId(currentBlobs, Map.of());
        Optional<String> primaryId = ArchiveClassifications.primaryBlobId(currentBlobs, written);
        boolean samePrimaryIdentity = primaryId.equals(previousPrimaryId);
        RenditionContent primaryNew = primaryId.map(written::get).orElse(null);
        WriteAttribution attribution = request.hasWrittenBy() ? request.getWrittenBy() : null;

        if (samePrimaryIdentity
                && primaryNew == null
                && declared == null
                && origin == null
                && !filenameChange
                && stored.isPresent()) {
            return stored.get();
        }
        ByteWindows windows = null;
        boolean primaryUnchanged = samePrimaryIdentity && !filenameChange;
        if (primaryNew != null && !primaryNew.getData().isEmpty()) {
            windows = ArchiveClassifications.windowsOf(primaryNew.getData());
            String primaryBlobId = primaryId.get();
            String newSha = RenditionReads.sha256Hex(primaryNew.getData());
            long newSize = primaryNew.getData().size();
            primaryUnchanged = !filenameChange && currentBlobs.stream()
                    .filter(b -> b.getBlobId().equals(primaryBlobId))
                    .anyMatch(b -> b.getSizeBytes() == newSize && b.getChecksum().equalsIgnoreCase(newSha));
        } else if (primaryId.isPresent() && current.isPresent()) {
            windows = support.readBlobWindows(
                    context.address(), current.get().getManifest().getRevision(), primaryId.get());
        }
        Classification resolved = ArchiveClassifications.classify(
                effectiveDeclared,
                effectiveOrigin,
                windows,
                effectiveFilename,
                attribution,
                support.clock().instant());
        return ArchiveClassifications.preserveIfUnchanged(resolved, stored, primaryUnchanged);
    }

    ClassifyEntryResponse classifyEntry(ClassifyEntryRequest request) {
        requireValid(request);
        FormatFact requestDeclared = ArchiveClassifications.declared(request.hasDeclared(), request.getDeclared());
        ArchiveBinding binding = support.binding(request.getAddress());
        NodeAddress address = ArchiveCoordinates.address(request.getAddress());
        GetDocumentResponse current = support.read(address, current(), CORE_AND_BLOBS);
        long currentRevision = current.getManifest().getRevision();

        Optional<Classification> stored = ArchiveClassifications.storedClassification(current);
        FormatFact effectiveDeclared = requestDeclared != null
                ? requestDeclared
                : stored.filter(Classification::hasDeclared).map(Classification::getDeclared).orElse(null);
        ObjectStoreOrigin effectiveOrigin =
                stored.filter(Classification::hasOrigin).map(Classification::getOrigin).orElse(null);
        List<Blob> currentBlobs = current.getDocument().getBlobBag().getBlobs().getBlobList();
        String filename = effectiveFilename("", currentBlobs);
        Optional<Blob> primary = ArchiveClassifications.primaryBlob(currentBlobs);
        ByteWindows windows = primary
                .map(blob -> support.readBlobWindows(address, currentRevision, blob.getBlobId()))
                .orElse(null);
        WriteAttribution attribution = request.hasClassifiedBy() ? request.getClassifiedBy() : null;
        Classification resolved = ArchiveClassifications.preserveIfUnchanged(
                ArchiveClassifications.classify(
                        effectiveDeclared,
                        effectiveOrigin,
                        windows,
                        filename,
                        attribution,
                        support.clock().instant()),
                stored,
                true);

        String contentSha256 = ArchiveOperationKeys.classifyEntryContentSha256(request, resolved);
        String operationId = ArchiveOperationKeys.classifyOperationId(request, currentRevision, contentSha256);
        OperationIntent intent = new OperationIntent(address, operationId, contentSha256, false);

        Optional<Recorded> recorded = support.recordedOutcome(intent);
        if (recorded.isPresent()) {
            return ClassifyEntryResponse.newBuilder()
                    .setClassification(support.views().entryInfo(recorded.get().revision()).getClassification())
                    .build();
        }

        Document.Builder document = support.core(
                binding,
                request.getAddress(),
                Optional.of(current),
                CoreUpdate.empty(),
                new CoreFacts(requestDeclared, null, resolved));
        SaveDocumentRequest save = SaveDocumentRequest.newBuilder()
                .setOperationId(operationId)
                .setTarget(DocumentTarget.newBuilder().setAddress(address))
                .setExpected(ExpectedRevision.newBuilder().setRevision(currentRevision))
                .setDocument(document)
                .addWrites(put(ArchiveCoordinates.CORE))
                .setOwner(owner(binding, request.getClassifiedBy()))
                .setValidationMode(ValidationMode.VALIDATION_MODE_TYPED)
                .setUnchanged(UnchangedPolicy.UNCHANGED_POLICY_RECORD_OUTCOME)
                .setDrive(binding.drive())
                .putMetadata(DocumentArchive.CONTENT_SHA256_METADATA, contentSha256)
                .build();
        SaveDocumentResponse saved;
        try {
            saved = support.documents().saveDocument(save);
        } catch (StatusRuntimeException failure) {
            Recorded winner = support.afterLostRace(intent, failure);
            return ClassifyEntryResponse.newBuilder()
                    .setClassification(support.views().entryInfo(winner.revision()).getClassification())
                    .build();
        }
        GetDocumentResponse committed = support.read(
                address, revision(saved.getAccession().getRevision()), CORE_AND_BLOBS);
        return ClassifyEntryResponse.newBuilder()
                .setClassification(support.views().entryInfo(committed).getClassification())
                .build();
    }

    private static Map<String, RenditionContent> writtenRenditions(PutEntryRequest request) {
        Map<String, RenditionContent> written = new LinkedHashMap<>();
        for (int index = 0; index < request.getRenditionsCount(); index++) {
            RenditionDescriptor rendition = request.getRenditions(index).getRendition();
            if (rendition.getName().equals(ArchiveCoordinates.PARSED) && !rendition.getSubKey().isEmpty()) {
                throw ArchiveErrors.invalid("renditions[" + index + "].rendition.sub_key",
                        "the parsed rendition is the document's PARSED part and takes no sub-key");
            }
            String blobId = ArchiveCoordinates.blobId(rendition.getName(), rendition.getSubKey());
            if (written.put(blobId, request.getRenditions(index)) != null) {
                throw ArchiveErrors.invalid("renditions[" + index + "].rendition",
                        "rendition " + blobId + " is written twice");
            }
        }
        return written;
    }

    static Document parsedFragment(RenditionContent parsed, String entryId) {
        Document fragment;
        try {
            fragment = Document.parseFrom(parsed.getData());
        } catch (InvalidProtocolBufferException e) {
            throw ArchiveErrors.invalid("renditions[parsed].data",
                    "is not an encoded Document PARSED fragment: " + e.getMessage());
        }
        if (!fragment.getDocId().equals(entryId)) {
            throw ArchiveErrors.invalid("renditions[parsed].data",
                    "names doc_id '" + fragment.getDocId() + "', not this entry's " + entryId
                            + "; the PARSED fragment carries the entry_id as its doc_id");
        }
        Document identified = Document.newBuilder()
                .setDocId(entryId)
                .putAllParserResults(fragment.getParserResultsMap())
                .build();
        if (!fragment.equals(identified)) {
            throw ArchiveErrors.invalid("renditions[parsed].data",
                    "carries Document fields outside doc_id and parser_results; the parsed rendition is the"
                            + " PARSED part only");
        }
        return identified;
    }

    private static Blobs.Builder blobs(
            List<Blob> current, Map<String, RenditionContent> written, String filename) {
        Blobs.Builder blobs = Blobs.newBuilder();
        Set<String> placed = new HashSet<>();
        for (Blob blob : current) {
            RenditionContent replacement = written.get(blob.getBlobId());
            Blob.Builder next = replacement != null
                    ? writtenBlob(blob.getBlobId(), replacement)
                    : carriedStub(blob);
            if (blob.getBlobId().equals(ArchiveCoordinates.ORIGINAL)) {
                if (!filename.isEmpty()) {
                    next.setFilename(filename);
                } else if (blob.hasFilename()) {
                    next.setFilename(blob.getFilename());
                }
            }
            blobs.addBlob(next);
            placed.add(blob.getBlobId());
        }
        for (Map.Entry<String, RenditionContent> entry : written.entrySet()) {
            if (entry.getKey().equals(ArchiveCoordinates.PARSED) || placed.contains(entry.getKey())) {
                continue;
            }
            Blob.Builder next = writtenBlob(entry.getKey(), entry.getValue());
            if (entry.getKey().equals(ArchiveCoordinates.ORIGINAL) && !filename.isEmpty()) {
                next.setFilename(filename);
            }
            blobs.addBlob(next);
        }
        return blobs;
    }

    private static Blob.Builder writtenBlob(String blobId, RenditionContent content) {
        Blob.Builder blob = Blob.newBuilder().setBlobId(blobId).setData(content.getData());
        RenditionDescriptor rendition = content.getRendition();
        if (!rendition.getMediaType().isEmpty()) {
            blob.setMimeType(rendition.getMediaType());
        }
        if (!rendition.getSchemaSubject().isEmpty()) {
            blob.setSchemaSubject(rendition.getSchemaSubject());
        }
        return blob;
    }

    private PutEntryResponse putResponse(
            GetDocumentResponse revision, String operationId, boolean deduplicated, boolean replayed) {
        VersionManifest manifest = support.views().manifest(revision);
        return PutEntryResponse.newBuilder()
                .setVersion(manifest.getVersion())
                .setRootChecksum(manifest.getRootChecksum())
                .setTotalBytes(manifest.getTotalBytes())
                .setDeduplicated(deduplicated)
                .setManifest(manifest)
                .setOperationId(operationId)
                .setReplayed(replayed)
                .build();
    }
}
