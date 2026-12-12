package ai.protomolt.proto.repo.archive;

import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.CORE_AND_BLOBS;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.carriedStub;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.current;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.effectiveFilename;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.owner;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.put;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.requireValid;

import ai.protomolt.proto.asset.bridge.Bridge;
import ai.protomolt.proto.asset.bridge.BridgeEngine;
import ai.protomolt.proto.asset.bridge.Bridges;
import ai.protomolt.proto.asset.v1.BridgeKind;
import ai.protomolt.proto.asset.v1.BridgeStatus;
import ai.protomolt.proto.asset.v1.Classification;
import ai.protomolt.proto.asset.v1.ClassificationState;
import ai.protomolt.proto.asset.v1.ContentProfile;
import ai.protomolt.proto.asset.v1.FormatFact;
import ai.protomolt.proto.repo.archive.DocumentArchiveSupport.OperationIntent;
import ai.protomolt.proto.repo.archive.DocumentArchiveSupport.Recorded;
import ai.protomolt.proto.repo.archive.v1.BridgeEntryRequest;
import ai.protomolt.proto.repo.archive.v1.BridgeEntryResponse;
import ai.protomolt.proto.repo.archive.v1.BridgeOutcome;
import ai.protomolt.proto.repo.archive.v1.RenditionDescriptor;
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
import com.google.protobuf.ByteString;
import com.google.protobuf.Struct;
import io.grpc.StatusRuntimeException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Classification-gated format bridging ({@code BridgeEntry}) over the primary
 * rendition of an archive entry, committing all produced derived renditions in a
 * single BLOBS save.
 */
final class DocumentArchiveBridges {

    private static final String CLASSIFICATION_STATE_PREFIX = "CLASSIFICATION_STATE_";

    private final DocumentArchiveSupport support;
    private final BridgeEngine bridgeEngine;

    DocumentArchiveBridges(DocumentArchiveSupport support, BridgeEngine bridgeEngine) {
        this.support = support;
        this.bridgeEngine = bridgeEngine;
    }

    /** A derivation and the single {@link ByteString} of its bytes shared on the save path. */
    record DerivedRendition(
            RenditionDescriptor descriptor,
            Bridge.Derivation derivation,
            ByteString data,
            BridgeOutcome.Builder outcome) {
        static DerivedRendition of(
                RenditionDescriptor descriptor, Bridge.Derivation derivation, BridgeOutcome.Builder outcome) {
            return new DerivedRendition(
                    descriptor, derivation, ByteString.copyFrom(derivation.content()), outcome);
        }
    }

    private record BridgeRunInput(
            NodeAddress address, long revision, Blob primary, FormatFact format, String filename) {}

    private record BridgeRunResult(
            List<BridgeOutcome.Builder> outcomes, Map<String, DerivedRendition> produced) {}

    private record BridgeSaveTarget(
            ArchiveBinding binding, NodeAddress address, long currentRevision, List<Blob> currentBlobs) {}

    BridgeEntryResponse bridgeEntry(BridgeEntryRequest request) {
        requireValid(request);
        ArchiveBinding binding = support.binding(request.getAddress());
        NodeAddress address = ArchiveCoordinates.address(request.getAddress());
        GetDocumentResponse current = support.read(address, current(), CORE_AND_BLOBS);
        long currentRevision = current.getManifest().getRevision();

        Classification classification = ArchiveClassifications.storedClassification(current)
                .orElse(Classification.getDefaultInstance());
        ClassificationState state = classification.getState();
        if (!Bridges.bridgeable(state)) {
            throw ArchiveErrors.failedPrecondition("entry '" + request.getAddress().getEntryId() + "' is "
                    + formatClassificationStateName(state)
                    + "; bridging needs a classification that names exactly one format");
        }
        FormatFact format = Bridges.formatOfRecord(classification);
        List<BridgeKind> applicable = Bridges.applicableTo(format);
        for (BridgeKind kind : request.getBridgesList()) {
            if (!applicable.contains(kind)) {
                throw ArchiveErrors.invalid(
                        "bridges",
                        "bridge " + kind.name() + " does not apply to a "
                                + format.getFormatCase().name().toLowerCase(Locale.ROOT) + " asset");
            }
        }
        List<BridgeKind> wanted = request.getBridgesList().isEmpty() ? applicable : request.getBridgesList();

        List<Blob> currentBlobs = current.getDocument().getBlobBag().getBlobs().getBlobList();
        Blob primary = ArchiveClassifications.primaryBlob(currentBlobs)
                .orElseThrow(() -> ArchiveErrors.failedPrecondition(
                        "entry '" + request.getAddress().getEntryId()
                                + "' has no present primary rendition to bridge from"));

        String filename = effectiveFilename("", currentBlobs);
        BridgeRunResult runResult = executeBridges(
                wanted, new BridgeRunInput(address, currentRevision, primary, format, filename));
        if (runResult.produced().isEmpty()) {
            return BridgeEntryResponse.newBuilder()
                    .setVersion(currentRevision)
                    .addAllOutcomes(runResult.outcomes().stream().map(BridgeOutcome.Builder::build).toList())
                    .build();
        }
        return commitBridgedRenditions(
                request,
                new BridgeSaveTarget(binding, address, currentRevision, currentBlobs),
                runResult);
    }

    private static String formatClassificationStateName(ClassificationState state) {
        if (state == ClassificationState.CLASSIFICATION_STATE_UNSPECIFIED) {
            return "UNCLASSIFIED";
        }
        String raw = state.name();
        return raw.startsWith(CLASSIFICATION_STATE_PREFIX)
                ? raw.substring(CLASSIFICATION_STATE_PREFIX.length())
                : raw;
    }

    private BridgeRunResult executeBridges(List<BridgeKind> wanted, BridgeRunInput input) {
        List<BridgeOutcome.Builder> outcomes = new ArrayList<>();
        Map<String, DerivedRendition> produced = new LinkedHashMap<>();
        List<BridgeKind> run = new ArrayList<>(wanted);
        for (int at = 0; at < run.size(); at++) {
            BridgeKind kind = run.get(at);
            BridgeOutcome.Builder outcome = BridgeOutcome.newBuilder()
                    .setBridge(kind)
                    .setRendition(Bridges.renditionName(kind));
            outcomes.add(outcome);
            Optional<Bridge> bridge = bridgeEngine.forKind(kind, input.format());
            if (bridge.isEmpty()) {
                outcome.setStatus(BridgeStatus.BRIDGE_STATUS_DEFERRED)
                        .setDetail(Bridges.deferralReason(kind, input.format()));
                continue;
            }
            Optional<Bridge.Derivation> derivation = runSingleBridge(bridge.get(), input, outcome);
            if (derivation.isEmpty()) {
                continue;
            }
            RenditionDescriptor descriptor = derivedDescriptor(kind);
            produced.put(
                    ArchiveCoordinates.blobId(descriptor.getName(), descriptor.getSubKey()),
                    DerivedRendition.of(descriptor, derivation.get(), outcome));
            if (kind == BridgeKind.BRIDGE_KIND_DOCUMENT_TEXT
                    && derivation.get().content().length == 0
                    && !run.contains(BridgeKind.BRIDGE_KIND_OCR_TEXT)
                    && bridgeEngine.forKind(BridgeKind.BRIDGE_KIND_OCR_TEXT, input.format()).isPresent()) {
                run.add(BridgeKind.BRIDGE_KIND_OCR_TEXT);
            }
        }
        return new BridgeRunResult(outcomes, produced);
    }

    private Optional<Bridge.Derivation> runSingleBridge(
            Bridge bridge, BridgeRunInput input, BridgeOutcome.Builder outcome) {
        try (InputStream stream = support.openBlobStream(
                input.address(), input.revision(), input.primary().getBlobId())) {
            // Keep stream closure owned by the enclosing scope so an early decoder close
            // cannot bypass ReadBlob's terminal length and SHA-256 verification.
            InputStream bridgeInput = new FilterInputStream(stream) {
                @Override
                public void close() {
                    // Enclosing try-with-resources closes the pinned repository read.
                }
            };
            Bridge.Derivation derivation = bridge.derive(
                    bridgeInput,
                    new Bridge.Context(
                            input.format(), input.filename().isEmpty() ? null : input.filename()));
            stream.transferTo(OutputStream.nullOutputStream());
            return Optional.of(derivation);
        } catch (StatusRuntimeException storageFailure) {
            throw storageFailure;
        } catch (IOException | RuntimeException e) {
            if (e.getCause() instanceof StatusRuntimeException storageFailure) {
                throw storageFailure;
            }
            outcome.setStatus(BridgeStatus.BRIDGE_STATUS_FAILED)
                    .setDetail(e.getMessage() == null ? e.toString() : e.getMessage());
            return Optional.empty();
        }
    }

    private BridgeEntryResponse commitBridgedRenditions(
            BridgeEntryRequest request, BridgeSaveTarget target, BridgeRunResult runResult) {
        Map<String, DerivedRendition> produced = runResult.produced();
        List<BridgeOutcome.Builder> outcomes = runResult.outcomes();
        List<Blob> derivedBlobs = produced.entrySet().stream()
                .map(entry -> derivedBlob(entry.getKey(), entry.getValue()).build())
                .toList();
        String contentSha256 = ArchiveOperationKeys.bridgeEntryContentSha256(request, derivedBlobs);
        String operationId = ArchiveOperationKeys.bridgeOperationId(
                request, target.currentRevision(), contentSha256);
        OperationIntent intent = new OperationIntent(target.address(), operationId, contentSha256, false);
        Optional<Recorded> recorded = support.recordedOutcome(intent);
        if (recorded.isPresent()) {
            populateDerivedOutcomes(produced, target.currentBlobs(), recorded.get().unchanged());
            return BridgeEntryResponse.newBuilder()
                    .setVersion(recorded.get().revision().getManifest().getRevision())
                    .addAllOutcomes(outcomes.stream().map(BridgeOutcome.Builder::build).toList())
                    .build();
        }

        Document.Builder document = Document.newBuilder()
                .setDocId(request.getAddress().getEntryId())
                .setBlobBag(BlobBag.newBuilder().setBlobs(bridgedBlobs(target.currentBlobs(), produced)));
        SaveDocumentRequest save = SaveDocumentRequest.newBuilder()
                .setOperationId(operationId)
                .setTarget(DocumentTarget.newBuilder().setAddress(target.address()))
                .setExpected(ExpectedRevision.newBuilder().setRevision(target.currentRevision()))
                .setDocument(document)
                .addWrites(put(ArchiveCoordinates.BLOBS))
                .setOwner(owner(target.binding(), request.getBridgedBy()))
                .setValidationMode(ValidationMode.VALIDATION_MODE_TYPED)
                .setUnchanged(UnchangedPolicy.UNCHANGED_POLICY_RECORD_OUTCOME)
                .setDrive(target.binding().drive())
                .putMetadata(DocumentArchive.CONTENT_SHA256_METADATA, contentSha256)
                .build();
        SaveDocumentResponse saved;
        try {
            saved = support.documents().saveDocument(save);
        } catch (StatusRuntimeException failure) {
            Recorded winner = support.afterLostRace(intent, failure);
            populateDerivedOutcomes(produced, target.currentBlobs(), winner.unchanged());
            return BridgeEntryResponse.newBuilder()
                    .setVersion(winner.revision().getManifest().getRevision())
                    .addAllOutcomes(outcomes.stream().map(BridgeOutcome.Builder::build).toList())
                    .build();
        }
        populateDerivedOutcomes(produced, target.currentBlobs(), saved.getUnchanged());
        return BridgeEntryResponse.newBuilder()
                .setVersion(saved.getAccession().getRevision())
                .addAllOutcomes(outcomes.stream().map(BridgeOutcome.Builder::build).toList())
                .build();
    }

    private static RenditionDescriptor derivedDescriptor(BridgeKind kind) {
        RenditionDescriptor.Builder descriptor = RenditionDescriptor.newBuilder()
                .setName(Bridges.renditionName(kind))
                .setMediaType(Bridges.mediaType(kind));
        String subject = Bridges.schemaSubject(kind);
        if (!subject.isBlank()) {
            descriptor.setSchemaSubject(subject);
        }
        return descriptor.build();
    }

    private static Blobs.Builder bridgedBlobs(
            List<Blob> currentBlobs, Map<String, DerivedRendition> produced) {
        Blobs.Builder blobs = Blobs.newBuilder();
        Set<String> placed = new HashSet<>();
        for (Blob blob : currentBlobs) {
            DerivedRendition replacement = produced.get(blob.getBlobId());
            if (replacement != null) {
                blobs.addBlob(derivedBlob(blob.getBlobId(), replacement));
            } else {
                blobs.addBlob(carriedStub(blob));
            }
            placed.add(blob.getBlobId());
        }
        for (Map.Entry<String, DerivedRendition> entry : produced.entrySet()) {
            if (!placed.contains(entry.getKey())) {
                blobs.addBlob(derivedBlob(entry.getKey(), entry.getValue()));
            }
        }
        return blobs;
    }

    static Blob.Builder derivedBlob(String blobId, DerivedRendition derived) {
        Blob.Builder blob = Blob.newBuilder()
                .setBlobId(blobId)
                .setData(derived.data());
        RenditionDescriptor rendition = derived.descriptor();
        if (!rendition.getMediaType().isEmpty()) {
            blob.setMimeType(rendition.getMediaType());
        }
        if (!rendition.getSchemaSubject().isEmpty()) {
            blob.setSchemaSubject(rendition.getSchemaSubject());
        }
        ContentProfile profile = derived.derivation().profile();
        if (profile != null) {
            blob.setMetadata(Struct.newBuilder()
                    .putFields(
                            ArchiveClassifications.CONTENT_PROFILE_FIELD,
                            ArchiveClassifications.encodeContentProfile(profile)));
        }
        return blob;
    }

    private static void populateDerivedOutcomes(
            Map<String, DerivedRendition> produced, List<Blob> currentBlobs, boolean wholeSaveUnchanged) {
        for (Map.Entry<String, DerivedRendition> entry : produced.entrySet()) {
            DerivedRendition item = entry.getValue();
            boolean unchanged = wholeSaveUnchanged || derivedRenditionUnchanged(entry.getKey(), item, currentBlobs);
            item.outcome().setStatus(
                    unchanged ? BridgeStatus.BRIDGE_STATUS_UNCHANGED : BridgeStatus.BRIDGE_STATUS_PRODUCED);
            if (item.derivation().degraded()) {
                item.outcome().setDetail(String.join("; ", item.derivation().warnings()));
            }
        }
    }

    static boolean derivedRenditionUnchanged(
            String blobId, DerivedRendition item, List<Blob> currentBlobs) {
        ByteString data = item.data();
        String sha = RenditionReads.sha256Hex(data);
        Blob candidateMeta = derivedBlob(blobId, item).clearData().build();
        for (Blob current : currentBlobs) {
            if (current.getBlobId().equals(blobId)) {
                return current.getSizeBytes() == data.size()
                        && current.getChecksum().equalsIgnoreCase(sha)
                        && carriedStub(current).build().equals(candidateMeta);
            }
        }
        return false;
    }
}
