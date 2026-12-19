package ai.protomolt.proto.graph.worker;

import ai.protomolt.proto.graph.PbRdfCodec;
import ai.protomolt.proto.graph.SnapshotProjector;
import ai.protomolt.proto.graph.SnapshotProjector.View;
import ai.protomolt.proto.graph.spi.GraphProvider.Cancellation;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.DocumentCoordinate;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.EventCheckpoint;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.PublicationIntent;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.RevisionSpec;
import ai.protomolt.proto.graph.spi.RepositoryPublicationContracts.ViewSnapshot;
import ai.protomolt.proto.repo.admission.DocumentAdmissionReservations;
import ai.protomolt.proto.repo.admission.DocumentRetainedConcepts;
import ai.protomolt.proto.repo.admission.DocumentRetainedDefinitions;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetManifestRequest;
import ai.protomolt.proto.repo.v2.GetManifestResponse;
import ai.protomolt.proto.repo.v2.GetSchemaDescriptorRequest;
import ai.protomolt.proto.repo.v2.ListDocumentsRequest;
import ai.protomolt.proto.repo.v2.ListDocumentsResponse;
import ai.protomolt.proto.repo.v2.ListLinksRequest;
import ai.protomolt.proto.repo.v2.ListLinksResponse;
import ai.protomolt.proto.repo.v2.PartData;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartSchemaBinding;
import ai.protomolt.proto.repo.v2.PartSelection;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.ReadDocumentRequest;
import ai.protomolt.proto.repo.v2.ReadDocumentResponse;
import ai.protomolt.proto.repo.v2.ResolvedOccurrence;
import ai.protomolt.proto.repo.v2.RevisionSelector;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.SourceRevision;
import ai.protomolt.proto.skos.SkosConverter;
import ai.protomolt.proto.types.ConceptScheme;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import org.apache.jena.query.Dataset;
import org.apache.jena.query.DatasetFactory;
import org.apache.jena.query.ReadWrite;
import org.apache.jena.rdf.model.Model;

/**
 * Reads exact retained document revisions from {@code DocumentService} and derives
 * {@link ViewSnapshot} RDF graphs using {@link SnapshotProjector} without consulting
 * any live mutable schema registry.
 */
public final class RetainedRevisionReader {
    private static final PartSelector CORE_SELECTOR =
            PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE).build();
    private static final PartSelector PARSED_SELECTOR =
            PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_PARSED).build();

    /** Read port abstracting {@code DocumentService} RPCs. */
    public interface DocumentReadPort {
        GetManifestResponse getManifest(GetManifestRequest request);
        Iterator<ReadDocumentResponse> readDocument(ReadDocumentRequest request);
        ListLinksResponse listLinks(ListLinksRequest request);
        ByteString getSchemaDescriptor(GetSchemaDescriptorRequest request);
        ListDocumentsResponse listDocuments(ListDocumentsRequest request);

        /** Adapts a gRPC {@link DocumentServiceGrpc.DocumentServiceBlockingStub}. */
        static DocumentReadPort overGrpc(DocumentServiceGrpc.DocumentServiceBlockingStub stub) {
            Objects.requireNonNull(stub, "stub");
            return new DocumentReadPort() {
                @Override
                public GetManifestResponse getManifest(GetManifestRequest req) {
                    return stub.getManifest(req);
                }

                @Override
                public Iterator<ReadDocumentResponse> readDocument(ReadDocumentRequest req) {
                    return stub.readDocument(req);
                }

                @Override
                public ListLinksResponse listLinks(ListLinksRequest req) {
                    return stub.listLinks(req);
                }

                @Override
                public ByteString getSchemaDescriptor(GetSchemaDescriptorRequest req) {
                    return stub.getSchemaDescriptor(req).getDescriptorSet();
                }

                @Override
                public ListDocumentsResponse listDocuments(ListDocumentsRequest req) {
                    return stub.listDocuments(req);
                }
            };
        }
    }

    /** Configuration for exact-revision retained snapshot derivation. */
    public record Config(
            String mappingVersion,
            Map<String, String> relationPredicates,
            Set<String> allowedAccounts,
            DocumentRetainedDefinitions.Reader retainedArtifactReader,
            Function<NodeAddress, SkosConverter> schemeConverters) {
        public Config {
            Objects.requireNonNull(mappingVersion, "mappingVersion");
            relationPredicates = Map.copyOf(Objects.requireNonNull(relationPredicates, "relationPredicates"));
            allowedAccounts = Set.copyOf(Objects.requireNonNull(allowedAccounts, "allowedAccounts"));
            if (allowedAccounts.isEmpty()) {
                throw new IllegalArgumentException(
                        "allowedAccounts must explicitly name at least one authorized account");
            }
        }
    }

    /** Result of reading an exact document revision from {@code DocumentService}. */
    public sealed interface RevisionSnapshot
            permits RevisionSnapshot.Ready, RevisionSnapshot.PurgedInRepository {
        record Ready(PublicationIntent intent) implements RevisionSnapshot {}
        record PurgedInRepository(NodeAddress address, long requestedRevision) implements RevisionSnapshot {}
    }

    private final DocumentReadPort readPort;
    private final Config config;
    private final DocumentSchemaAdmission.Limits limits;
    private final DocumentAdmissionReservations reservations;

    /** Constructs a retained revision reader with service-default admission limits. */
    public RetainedRevisionReader(DocumentReadPort readPort, Config config) {
        this(readPort, config, DocumentSchemaAdmission.Limits.SERVICE_DEFAULTS, bytes -> () -> {});
    }

    /** Constructs a retained revision reader with explicit admission limits and reservations. */
    public RetainedRevisionReader(
            DocumentReadPort readPort,
            Config config,
            DocumentSchemaAdmission.Limits limits,
            DocumentAdmissionReservations reservations) {
        this.readPort = Objects.requireNonNull(readPort, "readPort");
        this.config = Objects.requireNonNull(config, "config");
        this.limits = Objects.requireNonNull(limits, "limits");
        this.reservations = Objects.requireNonNull(reservations, "reservations");
    }

    /** Returns true if {@code accountId} is in the explicit projection allowlist. */
    public boolean isAccountAllowed(String accountId) {
        return config.allowedAccounts().contains(accountId);
    }

    /** Returns the configured account allowlist. */
    public Set<String> allowedAccounts() {
        return config.allowedAccounts();
    }

    /** Returns the underlying {@link DocumentReadPort}. */
    public DocumentReadPort readPort() {
        return readPort;
    }

    /** All three view graph IRIs owned by {@code address}. */
    public static List<String> allViewGraphIris(NodeAddress address) {
        return List.of(
                SnapshotProjector.graphIri(address, View.LINKS),
                SnapshotProjector.graphIri(address, View.SCHEME),
                SnapshotProjector.graphIri(address, View.CONCEPTS));
    }

    /** Converts a {@link NodeAddress} to a {@link DocumentCoordinate}. */
    public static DocumentCoordinate toCoordinate(NodeAddress address) {
        return new DocumentCoordinate(
                address.getAccountId(),
                address.getGraphId(),
                address.getGraphAddressId(),
                address.getDocId());
    }

    /**
     * Reads the exact {@code revision} of {@code address} and derives its {@link PublicationIntent}.
     * Distinguishes a purged document ({@code NOT_FOUND} for both exact and current revision)
     * from missing historical data on a live document ({@code DATA_LOSS}).
     */
    public RevisionSnapshot readRevision(
            NodeAddress address,
            long revision,
            String operationId,
            EventCheckpoint checkpoint,
            Cancellation cancellation) {
        Objects.requireNonNull(address, "address");
        if (revision <= 0) {
            throw new IllegalArgumentException("Exact positive revision required: " + revision);
        }
        if (!isAccountAllowed(address.getAccountId())) {
            throw GraphProviderException.permissionDenied(
                    "Account '" + address.getAccountId() + "' is not in projection allowlist");
        }
        cancellation.check();

        RevisionSelector exact = RevisionSelector.newBuilder().setRevision(revision).build();
        GetManifestResponse manifestResp;
        try {
            manifestResp = readPort.getManifest(
                    GetManifestRequest.newBuilder().setAddress(address).setRevision(exact).build());
        } catch (StatusRuntimeException sre) {
            if (sre.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return verifyPurgedOrFailDataLoss(address, revision, sre);
            }
            throw GraphProviderException.fromGrpc(sre);
        }

        DocumentManifest manifest = manifestResp.getManifest();
        if (!manifest.getAddress().equals(address) || manifest.getRevision() != revision) {
            throw new GraphProviderException(Status.Code.DATA_LOSS,
                    "Retained manifest does not match the requested document and revision");
        }
        RevisionValidation validation = manifestResp.getValidation();
        DocumentCoordinate coordinate = toCoordinate(address);
        String guardIri = SnapshotProjector.graphIri(address);
        List<String> allViews = allViewGraphIris(address);

        if (manifest.getTombstone()) {
            return new RevisionSnapshot.Ready(new PublicationIntent(
                    coordinate,
                    guardIri,
                    new RevisionSpec(revision, operationId, config.mappingVersion(), true, allViews),
                    List.of(),
                    checkpoint));
        }

        SourceRevision source = SourceRevision.newBuilder()
                .setAddress(address)
                .setRevision(revision)
                .build();
        List<PartData> parts = readCompleteConceptParts(address, exact, manifest, cancellation);
        ListLinksResponse links = readLinks(address, exact);
        List<ViewSnapshot> derivedViews = deriveViews(
                source, manifest, validation, parts, links, cancellation);

        return new RevisionSnapshot.Ready(new PublicationIntent(
                coordinate,
                guardIri,
                new RevisionSpec(revision, operationId, config.mappingVersion(), false, allViews),
                derivedViews,
                checkpoint));
    }

    private RevisionSnapshot verifyPurgedOrFailDataLoss(
            NodeAddress address, long missingRevision, StatusRuntimeException original) {
        try {
            readPort.getManifest(GetManifestRequest.newBuilder()
                    .setAddress(address)
                    .setRevision(RevisionSelector.newBuilder().setCurrent(true))
                    .build());
            throw new GraphProviderException(
                    Status.Code.DATA_LOSS,
                    "Exact historical revision " + missingRevision + " missing for unpurged document "
                            + address.getDocId(),
                    original);
        } catch (StatusRuntimeException currentErr) {
            if (currentErr.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return new RevisionSnapshot.PurgedInRepository(address, missingRevision);
            }
            throw GraphProviderException.fromGrpc(currentErr);
        }
    }

    private ListLinksResponse readLinks(NodeAddress address, RevisionSelector exact) {
        try {
            return readPort.listLinks(
                    ListLinksRequest.newBuilder().setAddress(address).setRevision(exact).build());
        } catch (StatusRuntimeException sre) {
            throw GraphProviderException.fromGrpc(sre);
        }
    }

    private List<PartData> readCompleteConceptParts(
            NodeAddress address,
            RevisionSelector exact,
            DocumentManifest manifest,
            Cancellation cancellation) {
        Map<PartSelector, PartManifestEntry> expected = collectExpectedManifestParts(manifest);
        var selection = PartSelection.newBuilder()
                .addSelectors(CORE_SELECTOR)
                .addSelectors(PARSED_SELECTOR)
                .build();
        var buffers = new LinkedHashMap<PartSelector, ByteString.Output>();
        var verifiedParts = new LinkedHashMap<PartSelector, ByteString>();
        long totalBufferedBytes = 0L;
        boolean sawComplete = false;
        // Leaving a blocking iterator early does not cancel the server's remaining work.
        var streamContext = Context.current().withCancellation();
        Context parent = streamContext.attach();
        try {
            Iterator<ReadDocumentResponse> stream = readPort.readDocument(
                    ReadDocumentRequest.newBuilder()
                            .setAddress(address)
                            .setRevision(exact)
                            .setSelection(selection)
                            .setAllowOpaque(true)
                            .build());
            cancellation.check();
            if (!stream.hasNext()) {
                throw new GraphProviderException(Status.Code.DATA_LOSS, "Missing ReadDocument manifest");
            }
            var header = stream.next();
            var selectedManifest = manifest.toBuilder();
            for (var part : selectedManifest.getPartsBuilderList()) {
                part.setContentIncluded(expected.containsKey(part.getSelector()));
            }
            if (!header.hasManifest() || !header.getManifest().equals(selectedManifest.build())) {
                throw new GraphProviderException(
                        Status.Code.DATA_LOSS, "ReadDocument must start with the selected revision manifest");
            }
            while (stream.hasNext()) {
                cancellation.check();
                ReadDocumentResponse frame = stream.next();
                if (sawComplete) {
                    throw new GraphProviderException(
                            Status.Code.DATA_LOSS,
                            "Unexpected trailing frame after ReadComplete in ReadDocument stream");
                }
                if (frame.hasPartData()) {
                    totalBufferedBytes = acceptPartFrame(
                            frame.getPartData(), expected, buffers, verifiedParts, totalBufferedBytes);
                } else if (frame.hasComplete()) {
                    sawComplete = true;
                } else {
                    throw new GraphProviderException(
                            Status.Code.DATA_LOSS, "Expected PartData or ReadComplete after the manifest");
                }
            }
        } catch (StatusRuntimeException sre) {
            throw GraphProviderException.fromGrpc(sre);
        } catch (IOException ioe) {
            throw new GraphProviderException(Status.Code.INTERNAL, "Failed buffering PartData", ioe);
        } finally {
            streamContext.detach(parent);
            streamContext.cancel(null);
        }

        if (!sawComplete) {
            throw new GraphProviderException(
                    Status.Code.DATA_LOSS, "ReadDocument stream ended without ReadComplete frame");
        }
        return finalizeExpectedParts(expected.keySet(), verifiedParts);
    }

    private Map<PartSelector, PartManifestEntry> collectExpectedManifestParts(DocumentManifest manifest) {
        var expected = new LinkedHashMap<PartSelector, PartManifestEntry>();
        var seen = new LinkedHashSet<PartSelector>();
        long totalDeclared = 0L;
        for (PartManifestEntry entry : manifest.getPartsList()) {
            PartSelector sel = entry.getSelector();
            if (!sel.equals(CORE_SELECTOR) && !sel.equals(PARSED_SELECTOR)) {
                continue;
            }
            if (!seen.add(sel)) {
                throw new GraphProviderException(Status.Code.DATA_LOSS, "Duplicate part in manifest: " + sel);
            }
            if (entry.getState() != PartState.PART_STATE_PRESENT) {
                continue;
            }
            long declaredSize = entry.getSizeBytes();
            if (declaredSize < 0L) {
                throw new GraphProviderException(
                        Status.Code.DATA_LOSS, "Negative manifest size for " + sel);
            }
            if (declaredSize > limits.maxFragmentBytes()) {
                throw GraphProviderException.resourceExhausted(
                        "Manifest part size " + declaredSize + " exceeds maxFragmentBytes "
                                + limits.maxFragmentBytes() + " for " + sel);
            }
            totalDeclared += declaredSize;
            if (totalDeclared > limits.maxDecodedBytes()) {
                throw GraphProviderException.resourceExhausted(
                        "Cumulative manifest part size " + totalDeclared + " exceeds maxDecodedBytes "
                                + limits.maxDecodedBytes());
            }
            expected.put(sel, entry);
        }
        return expected;
    }

    private long acceptPartFrame(
            PartData pd,
            Map<PartSelector, PartManifestEntry> expected,
            Map<PartSelector, ByteString.Output> buffers,
            Map<PartSelector, ByteString> verifiedParts,
            long totalBufferedBytes) throws IOException {
        PartSelector sel = pd.getSelector();
        PartManifestEntry entry = expected.get(sel);
        if (entry == null) {
            throw new GraphProviderException(
                    Status.Code.DATA_LOSS, "Unexpected or unrequested PartData selector: " + sel);
        }
        if (verifiedParts.containsKey(sel)) {
            throw new GraphProviderException(
                    Status.Code.DATA_LOSS, "Trailing PartData frame after final chunk for " + sel);
        }
        ByteString.Output out = buffers.computeIfAbsent(sel, ignored -> ByteString.newOutput());
        if (pd.getOffset() != out.size()) {
            throw new GraphProviderException(
                    Status.Code.DATA_LOSS, "Non-contiguous PartData frame offset for " + sel);
        }
        long chunkLen = pd.getData().size();
        long nextPartSize = (long) out.size() + chunkLen;
        long nextTotalSize = totalBufferedBytes + chunkLen;
        if (nextPartSize > limits.maxFragmentBytes()) {
            throw GraphProviderException.resourceExhausted(
                    "PartData size " + nextPartSize + " exceeds maxFragmentBytes "
                            + limits.maxFragmentBytes() + " for " + sel);
        }
        if (nextTotalSize > limits.maxDecodedBytes()) {
            throw GraphProviderException.resourceExhausted(
                    "Cumulative PartData size " + nextTotalSize + " exceeds maxDecodedBytes "
                            + limits.maxDecodedBytes());
        }
        if (nextPartSize > entry.getSizeBytes()) {
            throw new GraphProviderException(
                    Status.Code.DATA_LOSS,
                    "PartData size " + nextPartSize + " exceeds manifest declared size "
                            + entry.getSizeBytes() + " for " + sel);
        }
        pd.getData().writeTo(out);
        if (pd.getLast()) {
            ByteString bytes = verifyPartBytes(sel, entry, out.toByteString());
            verifiedParts.put(sel, bytes);
            buffers.remove(sel);
        }
        return nextTotalSize;
    }

    private static List<PartData> finalizeExpectedParts(
            Set<PartSelector> expected, Map<PartSelector, ByteString> verifiedParts) {
        var completeParts = new ArrayList<PartData>(expected.size());
        for (PartSelector sel : expected) {
            ByteString bytes = verifiedParts.get(sel);
            if (bytes == null) {
                throw new GraphProviderException(
                        Status.Code.DATA_LOSS, "Missing final PartData frame for " + sel);
            }
            completeParts.add(PartData.newBuilder()
                    .setSelector(sel)
                    .setOffset(0L)
                    .setData(bytes)
                    .setLast(true)
                    .build());
        }
        return completeParts;
    }

    private static ByteString verifyPartBytes(
            PartSelector sel, PartManifestEntry entry, ByteString bytes) {
        if (bytes.size() != entry.getSizeBytes() || !sha256Hex(bytes).equals(entry.getSha256())) {
            throw new GraphProviderException(
                    Status.Code.DATA_LOSS, "PartData digest or length mismatch for " + sel);
        }
        return bytes;
    }

    private List<ViewSnapshot> deriveViews(
            SourceRevision source,
            DocumentManifest manifest,
            RevisionValidation validation,
            List<PartData> parts,
            ListLinksResponse links,
            Cancellation cancellation) {
        Set<String> pairings = new LinkedHashSet<>();
        config.relationPredicates().forEach((rel, iri) -> pairings.add(rel + "->" + iri));
        String rootIri = SnapshotProjector.sourceIri(source);

        Dataset scratch = DatasetFactory.createTxnMem();
        try {
            SnapshotProjector projector = new SnapshotProjector(
                    scratch,
                    config.mappingVersion(),
                    config.relationPredicates(),
                    (src, snap, ev, occ) -> cancellation.check());

            PartSchemaBinding coreBinding = validation.getPartSchemasList().stream()
                    .filter(b -> b.getPart().equals(CORE_SELECTOR))
                    .findFirst()
                    .orElseThrow(() -> new GraphProviderException(
                            Status.Code.DATA_LOSS, "Missing retained CORE schema binding"));
            List<ResolvedOccurrence> coreOccurrences = validation.getResolvedOccurrencesList().stream()
                    .filter(o -> o.getOccurrence().getPart().equals(CORE_SELECTOR))
                    .toList();
            SnapshotProjector.Evidence coreEvidence =
                    new SnapshotProjector.Evidence(coreBinding, coreOccurrences);

            projector.replaceLinks(source, links, coreEvidence);

            if (config.retainedArtifactReader() != null) {
                DocumentRetainedConcepts conceptReader = new DocumentRetainedConcepts(
                        config.retainedArtifactReader(),
                        limits,
                        reservations,
                        cancellation::check);
                projector.replaceConcepts(source, manifest, validation, parts, conceptReader);
            } else {
                RetainedDescriptorConceptProjector.projectConcepts(
                        scratch,
                        readPort,
                        new RetainedDescriptorConceptProjector.FallbackInput(
                                source,
                                config.mappingVersion(),
                                config.relationPredicates(),
                                parts,
                                manifest),
                        validation,
                        cancellation);
            }

            maybeProjectRetainedScheme(projector, source, parts, coreEvidence);

            var snapshots = new ArrayList<ViewSnapshot>();
            scratch.begin(ReadWrite.READ);
            try {
                for (View view : View.values()) {
                    String viewIri = SnapshotProjector.graphIri(source.getAddress(), view);
                    if (scratch.containsNamedModel(viewIri)) {
                        List<RdfTriple> triples = extractTriples(scratch.getNamedModel(viewIri));
                        snapshots.add(new ViewSnapshot(view.kind(), viewIri, rootIri, pairings, triples));
                    }
                }
            } finally {
                scratch.end();
            }
            return snapshots;
        } finally {
            scratch.close();
        }
    }

    private void maybeProjectRetainedScheme(
            SnapshotProjector projector,
            SourceRevision source,
            List<PartData> parts,
            SnapshotProjector.Evidence coreEvidence) {
        if (config.schemeConverters() == null) {
            return;
        }
        SkosConverter converter = config.schemeConverters().apply(source.getAddress());
        if (converter == null) {
            return;
        }
        String schemeTypeName = ConceptScheme.getDescriptor().getFullName();
        PartData corePart = parts.stream()
                .filter(p -> p.getSelector().equals(CORE_SELECTOR))
                .findFirst()
                .orElse(null);
        if (corePart == null) {
            return;
        }
        for (ResolvedOccurrence occ : coreEvidence.occurrences()) {
            String typeName = RetainedDescriptorConceptProjector.typeNameFromUrl(
                    occ.getSchema().getTypeUrl());
            if (!schemeTypeName.equals(typeName)) {
                continue;
            }
            try {
                Document coreDoc = Document.parseFrom(corePart.getData());
                Any rawAny = RetainedDescriptorConceptProjector.locateAny(
                        coreDoc,
                        occ.getOccurrence().getStepsList(),
                        null,
                        ExtensionRegistry.getEmptyRegistry());
                if (rawAny.getValue().size() != occ.getPayloadLength()
                        || !sha256Hex(rawAny.getValue()).equals(occ.getPayloadSha256())) {
                    throw new GraphProviderException(
                            Status.Code.DATA_LOSS, "Retained ConceptScheme payload digest mismatch");
                }
                ConceptScheme scheme = ConceptScheme.parseFrom(rawAny.getValue());
                projector.replaceScheme(source, scheme, coreEvidence, occ, converter);
            } catch (InvalidProtocolBufferException ex) {
                throw new GraphProviderException(
                        Status.Code.DATA_LOSS, "Corrupt retained ConceptScheme occurrence", ex);
            }
        }
    }

    private static List<RdfTriple> extractTriples(Model model) {
        var list = new ArrayList<RdfTriple>();
        var iter = model.getGraph().find();
        try {
            while (iter.hasNext()) {
                list.add(PbRdfCodec.fromJenaTriple(iter.next()));
            }
        } finally {
            iter.close();
        }
        return list;
    }

    private static String sha256Hex(ByteString data) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(data.asReadOnlyByteBuffer());
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError("SHA-256 unavailable", e);
        }
    }
}
