package ai.protomolt.proto.repo.archive;

import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.BLOBS_ONLY;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.CORE_AND_BLOBS;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.MAX_CONCURRENT_DOCUMENT_READS;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.STATS_SCAN_PAGE_SIZE;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.current;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.pageSize;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.requireValid;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.requireValidView;
import static ai.protomolt.proto.repo.archive.DocumentArchiveSupport.revision;

import ai.protomolt.proto.asset.v1.ClassificationState;
import ai.protomolt.proto.repo.archive.v1.Archive;
import ai.protomolt.proto.repo.archive.v1.ArchiveStats;
import ai.protomolt.proto.repo.archive.v1.ClassificationStateCount;
import ai.protomolt.proto.repo.archive.v1.CreateArchiveRequest;
import ai.protomolt.proto.repo.archive.v1.CreateArchiveResponse;
import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.GetArchiveRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveResponse;
import ai.protomolt.proto.repo.archive.v1.GetArchiveStatsRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveStatsResponse;
import ai.protomolt.proto.repo.archive.v1.GetEntryManifestRequest;
import ai.protomolt.proto.repo.archive.v1.GetEntryManifestResponse;
import ai.protomolt.proto.repo.archive.v1.GetEntryRequest;
import ai.protomolt.proto.repo.archive.v1.GetEntryResponse;
import ai.protomolt.proto.repo.archive.v1.ListArchivesRequest;
import ai.protomolt.proto.repo.archive.v1.ListArchivesResponse;
import ai.protomolt.proto.repo.archive.v1.ListEntriesRequest;
import ai.protomolt.proto.repo.archive.v1.ListEntriesResponse;
import ai.protomolt.proto.repo.archive.v1.ListVersionsRequest;
import ai.protomolt.proto.repo.archive.v1.ListVersionsResponse;
import ai.protomolt.proto.repo.archive.v1.ReadRenditionRequest;
import ai.protomolt.proto.repo.archive.v1.RenditionContent;
import ai.protomolt.proto.repo.archive.v1.RenditionDescriptor;
import ai.protomolt.proto.repo.archive.v1.RenditionManifestEntry;
import ai.protomolt.proto.repo.archive.v1.RenditionState;
import ai.protomolt.proto.repo.archive.v1.RenditionStats;
import ai.protomolt.proto.repo.archive.v1.VersionManifest;
import ai.protomolt.proto.repo.archive.v1.VersioningPolicy;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentFilter;
import ai.protomolt.proto.repo.v2.DocumentSummary;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.ListDocumentsRequest;
import ai.protomolt.proto.repo.v2.ListDocumentsResponse;
import ai.protomolt.proto.repo.v2.ListRevisionsRequest;
import ai.protomolt.proto.repo.v2.ListRevisionsResponse;
import ai.protomolt.proto.repo.v2.MetadataMatch;
import ai.protomolt.proto.repo.v2.PartSelection;
import ai.protomolt.proto.repo.v2.ReadBlobRequest;
import ai.protomolt.proto.repo.v2.ReadBlobResponse;
import ai.protomolt.proto.repo.v2.ReadDocumentRequest;
import ai.protomolt.proto.repo.v2.ReadDocumentResponse;
import ai.protomolt.proto.repo.v2.RevisionSummary;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;

/**
 * Archive definition management, exact archive statistics, manifest and bounded
 * unary entry reads, rendition read planning, and entry/version listing for
 * {@link DocumentArchive}.
 */
final class DocumentArchiveReads {

    private final DocumentArchiveSupport support;
    private final long maxUnaryGetBytes;

    DocumentArchiveReads(DocumentArchiveSupport support, long maxUnaryGetBytes) {
        this.support = support;
        this.maxUnaryGetBytes = maxUnaryGetBytes;
    }

    CreateArchiveResponse createArchive(CreateArchiveRequest request) {
        requireValid(request);
        Archive archive = request.getArchive();
        if (archive.getVersioning() != VersioningPolicy.VERSIONING_POLICY_NONE
                && archive.getVersioning() != VersioningPolicy.VERSIONING_POLICY_RETAINED) {
            throw ArchiveErrors.invalid(
                    "archive.versioning", "must be NONE or RETAINED; nothing is assumed");
        }
        Archive created = support.bindings().create(archive, support.now());
        requireValidView(created);
        return CreateArchiveResponse.newBuilder().setArchive(created).build();
    }

    GetArchiveResponse getArchive(GetArchiveRequest request) {
        requireValid(request);
        Archive archive = support.bindings().get(request.getAccountId(), request.getArchive())
                .orElseThrow(() -> ArchiveErrors.notFound(
                        "Account " + request.getAccountId() + " has no archive " + request.getArchive()));
        requireValidView(archive);
        return GetArchiveResponse.newBuilder().setArchive(archive).build();
    }

    ListArchivesResponse listArchives(ListArchivesRequest request) {
        requireValid(request);
        ArchiveBindings.Page page = support.bindings().list(
                request.getAccountId(), pageSize(request.getLimit()), request.getContinuationToken());
        ListArchivesResponse.Builder response = ListArchivesResponse.newBuilder()
                .setNextContinuationToken(page.nextContinuationToken());
        for (Archive archive : page.archives()) {
            requireValidView(archive);
            response.addArchives(archive);
        }
        return response.build();
    }

    GetArchiveStatsResponse getArchiveStats(GetArchiveStatsRequest request) {
        requireValid(request);
        ArchiveBinding binding = support.binding(request.getAccountId(), request.getArchive());
        boolean currentOnly = binding.versioning() == VersioningPolicy.VERSIONING_POLICY_NONE;
        StatsTotals totals = new StatsTotals();

        String pageToken = "";
        do {
            ListDocumentsResponse page = support.documents().listDocuments(ListDocumentsRequest.newBuilder()
                    .setAccountId(binding.accountId())
                    .setGraphId(ArchiveCoordinates.graphId(binding.accountId()))
                    .setGraphAddressId(binding.archive())
                    .setPageSize(STATS_SCAN_PAGE_SIZE)
                    .setPageToken(pageToken)
                    .build());
            List<DocumentSummary> rows = page.getDocumentsList();
            List<GetDocumentResponse> currentDocs = fetchCurrentDocuments(rows);
            for (int i = 0; i < rows.size(); i++) {
                accumulateEntryStats(
                        totals, currentOnly, rows.get(i), support.views().manifest(currentDocs.get(i)));
            }
            pageToken = page.getNextPageToken();
        } while (!pageToken.isEmpty());

        return GetArchiveStatsResponse.newBuilder()
                .setStats(totals.buildStats(binding))
                .build();
    }

    private void accumulateEntryStats(
            StatsTotals totals, boolean currentOnly, DocumentSummary row, VersionManifest currentManifest) {
        totals.totalEntries++;
        totals.currentBytes += currentManifest.getTotalBytes();
        ClassificationState state = currentManifest.hasMetadataSnapshot()
                        && currentManifest.getMetadataSnapshot().hasClassification()
                ? currentManifest.getMetadataSnapshot().getClassification().getState()
                : ClassificationState.CLASSIFICATION_STATE_UNCLASSIFIED;
        if (state == ClassificationState.CLASSIFICATION_STATE_UNSPECIFIED) {
            state = ClassificationState.CLASSIFICATION_STATE_UNCLASSIFIED;
        }
        totals.stateTotals.merge(state, 1L, Long::sum);
        if (currentOnly || row.getRevision() <= 1L) {
            totals.totalVersions++;
            totals.retainedBytes += currentManifest.getTotalBytes();
            for (RenditionManifestEntry entry : currentManifest.getRenditionsList()) {
                if (entry.getState() == RenditionState.RENDITION_STATE_PRESENT) {
                    accumulateRendition(totals.renditionTotals, entry);
                }
            }
            return;
        }
        EntryVersionAccounting accounting =
                accountRetainedEntry(row.getAddress(), row.getRevision(), currentManifest);
        totals.totalVersions += accounting.versions();
        totals.retainedBytes += accounting.retainedBytes();
        for (RenditionManifestEntry entry : accounting.uniqueObjects()) {
            accumulateRendition(totals.renditionTotals, entry);
        }
    }

    private static final class StatsTotals {
        long totalEntries;
        long totalVersions;
        long currentBytes;
        long retainedBytes;
        final Map<String, long[]> renditionTotals = new TreeMap<>();
        final Map<ClassificationState, Long> stateTotals = new EnumMap<>(ClassificationState.class);

        ArchiveStats.Builder buildStats(ArchiveBinding binding) {
            ArchiveStats.Builder stats = ArchiveStats.newBuilder()
                    .setAccountId(binding.accountId())
                    .setArchive(binding.archive())
                    .setEntries(totalEntries)
                    .setVersions(totalVersions)
                    .setRetainedBytes(retainedBytes)
                    .setCurrentBytes(currentBytes);
            for (Map.Entry<String, long[]> entry : renditionTotals.entrySet()) {
                long[] counts = entry.getValue();
                if (counts[0] == 0L && counts[1] == 0L) {
                    continue;
                }
                stats.addRenditions(RenditionStats.newBuilder()
                        .setRenditionName(entry.getKey())
                        .setObjectCount(counts[0])
                        .setTotalBytes(counts[1]));
            }
            for (Map.Entry<ClassificationState, Long> entry : stateTotals.entrySet()) {
                if (entry.getValue() > 0L) {
                    stats.addClassificationStates(ClassificationStateCount.newBuilder()
                            .setState(entry.getKey())
                            .setCount(entry.getValue()));
                }
            }
            return stats;
        }
    }

    private static void accumulateRendition(
            Map<String, long[]> renditionTotals, RenditionManifestEntry entry) {
        long[] counts = renditionTotals.computeIfAbsent(
                entry.getRendition().getName(), ignored -> new long[2]);
        counts[0] += 1L;
        counts[1] += entry.getSizeBytes();
    }

    private record EntryVersionAccounting(
            long versions, long retainedBytes, List<RenditionManifestEntry> uniqueObjects) {}

    private EntryVersionAccounting accountRetainedEntry(
            NodeAddress address, long currentRevision, VersionManifest currentManifest) {
        Map<String, RenditionManifestEntry> unique = new LinkedHashMap<>();
        indexPresentRenditions(unique, currentManifest);
        long versions = 0L;
        String pageToken = "";
        do {
            ListRevisionsResponse revisions = support.documents().listRevisions(ListRevisionsRequest.newBuilder()
                    .setAddress(address)
                    .setPageSize(STATS_SCAN_PAGE_SIZE)
                    .setPageToken(pageToken)
                    .build());
            List<GetDocumentRequest> historicalReads = new ArrayList<>();
            for (RevisionSummary rev : revisions.getRevisionsList()) {
                if (rev.getTombstone()) {
                    continue;
                }
                versions++;
                if (rev.getRevision() != currentRevision) {
                    historicalReads.add(GetDocumentRequest.newBuilder()
                            .setAddress(address)
                            .setRevision(revision(rev.getRevision()))
                            .setSelection(BLOBS_ONLY)
                            .build());
                }
            }
            for (GetDocumentResponse historical : fetchDocuments(historicalReads)) {
                indexPresentRenditions(unique, support.views().manifest(historical));
            }
            pageToken = revisions.getNextPageToken();
        } while (!pageToken.isEmpty());
        long retainedBytes = 0L;
        for (RenditionManifestEntry entry : unique.values()) {
            retainedBytes += entry.getSizeBytes();
        }
        return new EntryVersionAccounting(
                Math.max(1L, versions), retainedBytes, List.copyOf(unique.values()));
    }

    private static void indexPresentRenditions(
            Map<String, RenditionManifestEntry> unique, VersionManifest manifest) {
        for (RenditionManifestEntry entry : manifest.getRenditionsList()) {
            if (entry.getState() == RenditionState.RENDITION_STATE_PRESENT) {
                String key = entry.getRendition().getName()
                        + '\0' + entry.getRendition().getSubKey()
                        + '\0' + entry.getSha256();
                unique.putIfAbsent(key, entry);
            }
        }
    }

    DocumentArchive.ServedEntry readEntryDocument(EntryAddress entryAddress, long version) {
        ArchiveBinding binding = support.binding(entryAddress);
        NodeAddress address = ArchiveCoordinates.address(entryAddress);
        GetDocumentResponse current = support.read(address, current(), CORE_AND_BLOBS);
        GetDocumentResponse served = support.served(binding, address, current, version);
        return new DocumentArchive.ServedEntry(binding, address, current, served);
    }

    GetEntryManifestResponse getEntryManifest(GetEntryManifestRequest request) {
        requireValid(request);
        DocumentArchive.ServedEntry entry = readEntryDocument(request.getAddress(), request.getVersion());
        return GetEntryManifestResponse.newBuilder()
                .setInfo(support.views().entryInfo(entry.current()))
                .setManifest(support.views().manifest(entry.served()))
                .build();
    }

    GetEntryResponse getEntry(GetEntryRequest request) {
        requireValid(request);
        DocumentArchive.ServedEntry entry = readEntryDocument(request.getAddress(), request.getVersion());
        VersionManifest manifest = support.views().manifest(entry.served());
        Set<String> wanted = new HashSet<>(request.getRenditionsList());
        GetEntryResponse.Builder response = GetEntryResponse.newBuilder()
                .setInfo(support.views().entryInfo(entry.current()))
                .setManifest(manifest);
        long cumulativeBytes = 0L;
        for (RenditionManifestEntry row : manifest.getRenditionsList()) {
            if (row.getState() != RenditionState.RENDITION_STATE_PRESENT
                    || (!wanted.isEmpty() && !wanted.contains(row.getRendition().getName()))) {
                continue;
            }
            long rowSize = row.getSizeBytes();
            if (rowSize > maxUnaryGetBytes || cumulativeBytes > maxUnaryGetBytes - rowSize) {
                throw unaryByteLimitExceeded(
                        request.getAddress().getEntryId(),
                        manifest.getVersion(),
                        row.getRendition(),
                        cumulativeBytes + rowSize);
            }
            ByteString data = readWhole(
                    entry.address(),
                    manifest.getVersion(),
                    row,
                    maxUnaryGetBytes - cumulativeBytes,
                    request.getAddress().getEntryId());
            cumulativeBytes += data.size();
            response.addRenditions(RenditionContent.newBuilder()
                    .setRendition(row.getRendition())
                    .setData(data));
        }
        return response.build();
    }

    private StatusRuntimeException unaryByteLimitExceeded(
            String entryId, long version, RenditionDescriptor rendition, long requestedBytes) {
        String name = ArchiveCoordinates.blobId(rendition.getName(), rendition.getSubKey());
        return Status.RESOURCE_EXHAUSTED
                .withDescription("GetEntry for entry " + entryId + " at version " + version
                        + " exceeds the unary response limit of " + maxUnaryGetBytes
                        + " bytes at rendition " + name + " (" + requestedBytes
                        + " bytes); stream large renditions with ReadRendition")
                .asRuntimeException();
    }

    RenditionReads.Plan planRead(ReadRenditionRequest request) {
        requireValid(request);
        ArchiveBinding binding = support.binding(request.getAddress());
        NodeAddress address = ArchiveCoordinates.address(request.getAddress());
        GetDocumentResponse served;
        if (request.getVersion() == 0) {
            served = support.read(address, current(), BLOBS_ONLY);
        } else {
            GetDocumentResponse current = support.read(address, current(), BLOBS_ONLY);
            served = support.served(binding, address, current, request.getVersion());
        }
        VersionManifest manifest = support.views().manifest(served);
        RenditionManifestEntry row = manifest.getRenditionsList().stream()
                .filter(candidate -> candidate.getRendition().getName().equals(request.getRendition())
                        && candidate.getRendition().getSubKey().equals(request.getSubKey()))
                .findFirst()
                .orElseThrow(() -> ArchiveErrors.notFound("Version " + manifest.getVersion() + " of entry "
                        + request.getAddress().getEntryId() + " has no rendition " + rowName(request)));
        if (row.getState() != RenditionState.RENDITION_STATE_PRESENT) {
            throw ArchiveErrors.failedPrecondition("Rendition " + rowName(request) + " of version "
                    + manifest.getVersion() + " is " + row.getState() + "; its bytes are not readable");
        }
        long size = row.getSizeBytes();
        if (request.getOffset() > size || request.getLength() > size - request.getOffset()) {
            throw ArchiveErrors.invalid("offset, length", "requested byte range [" + request.getOffset() + ", +"
                    + request.getLength() + ") lies outside the " + size + "-byte rendition");
        }
        long length = request.getLength() == 0 ? size - request.getOffset() : request.getLength();
        return new RenditionReads.Plan(address, manifest.getVersion(), row, request.getOffset(), length);
    }

    private static String rowName(ReadRenditionRequest request) {
        return ArchiveCoordinates.blobId(request.getRendition(), request.getSubKey());
    }

    ListVersionsResponse listVersions(ListVersionsRequest request) {
        requireValid(request);
        ArchiveBinding binding = support.binding(request.getAddress());
        NodeAddress address = ArchiveCoordinates.address(request.getAddress());
        boolean currentOnly = binding.versioning() == VersioningPolicy.VERSIONING_POLICY_NONE;
        if (currentOnly && !request.getContinuationToken().isEmpty()) {
            throw ArchiveErrors.invalid("continuation_token", "archive " + binding.archive()
                    + " keeps VERSIONING_POLICY_NONE and lists one version; there is no next page");
        }
        ListRevisionsResponse revisions = support.documents().listRevisions(ListRevisionsRequest.newBuilder()
                .setAddress(address)
                .setPageSize(currentOnly ? 1 : pageSize(request.getLimit()))
                .setPageToken(request.getContinuationToken())
                .build());
        ListVersionsResponse.Builder response = ListVersionsResponse.newBuilder();
        revisions.getRevisionsList().forEach(rev -> response.addSummaries(support.views().summary(rev)));
        if (!currentOnly) {
            response.setNextContinuationToken(revisions.getNextPageToken());
        }
        return response.build();
    }

    ListEntriesResponse listEntries(ListEntriesRequest request) {
        requireValid(request);
        ArchiveBinding binding = support.binding(request.getAccountId(), request.getArchive());
        DocumentFilter filter = null;
        if (request.getClassificationState() != ClassificationState.CLASSIFICATION_STATE_UNSPECIFIED) {
            filter = DocumentFilter.newBuilder()
                    .addMetadata(MetadataMatch.newBuilder()
                            .setKey(ArchiveClassifications.CLASSIFICATION_STATE_METADATA_KEY)
                            .setValue(request.getClassificationState().name()))
                    .build();
        }
        ListDocumentsRequest.Builder listReq = ListDocumentsRequest.newBuilder()
                .setAccountId(binding.accountId())
                .setGraphId(ArchiveCoordinates.graphId(binding.accountId()))
                .setGraphAddressId(binding.archive())
                .setPageSize(pageSize(request.getLimit()))
                .setPageToken(request.getContinuationToken());
        if (filter != null) {
            listReq.setFilter(filter);
        }
        ListDocumentsResponse page = support.documents().listDocuments(listReq.build());
        long totalCount = request.getContinuationToken().isEmpty() && page.getNextPageToken().isEmpty()
                ? page.getDocumentsCount()
                : countLiveEntries(binding, filter);
        ListEntriesResponse.Builder response = ListEntriesResponse.newBuilder()
                .setNextContinuationToken(page.getNextPageToken())
                .setTotalCount(totalCount);
        List<DocumentSummary> rows = page.getDocumentsList();
        for (DocumentSummary row : rows) {
            response.addEntries(support.views().entryInfo(row));
        }
        if (request.getIncludeManifests() && !rows.isEmpty()) {
            for (GetDocumentResponse doc : fetchCurrentDocuments(rows)) {
                response.addManifests(support.views().manifest(doc));
            }
        }
        return response.build();
    }

    private long countLiveEntries(ArchiveBinding binding, DocumentFilter filter) {
        long count = 0L;
        String pageToken = "";
        do {
            ListDocumentsRequest.Builder listReq = ListDocumentsRequest.newBuilder()
                    .setAccountId(binding.accountId())
                    .setGraphId(ArchiveCoordinates.graphId(binding.accountId()))
                    .setGraphAddressId(binding.archive())
                    .setPageSize(STATS_SCAN_PAGE_SIZE)
                    .setPageToken(pageToken);
            if (filter != null) {
                listReq.setFilter(filter);
            }
            ListDocumentsResponse page = support.documents().listDocuments(listReq.build());
            count += page.getDocumentsCount();
            pageToken = page.getNextPageToken();
        } while (!pageToken.isEmpty());
        return count;
    }

    private List<GetDocumentResponse> fetchCurrentDocuments(List<DocumentSummary> rows) {
        if (rows.isEmpty()) {
            return List.of();
        }
        List<GetDocumentRequest> requests = new ArrayList<>(rows.size());
        for (DocumentSummary row : rows) {
            requests.add(GetDocumentRequest.newBuilder()
                    .setAddress(row.getAddress())
                    .setRevision(revision(row.getRevision()))
                    .setSelection(CORE_AND_BLOBS)
                    .build());
        }
        return fetchDocuments(requests);
    }

    private List<GetDocumentResponse> fetchDocuments(List<GetDocumentRequest> requests) {
        List<GetDocumentResponse> results = new ArrayList<>(requests.size());
        for (int offset = 0; offset < requests.size(); offset += MAX_CONCURRENT_DOCUMENT_READS) {
            List<ListenableFuture<GetDocumentResponse>> batch = new ArrayList<>();
            try {
                int end = Math.min(requests.size(), offset + MAX_CONCURRENT_DOCUMENT_READS);
                for (int i = offset; i < end; i++) {
                    batch.add(support.futureDocuments().getDocument(requests.get(i)));
                }
                results.addAll(awaitAll(batch));
            } finally {
                for (ListenableFuture<GetDocumentResponse> future : batch) {
                    if (!future.isDone()) {
                        future.cancel(true);
                    }
                }
            }
        }
        return results;
    }

    private static List<GetDocumentResponse> awaitAll(
            List<ListenableFuture<GetDocumentResponse>> futures) {
        try {
            return Futures.allAsList(futures).get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED
                    .withDescription("Interrupted while reading archive entry manifests")
                    .withCause(interrupted)
                    .asRuntimeException();
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof StatusRuntimeException status) {
                throw status;
            }
            if (failure.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw Status.INTERNAL.withCause(failure.getCause()).asRuntimeException();
        }
    }

    private ByteString readWhole(
            NodeAddress address,
            long version,
            RenditionManifestEntry row,
            long remainingByteBudget,
            String entryId) {
        List<ByteString> chunks = new ArrayList<>();
        try (Context.CancellableContext callContext = Context.current().withCancellation()) {
            callContext.run(() -> {
                long[] readBytes = {0L};
                if (row.getRendition().getName().equals(ArchiveCoordinates.PARSED)) {
                    Iterator<ReadDocumentResponse> frames = support.documents().readDocument(
                            ReadDocumentRequest.newBuilder()
                                    .setAddress(address)
                                    .setRevision(revision(version))
                                    .setSelection(PartSelection.newBuilder()
                                            .addSelectors(ArchiveCoordinates.PARSED_PART))
                                    .build());
                    frames.forEachRemaining(frame -> {
                        if (frame.hasPartData()) {
                            appendChunk(
                                    chunks,
                                    readBytes,
                                    frame.getPartData().getData(),
                                    remainingByteBudget,
                                    new ChunkLimitContext(entryId, version, row.getRendition()));
                        }
                    });
                } else {
                    Iterator<ReadBlobResponse> frames = support.documents().readBlob(
                            ReadBlobRequest.newBuilder()
                                    .setAddress(address)
                                    .setRevision(revision(version))
                                    .setBlobId(ArchiveCoordinates.blobId(
                                            row.getRendition().getName(), row.getRendition().getSubKey()))
                                    .build());
                    frames.forEachRemaining(frame -> {
                        if (frame.hasData()) {
                            appendChunk(
                                    chunks,
                                    readBytes,
                                    frame.getData(),
                                    remainingByteBudget,
                                    new ChunkLimitContext(entryId, version, row.getRendition()));
                        }
                    });
                }
            });
        }
        ByteString data = ByteString.copyFrom(chunks);
        if (data.size() != row.getSizeBytes() || !RenditionReads.sha256Hex(data).equals(row.getSha256())) {
            throw ArchiveErrors.dataLoss("Rendition " + row.getRendition().getName() + " of version " + version
                    + " read back " + data.size() + " bytes that do not match its manifest row", null);
        }
        return data;
    }

    private record ChunkLimitContext(String entryId, long version, RenditionDescriptor rendition) {}

    private void appendChunk(
            List<ByteString> chunks,
            long[] readBytes,
            ByteString chunk,
            long remainingByteBudget,
            ChunkLimitContext context) {
        if (chunk.size() > remainingByteBudget - readBytes[0]) {
            throw unaryByteLimitExceeded(
                    context.entryId(),
                    context.version(),
                    context.rendition(),
                    (maxUnaryGetBytes - remainingByteBudget) + readBytes[0] + chunk.size());
        }
        readBytes[0] += chunk.size();
        chunks.add(chunk);
    }
}
