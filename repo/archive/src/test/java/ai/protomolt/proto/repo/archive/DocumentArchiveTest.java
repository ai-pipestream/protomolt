package ai.protomolt.proto.repo.archive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.protomolt.proto.asset.v1.BridgeKind;
import ai.protomolt.proto.asset.v1.BridgeStatus;
import ai.protomolt.proto.asset.v1.Classification;
import ai.protomolt.proto.asset.v1.ClassificationState;
import ai.protomolt.proto.asset.v1.DelimitedTable;
import ai.protomolt.proto.asset.v1.FormatFact;
import ai.protomolt.proto.asset.v1.HeaderPresence;
import ai.protomolt.proto.asset.v1.PdfDocument;
import ai.protomolt.proto.repo.archive.v1.Archive;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationKind;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationReceipt;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationRequest;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationServiceGrpc;
import ai.protomolt.proto.repo.archive.v1.ArchiveMutationState;
import ai.protomolt.proto.repo.archive.v1.ArchiveStats;
import ai.protomolt.proto.repo.archive.v1.BridgeEntryRequest;
import ai.protomolt.proto.repo.archive.v1.BridgeEntryResponse;
import ai.protomolt.proto.repo.archive.v1.ClassificationStateCount;
import ai.protomolt.proto.repo.archive.v1.ClassifyEntryRequest;
import ai.protomolt.proto.repo.archive.v1.ClassifyEntryResponse;
import ai.protomolt.proto.repo.archive.v1.CreateArchiveRequest;
import ai.protomolt.proto.repo.archive.v1.DeleteEntryRequest;
import ai.protomolt.proto.repo.archive.v1.DeleteRenditionRequest;
import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.GetArchiveMutationRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveRequest;
import ai.protomolt.proto.repo.archive.v1.GetArchiveStatsRequest;
import ai.protomolt.proto.repo.archive.v1.GetEntryRequest;
import ai.protomolt.proto.repo.archive.v1.ListArchivesRequest;
import ai.protomolt.proto.repo.archive.v1.ListEntriesRequest;
import ai.protomolt.proto.repo.archive.v1.ListEntriesResponse;
import ai.protomolt.proto.repo.archive.v1.PruneVersionsRequest;
import ai.protomolt.proto.repo.archive.v1.PutEntryRequest;
import ai.protomolt.proto.repo.archive.v1.RenditionContent;
import ai.protomolt.proto.repo.archive.v1.RenditionDescriptor;
import ai.protomolt.proto.repo.archive.v1.UploadRenditionHeader;
import ai.protomolt.proto.repo.archive.v1.UploadRenditionRequest;
import ai.protomolt.proto.repo.archive.v1.UploadRenditionResponse;
import ai.protomolt.proto.repo.archive.v1.VersioningPolicy;
import ai.protomolt.proto.repo.v1.Blob;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.BlobWrite;
import ai.protomolt.proto.repo.v1.Blobs;
import ai.protomolt.proto.repo.v1.ChecksumType;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.Accession;
import ai.protomolt.proto.repo.v2.BlobHeader;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.DeleteDocumentResponse;
import ai.protomolt.proto.repo.v2.DocumentLookup;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentSummary;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeRequest;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeResponse;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.ListDocumentsRequest;
import ai.protomolt.proto.repo.v2.ListDocumentsResponse;
import ai.protomolt.proto.repo.v2.ListRevisionsRequest;
import ai.protomolt.proto.repo.v2.ListRevisionsResponse;
import ai.protomolt.proto.repo.v2.NoRecordedOutcome;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.ReadBlobRequest;
import ai.protomolt.proto.repo.v2.ReadBlobResponse;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.RejectionReason;
import ai.protomolt.proto.repo.v2.RevisionSummary;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentResponse;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.SaveRejection;
import ai.protomolt.proto.repo.v2.UploadDocumentRequest;
import ai.protomolt.proto.repo.v2.UploadDocumentResponse;
import ai.protomolt.proto.repo.v2.UploadHeader;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link DocumentArchive} and {@link DocumentArchiveBindings} covering
 * unary {@code GetEntry} byte limits (#620), pipelined {@code ListEntries} manifest
 * reads (#621), archive definitions (#627), and archive stats / entry counts (#628).
 */
class DocumentArchiveTest {

    private static final String ACCOUNT = "acct-test";
    private static final String ARCHIVE = "reports";
    private static final Clock FIXED_CLOCK =
            Clock.fixed(Instant.parse("2026-04-19T12:00:00Z"), ZoneOffset.UTC);
    private static final Timestamp NOW =
            Timestamp.newBuilder().setSeconds(1_776_600_000L).build();
    private static final SaveOwner INTAKE_OWNER =
            SaveOwner.newBuilder().setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds")).build();

    private Server server;
    private ManagedChannel channel;

    @AfterEach
    void tearDown() {
        if (channel != null) {
            channel.shutdownNow();
        }
        if (server != null) {
            server.shutdownNow();
        }
    }

    @Test
    void rejectsNonPositiveMaxUnaryGetBytes() throws Exception {
        startService(new DocumentServiceGrpc.DocumentServiceImplBase() {});
        ArchiveBindings bindings = (acct, name) -> Optional.empty();
        assertThatThrownBy(() -> new DocumentArchive(channel, bindings, FIXED_CLOCK, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxUnaryGetBytes");
    }

    @Test
    void unaryGetEntryRejectsOversizedStreamChunkDuringReadWhole() throws Exception {
        ByteString declaredBytes = ByteString.copyFromUtf8("0123456789");
        ByteString oversizedStream = ByteString.copyFromUtf8("0123456789-overflow");
        NodeAddress node = ArchiveCoordinates.address(
                EntryAddress.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE).setEntryId("e1").build());
        GetDocumentResponse stored = documentWithBlob(node, 1L, "original", declaredBytes);

        startService(new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override
            public void getDocument(
                    GetDocumentRequest request, StreamObserver<GetDocumentResponse> responseObserver) {
                responseObserver.onNext(stored);
                responseObserver.onCompleted();
            }

            @Override
            public void readBlob(
                    ReadBlobRequest request, StreamObserver<ReadBlobResponse> responseObserver) {
                responseObserver.onNext(ReadBlobResponse.newBuilder()
                        .setHeader(BlobHeader.getDefaultInstance())
                        .build());
                responseObserver.onNext(
                        ReadBlobResponse.newBuilder().setData(oversizedStream).build());
                responseObserver.onCompleted();
            }
        });

        ArchiveBindings bindings = (acct, name) -> Optional.of(
                new ArchiveBinding(acct, name, "ds", "", VersioningPolicy.VERSIONING_POLICY_RETAINED));
        DocumentArchive archive = new DocumentArchive(
                channel, bindings, FIXED_CLOCK, declaredBytes.size());

        StatusRuntimeException failure = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.getEntry(GetEntryRequest.newBuilder()
                        .setAddress(EntryAddress.newBuilder()
                                .setAccountId(ACCOUNT)
                                .setArchive(ARCHIVE)
                                .setEntryId("e1"))
                        .build()));
        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
        assertThat(failure.getStatus().getDescription()).contains("ReadRendition");
    }

    @Test
    void listEntriesWithIncludeManifestsReadsExactRevisionOncePerRowAndSetsTotalCount() throws Exception {
        AtomicInteger bindingLookups = new AtomicInteger();
        List<GetDocumentRequest> getRequests = new ArrayList<>();
        ByteString body = ByteString.copyFromUtf8("entry-body");
        NodeAddress e1 = ArchiveCoordinates.address(
                EntryAddress.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE).setEntryId("e1").build());
        NodeAddress e2 = ArchiveCoordinates.address(
                EntryAddress.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE).setEntryId("e2").build());

        startService(new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override
            public void listDocuments(
                    ListDocumentsRequest request, StreamObserver<ListDocumentsResponse> responseObserver) {
                responseObserver.onNext(ListDocumentsResponse.newBuilder()
                        .addDocuments(summary(e1, 3L, "Doc 1"))
                        .addDocuments(summary(e2, 5L, "Doc 2"))
                        .build());
                responseObserver.onCompleted();
            }

            @Override
            public void getDocument(
                    GetDocumentRequest request, StreamObserver<GetDocumentResponse> responseObserver) {
                synchronized (getRequests) {
                    getRequests.add(request);
                }
                long rev = request.getAddress().getDocId().equals("e1") ? 3L : 5L;
                responseObserver.onNext(
                        documentWithBlob(request.getAddress(), rev, "original", body));
                responseObserver.onCompleted();
            }
        });

        ArchiveBindings bindings = (acct, name) -> {
            bindingLookups.incrementAndGet();
            return Optional.of(new ArchiveBinding(
                    acct, name, "ds", "", VersioningPolicy.VERSIONING_POLICY_RETAINED));
        };
        DocumentArchive archive = new DocumentArchive(channel, bindings, FIXED_CLOCK);

        ListEntriesResponse response = archive.listEntries(ListEntriesRequest.newBuilder()
                .setAccountId(ACCOUNT)
                .setArchive(ARCHIVE)
                .setIncludeManifests(true)
                .build());

        assertThat(bindingLookups.get()).isEqualTo(1);
        assertThat(response.getTotalCount()).isEqualTo(2L);
        assertThat(response.getEntriesCount()).isEqualTo(2);
        assertThat(response.getManifestsCount()).isEqualTo(2);
        assertThat(getRequests).hasSize(2);
        assertThat(getRequests)
                .allSatisfy(req -> assertThat(req.getRevision().hasRevision()).isTrue());
    }

    @Test
    void statsBoundsCurrentAndHistoricalReadsAcrossPagesAndKeepsExactAccounting() throws Exception {
        ControlledArchiveReads reads = new ControlledArchiveReads();
        startService(reads);
        var result = CompletableFuture.supplyAsync(() -> archive(channel).getArchiveStats(
                GetArchiveStatsRequest.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE).build()));
        // Current page, two revision pages (current revision and tombstone are not fetched), next page.
        for (int batch : new int[] {16, 1, 16, 4, 14, 16, 2}) {
            reads.completeBatch(batch);
        }
        ArchiveStats stats = result.get(5, TimeUnit.SECONDS).getStats();
        assertThat(reads.peak.get()).isEqualTo(16);
        assertThat(reads.requests).hasSize(69);
        assertThat(reads.requests.stream().filter(r -> r.getAddress().getDocId().equals("scan-0"))
                .map(r -> r.getRevision().getRevision()).toList())
                .containsExactlyInAnyOrderElementsOf(java.util.stream.LongStream.rangeClosed(1, 35).boxed().toList());
        assertThat(reads.revisionTokens).containsExactly("", "history-next");
        assertThat(stats.getEntries()).isEqualTo(35);
        assertThat(stats.getVersions()).isEqualTo(69);
        assertThat(stats.getCurrentBytes()).isEqualTo(35);
        assertThat(stats.getRetainedBytes()).isEqualTo(37); // three distinct blobs for scan-0
        assertThat(stats.getRenditions(0).getObjectCount()).isEqualTo(37);
        assertThat(stats.getClassificationStates(0).getCount()).isEqualTo(35);
        assertThat(reads.requests).allSatisfy(r -> assertThat(r.getRevision().getRevision()).isPositive());
    }

    @Test
    void continuedListCountsEveryPageWithFilterAndBoundsManifestReadsInRowOrder() throws Exception {
        ControlledArchiveReads reads = new ControlledArchiveReads();
        startService(reads);
        var result = CompletableFuture.supplyAsync(() -> archive(channel).listEntries(
                ListEntriesRequest.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE)
                        .setContinuationToken("next").setIncludeManifests(true)
                        .setClassificationState(ClassificationState.CLASSIFICATION_STATE_UNCLASSIFIED).build()));
        reads.completeBatch(16);
        reads.completeBatch(2);
        var response = result.get(5, TimeUnit.SECONDS);
        assertThat(response.getTotalCount()).isEqualTo(35);
        assertThat(response.getEntriesCount()).isEqualTo(18);
        assertThat(response.getManifestsCount()).isEqualTo(18);
        assertThat(response.getNextContinuationToken()).isEmpty();
        assertThat(reads.listRequests).extracting(ListDocumentsRequest::getPageToken)
                .containsExactly("next", "", "next");
        assertThat(reads.listRequests).allSatisfy(r -> {
            assertThat(r.getAccountId()).isEqualTo(ACCOUNT);
            assertThat(r.getGraphAddressId()).isEqualTo(ARCHIVE);
            assertThat(r.getFilter().getMetadata(0).getValue())
                    .isEqualTo(ClassificationState.CLASSIFICATION_STATE_UNCLASSIFIED.name());
        });
        assertThat(reads.requests).extracting(r -> r.getAddress().getDocId())
                .containsExactlyElementsOf(java.util.stream.IntStream.range(17, 35)
                        .mapToObj(n -> "scan-" + n).toList());
        assertThat(response.getManifestsList()).extracting(m -> m.getAddress().getEntryId())
                .containsExactlyElementsOf(response.getEntriesList().stream()
                        .map(e -> e.getAddress().getEntryId()).toList());
        assertThat(reads.peak.get()).isEqualTo(16);
    }

    @Test
    void failedManifestReadCancelsBatchAndDoesNotDispatchRemainingRows() throws Exception {
        ControlledArchiveReads reads = new ControlledArchiveReads();
        startService(reads);
        var result = CompletableFuture.supplyAsync(() -> archive(channel).listEntries(
                ListEntriesRequest.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE)
                        .setIncludeManifests(true).build()));
        List<PendingArchiveRead> batch = reads.takeBatch(16);
        batch.getLast().response().onError(Status.UNAVAILABLE.withDescription("storage offline").asRuntimeException());
        assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(StatusRuntimeException.class).hasMessageContaining("storage offline");
        assertThat(reads.cancelled.get()).isEqualTo(15);
        assertThat(reads.requests).hasSize(16);
    }

    @Test
    void failedHistoricalReadCancelsPeersWithoutScanningLaterRevisionsOrDocuments() throws Exception {
        ControlledArchiveReads reads = new ControlledArchiveReads();
        startService(reads);
        var result = CompletableFuture.supplyAsync(() -> archive(channel).getArchiveStats(
                GetArchiveStatsRequest.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE).build()));
        reads.completeBatch(16);
        reads.completeBatch(1);
        List<PendingArchiveRead> history = reads.takeBatch(16);
        history.getLast().response().onError(Status.DATA_LOSS.withDescription("corrupt retained blob").asRuntimeException());
        assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(StatusRuntimeException.class).hasMessageContaining("corrupt retained blob");
        assertThat(reads.cancelled.get()).isEqualTo(15);
        assertThat(reads.requests).hasSize(33);
        assertThat(reads.revisionTokens).containsExactly("");
        assertThat(reads.listRequests).extracting(ListDocumentsRequest::getPageToken).containsExactly("");
    }

    @Test
    void interruptedStatsCancelsOutstandingReadsAndPreservesInterrupt() throws Exception {
        ControlledArchiveReads reads = new ControlledArchiveReads();
        startService(reads);
        var outcome = new CompletableFuture<Status.Code>();
        var interrupted = new java.util.concurrent.atomic.AtomicBoolean();
        Thread worker = new Thread(() -> {
            try {
                archive(channel).getArchiveStats(GetArchiveStatsRequest.newBuilder()
                        .setAccountId(ACCOUNT).setArchive(ARCHIVE).build());
                outcome.completeExceptionally(new AssertionError("expected cancellation"));
            } catch (StatusRuntimeException failure) {
                interrupted.set(Thread.currentThread().isInterrupted());
                outcome.complete(failure.getStatus().getCode());
            }
        });
        worker.start();
        try {
            reads.takeBatch(16);
            worker.interrupt();
            assertThat(outcome.get(5, TimeUnit.SECONDS)).isEqualTo(Status.Code.CANCELLED);
            assertThat(interrupted.get()).isTrue();
            assertThat(reads.cancelled.get()).isEqualTo(16);
            assertThat(reads.requests).hasSize(16);
        } finally {
            worker.interrupt();
            worker.join(5000);
        }
    }

    private record PendingArchiveRead(GetDocumentRequest request, StreamObserver<GetDocumentResponse> response) {}

    private static final class ControlledArchiveReads extends DocumentServiceGrpc.DocumentServiceImplBase {
        final java.util.concurrent.BlockingQueue<PendingArchiveRead> pending =
                new java.util.concurrent.LinkedBlockingQueue<>();
        final List<GetDocumentRequest> requests = new java.util.concurrent.CopyOnWriteArrayList<>();
        final List<ListDocumentsRequest> listRequests = new java.util.concurrent.CopyOnWriteArrayList<>();
        final List<String> revisionTokens = new java.util.concurrent.CopyOnWriteArrayList<>();
        final AtomicInteger active = new AtomicInteger();
        final AtomicInteger peak = new AtomicInteger();
        final AtomicInteger cancelled = new AtomicInteger();

        @Override public void listDocuments(ListDocumentsRequest request, StreamObserver<ListDocumentsResponse> out) {
            listRequests.add(request);
            int from = request.getPageToken().isEmpty() ? 0 : 17;
            int to = from == 0 ? 17 : 35;
            var page = ListDocumentsResponse.newBuilder();
            for (int n = from; n < to; n++) {
                page.addDocuments(summary(entryNode("scan-" + n), n == 0 ? 35 : 1, "Scan " + n));
            }
            if (from == 0) page.setNextPageToken("next");
            out.onNext(page.build());
            out.onCompleted();
        }

        @Override public void listRevisions(ListRevisionsRequest request, StreamObserver<ListRevisionsResponse> out) {
            revisionTokens.add(request.getPageToken());
            var page = ListRevisionsResponse.newBuilder();
            int from = request.getPageToken().isEmpty() ? 1 : 21;
            int to = from == 1 ? 20 : 35;
            for (int n = from; n <= to; n++) page.addRevisions(RevisionSummary.newBuilder().setRevision(n));
            if (from == 1) page.setNextPageToken("history-next");
            else page.addRevisions(RevisionSummary.newBuilder().setRevision(36).setTombstone(true));
            out.onNext(page.build());
            out.onCompleted();
        }

        @Override public void getDocument(GetDocumentRequest request, StreamObserver<GetDocumentResponse> out) {
            requests.add(request);
            peak.accumulateAndGet(active.incrementAndGet(), Math::max);
            ((io.grpc.stub.ServerCallStreamObserver<GetDocumentResponse>) out).setOnCancelHandler(() -> {
                active.decrementAndGet();
                cancelled.incrementAndGet();
            });
            pending.add(new PendingArchiveRead(request, out));
        }

        List<PendingArchiveRead> takeBatch(int size) throws Exception {
            List<PendingArchiveRead> batch = new ArrayList<>();
            for (int n = 0; n < size; n++) {
                var read = pending.poll(5, TimeUnit.SECONDS);
                assertThat(read).as("pending read %s of %s", n, size).isNotNull();
                batch.add(read);
            }
            assertThat(active.get()).isLessThanOrEqualTo(16);
            return batch;
        }

        void completeBatch(int size) throws Exception {
            List<PendingArchiveRead> batch = takeBatch(size);
            // Reverse completion order: projection must still match the original row order.
            for (var read : batch.reversed()) {
                active.decrementAndGet();
                read.response().onNext(documentWithBlob(read.request().getAddress(),
                        read.request().getRevision().getRevision(), "original", ByteString.copyFromUtf8(
                                read.request().getSelection().getSelectorsCount() == 1
                                        ? (read.request().getRevision().getRevision() <= 20 ? "y" : "z") : "x")));
                read.response().onCompleted();
            }
        }
    }

    @Test
    void createGetListArchivesAndStatsOverInMemoryDocumentService() throws Exception {
        Map<NodeAddress, Document> definitions = new LinkedHashMap<>();
        List<SaveDocumentRequest> entrySaves = new ArrayList<>();
        ByteString pdf = ByteString.copyFromUtf8("pdf-bytes");
        NodeAddress entryNode = ArchiveCoordinates.address(
                EntryAddress.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE).setEntryId("e1").build());

        startService(new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override
            public void getOperationOutcome(
                    GetOperationOutcomeRequest request,
                    StreamObserver<GetOperationOutcomeResponse> responseObserver) {
                responseObserver.onNext(GetOperationOutcomeResponse.getDefaultInstance());
                responseObserver.onCompleted();
            }

            @Override
            public void listRevisions(
                    ListRevisionsRequest request,
                    StreamObserver<ListRevisionsResponse> responseObserver) {
                responseObserver.onNext(ListRevisionsResponse.getDefaultInstance());
                responseObserver.onCompleted();
            }

            @Override
            public void saveDocument(
                    SaveDocumentRequest request, StreamObserver<SaveDocumentResponse> responseObserver) {
                NodeAddress addr = request.getTarget().getAddress();
                if (!addr.getGraphId().startsWith(DocumentArchiveBindings.DEFINITION_GRAPH_PREFIX)) {
                    synchronized (entrySaves) {
                        entrySaves.add(request);
                    }
                    responseObserver.onNext(SaveDocumentResponse.newBuilder()
                            .setAccession(Accession.newBuilder().setAddress(addr).setRevision(1L))
                            .build());
                    responseObserver.onCompleted();
                    return;
                }
                if (definitions.containsKey(addr)) {
                    responseObserver.onError(Status.ABORTED.asRuntimeException());
                    return;
                }
                definitions.put(addr, request.getDocument());
                responseObserver.onNext(SaveDocumentResponse.newBuilder()
                        .setAccession(Accession.newBuilder().setAddress(addr).setRevision(1L))
                        .build());
                responseObserver.onCompleted();
            }

            @Override
            public void getDocument(
                    GetDocumentRequest request, StreamObserver<GetDocumentResponse> responseObserver) {
                NodeAddress addr = request.getAddress();
                if (addr.equals(entryNode)) {
                    responseObserver.onNext(documentWithBlob(entryNode, 1L, "original", pdf));
                    responseObserver.onCompleted();
                    return;
                }
                Document def = definitions.get(addr);
                if (def == null) {
                    responseObserver.onError(Status.NOT_FOUND.asRuntimeException());
                    return;
                }
                responseObserver.onNext(GetDocumentResponse.newBuilder()
                        .setDocument(def)
                        .setManifest(DocumentManifest.newBuilder()
                                .setAddress(addr)
                                .setRevision(1L)
                                .setCommittedAt(NOW))
                        .build());
                responseObserver.onCompleted();
            }

            @Override
            public void listDocuments(
                    ListDocumentsRequest request, StreamObserver<ListDocumentsResponse> responseObserver) {
                ListDocumentsResponse.Builder builder = ListDocumentsResponse.newBuilder();
                if (request.getGraphId().startsWith(DocumentArchiveBindings.DEFINITION_GRAPH_PREFIX)) {
                    for (Map.Entry<NodeAddress, Document> e : definitions.entrySet()) {
                        if (e.getKey().getAccountId().equals(request.getAccountId())) {
                            SearchMetadata sm = e.getValue().getSearchMetadata();
                            builder.addDocuments(DocumentSummary.newBuilder()
                                    .setAddress(e.getKey())
                                    .setRevision(1L)
                                    .setCommittedAt(NOW)
                                    .setLookup(DocumentLookup.newBuilder()
                                            .setTitle(sm.getTitle())
                                            .setCreationDate(sm.getCreationDate())
                                            .putAllMetadata(sm.getMetadataMap())));
                        }
                    }
                } else if (request.getGraphAddressId().equals(ARCHIVE)) {
                    builder.addDocuments(summary(entryNode, 1L, "Doc 1"));
                }
                responseObserver.onNext(builder.build());
                responseObserver.onCompleted();
            }
        });

        ArchiveBindings bindings = ArchiveBindings.overDocuments(
                channel, "ds", (acct, drive) -> "intake".equals(drive));
        DocumentArchive archive = new DocumentArchive(channel, bindings, FIXED_CLOCK);

        Archive created = archive.createArchive(CreateArchiveRequest.newBuilder()
                .setArchive(Archive.newBuilder()
                        .setAccountId(ACCOUNT)
                        .setName(ARCHIVE)
                        .setDriveName("intake")
                        .setVersioning(VersioningPolicy.VERSIONING_POLICY_RETAINED))
                .build()).getArchive();
        assertThat(created.getName()).isEqualTo(ARCHIVE);
        assertThat(bindings.find(ACCOUNT, ARCHIVE).orElseThrow().drive()).isEqualTo("intake");

        assertThat(archive.getArchive(GetArchiveRequest.newBuilder()
                .setAccountId(ACCOUNT).setArchive(ARCHIVE).build()).getArchive()).isEqualTo(created);
        assertThat(archive.listArchives(ListArchivesRequest.newBuilder()
                .setAccountId(ACCOUNT).build()).getArchivesList()).containsExactly(created);

        archive.putEntry(PutEntryRequest.newBuilder()
                .setAddress(EntryAddress.newBuilder()
                        .setAccountId(ACCOUNT)
                        .setArchive(ARCHIVE)
                        .setEntryId("e1"))
                .setTitle("Doc 1")
                .addRenditions(RenditionContent.newBuilder()
                        .setRendition(RenditionDescriptor.newBuilder()
                                .setName("original")
                                .setMediaType("application/pdf"))
                        .setData(pdf))
                .build());
        assertThat(entrySaves).hasSize(1);
        assertThat(entrySaves.getFirst().getDrive()).isEqualTo("intake");

        ArchiveStats stats = archive.getArchiveStats(GetArchiveStatsRequest.newBuilder()
                .setAccountId(ACCOUNT).setArchive(ARCHIVE).build()).getStats();
        assertThat(stats.getEntries()).isEqualTo(1L);
        assertThat(stats.getVersions()).isEqualTo(1L);
        assertThat(stats.getCurrentBytes()).isEqualTo(pdf.size());
        assertThat(stats.getRetainedBytes()).isEqualTo(pdf.size());
        assertThat(stats.getClassificationStatesList()).containsExactly(
                ClassificationStateCount.newBuilder()
                        .setState(ClassificationState.CLASSIFICATION_STATE_UNCLASSIFIED)
                        .setCount(1L)
                        .build());
    }

    @Test
    void classifyEntryBridgeEntryAndClassificationFilterWorkOverInMemoryService() throws Exception {
        ByteString csv = ByteString.copyFromUtf8("id,name\n1,Ada\n2,Grace\n");
        NodeAddress entryNode = ArchiveCoordinates.address(
                EntryAddress.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE).setEntryId("users.csv").build());
        List<ListDocumentsRequest> listCalls = new ArrayList<>();
        List<SaveDocumentRequest> saves = new ArrayList<>();
        GetDocumentResponse[] currentHolder = {documentWithBlob(entryNode, 1L, "original", csv)};

        startService(new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override
            public void getOperationOutcome(
                    GetOperationOutcomeRequest request,
                    StreamObserver<GetOperationOutcomeResponse> responseObserver) {
                responseObserver.onNext(GetOperationOutcomeResponse.getDefaultInstance());
                responseObserver.onCompleted();
            }

            @Override
            public void getDocument(
                    GetDocumentRequest request, StreamObserver<GetDocumentResponse> responseObserver) {
                responseObserver.onNext(currentHolder[0]);
                responseObserver.onCompleted();
            }

            @Override
            public void readBlob(
                    ReadBlobRequest request, StreamObserver<ReadBlobResponse> responseObserver) {
                responseObserver.onNext(ReadBlobResponse.newBuilder()
                        .setHeader(BlobHeader.getDefaultInstance())
                        .build());
                responseObserver.onNext(ReadBlobResponse.newBuilder().setData(csv).build());
                responseObserver.onCompleted();
            }

            @Override
            public void saveDocument(
                    SaveDocumentRequest request, StreamObserver<SaveDocumentResponse> responseObserver) {
                saves.add(request);
                long nextRev = currentHolder[0].getManifest().getRevision() + 1;
                Document.Builder updated = currentHolder[0].getDocument().toBuilder();
                if (request.getDocument().hasSearchMetadata()) {
                    updated.setSearchMetadata(request.getDocument().getSearchMetadata());
                }
                if (request.getDocument().hasStructuredData()) {
                    updated.setStructuredData(request.getDocument().getStructuredData());
                }
                if (request.getDocument().hasBlobBag()) {
                    updated.setBlobBag(request.getDocument().getBlobBag());
                }
                currentHolder[0] = currentHolder[0].toBuilder()
                        .setDocument(updated)
                        .setManifest(currentHolder[0].getManifest().toBuilder().setRevision(nextRev))
                        .build();
                responseObserver.onNext(SaveDocumentResponse.newBuilder()
                        .setOperationId(request.getOperationId())
                        .setAccession(Accession.newBuilder().setAddress(entryNode).setRevision(nextRev))
                        .build());
                responseObserver.onCompleted();
            }

            @Override
            public void listDocuments(
                    ListDocumentsRequest request, StreamObserver<ListDocumentsResponse> responseObserver) {
                listCalls.add(request);
                SearchMetadata sm = currentHolder[0].getDocument().getSearchMetadata();
                responseObserver.onNext(ListDocumentsResponse.newBuilder()
                        .addDocuments(DocumentSummary.newBuilder()
                                .setAddress(entryNode)
                                .setRevision(currentHolder[0].getManifest().getRevision())
                                .setCommittedAt(NOW)
                                .setLookup(DocumentLookup.newBuilder()
                                        .setTitle(sm.getTitle())
                                        .setCreationDate(NOW)
                                        .putAllMetadata(sm.getMetadataMap())))
                        .build());
                responseObserver.onCompleted();
            }
        });

        ArchiveBindings bindings = (acct, name) -> Optional.of(
                new ArchiveBinding(acct, name, "ds", "", VersioningPolicy.VERSIONING_POLICY_RETAINED));
        DocumentArchive archive = new DocumentArchive(channel, bindings, FIXED_CLOCK);
        EntryAddress addr = EntryAddress.newBuilder()
                .setAccountId(ACCOUNT).setArchive(ARCHIVE).setEntryId("users.csv").build();

        // Refuses declaration without filename.
        assertThatThrownBy(() -> archive.classifyEntry(ClassifyEntryRequest.newBuilder()
                        .setAddress(addr)
                        .setDeclared(FormatFact.newBuilder().setPdf(PdfDocument.getDefaultInstance()))
                        .build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                    assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                    assertThat(failure.getStatus().getDescription()).contains("declared.pdf.filename is required");
                });

        // ClassifyEntry with DelimitedTable declaration resolves to DECLARED.
        ClassifyEntryResponse classified = archive.classifyEntry(ClassifyEntryRequest.newBuilder()
                .setAddress(addr)
                .setDeclared(FormatFact.newBuilder().setDelimited(DelimitedTable.newBuilder()
                        .setFilename("users.csv")
                        .setDelimiter(",")
                        .setHeader(HeaderPresence.HEADER_PRESENCE_PRESENT)))
                .build());
        assertThat(classified.getClassification().getState())
                .isEqualTo(ClassificationState.CLASSIFICATION_STATE_DECLARED);

        // BridgeEntry runs dataset-schema bridge and saves derived rendition.
        BridgeEntryResponse bridged = archive.bridgeEntry(BridgeEntryRequest.newBuilder()
                .setAddress(addr)
                .build());
        assertThat(bridged.getVersion()).isEqualTo(3L);
        assertThat(bridged.getOutcomesList()).hasSize(2);
        assertThat(bridged.getOutcomes(0).getBridge()).isEqualTo(BridgeKind.BRIDGE_KIND_DATASET_SCHEMA);
        assertThat(bridged.getOutcomes(0).getStatus()).isEqualTo(BridgeStatus.BRIDGE_STATUS_PRODUCED);
        assertThat(bridged.getOutcomes(1).getBridge()).isEqualTo(BridgeKind.BRIDGE_KIND_TABULAR_DATASET);
        assertThat(bridged.getOutcomes(1).getStatus()).isEqualTo(BridgeStatus.BRIDGE_STATUS_DEFERRED);

        // ListEntries with classification_state sends MetadataMatch on archive.classification_state.
        ListEntriesResponse listed = archive.listEntries(ListEntriesRequest.newBuilder()
                .setAccountId(ACCOUNT)
                .setArchive(ARCHIVE)
                .setClassificationState(ClassificationState.CLASSIFICATION_STATE_DECLARED)
                .build());
        assertThat(listed.getEntriesCount()).isEqualTo(1);
        assertThat(listed.getEntries(0).getClassification().getState())
                .isEqualTo(ClassificationState.CLASSIFICATION_STATE_DECLARED);
        assertThat(listCalls.getLast().getFilter().getMetadataList())
                .extracting(m -> m.getKey() + "=" + m.getValue())
                .containsExactly("archive.classification_state=CLASSIFICATION_STATE_DECLARED");
    }

    @Test
    void deleteEntryCommitsTombstoneReplaysByOperationIdAndServesGetArchiveMutation() throws Exception {
        EntryAddress entryAddress = EntryAddress.newBuilder()
                .setAccountId(ACCOUNT)
                .setArchive(ARCHIVE)
                .setEntryId("e-del")
                .build();
        NodeAddress node = ArchiveCoordinates.address(entryAddress);
        ByteString pdf = ByteString.copyFromUtf8("pdf-bytes");
        Map<String, RecordedOutcome> outcomes = new LinkedHashMap<>();
        List<DeleteDocumentRequest> deleteCalls = new ArrayList<>();
        boolean[] deleted = {false};

        startService(new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override
            public void getOperationOutcome(
                    GetOperationOutcomeRequest request,
                    StreamObserver<GetOperationOutcomeResponse> responseObserver) {
                RecordedOutcome outcome = outcomes.get(request.getOperationId());
                if (outcome == null) {
                    responseObserver.onNext(GetOperationOutcomeResponse.newBuilder()
                            .setNone(NoRecordedOutcome.getDefaultInstance())
                            .build());
                } else {
                    responseObserver.onNext(GetOperationOutcomeResponse.newBuilder()
                            .setCommitted(outcome)
                            .build());
                }
                responseObserver.onCompleted();
            }

            @Override
            public void getDocument(
                    GetDocumentRequest request, StreamObserver<GetDocumentResponse> responseObserver) {
                if (deleted[0] || !request.getAddress().equals(node)) {
                    responseObserver.onError(Status.NOT_FOUND.asRuntimeException());
                    return;
                }
                responseObserver.onNext(documentWithBlob(node, 2L, "original", pdf));
                responseObserver.onCompleted();
            }

            @Override
            public void listRevisions(
                    ListRevisionsRequest request, StreamObserver<ListRevisionsResponse> responseObserver) {
                ListRevisionsResponse.Builder builder = ListRevisionsResponse.newBuilder();
                if (request.getAddress().equals(node)) {
                    if (deleted[0]) {
                        builder.addRevisions(RevisionSummary.newBuilder()
                                .setRevision(3L)
                                .setPreviousRevision(2L)
                                .setTombstone(true)
                                .setCommittedAt(NOW));
                    }
                    builder.addRevisions(RevisionSummary.newBuilder()
                            .setRevision(2L)
                            .setPreviousRevision(1L)
                            .setCommittedAt(NOW));
                }
                responseObserver.onNext(builder.build());
                responseObserver.onCompleted();
            }

            @Override
            public void deleteDocument(
                    DeleteDocumentRequest request,
                    StreamObserver<DeleteDocumentResponse> responseObserver) {
                deleteCalls.add(request);
                if (deleted[0] || request.getExpected().getRevision() != 2L) {
                    responseObserver.onError(Status.ABORTED.asRuntimeException());
                    return;
                }
                deleted[0] = true;
                Accession accession = Accession.newBuilder()
                        .setAddress(node)
                        .setRevision(3L)
                        .setPreviousRevision(2L)
                        .setTombstone(true)
                        .setCommittedAt(NOW)
                        .build();
                outcomes.put(
                        request.getOperationId(),
                        RecordedOutcome.newBuilder()
                                .setAccession(accession)
                                .setRecordedAt(NOW)
                                .build());
                responseObserver.onNext(DeleteDocumentResponse.newBuilder()
                        .setOperationId(request.getOperationId())
                        .setAccession(accession)
                        .build());
                responseObserver.onCompleted();
            }
        });

        ArchiveBindings bindings = (acct, name) -> Optional.of(
                new ArchiveBinding(acct, name, "ds", "", VersioningPolicy.VERSIONING_POLICY_RETAINED));
        DocumentArchiveGrpcService archiveService =
                new DocumentArchiveGrpcService(channel, bindings, FIXED_CLOCK);
        DocumentArchive archive = archiveService.archive();

        String mutationServerName = "mutation-unit-" + UUID.randomUUID();
        Server mutationServer = InProcessServerBuilder.forName(mutationServerName)
                .directExecutor()
                .addService(new DocumentArchiveMutationGrpcService(archive))
                .build()
                .start();
        ManagedChannel mutationChannel =
                InProcessChannelBuilder.forName(mutationServerName).directExecutor().build();
        try {
            ArchiveMutationServiceGrpc.ArchiveMutationServiceBlockingStub mutationStub =
                    ArchiveMutationServiceGrpc.newBlockingStub(mutationChannel);
            String operationId = "11111111-2222-4333-8444-555555555555";
            ArchiveMutationRequest request = ArchiveMutationRequest.newBuilder()
                    .setOperationId(operationId)
                    .setDeleteEntry(DeleteEntryRequest.newBuilder().setAddress(entryAddress))
                    .build();

            ArchiveMutationReceipt receipt = mutationStub.archiveMutation(request).getReceipt();
            assertThat(receipt.getOperationId()).isEqualTo(operationId);
            assertThat(receipt.getAddress()).isEqualTo(entryAddress);
            assertThat(receipt.getKind()).isEqualTo(ArchiveMutationKind.ARCHIVE_MUTATION_KIND_DELETE_ENTRY);
            assertThat(receipt.getState()).isEqualTo(ArchiveMutationState.ARCHIVE_MUTATION_STATE_COMPLETED);
            assertThat(receipt.getEntryDeleted()).isTrue();
            assertThat(receipt.getVersionsRemoved()).isZero();
            assertThat(receipt.getVersionsTombstoned()).isZero();
            assertThat(receipt.getObjectsTargeted()).isZero();
            assertThat(receipt.getObjectsPending()).isZero();
            assertThat(receipt.getObjectsConfirmedAbsent()).isZero();
            assertThat(receipt.getObservedAt()).isEqualTo(NOW);
            assertThat(receipt.getStatusRevision()).isEqualTo(1L);
            assertThat(receipt.getCommandSha256())
                    .isEqualTo(ArchiveOperationKeys.mutationCommandSha256(request));
            assertThat(deleteCalls).hasSize(1);
            assertThat(deleteCalls.getFirst().getExpected().getRevision()).isEqualTo(2L);

            // Idempotent replay with the same operation_id does not invoke deleteDocument again.
            ArchiveMutationReceipt replay = mutationStub.archiveMutation(request).getReceipt();
            assertThat(replay).isEqualTo(receipt);
            assertThat(deleteCalls).hasSize(1);

            // GetArchiveMutation returns the same receipt.
            ArchiveMutationReceipt fetched = mutationStub.getArchiveMutation(
                    GetArchiveMutationRequest.newBuilder()
                            .setAccountId(ACCOUNT)
                            .setOperationId(operationId)
                            .build()).getReceipt();
            assertThat(fetched).isEqualTo(receipt);

            // Unknown operation ID returns NOT_FOUND.
            StatusRuntimeException missing = catchThrowableOfType(
                    StatusRuntimeException.class,
                    () -> mutationStub.getArchiveMutation(GetArchiveMutationRequest.newBuilder()
                            .setAccountId(ACCOUNT)
                            .setOperationId("99999999-2222-4333-8444-555555555555")
                            .build()));
            assertThat(missing.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
        } finally {
            mutationChannel.shutdownNow();
            mutationServer.shutdownNow();
        }
    }

    @Test
    void deleteEntryRefusesVersionConflictsOperationIdReuseAndRefusesDeleteRenditionAndPruneVersionsByName()
            throws Exception {
        EntryAddress entryAddress = EntryAddress.newBuilder()
                .setAccountId(ACCOUNT)
                .setArchive(ARCHIVE)
                .setEntryId("e-conflict")
                .build();
        NodeAddress node = ArchiveCoordinates.address(entryAddress);
        String saveOpId = "22222222-2222-4333-8444-555555555555";
        String rejectedUploadOpId = "33333333-2222-4333-8444-555555555555";
        String rejectedMutationOpId = "77777777-2222-4333-8444-555555555555";
        String deleteEntryCommandSha256 =
                ArchiveOperationKeys.deleteEntryCommandSha256(entryAddress);

        Map<String, RecordedOutcome> recordedOutcomes = new LinkedHashMap<>();
        recordedOutcomes.put(
                saveOpId,
                RecordedOutcome.newBuilder()
                        .setAccession(Accession.newBuilder()
                                .setAddress(node)
                                .setRevision(1L)
                                .setTombstone(false)
                                .setCommittedAt(NOW))
                        .setRecordedAt(NOW)
                        .build());
        recordedOutcomes.put(
                rejectedUploadOpId,
                RecordedOutcome.newBuilder()
                        .setRejection(SaveRejection.newBuilder()
                                .setReason(RejectionReason.REJECTION_REASON_UPLOAD_MISMATCH)
                                .setMessage("upload sha256 mismatch"))
                        .putRequestMetadata(DocumentArchive.CONTENT_SHA256_METADATA, "f".repeat(64))
                        .setRecordedAt(NOW)
                        .build());
        recordedOutcomes.put(
                rejectedMutationOpId,
                RecordedOutcome.newBuilder()
                        .setRejection(SaveRejection.newBuilder()
                                .setReason(RejectionReason.REJECTION_REASON_WRITE_DENIED)
                                .setMessage("writer denied"))
                        .putRequestMetadata(
                                DocumentArchive.MUTATION_KIND_METADATA,
                                ArchiveMutationKind.ARCHIVE_MUTATION_KIND_DELETE_ENTRY.name())
                        .putRequestMetadata(
                                DocumentArchive.MUTATION_SHA256_METADATA,
                                deleteEntryCommandSha256)
                        .setRecordedAt(NOW)
                        .build());

        startService(new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override
            public void getOperationOutcome(
                    GetOperationOutcomeRequest request,
                    StreamObserver<GetOperationOutcomeResponse> responseObserver) {
                RecordedOutcome outcome = recordedOutcomes.get(request.getOperationId());
                if (outcome != null) {
                    responseObserver.onNext(GetOperationOutcomeResponse.newBuilder()
                            .setCommitted(outcome)
                            .build());
                } else {
                    responseObserver.onNext(GetOperationOutcomeResponse.newBuilder()
                            .setNone(NoRecordedOutcome.getDefaultInstance())
                            .build());
                }
                responseObserver.onCompleted();
            }

            @Override
            public void saveDocument(
                    SaveDocumentRequest request,
                    StreamObserver<SaveDocumentResponse> responseObserver) {
                if (recordedOutcomes.containsKey(request.getOperationId())) {
                    responseObserver.onError(Status.ALREADY_EXISTS
                            .withDescription("operation_id already recorded")
                            .asRuntimeException());
                    return;
                }
                if (request.getDerivedFromCount() > 0) {
                    recordedOutcomes.put(
                            request.getOperationId(),
                            RecordedOutcome.newBuilder()
                                    .setRejection(SaveRejection.newBuilder()
                                            .setReason(RejectionReason.REJECTION_REASON_UNSPECIFIED)
                                            .setMessage("unreadable lineage"))
                                    .putAllRequestMetadata(request.getMetadataMap())
                                    .setRecordedAt(NOW)
                                    .build());
                    responseObserver.onError(Status.FAILED_PRECONDITION
                            .withDescription("unreadable lineage")
                            .asRuntimeException());
                    return;
                }
                responseObserver.onError(Status.UNIMPLEMENTED.asRuntimeException());
            }

            @Override
            public void getDocument(
                    GetDocumentRequest request,
                    StreamObserver<GetDocumentResponse> responseObserver) {
                if (!request.getAddress().equals(node)) {
                    responseObserver.onError(Status.NOT_FOUND.asRuntimeException());
                    return;
                }
                responseObserver.onNext(
                        documentWithBlob(node, 2L, "original", ByteString.copyFromUtf8("pdf")));
                responseObserver.onCompleted();
            }

            @Override
            public void deleteDocument(
                    DeleteDocumentRequest request,
                    StreamObserver<DeleteDocumentResponse> responseObserver) {
                if (!request.getAddress().equals(node)) {
                    responseObserver.onError(Status.NOT_FOUND.asRuntimeException());
                    return;
                }
                responseObserver.onError(Status.ABORTED
                        .withDescription("expected revision " + request.getExpected().getRevision() + " != 2")
                        .asRuntimeException());
            }
        });

        ArchiveBindings bindings = (acct, name) -> ARCHIVE.equals(name)
                ? Optional.of(new ArchiveBinding(
                        acct, name, "ds", "", VersioningPolicy.VERSIONING_POLICY_RETAINED))
                : Optional.empty();
        DocumentArchive archive = new DocumentArchive(channel, bindings, FIXED_CLOCK);

        // Explicit stale expectedVersion fails with ABORTED.
        StatusRuntimeException stale = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.deleteEntry(
                        "44444444-2222-4333-8444-555555555555",
                        DeleteEntryRequest.newBuilder().setAddress(entryAddress).build(),
                        1L,
                        "stale delete"));
        assertThat(stale.getStatus().getCode()).isEqualTo(Status.Code.ABORTED);

        // Reusing an operation_id recorded for a save fails with ALREADY_EXISTS on DeleteEntry
        // and returns NOT_FOUND on GetArchiveMutation.
        StatusRuntimeException reusedOnDelete = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.deleteEntry(
                        saveOpId, DeleteEntryRequest.newBuilder().setAddress(entryAddress).build()));
        assertThat(reusedOnDelete.getStatus().getCode()).isEqualTo(Status.Code.ALREADY_EXISTS);
        assertThat(reusedOnDelete.getStatus().getDescription()).contains("operation_id");

        StatusRuntimeException saveOnGetMutation = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.getArchiveMutation(GetArchiveMutationRequest.newBuilder()
                        .setAccountId(ACCOUNT)
                        .setOperationId(saveOpId)
                        .build()));
        assertThat(saveOnGetMutation.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);

        // A rejected upload's operation_id is NOT a mutation: reusing it on DeleteEntry is
        // ALREADY_EXISTS (not INVALID_ARGUMENT), and GetArchiveMutation returns NOT_FOUND.
        StatusRuntimeException rejectedUploadOnDelete = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.deleteEntry(
                        rejectedUploadOpId,
                        DeleteEntryRequest.newBuilder().setAddress(entryAddress).build()));
        assertThat(rejectedUploadOnDelete.getStatus().getCode()).isEqualTo(Status.Code.ALREADY_EXISTS);
        assertThat(rejectedUploadOnDelete.getStatus().getDescription()).contains("operation_id");

        StatusRuntimeException rejectedUploadOnGet = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.getArchiveMutation(GetArchiveMutationRequest.newBuilder()
                        .setAccountId(ACCOUNT)
                        .setOperationId(rejectedUploadOpId)
                        .build()));
        assertThat(rejectedUploadOnGet.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);

        // A recorded mutation rejection with matching command SHA-256 is rethrown on both
        // DeleteEntry and GetArchiveMutation, and refused with ALREADY_EXISTS for another entry.
        StatusRuntimeException rejectedDelete = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.deleteEntry(
                        rejectedMutationOpId,
                        DeleteEntryRequest.newBuilder().setAddress(entryAddress).build()));
        assertThat(rejectedDelete.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);

        StatusRuntimeException rejectedGet = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.getArchiveMutation(GetArchiveMutationRequest.newBuilder()
                        .setAccountId(ACCOUNT)
                        .setOperationId(rejectedMutationOpId)
                        .build()));
        assertThat(rejectedGet.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);

        // DeleteRendition is refused by name with FAILED_PRECONDITION and remains queryable.
        String deleteRenditionOpId = "55555555-2222-4333-8444-555555555555";
        StatusRuntimeException deleteRenditionRefused = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.archiveMutation(ArchiveMutationRequest.newBuilder()
                        .setOperationId(deleteRenditionOpId)
                        .setDeleteRendition(DeleteRenditionRequest.newBuilder()
                                .setAddress(entryAddress)
                                .setRendition("original")
                                .setReason("GDPR erasure"))
                        .build()));
        assertThat(deleteRenditionRefused.getStatus().getCode())
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(deleteRenditionRefused.getStatus().getDescription())
                .contains("DeleteRendition");

        StatusRuntimeException queriedDeleteRendition = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.getArchiveMutation(GetArchiveMutationRequest.newBuilder()
                        .setAccountId(ACCOUNT)
                        .setOperationId(deleteRenditionOpId)
                        .build()));
        assertThat(queriedDeleteRendition.getStatus().getCode())
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(queriedDeleteRendition.getStatus().getDescription())
                .contains("DeleteRendition");

        // PruneVersions is refused by name with FAILED_PRECONDITION and remains queryable.
        String pruneVersionsOpId = "66666666-2222-4333-8444-555555555555";
        StatusRuntimeException pruneVersionsRefused = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.archiveMutation(ArchiveMutationRequest.newBuilder()
                        .setOperationId(pruneVersionsOpId)
                        .setPruneVersions(PruneVersionsRequest.newBuilder()
                                .setAddress(entryAddress)
                                .setKeepLatest(1))
                        .build()));
        assertThat(pruneVersionsRefused.getStatus().getCode())
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(pruneVersionsRefused.getStatus().getDescription())
                .contains("PruneVersions");

        StatusRuntimeException queriedPruneVersions = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.getArchiveMutation(GetArchiveMutationRequest.newBuilder()
                        .setAccountId(ACCOUNT)
                        .setOperationId(pruneVersionsOpId)
                        .build()));
        assertThat(queriedPruneVersions.getStatus().getCode())
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(queriedPruneVersions.getStatus().getDescription())
                .contains("PruneVersions");

        // Reusing an existing operation_id on DeleteRendition or PruneVersions is ALREADY_EXISTS.
        StatusRuntimeException reusedOnRendition = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.deleteRendition(
                        saveOpId,
                        DeleteRenditionRequest.newBuilder()
                                .setAddress(entryAddress)
                                .setRendition("original")
                                .setReason("GDPR erasure")
                                .build()));
        assertThat(reusedOnRendition.getStatus().getCode()).isEqualTo(Status.Code.ALREADY_EXISTS);

        // DeleteRendition and PruneVersions on an unknown archive or missing entry return NOT_FOUND
        // without recording a refusal outcome.
        EntryAddress unknownArchiveAddress = EntryAddress.newBuilder()
                .setAccountId(ACCOUNT)
                .setArchive("unknown-archive")
                .setEntryId("e-conflict")
                .build();
        StatusRuntimeException unknownArchiveRendition = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.deleteRendition(
                        "aaaaaaaa-2222-4333-8444-555555555555",
                        DeleteRenditionRequest.newBuilder()
                                .setAddress(unknownArchiveAddress)
                                .setRendition("original")
                                .setReason("GDPR erasure")
                                .build()));
        assertThat(unknownArchiveRendition.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);

        StatusRuntimeException unknownArchivePrune = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.pruneVersions(
                        "bbbbbbbb-2222-4333-8444-555555555555",
                        PruneVersionsRequest.newBuilder()
                                .setAddress(unknownArchiveAddress)
                                .setKeepLatest(1)
                                .build()));
        assertThat(unknownArchivePrune.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);

        EntryAddress missingEntryAddress = EntryAddress.newBuilder()
                .setAccountId(ACCOUNT)
                .setArchive(ARCHIVE)
                .setEntryId("missing-entry")
                .build();
        StatusRuntimeException missingEntryRendition = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.deleteRendition(
                        "cccccccc-2222-4333-8444-555555555555",
                        DeleteRenditionRequest.newBuilder()
                                .setAddress(missingEntryAddress)
                                .setRendition("original")
                                .setReason("GDPR erasure")
                                .build()));
        assertThat(missingEntryRendition.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);

        StatusRuntimeException missingEntryPrune = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.pruneVersions(
                        "dddddddd-2222-4333-8444-555555555555",
                        PruneVersionsRequest.newBuilder()
                                .setAddress(missingEntryAddress)
                                .setKeepLatest(1)
                                .build()));
        assertThat(missingEntryPrune.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(recordedOutcomes).doesNotContainKeys(
                "aaaaaaaa-2222-4333-8444-555555555555",
                "bbbbbbbb-2222-4333-8444-555555555555",
                "cccccccc-2222-4333-8444-555555555555",
                "dddddddd-2222-4333-8444-555555555555");
    }

    @Test
    void refuseUnsupportedMutationPropagatesUnconfirmedSaveFailureAndUnimplemented()
            throws Exception {
        EntryAddress entryAddress = EntryAddress.newBuilder()
                .setAccountId(ACCOUNT)
                .setArchive(ARCHIVE)
                .setEntryId("e-unconfirmed")
                .build();
        String unimplementedOpId = "88888888-2222-4333-8444-555555555555";
        String unrecordedPreconditionOpId = "99999999-2222-4333-8444-555555555555";

        startService(new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override
            public void getOperationOutcome(
                    GetOperationOutcomeRequest request,
                    StreamObserver<GetOperationOutcomeResponse> responseObserver) {
                responseObserver.onNext(GetOperationOutcomeResponse.newBuilder()
                        .setNone(NoRecordedOutcome.getDefaultInstance())
                        .build());
                responseObserver.onCompleted();
            }

            @Override
            public void getDocument(
                    GetDocumentRequest request,
                    StreamObserver<GetDocumentResponse> responseObserver) {
                responseObserver.onNext(documentWithBlob(
                        request.getAddress(), 1L, "original", ByteString.copyFromUtf8("pdf")));
                responseObserver.onCompleted();
            }

            @Override
            public void saveDocument(
                    SaveDocumentRequest request,
                    StreamObserver<SaveDocumentResponse> responseObserver) {
                if (request.getOperationId().equals(unimplementedOpId)) {
                    responseObserver.onError(Status.UNIMPLEMENTED
                            .withDescription("saveDocument not mounted")
                            .asRuntimeException());
                    return;
                }
                responseObserver.onError(Status.FAILED_PRECONDITION
                        .withDescription("pre-rejection failure without recorded outcome")
                        .asRuntimeException());
            }
        });

        ArchiveBindings bindings = (acct, name) -> Optional.of(
                new ArchiveBinding(acct, name, "ds", "", VersioningPolicy.VERSIONING_POLICY_RETAINED));
        DocumentArchive archive = new DocumentArchive(channel, bindings, FIXED_CLOCK);

        StatusRuntimeException unimplemented = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.deleteRendition(
                        unimplementedOpId,
                        DeleteRenditionRequest.newBuilder()
                                .setAddress(entryAddress)
                                .setRendition("original")
                                .setReason("GDPR erasure")
                                .build()));
        assertThat(unimplemented.getStatus().getCode()).isEqualTo(Status.Code.UNIMPLEMENTED);

        StatusRuntimeException unconfirmed = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.pruneVersions(
                        unrecordedPreconditionOpId,
                        PruneVersionsRequest.newBuilder()
                                .setAddress(entryAddress)
                                .setKeepLatest(1)
                                .build()));
        assertThat(unconfirmed.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(unconfirmed.getStatus().getDescription())
                .contains("pre-rejection failure without recorded outcome");

        StatusRuntimeException notFoundAfterUnconfirmed = catchThrowableOfType(
                StatusRuntimeException.class,
                () -> archive.getArchiveMutation(GetArchiveMutationRequest.newBuilder()
                        .setAccountId(ACCOUNT)
                        .setOperationId(unrecordedPreconditionOpId)
                        .build()));
        assertThat(notFoundAfterUnconfirmed.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void aStreamedUploadSendsItsHeaderFirstAndNoChunkBeforeAcceptedThenTheTrailerLast() throws Exception {
        ByteString body = pdfBytes(2 * 1024 * 1024);
        NodeAddress entryNode = entryNode("e-flow");
        V2Uploads v2 = new V2Uploads(entryNode, body, header -> null);
        startService(v2);

        AtomicBoolean downstreamReady = new AtomicBoolean(false);
        AtomicReference<ClientCall.Listener<?>> uploadListener = new AtomicReference<>();
        Channel throttledChannel = ClientInterceptors.intercept(channel, new ClientInterceptor() {
            @Override
            public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                    MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
                ClientCall<ReqT, RespT> call = next.newCall(method, callOptions);
                if (!method.getFullMethodName().equals(
                        DocumentServiceGrpc.getUploadDocumentMethod().getFullMethodName())) {
                    return call;
                }
                return new ForwardingClientCall.SimpleForwardingClientCall<>(call) {
                    @Override
                    public void start(Listener<RespT> responseListener, Metadata headers) {
                        uploadListener.set(responseListener);
                        super.start(responseListener, headers);
                    }

                    @Override
                    public boolean isReady() {
                        return downstreamReady.get();
                    }
                };
            }
        });

        v2.answerAccepted.set(false);
        Received received = new Received();
        RenditionUploads.FlowControlledUpload stream = new RenditionUploads(archive(throttledChannel))
                .uploadFlowControlled(received);
        assertThat(stream.isReady()).isTrue();
        stream.onNext(header("e-flow", "op-flow-1", body.size(), "").build());

        // The header is on the wire, and nothing more may be sent until v2 accepts it.
        assertThat(v2.frames).hasSize(1);
        UploadHeader sent = v2.frames.getFirst().getHeader();
        assertThat(sent.hasInlineData()).isFalse();
        assertThat(sent.getStreamed().getCoreInTrailer()).isTrue();
        assertThat(stream.isReady()).isFalse();
        assertThat(stream.awaitReady(TimeUnit.MILLISECONDS.toNanos(15))).isFalse();

        v2.accept();
        // Accepted, but the downstream call is not ready yet.
        assertThat(stream.isReady()).isFalse();
        CompletableFuture<Boolean> waiter = CompletableFuture.supplyAsync(() -> {
            try {
                return stream.awaitReady(TimeUnit.SECONDS.toNanos(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        });
        downstreamReady.set(true);
        uploadListener.get().onReady();
        assertThat(waiter.get(5, TimeUnit.SECONDS)).isTrue();

        for (ByteString chunk : chunks(body, 64 * 1024)) {
            assertThat(stream.awaitReady(TimeUnit.SECONDS.toNanos(5))).isTrue();
            stream.onNext(UploadRenditionRequest.newBuilder().setChunk(chunk).build());
        }
        stream.onCompleted();

        UploadRenditionResponse response = received.done.get(5, TimeUnit.SECONDS);
        assertThat(response.getVersion()).isEqualTo(1L);
        assertThat(response.getSizeBytes()).isEqualTo(body.size());
        assertThat(v2.frames.getFirst().hasHeader()).isTrue();
        assertThat(v2.frames.subList(1, v2.frames.size() - 1))
                .allMatch(UploadDocumentRequest::hasData);
        assertThat(v2.frames.subList(1, v2.frames.size() - 1).stream().mapToLong(f -> f.getData().size()).sum())
                .isEqualTo(body.size());
        UploadDocumentRequest last = v2.frames.getLast();
        assertThat(last.hasTrailer()).isTrue();
        // Only CORE may differ: the blob bag and ownership are the header's.
        assertThat(last.getTrailer().getDocument().getBlobBag()).isEqualTo(sent.getSave().getDocument().getBlobBag());
        assertThat(last.getTrailer().getDocument().getOwnership())
                .isEqualTo(sent.getSave().getDocument().getOwnership());
        // The finished CORE carries the classification of the bytes, which the header could not.
        assertThat(last.getTrailer().getDocument()).isNotEqualTo(sent.getSave().getDocument());
    }

    @Test
    void aRefusedStreamedHeaderEndsTheUploadBeforeAnyChunkIsForwarded() throws Exception {
        ByteString body = pdfBytes(2 * 1024 * 1024);
        V2Uploads v2 = new V2Uploads(entryNode("e-denied"), body,
                header -> Status.PERMISSION_DENIED.withDescription("The caller may not write this document")
                        .asRuntimeException());
        startService(v2);
        Received received = new Received();
        RenditionUploads.FlowControlledUpload stream = new RenditionUploads(archive(channel))
                .uploadFlowControlled(received);
        stream.onNext(header("e-denied", "op-denied", body.size(), "").build());

        assertThat(stream.awaitReady(TimeUnit.SECONDS.toNanos(5))).isTrue();
        assertThatThrownBy(() -> received.done.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining("PERMISSION_DENIED");
        // A chunk sent after the refusal is dropped, never forwarded.
        stream.onNext(UploadRenditionRequest.newBuilder().setChunk(body.substring(0, 1024)).build());
        assertThat(v2.frames).hasSize(1);
        assertThat(v2.frames.getFirst().hasHeader()).isTrue();
    }

    /**
     * The HTTP route waits for readiness, then looks at its response future before it blocks
     * reading the request body. A refusal that v2 delivers from its own thread must not wake
     * that wait before the response observer has been told, or the route reads a body that
     * the client is holding back until it has seen the status line.
     */
    @Test
    void awaitReadyOnARefusedHeaderReturnsOnlyAfterTheRefusalReachedTheObserver() throws Exception {
        ByteString body = pdfBytes(2 * 1024 * 1024);
        V2Uploads v2 = new V2Uploads(entryNode("e-late-denied"), body, header -> null);
        v2.answerAccepted.set(false);
        startService(v2);
        CountDownLatch refusalEntered = new CountDownLatch(1);
        CountDownLatch releaseRefusal = new CountDownLatch(1);
        // The observer is slow inside onError, which widens the window between the upload
        // finishing and its outcome reaching the producer.
        Received received = new Received() {
            @Override
            public void onError(Throwable t) {
                refusalEntered.countDown();
                try {
                    releaseRefusal.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                super.onError(t);
            }
        };
        RenditionUploads.FlowControlledUpload stream = new RenditionUploads(archive(channel))
                .uploadFlowControlled(received);
        stream.onNext(header("e-late-denied", "op-late-denied", body.size(), "").build());
        assertThat(v2.frames).hasSize(1);
        assertThat(stream.isReady()).isFalse();

        // The producer does what UploadHttpServer does: wait, then check the response.
        CompletableFuture<Boolean> producer = CompletableFuture.supplyAsync(() -> {
            try {
                return stream.awaitReady(TimeUnit.SECONDS.toNanos(5)) && received.done.isDone();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        });
        // v2 refuses from another thread, as the in-process server executor does in production.
        CompletableFuture<Void> refuser = CompletableFuture.runAsync(() -> v2.refuse(
                Status.PERMISSION_DENIED.withDescription("The caller may not write this document")
                        .asRuntimeException()));
        assertThat(refusalEntered.await(5, TimeUnit.SECONDS)).isTrue();

        // The refusal is on its way to the observer but has not arrived. The producer must still wait.
        assertThatThrownBy(() -> producer.get(1, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);
        assertThat(stream.isReady()).isFalse();

        releaseRefusal.countDown();
        refuser.get(5, TimeUnit.SECONDS);
        assertThat(producer.get(5, TimeUnit.SECONDS))
                .as("awaitReady returned with the refusal already visible on the response")
                .isTrue();
        assertThat(stream.isReady()).isTrue();
        assertThatThrownBy(() -> received.done.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining("PERMISSION_DENIED");
        assertThat(v2.frames).hasSize(1);
    }

    @Test
    void aRenditionOfAtMostOneMebibyteIsOneInlineHeaderWithItsFinishedCore() throws Exception {
        ByteString body = pdfBytes(RenditionUploads.INLINE_BODY_MAX_BYTES);
        V2Uploads v2 = new V2Uploads(entryNode("e-inline"), body, header -> null);
        startService(v2);
        Received received = new Received();
        RenditionUploads.FlowControlledUpload stream = new RenditionUploads(archive(channel))
                .uploadFlowControlled(received);
        stream.onNext(header("e-inline", "op-inline", body.size(), "").build());
        assertThat(v2.frames).isEmpty();
        for (ByteString chunk : chunks(body, 64 * 1024)) {
            assertThat(stream.isReady()).isTrue();
            stream.onNext(UploadRenditionRequest.newBuilder().setChunk(chunk).build());
        }
        stream.onCompleted();

        assertThat(received.done.get(5, TimeUnit.SECONDS).getVersion()).isEqualTo(1L);
        assertThat(v2.frames).hasSize(1);
        UploadHeader sent = v2.frames.getFirst().getHeader();
        assertThat(sent.getInlineData()).isEqualTo(body);
        assertThat(sent.hasStreamed()).isFalse();
        assertThat(v2.answers).containsExactly(UploadDocumentResponse.AnswerCase.SAVED);
    }

    @Test
    void anInlineUploadIdentifiesItsPrimaryFromTheWindowsAlone() throws Exception {
        ByteString body = opaqueBytes(LARGER_THAN_THE_WINDOWS);
        V2Uploads v2 = new V2Uploads(entryNode("e-windows"), body, header -> null);
        startService(v2);
        Received received = new Received();
        RenditionUploads.FlowControlledUpload stream = new RenditionUploads(archive(channel))
                .uploadFlowControlled(received);
        stream.onNext(header("e-windows", "op-windows", body.size(), "").build());
        for (ByteString chunk : chunks(body, 64 * 1024)) {
            stream.onNext(UploadRenditionRequest.newBuilder().setChunk(chunk).build());
        }
        stream.onCompleted();
        received.done.get(5, TimeUnit.SECONDS);

        assertThat(publishedSignatureEvidence(v2.frames.getFirst().getHeader().getSave()))
                .contains("reached outside the captured windows")
                .doesNotContain(" and 0 reached outside");
    }

    @Test
    void reuploadingTheSameInlineBytesKeepsTheStoredClassification() throws Exception {
        // Larger than the head window, with no expected_sha256: the digest has to come from
        // the bytes in hand, because the windows no longer hold them all.
        ByteString body = opaqueBytes(LARGER_THAN_THE_WINDOWS);
        NodeAddress node = entryNode("e-again");
        V2Uploads v2 = new V2Uploads(node, body, header -> null);
        startService(v2);
        uploadInline(v2, "e-again", "op-first", body);
        Classification first = ArchiveClassifications.decodeClassification(
                v2.frames.getFirst().getHeader().getSave().getDocument().getSearchMetadata()
                        .getMetadataOrThrow(ArchiveClassifications.CLASSIFICATION_METADATA_KEY));
        Classification stored = first.toBuilder()
                .setClassifiedAt(com.google.protobuf.Timestamp.newBuilder().setSeconds(1L)).build();
        GetDocumentResponse current = documentWithBlob(node, 1L, "original", body);
        v2.current = current.toBuilder().setDocument(current.getDocument().toBuilder()
                .setSearchMetadata(current.getDocument().getSearchMetadata().toBuilder().putMetadata(
                        ArchiveClassifications.CLASSIFICATION_METADATA_KEY,
                        ArchiveClassifications.encodeClassification(stored)))).build();
        v2.frames.clear();

        uploadInline(v2, "e-again", "op-second", body);

        assertThat(ArchiveClassifications.decodeClassification(
                v2.frames.getFirst().getHeader().getSave().getDocument().getSearchMetadata()
                        .getMetadataOrThrow(ArchiveClassifications.CLASSIFICATION_METADATA_KEY)))
                .isEqualTo(stored);
    }

    private void uploadInline(V2Uploads v2, String entryId, String operationId, ByteString body) throws Exception {
        Received received = new Received();
        RenditionUploads.FlowControlledUpload stream = new RenditionUploads(archive(channel))
                .uploadFlowControlled(received);
        stream.onNext(header(entryId, operationId, body.size(), "").build());
        for (ByteString chunk : chunks(body, 64 * 1024)) {
            stream.onNext(UploadRenditionRequest.newBuilder().setChunk(chunk).build());
        }
        stream.onCompleted();
        received.done.get(5, TimeUnit.SECONDS);
    }

    @Test
    void putEntryIdentifiesItsPrimaryFromTheWindowsAlone() throws Exception {
        assertThat(publishedSignatureEvidence(putOriginal("e-large", opaqueBytes(LARGER_THAN_THE_WINDOWS))))
                .contains("reached outside the captured windows")
                .doesNotContain(" and 0 reached outside");
    }

    @Test
    void aPrimaryInsideTheWindowsStaysFullyObservable() throws Exception {
        assertThat(publishedSignatureEvidence(putOriginal("e-small", opaqueBytes(4 * 1024))))
                .contains(" and 0 reached outside the captured windows");
    }

    @Test
    void windowsOfMatchesAStreamedCaptureAndKeepsOnlyHeadAndTail() {
        byte[] bytes = new byte[LARGER_THAN_THE_WINDOWS];
        new java.util.Random(767).nextBytes(bytes);
        // A rope is how large content arrives: no single flat buffer to copy.
        ByteString rope = ByteString.copyFrom(bytes, 0, 100_000)
                .concat(ByteString.copyFrom(bytes, 100_000, bytes.length - 100_000));
        var windows = ArchiveClassifications.windowsOf(rope);
        var streamed = new ai.protomolt.proto.asset.characterize.WindowCapture();
        streamed.update(bytes, 0, bytes.length);

        assertThat(windows.sizeBytes()).isEqualTo(bytes.length);
        assertThat(windows.head()).isEqualTo(streamed.windows().head())
                .hasSize(ai.protomolt.proto.asset.characterize.ByteWindows.DEFAULT_HEAD_BYTES);
        assertThat(windows.tail()).isEqualTo(streamed.windows().tail())
                .hasSize(ai.protomolt.proto.asset.characterize.ByteWindows.DEFAULT_TAIL_BYTES);
        assertThat(windows.byteAt(ai.protomolt.proto.asset.characterize.ByteWindows.DEFAULT_HEAD_BYTES))
                .isEqualTo(ai.protomolt.proto.asset.characterize.ByteWindows.NOT_OBSERVED);
        assertThat(windows.byteAt(bytes.length - 1L)).isEqualTo(bytes[bytes.length - 1] & 0xFF);
        assertThat(ArchiveClassifications.windowsOf(ByteString.EMPTY).sizeBytes()).isZero();
    }

    /** Saves one original rendition through PutEntry and returns the save the archive sent. */
    private SaveDocumentRequest putOriginal(String entryId, ByteString body) throws Exception {
        NodeAddress node = entryNode(entryId);
        List<SaveDocumentRequest> saves = new java.util.concurrent.CopyOnWriteArrayList<>();
        startService(new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override
            public void getOperationOutcome(GetOperationOutcomeRequest request,
                    StreamObserver<GetOperationOutcomeResponse> responseObserver) {
                responseObserver.onNext(GetOperationOutcomeResponse.getDefaultInstance());
                responseObserver.onCompleted();
            }

            @Override
            public void listRevisions(ListRevisionsRequest request,
                    StreamObserver<ListRevisionsResponse> responseObserver) {
                responseObserver.onNext(ListRevisionsResponse.getDefaultInstance());
                responseObserver.onCompleted();
            }

            @Override
            public void getDocument(GetDocumentRequest request,
                    StreamObserver<GetDocumentResponse> responseObserver) {
                if (saves.isEmpty()) {
                    responseObserver.onError(Status.NOT_FOUND.asRuntimeException());
                    return;
                }
                responseObserver.onNext(documentWithBlob(node, 1L, "original", body));
                responseObserver.onCompleted();
            }

            @Override
            public void saveDocument(SaveDocumentRequest request,
                    StreamObserver<SaveDocumentResponse> responseObserver) {
                saves.add(request);
                responseObserver.onNext(SaveDocumentResponse.newBuilder()
                        .setOperationId(request.getOperationId())
                        .setAccession(Accession.newBuilder().setAddress(node).setRevision(1L))
                        .build());
                responseObserver.onCompleted();
            }
        });
        archive(channel).putEntry(PutEntryRequest.newBuilder()
                .setAddress(EntryAddress.newBuilder()
                        .setAccountId(ACCOUNT).setArchive(ARCHIVE).setEntryId(entryId))
                .addRenditions(RenditionContent.newBuilder()
                        .setRendition(RenditionDescriptor.newBuilder()
                                .setName("original").setMediaType("application/octet-stream"))
                        .setData(body))
                .build());
        assertThat(saves).hasSize(1);
        return saves.getFirst();
    }

    private static String publishedSignatureEvidence(SaveDocumentRequest save) {
        return ArchiveClassifications.decodeClassification(save.getDocument().getSearchMetadata()
                        .getMetadataOrThrow(ArchiveClassifications.CLASSIFICATION_METADATA_KEY))
                .getEvidenceList().stream()
                .filter(evidence -> evidence.getSignal().equals("published-signature"))
                .map(ai.protomolt.proto.asset.v1.CharacterizationEvidence::getObservation)
                .findFirst().orElseThrow();
    }

    /** Bytes no format signature claims, longer or shorter than the windows as the test needs. */
    private static ByteString opaqueBytes(int size) {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) {
            bytes[i] = (byte) (i % 2 == 0 ? 0x00 : 0xEE);
        }
        return ByteString.copyFrom(bytes);
    }

    @Test
    void anInlineRenditionLongerThanTheInlineLimitIsRefusedWithoutReachingV2() throws Exception {
        ByteString body = pdfBytes(RenditionUploads.INLINE_BODY_MAX_BYTES + 1);
        V2Uploads v2 = new V2Uploads(entryNode("e-long"), body, header -> null);
        startService(v2);
        Received received = new Received();
        RenditionUploads.FlowControlledUpload stream = new RenditionUploads(archive(channel))
                .uploadFlowControlled(received);
        stream.onNext(header("e-long", "op-long", 10, "").build());
        stream.onNext(UploadRenditionRequest.newBuilder().setChunk(body).build());

        assertThatThrownBy(() -> received.done.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining("more bytes than its size_bytes 10");
        assertThat(v2.frames).isEmpty();
    }

    @Test
    void aHeaderV2ReplaysSendsNoChunkAndAnswersTheRecordedRendition() throws Exception {
        ByteString body = pdfBytes(2 * 1024 * 1024);
        V2Uploads v2 = new V2Uploads(entryNode("e-replay"), body, header -> null);
        v2.replayHeaders = true;
        startService(v2);
        Received received = new Received();
        RenditionUploads.FlowControlledUpload stream = new RenditionUploads(archive(channel))
                .uploadFlowControlled(received);
        stream.onNext(header("e-replay", "op-replay", body.size(), RenditionReads.sha256Hex(body)).build());

        UploadRenditionResponse response = received.done.get(5, TimeUnit.SECONDS);
        assertThat(response.getReplayed()).isTrue();
        assertThat(response.getSizeBytes()).isEqualTo(body.size());
        assertThat(v2.frames).hasSize(1);
        assertThat(v2.answers).containsExactly(UploadDocumentResponse.AnswerCase.REPLAYED);
    }

    /** A v2 document service whose UploadDocument answers like the bidirectional handshake. */
    private static final class V2Uploads extends DocumentServiceGrpc.DocumentServiceImplBase {
        final List<UploadDocumentRequest> frames = new java.util.concurrent.CopyOnWriteArrayList<>();
        final List<UploadDocumentResponse.AnswerCase> answers = new java.util.concurrent.CopyOnWriteArrayList<>();
        final AtomicBoolean answerAccepted = new AtomicBoolean(true);
        final AtomicBoolean committed = new AtomicBoolean(false);
        private final AtomicReference<StreamObserver<UploadDocumentResponse>> open = new AtomicReference<>();
        private final NodeAddress entryNode;
        private final ByteString body;
        private final java.util.function.Function<UploadHeader, StatusRuntimeException> refuse;
        volatile boolean replayHeaders;
        volatile GetDocumentResponse current;

        V2Uploads(NodeAddress entryNode, ByteString body,
                java.util.function.Function<UploadHeader, StatusRuntimeException> refuse) {
            this.entryNode = entryNode;
            this.body = body;
            this.refuse = refuse;
        }

        void accept() {
            answer(open.get(), UploadDocumentResponse.newBuilder()
                    .setAccepted(ai.protomolt.proto.repo.v2.UploadAccepted.getDefaultInstance()).build());
        }

        /** Refuses the open upload from the calling thread, after its header was taken. */
        void refuse(StatusRuntimeException status) {
            open.get().onError(status);
        }

        private void answer(StreamObserver<UploadDocumentResponse> responses, UploadDocumentResponse answer) {
            answers.add(answer.getAnswerCase());
            responses.onNext(answer);
        }

        private SaveDocumentResponse saved(boolean replayed) {
            committed.set(true);
            return SaveDocumentResponse.newBuilder().setOperationId("op").setReplayed(replayed)
                    .setAccession(Accession.newBuilder().setAddress(entryNode).setRevision(1L)).build();
        }

        @Override
        public void getOperationOutcome(
                GetOperationOutcomeRequest request, StreamObserver<GetOperationOutcomeResponse> responseObserver) {
            responseObserver.onNext(GetOperationOutcomeResponse.getDefaultInstance());
            responseObserver.onCompleted();
        }

        @Override
        public void listRevisions(
                ListRevisionsRequest request, StreamObserver<ListRevisionsResponse> responseObserver) {
            responseObserver.onNext(ListRevisionsResponse.getDefaultInstance());
            responseObserver.onCompleted();
        }

        @Override
        public void getDocument(GetDocumentRequest request, StreamObserver<GetDocumentResponse> responseObserver) {
            if (!committed.get()) {
                responseObserver.onError(Status.NOT_FOUND.asRuntimeException());
                return;
            }
            responseObserver.onNext(current != null ? current : documentWithBlob(entryNode, 1L, "original", body));
            responseObserver.onCompleted();
        }

        @Override
        public StreamObserver<UploadDocumentRequest> uploadDocument(
                StreamObserver<UploadDocumentResponse> responseObserver) {
            open.set(responseObserver);
            return new StreamObserver<>() {
                @Override
                public void onNext(UploadDocumentRequest value) {
                    frames.add(value);
                    if (!value.hasHeader()) {
                        return;
                    }
                    StatusRuntimeException refusal = refuse.apply(value.getHeader());
                    if (refusal != null) {
                        responseObserver.onError(refusal);
                    } else if (value.getHeader().hasInlineData()) {
                        answer(responseObserver, UploadDocumentResponse.newBuilder().setSaved(saved(false)).build());
                        responseObserver.onCompleted();
                    } else if (replayHeaders) {
                        answer(responseObserver, UploadDocumentResponse.newBuilder().setReplayed(saved(true)).build());
                        responseObserver.onCompleted();
                    } else if (answerAccepted.get()) {
                        accept();
                    }
                }

                @Override
                public void onError(Throwable t) {
                }

                @Override
                public void onCompleted() {
                    if (frames.getFirst().getHeader().hasStreamed() && !replayHeaders) {
                        answer(responseObserver, UploadDocumentResponse.newBuilder().setSaved(saved(false)).build());
                        responseObserver.onCompleted();
                    }
                }
            };
        }
    }

    /** The archive client's side of one upload. */
    private static class Received implements StreamObserver<UploadRenditionResponse> {
        final CompletableFuture<UploadRenditionResponse> done = new CompletableFuture<>();
        private UploadRenditionResponse result;

        @Override
        public void onNext(UploadRenditionResponse value) {
            result = value;
        }

        @Override
        public void onError(Throwable t) {
            done.completeExceptionally(t);
        }

        @Override
        public void onCompleted() {
            done.complete(result);
        }
    }

    private static DocumentArchive archive(Channel documents) {
        ArchiveBindings bindings = (acct, name) -> Optional.of(
                new ArchiveBinding(acct, name, "ds", "intake", VersioningPolicy.VERSIONING_POLICY_RETAINED));
        return new DocumentArchive(documents, bindings, FIXED_CLOCK);
    }

    private static NodeAddress entryNode(String entryId) {
        return ArchiveCoordinates.address(
                EntryAddress.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE).setEntryId(entryId).build());
    }

    private static UploadRenditionRequest.Builder header(
            String entryId, String operationId, long sizeBytes, String expectedSha256) {
        return UploadRenditionRequest.newBuilder()
                .setHeader(UploadRenditionHeader.newBuilder()
                        .setOperationId(operationId)
                        .setSizeBytes(sizeBytes)
                        .setExpectedSha256(expectedSha256)
                        .setAddress(EntryAddress.newBuilder()
                                .setAccountId(ACCOUNT)
                                .setArchive(ARCHIVE)
                                .setEntryId(entryId))
                        .setRendition(RenditionDescriptor.newBuilder()
                                .setName("original")
                                .setMediaType("application/pdf")));
    }

    private static final int LARGER_THAN_THE_WINDOWS = 512 * 1024;

    private static DocumentArchiveBridges.DerivedRendition derivedRendition(byte[] content) {
        return DocumentArchiveBridges.DerivedRendition.of(
                ai.protomolt.proto.repo.archive.v1.RenditionDescriptor.newBuilder()
                        .setName("parsed-text").setMediaType("text/plain").build(),
                new ai.protomolt.proto.asset.bridge.Bridge.Derivation(content, null, List.of()),
                ai.protomolt.proto.repo.archive.v1.BridgeOutcome.newBuilder());
    }

    @Test
    void everyBlobOfADerivedRenditionSharesOneCopyOfItsBytes() {
        byte[] content = "derived".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        var item = derivedRendition(content);

        assertThat(item.data().toByteArray()).isEqualTo(content);
        assertThat(DocumentArchiveBridges.derivedBlob("b", item).getData()).isSameAs(item.data());
        assertThat(DocumentArchiveBridges.derivedBlob("b", item).build().getData()).isSameAs(item.data());
    }

    @Test
    void theDerivedUnchangedCheckComparesWithoutAllocatingTheBytes() {
        var item = derivedRendition(new byte[16 * 1024 * 1024]);
        var stored = DocumentArchiveBridges.derivedBlob("b", item).clearData()
                .setSizeBytes(item.data().size())
                .setChecksum(RenditionReads.sha256Hex(item.data()))
                .build();
        var threads = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
        long thread = Thread.currentThread().threadId();
        long before = threads.getThreadAllocatedBytes(thread);

        boolean same = DocumentArchiveBridges.derivedRenditionUnchanged("b", item, List.of(stored));

        assertThat(threads.getThreadAllocatedBytes(thread) - before).isLessThan(1024 * 1024);
        assertThat(same).isTrue();
        assertThat(DocumentArchiveBridges.derivedRenditionUnchanged(
                "b", item, List.of(stored.toBuilder().setChecksum("0".repeat(64)).build()))).isFalse();
        assertThat(DocumentArchiveBridges.derivedRenditionUnchanged("other", item, List.of(stored))).isFalse();
    }

    private static ByteString pdfBytes(int size) {
        byte[] bytes = new byte[size];
        byte[] head = "%PDF-1.7\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        System.arraycopy(head, 0, bytes, 0, head.length);
        byte[] tail = "\n%%EOF\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        System.arraycopy(tail, 0, bytes, size - tail.length, tail.length);
        return ByteString.copyFrom(bytes);
    }

    private static List<ByteString> chunks(ByteString body, int size) {
        List<ByteString> chunks = new ArrayList<>();
        for (int offset = 0; offset < body.size(); offset += size) {
            chunks.add(body.substring(offset, Math.min(body.size(), offset + size)));
        }
        return chunks;
    }

    @Test
    void closingRenditionInputCancelsUnderlyingRpc() throws Exception {
        ByteString body = ByteString.copyFromUtf8("stream-body");
        NodeAddress node = ArchiveCoordinates.address(EntryAddress.newBuilder()
                .setAccountId(ACCOUNT).setArchive(ARCHIVE).setEntryId("close-read").build());
        var cancelled = new java.util.concurrent.CountDownLatch(1);
        startService(new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override public void getDocument(GetDocumentRequest request, StreamObserver<GetDocumentResponse> response) {
                response.onNext(documentWithBlob(node, 1L, "original", body));
                response.onCompleted();
            }
            @Override public void readBlob(ReadBlobRequest request, StreamObserver<ReadBlobResponse> response) {
                ((io.grpc.stub.ServerCallStreamObserver<ReadBlobResponse>) response)
                        .setOnCancelHandler(cancelled::countDown);
                response.onNext(ReadBlobResponse.newBuilder().setData(body).build());
            }
        });
        var archive = new DocumentArchive(channel, (a, n) -> Optional.of(new ArchiveBinding(
                a, n, "ds", "intake", VersioningPolicy.VERSIONING_POLICY_RETAINED)), FIXED_CLOCK);
        var opened = new RenditionReads(archive).open(ai.protomolt.proto.repo.archive.v1.ReadRenditionRequest.newBuilder()
                .setAddress(EntryAddress.newBuilder().setAccountId(ACCOUNT).setArchive(ARCHIVE).setEntryId("close-read"))
                .setRendition("original").build());
        assertThat(opened.body().read()).isEqualTo((int) 's');
        opened.body().close();
        assertThat(cancelled.await(2, TimeUnit.SECONDS)).as("closing the read must cancel its live RPC").isTrue();
    }

    private void startService(DocumentServiceGrpc.DocumentServiceImplBase service) throws Exception {
        String name = "doc-archive-unit-" + UUID.randomUUID();
        server = InProcessServerBuilder.forName(name).directExecutor().addService(service).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    private static DocumentSummary summary(NodeAddress address, long revision, String title) {
        return DocumentSummary.newBuilder()
                .setAddress(address)
                .setRevision(revision)
                .setCommittedAt(NOW)
                .setLookup(DocumentLookup.newBuilder().setTitle(title).setCreationDate(NOW))
                .build();
    }

    private static GetDocumentResponse documentWithBlob(
            NodeAddress address, long revision, String blobId, ByteString data) {
        String sha = RenditionReads.sha256Hex(data);
        return GetDocumentResponse.newBuilder()
                .setManifest(DocumentManifest.newBuilder()
                        .setAddress(address)
                        .setRevision(revision)
                        .setCommittedAt(NOW)
                        .addParts(PartManifestEntry.newBuilder()
                                .setSelector(ArchiveCoordinates.CORE)
                                .setState(PartState.PART_STATE_PRESENT)
                                .setSizeBytes(32)
                                .setSha256("a".repeat(64))
                                .setWrittenInRevision(revision)
                                .setWrittenAt(NOW)
                                .setOwner(INTAKE_OWNER))
                        .addParts(PartManifestEntry.newBuilder()
                                .setSelector(ArchiveCoordinates.BLOBS)
                                .setState(PartState.PART_STATE_PRESENT)
                                .setSizeBytes(64)
                                .setSha256("b".repeat(64))
                                .setWrittenInRevision(revision)
                                .setWrittenAt(NOW)
                                .setOwner(INTAKE_OWNER)))
                .setDocument(Document.newBuilder()
                        .setDocId(address.getDocId())
                        .setOwnership(OwnershipContext.newBuilder()
                                .setAccountId(address.getAccountId())
                                .setDatasourceId("ds"))
                        .setSearchMetadata(SearchMetadata.newBuilder()
                                .setTitle("Title")
                                .setCreationDate(NOW))
                        .setBlobBag(BlobBag.newBuilder()
                                .setBlobs(Blobs.newBuilder()
                                        .addBlob(Blob.newBuilder()
                                                .setBlobId(blobId)
                                                .setMimeType("application/pdf")
                                                .setSizeBytes(data.size())
                                                .setChecksum(sha)
                                                .setChecksumType(ChecksumType.CHECKSUM_TYPE_SHA256)
                                                .setWritten(BlobWrite.newBuilder()
                                                        .setRevision(revision)
                                                        .setCommittedAt(NOW))))))
                .setValidation(RevisionValidation.newBuilder()
                        .setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                        .setCandidateSha256("c".repeat(64))
                        .setValidatorProfile("v1"))
                .build();
    }
}
