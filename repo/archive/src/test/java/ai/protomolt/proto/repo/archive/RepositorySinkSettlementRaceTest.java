package ai.protomolt.proto.repo.archive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.RenditionDescriptor;
import ai.protomolt.proto.repo.archive.v1.VersioningPolicy;
import ai.protomolt.proto.repo.archive.v1.WriteAttribution;
import ai.protomolt.proto.repo.sink.v1.ProcessingStateSource;
import ai.protomolt.proto.repo.sink.v1.PublishRepositorySinkRequest;
import ai.protomolt.proto.repo.sink.v1.PublishRepositorySinkResponse;
import ai.protomolt.proto.repo.sink.v1.RenditionProvenance;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkFailure;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkJob;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkJobState;
import ai.protomolt.proto.repo.sink.v1.SinkDestination;
import ai.protomolt.proto.repo.sink.v1.SinkSource;
import ai.protomolt.proto.repo.sink.v1.SourcePartDigest;
import ai.protomolt.proto.repo.v1.Blob;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.BlobWrite;
import ai.protomolt.proto.repo.v1.Blobs;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v1.WriteProvenance;
import ai.protomolt.proto.repo.v2.Accession;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeRequest;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeResponse;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.RejectionReason;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.SaveRejection;
import com.google.protobuf.ByteString;
import com.google.protobuf.Struct;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests covering {@link RepositorySinkSettlement} terminal-commit CAS races, lease
 * preservation, captured-caller binding, and direct committed-revision reads on
 * {@link VersioningPolicy#VERSIONING_POLICY_NONE} archives.
 */
class RepositorySinkSettlementRaceTest {

    private static final String ACCOUNT_ID = "acct-race";
    private static final String ARCHIVE_NAME = "reports";
    private static final String ENTRY_ID = "entry-race-1";
    private static final String OP_ID = "op-race-1";
    private static final Instant NOW = Instant.parse("2026-11-14T00:00:00Z");
    private static final Instant STORED_EXPIRY = Instant.parse("2026-11-13T23:55:00Z");
    private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    private final AtomicBoolean callerBoundInScope = new AtomicBoolean();
    private final AtomicBoolean readObservedBoundCaller = new AtomicBoolean();
    private final AtomicInteger getDocumentRevisionCalls = new AtomicInteger();

    private RecordedOutcome recordedOutcome;
    private Server docServer;
    private ManagedChannel docChannel;
    private SearchMetadata payload;
    private ByteString closureBytes;
    private RenditionProvenance committedProvenance;

    @BeforeEach
    void setUp() throws Exception {
        payload = SearchMetadata.newBuilder().setTitle("Committed Report").build();
        closureBytes = DescriptorFingerprints.closure(SearchMetadata.getDescriptor()).toByteString();
        committedProvenance = sampleProvenance(payload.toByteString(), closureBytes);
        recordedOutcome = RecordedOutcome.newBuilder().setAccession(Accession.newBuilder()
                .setAddress(ArchiveCoordinates.address(entryAddress()))
                .setRevision(1L).setCommittedAt(Timestamp.newBuilder().setSeconds(NOW.getEpochSecond()))
                .setValidation(RevisionValidation.newBuilder().setCandidateSha256("c".repeat(64)))).build();
        String serverName = InProcessServerBuilder.generateName();
        docServer = InProcessServerBuilder.forName(serverName)
                .directExecutor().addService(stubDocumentService()).build().start();
        docChannel = InProcessChannelBuilder.forName(serverName).directExecutor().build();
    }

    @AfterEach
    void tearDown() {
        if (docChannel != null) docChannel.shutdownNow();
        if (docServer != null) docServer.shutdownNow();
    }

    @Test
    void reconcileIfNeededReturnsWinningPeerRecordWhenTerminalReconcileLosesToRetryClaim() {
        InMemoryRepositorySinkJobStore delegate = new InMemoryRepositorySinkJobStore();
        RepositorySinkJobStore.StoredJob initialFailed = seedRetryableFailure(delegate);
        Instant peerExpiry = NOW.plusSeconds(30);
        RepositorySinkJobStore racingStore =
                peerWinsRetryClaimOnTerminalReconcile(delegate, peerExpiry);

        try (RepositorySinkLeaseCoordinator leases = new RepositorySinkLeaseCoordinator(
                "owner-A", racingStore, () -> RepositorySink.LeaseConfig.DEFAULT, FIXED_CLOCK)) {
            RepositorySinkSettlement settlement =
                    new RepositorySinkSettlement(noneVersioningArchive(), FIXED_CLOCK, leases);
            RepositorySinkJobStore.StoredJob reconciled = settlement.reconcileIfNeeded(
                    initialFailed, new RepositorySinkLeaseCoordinator.JobKey(ACCOUNT_ID, OP_ID),
                    scopingCaller(), false);

            assertThat(reconciled.job().getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_QUEUED);
            assertThat(reconciled.lease().ownerId()).isEqualTo("owner-B");
            assertThat(reconciled.lease().leaseEpoch()).isEqualTo(2L);
            assertThat(reconciled.lease().leaseExpiresAt()).isEqualTo(peerExpiry);
            assertThat(reconciled.pendingProvenance()).isNull();
            assertThat(readObservedBoundCaller.get()).isTrue();
        }
    }

    @Test
    void syncPublishAwaitsWinningPeerCleanlyWhenTerminalReconcileLosesRace() {
        InMemoryRepositorySinkJobStore delegate = new InMemoryRepositorySinkJobStore();
        seedRetryableFailure(delegate);
        RepositorySinkJobStore racingStore = peerWinsRetryClaimOnTerminalReconcile(delegate, NOW.plusSeconds(30));
        RepositorySinkJobStore store = new ForwardingJobStore(racingStore) {
            @Override
            public Optional<StoredJob> find(String accountId, String operationId) {
                Optional<StoredJob> snapshot = super.find(accountId, operationId);
                if (snapshot.isPresent() && snapshot.get().job().getState()
                        == RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_QUEUED) {
                    // A receives B's active lease. Its next lookup will observe B's completion.
                    StoredJob peer = snapshot.get();
                    RepositorySinkJob succeeded = peer.job().toBuilder()
                            .setState(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED)
                            .setBytesRendered(payload.getSerializedSize()).setBytesCommitted(payload.getSerializedSize())
                            .setDestinationVersion(1L).setEntryUuid(RepositorySinkRequests.entryUuid(entryAddress()))
                            .setRootChecksum("c".repeat(64)).setReplayed(true)
                            .setProvenance(committedProvenance).clearFailure().build();
                    assertThat(delegate.transitionOwned(
                            peer.withTransition(succeeded, committedProvenance, NOW), "owner-B", 2L)).isTrue();
                }
                return snapshot;
            }

            @Override
            public boolean transitionOwned(StoredJob updated, String ownerId, long leaseEpoch) {
                throw new AssertionError("Publishing instance tried to execute the peer's job");
            }
        };
        DocumentArchive archive = noneVersioningArchive();
        try (RepositorySink sink = new RepositorySink(
                "owner-A", archive, new RenditionUploads(archive, docChannel),
                new RenditionReads(archive), RepositorySinkRenderers::none,
                store, authorizer(scopingCaller()), () -> RepositorySink.LeaseConfig.DEFAULT, FIXED_CLOCK)) {
            PublishRepositorySinkResponse response = sink.publish(publishRequest(false));
            assertThat(response.getJob().getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);
            assertThat(response.getJob().getDestinationVersion()).isEqualTo(1L);
            assertThat(response.getJob().getReplayed()).isTrue();
        }
    }

    @Test
    void syncPublishReturnsTheRecordedRejectionWhenJobReadsFailAfterSettlement() {
        recordedOutcome = RecordedOutcome.newBuilder().setRejection(SaveRejection.newBuilder()
                .setReason(RejectionReason.REJECTION_REASON_VALIDATION_FAILED)
                .setMessage("Invalid rendition")).build();
        var caller = new RepositorySinkAuthorizer.CapturedCaller() {
            @Override
            public <T> T callForCommit(EntryAddress destination, String datasourceId,
                    WriteAttribution writtenBy, Supplier<T> action) {
                throw Status.UNAVAILABLE.withDescription("Upload reply lost").asRuntimeException();
            }
        };
        InMemoryRepositorySinkJobStore delegate = new InMemoryRepositorySinkJobStore();
        RepositorySinkJobStore store = new ForwardingJobStore(delegate) {
            @Override
            public Optional<StoredJob> find(String accountId, String operationId) {
                Optional<StoredJob> row = super.find(accountId, operationId);
                if (row.isPresent() && row.get().job().getState()
                        == RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_FAILED) {
                    throw Status.UNAVAILABLE.withDescription("Job lookup unavailable").asRuntimeException();
                }
                return row;
            }
        };
        DocumentArchive archive = noneVersioningArchive();
        try (RepositorySink sink = new RepositorySink(
                "owner-A", archive, new RenditionUploads(archive, docChannel),
                new RenditionReads(archive), RepositorySinkRenderers::none,
                store, authorizer(caller), () -> RepositorySink.LeaseConfig.DEFAULT, FIXED_CLOCK)) {
            assertThatExceptionOfType(StatusRuntimeException.class)
                    .isThrownBy(() -> sink.publish(publishRequest(false)))
                    .satisfies(failure -> {
                        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                        assertThat(failure.getStatus().getDescription()).isEqualTo("Invalid rendition");
                    });
            RepositorySinkFailure failure = delegate.find(ACCOUNT_ID, OP_ID).orElseThrow().job().getFailure();
            assertThat(failure.getReasonCode()).isEqualTo("SAVE_REJECTED_REJECTION_REASON_VALIDATION_FAILED");
            assertThat(failure.getRetryable()).isFalse();
        }
    }

    @Test
    void reconcileIfNeededPreservesLeaseExpirationAndReadsExactRevisionUnderVersioningPolicyNone() {
        InMemoryRepositorySinkJobStore store = new InMemoryRepositorySinkJobStore();
        RepositorySinkJobStore.StoredJob initialFailed = seedRetryableFailure(store);
        try (RepositorySinkLeaseCoordinator leases = new RepositorySinkLeaseCoordinator(
                "owner-A", store, () -> RepositorySink.LeaseConfig.DEFAULT, FIXED_CLOCK)) {
            RepositorySinkSettlement settlement =
                    new RepositorySinkSettlement(noneVersioningArchive(), FIXED_CLOCK, leases);
            RepositorySinkJobStore.StoredJob reconciled = settlement.reconcileIfNeeded(
                    initialFailed, new RepositorySinkLeaseCoordinator.JobKey(ACCOUNT_ID, OP_ID), scopingCaller(), false);
            assertThat(reconciled).isEqualTo(store.find(ACCOUNT_ID, OP_ID).orElseThrow());
            assertThat(reconciled.lease()).isEqualTo(initialFailed.lease());
            assertThat(reconciled.lease().leaseExpiresAt()).isEqualTo(STORED_EXPIRY);
            assertThat(reconciled.job().getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);
            assertThat(reconciled.job().getDestinationVersion()).isEqualTo(1L);
            assertThat(getDocumentRevisionCalls.get()).isEqualTo(1);
            assertThat(readObservedBoundCaller.get()).isTrue();
        }
    }

    @Test
    void reconcileAfterUncertainCommitAndClaimedOrphanBindCapturedCallerForProvenanceRead() {
        InMemoryRepositorySinkJobStore store = new InMemoryRepositorySinkJobStore();
        PublishRepositorySinkRequest request = publishRequest(true);
        RepositorySinkJobStore.StoredJob active = new RepositorySinkJobStore.StoredJob(
                initialRunningJob(request), request, null,
                new RepositorySinkJobStore.JobLease("owner-A", 1L, STORED_EXPIRY), false, "");
        store.insertOrGet(active);
        DocumentArchive archive = noneVersioningArchive();
        try (RepositorySinkLeaseCoordinator leases = new RepositorySinkLeaseCoordinator(
                "owner-A", store, () -> RepositorySink.LeaseConfig.DEFAULT, FIXED_CLOCK)) {
            RepositorySinkSettlement settlement = new RepositorySinkSettlement(archive, FIXED_CLOCK, leases);
            readObservedBoundCaller.set(false);
            RepositorySinkJob uncertainSettled = settlement.reconcileAfterUncertainCommit(
                    active, new RepositorySinkLeaseCoordinator.JobKey(ACCOUNT_ID, OP_ID),
                    RepositorySinkKeys.downstreamUploadOperationId(ACCOUNT_ID, OP_ID),
                    payload.getSerializedSize(), scopingCaller(),
                    Status.UNAVAILABLE.withDescription("lost reply").asRuntimeException());
            assertThat(uncertainSettled.getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);
            assertThat(readObservedBoundCaller.get()).isTrue();
        }
        InMemoryRepositorySinkJobStore orphanStore = new InMemoryRepositorySinkJobStore();
        orphanStore.insertOrGet(active);
        try (RepositorySinkLeaseCoordinator leasesB = new RepositorySinkLeaseCoordinator(
                "owner-B", orphanStore, () -> RepositorySink.LeaseConfig.DEFAULT, FIXED_CLOCK)) {
            RepositorySinkSettlement settlementB = new RepositorySinkSettlement(archive, FIXED_CLOCK, leasesB);
            var claimed = leasesB.tryClaimExpiredOrUnresolved(ACCOUNT_ID, OP_ID, 1L).orElseThrow();
            readObservedBoundCaller.set(false);
            var settledOrphan = settlementB.reconcileClaimedOrphan(claimed, scopingCaller(), true);
            assertThat(settledOrphan.job().getState()).isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_SUCCEEDED);
            assertThat(readObservedBoundCaller.get()).isTrue();
        }
    }

    private DocumentServiceGrpc.DocumentServiceImplBase stubDocumentService() {
        Timestamp commitTs = Timestamp.newBuilder().setSeconds(NOW.getEpochSecond()).build();
        return new DocumentServiceGrpc.DocumentServiceImplBase() {
            @Override
            public void getOperationOutcome(
                    GetOperationOutcomeRequest req,
                    StreamObserver<GetOperationOutcomeResponse> observer) {
                observer.onNext(GetOperationOutcomeResponse.newBuilder()
                        .setCommitted(recordedOutcome).build());
                observer.onCompleted();
            }

            @Override
            public void getDocument(
                    GetDocumentRequest req, StreamObserver<GetDocumentResponse> observer) {
                if (req.getRevision().hasCurrent()) {
                    observer.onError(Status.FAILED_PRECONDITION
                            .withDescription("Current moved to revision 2 under VERSIONING_POLICY_NONE")
                            .asRuntimeException());
                    return;
                }
                assertThat(req.getRevision().getRevision()).isEqualTo(1L);
                assertThat(req.getSelection()).isEqualTo(RepositorySinkSettlement.CORE_AND_BLOBS);
                readObservedBoundCaller.set(callerBoundInScope.get());
                getDocumentRevisionCalls.incrementAndGet();
                Blob blob = Blob.newBuilder()
                        .setBlobId("state").setSizeBytes(payload.getSerializedSize())
                        .setMetadata(Struct.newBuilder().putAllFields(
                                RepositorySinkProvenanceCodec.blobMetadataFields(
                                        committedProvenance, closureBytes)))
                        .setWritten(BlobWrite.newBuilder().setRevision(1L).setCommittedAt(commitTs)
                                .setStep(WriteProvenance.newBuilder().setModuleId("sink")))
                        .build();
                observer.onNext(GetDocumentResponse.newBuilder()
                        .setManifest(DocumentManifest.newBuilder().setRevision(1L))
                        .setDocument(Document.newBuilder().setDocId(ENTRY_ID).setBlobBag(
                                BlobBag.newBuilder().setBlobs(Blobs.newBuilder().addBlob(blob))))
                        .build());
                observer.onCompleted();
            }
        };
    }

    private DocumentArchive noneVersioningArchive() {
        return new DocumentArchive(docChannel, (acct, name) -> Optional.of(new ArchiveBinding(
                acct, name, "ds-archive", "", VersioningPolicy.VERSIONING_POLICY_NONE)), FIXED_CLOCK);
    }

    private static RepositorySinkAuthorizer authorizer(RepositorySinkAuthorizer.CapturedCaller caller) {
        return new RepositorySinkAuthorizer() {
            @Override public CapturedCaller captureCaller() { return caller; }
        };
    }

    private RepositorySinkAuthorizer.CapturedCaller scopingCaller() {
        return new RepositorySinkAuthorizer.CapturedCaller() {
            @Override
            public <T> T callForRead(String accountId, Supplier<T> action) {
                boolean prev = callerBoundInScope.getAndSet(true);
                try {
                    return action.get();
                } finally {
                    callerBoundInScope.set(prev);
                }
            }

            @Override
            public <T> T callForCommit(EntryAddress d, String ds, WriteAttribution w, Supplier<T> a) {
                return a.get();
            }
        };
    }

    private RepositorySinkJobStore.StoredJob seedRetryableFailure(
            InMemoryRepositorySinkJobStore store) {
        PublishRepositorySinkRequest request = publishRequest(false);
        RepositorySinkJob failedJob = initialRunningJob(request).toBuilder()
                .setState(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_FAILED)
                .setFailure(RepositorySinkFailure.newBuilder()
                        .setGrpcCode(Status.Code.UNAVAILABLE.value())
                        .setReasonCode("COMMIT_NOT_RECORDED")
                        .setMessage("Commit reply lost").setRetryable(true))
                .build();
        return store.insertOrGet(new RepositorySinkJobStore.StoredJob(
                failedJob, request, committedProvenance,
                new RepositorySinkJobStore.JobLease("owner-A", 1L, STORED_EXPIRY), false, ""));
    }

    private static RepositorySinkJobStore peerWinsRetryClaimOnTerminalReconcile(
            InMemoryRepositorySinkJobStore delegate, Instant peerExpiry) {
        return new ForwardingJobStore(delegate) {
            @Override
            public boolean reconcileTerminalCommit(StoredJob expected, RepositorySinkJob committed) {
                RepositorySinkJob requeued = expected.job().toBuilder()
                        .setState(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_QUEUED)
                        .setBytesRendered(0L).setBytesCommitted(0L).clearFailure().build();
                assertThat(delegate.tryClaimRetryableFailure(expected.job().getAccountId(),
                        expected.job().getOperationId(), expected.lease().leaseEpoch(),
                        requeued, "owner-B", peerExpiry)).isPresent();
                return delegate.reconcileTerminalCommit(expected, committed);
            }
        };
    }

    private abstract static class ForwardingJobStore implements RepositorySinkJobStore {
        private final RepositorySinkJobStore d;
        ForwardingJobStore(RepositorySinkJobStore d) { this.d = d; }
        @Override public Optional<StoredJob> find(String a, String o) { return d.find(a, o); }
        @Override public StoredJob insertOrGet(StoredJob c) { return d.insertOrGet(c); }
        @Override public Optional<LeaseRenewal> renewLease(String a, String o, String ow, long e, Instant x) { return d.renewLease(a, o, ow, e, x); }
        @Override public PreCommitDecision prepareCommit(StoredJob p, String ow, long e) { return d.prepareCommit(p, ow, e); }
        @Override public boolean transitionOwned(StoredJob u, String ow, long e) { return d.transitionOwned(u, ow, e); }
        @Override public boolean reconcileTerminalCommit(StoredJob ex, RepositorySinkJob c) { return d.reconcileTerminalCommit(ex, c); }
        @Override public Optional<StoredJob> requestCancel(String a, String o, String r) { return d.requestCancel(a, o, r); }
        @Override public Optional<StoredJob> tryClaimExpiredOrUnresolved(String a, String o, long e, String n, Instant now, Instant x) { return d.tryClaimExpiredOrUnresolved(a, o, e, n, now, x); }
        @Override public Optional<StoredJob> tryClaimRetryableFailure(String a, String o, long e, RepositorySinkJob q, String n, Instant x) { return d.tryClaimRetryableFailure(a, o, e, q, n, x); }
    }

    private PublishRepositorySinkRequest publishRequest(boolean async) {
        return PublishRepositorySinkRequest.newBuilder().setOperationId(OP_ID).setAsync(async)
                .setSource(SinkSource.newBuilder().setProcessingState(ProcessingStateSource.newBuilder()
                        .setAccountId(ACCOUNT_ID).setRunId("run-1").setStepName("extract")
                        .setMessageType(SearchMetadata.getDescriptor().getFullName())
                        .setSchemaFingerprint(DescriptorFingerprints.fingerprintOf(SearchMetadata.getDescriptor()))
                        .setDescriptors(closureBytes).setPayload(payload.toByteString())))
                .setDestination(SinkDestination.newBuilder().setAddress(entryAddress())
                        .setRendition(RenditionDescriptor.newBuilder().setName("state").setMediaType(RepositorySink.PROTOBUF_MEDIA_TYPE)))
                .build();
    }

    private static RepositorySinkJob initialRunningJob(PublishRepositorySinkRequest request) {
        Timestamp ts = Timestamp.newBuilder().setSeconds(NOW.getEpochSecond()).build();
        return RepositorySinkJob.newBuilder()
                .setOperationId(OP_ID).setAccountId(ACCOUNT_ID)
                .setIntentSha256(RepositorySinkKeys.intentSha256(request))
                .setState(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_RUNNING)
                .setDestinationAddress(entryAddress())
                .setDestinationRendition(request.getDestination().getRendition())
                .setCreatedAt(ts).setUpdatedAt(ts)
                .build();
    }

    private static RenditionProvenance sampleProvenance(ByteString payloadBytes, ByteString closure) {
        String sha = RenditionReads.sha256Hex(payloadBytes);
        return RenditionProvenance.newBuilder()
                .setOperationId(OP_ID).setSourceRevision(0L)
                .addSourceDigests(SourcePartDigest.newBuilder()
                        .setIdentity("step:extract").setSha256(sha).setSizeBytes(payloadBytes.size()))
                .setSchemaType(SearchMetadata.getDescriptor().getFullName())
                .setSchemaFingerprint(DescriptorFingerprints.fingerprintOf(SearchMetadata.getDescriptor()))
                .setRetainedDescriptorSha256(RenditionReads.sha256Hex(closure))
                .setAuthoritativeProtobuf(true)
                .setOutputMediaType(RepositorySink.PROTOBUF_MEDIA_TYPE)
                .setBytesRendered(payloadBytes.size()).setBytesCommitted(payloadBytes.size())
                .setOutputSha256(sha)
                .setDestinationAddress(entryAddress())
                .setDestinationRendition(RenditionDescriptor.newBuilder()
                        .setName("state").setMediaType(RepositorySink.PROTOBUF_MEDIA_TYPE))
                .setDestinationVersion(1L)
                .setCommittedAt(Timestamp.newBuilder().setSeconds(NOW.getEpochSecond()))
                .build();
    }

    private static EntryAddress entryAddress() {
        return EntryAddress.newBuilder()
                .setAccountId(ACCOUNT_ID).setArchive(ARCHIVE_NAME).setEntryId(ENTRY_ID).build();
    }
}
