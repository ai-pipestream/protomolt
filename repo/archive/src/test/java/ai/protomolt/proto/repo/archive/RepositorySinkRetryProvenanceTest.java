package ai.protomolt.proto.repo.archive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.repo.archive.v1.EntryAddress;
import ai.protomolt.proto.repo.archive.v1.RenditionDescriptor;
import ai.protomolt.proto.repo.archive.v1.VersioningPolicy;
import ai.protomolt.proto.repo.archive.v1.WriteAttribution;
import ai.protomolt.proto.repo.sink.v1.ProcessingStateSource;
import ai.protomolt.proto.repo.sink.v1.PublishRepositorySinkRequest;
import ai.protomolt.proto.repo.sink.v1.RepositorySinkJobState;
import ai.protomolt.proto.repo.sink.v1.SinkDestination;
import ai.protomolt.proto.repo.sink.v1.SinkSource;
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
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeRequest;
import ai.protomolt.proto.repo.v2.GetOperationOutcomeResponse;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import com.google.protobuf.ByteString;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for replayed upload provenance recovery in {@link RepositorySinkExecution}, covering
 * captured-caller binding and {@code DATA_LOSS} refusal when committed provenance is missing.
 */
class RepositorySinkRetryProvenanceTest {

    private static final String ACCOUNT_ID = "acct-retry-prov";
    private static final String ARCHIVE_NAME = "reports";
    private static final String ENTRY_ID = "entry-retry-prov";
    private static final String OP_ID = "op-retry-data-loss";
    private static final Instant NOW_INSTANT = Instant.parse("2026-11-14T00:00:00Z");
    private static final Timestamp NOW = Timestamp.newBuilder().setSeconds(NOW_INSTANT.getEpochSecond()).build();
    private static final Clock FIXED_CLOCK = Clock.fixed(NOW_INSTANT, ZoneOffset.UTC);

    private Server docServer;
    private ManagedChannel docChannel;

    @AfterEach
    void tearDown() {
        if (docChannel != null) docChannel.shutdownNow();
        if (docServer != null) docServer.shutdownNow();
    }

    @Test
    void replayedUploadWithDifferentDigestFailsDataLossUnderCapturedCallerWhenProvenanceMissing()
            throws Exception {
        SearchMetadata retryPayload = SearchMetadata.newBuilder().setTitle("Retry Render").build();
        ByteString closure = DescriptorFingerprints.closure(SearchMetadata.getDescriptor()).toByteString();
        EntryAddress entry = EntryAddress.newBuilder()
                .setAccountId(ACCOUNT_ID).setArchive(ARCHIVE_NAME).setEntryId(ENTRY_ID).build();
        PublishRepositorySinkRequest request = PublishRepositorySinkRequest.newBuilder()
                .setOperationId(OP_ID)
                .setSource(SinkSource.newBuilder().setProcessingState(ProcessingStateSource.newBuilder()
                        .setAccountId(ACCOUNT_ID).setRunId("run-1").setStepName("render")
                        .setMessageType(SearchMetadata.getDescriptor().getFullName())
                        .setSchemaFingerprint(DescriptorFingerprints.fingerprintOf(SearchMetadata.getDescriptor()))
                        .setDescriptors(closure).setPayload(retryPayload.toByteString())))
                .setDestination(SinkDestination.newBuilder().setAddress(entry)
                        .setRendition(RenditionDescriptor.newBuilder()
                                .setName("state").setMediaType(RepositorySink.PROTOBUF_MEDIA_TYPE)))
                .build();
        String intentSha = RepositorySinkKeys.intentSha256(request);
        NodeAddress docAddress = ArchiveCoordinates.address(entry);

        AtomicBoolean inReadScope = new AtomicBoolean();
        AtomicBoolean inCommitScope = new AtomicBoolean();
        List<Boolean> getDocumentInReadScope = new ArrayList<>();

        String serverName = InProcessServerBuilder.generateName();
        docServer = InProcessServerBuilder.forName(serverName)
                .directExecutor()
                .addService(new DocumentServiceGrpc.DocumentServiceImplBase() {
                    @Override
                    public void getOperationOutcome(
                            GetOperationOutcomeRequest req,
                            StreamObserver<GetOperationOutcomeResponse> observer) {
                        RecordedOutcome recorded = RecordedOutcome.newBuilder()
                                .putRequestMetadata(DocumentArchive.CONTENT_SHA256_METADATA, intentSha)
                                .setAccession(Accession.newBuilder()
                                        .setAddress(docAddress).setRevision(1L).setCommittedAt(NOW)
                                        .setValidation(RevisionValidation.newBuilder().setCandidateSha256("c".repeat(64))))
                                .build();
                        observer.onNext(GetOperationOutcomeResponse.newBuilder().setCommitted(recorded).build());
                        observer.onCompleted();
                    }

                    @Override
                    public void getDocument(
                            GetDocumentRequest req, StreamObserver<GetDocumentResponse> observer) {
                        assertThat(req.getRevision().getRevision()).isEqualTo(1L);
                        assertThat(req.getSelection()).isEqualTo(RepositorySinkSettlement.CORE_AND_BLOBS);
                        if (!inCommitScope.get()) {
                            getDocumentInReadScope.add(inReadScope.get());
                        }
                        observer.onNext(documentWithoutSinkProvenance(
                                docAddress, ByteString.copyFromUtf8("attempt-one-earlier-bytes")));
                        observer.onCompleted();
                    }
                })
                .build()
                .start();
        docChannel = InProcessChannelBuilder.forName(serverName).directExecutor().build();

        DocumentArchive archive = new DocumentArchive(docChannel, (acct, name) -> Optional.of(
                new ArchiveBinding(acct, name, "ds-archive", "", VersioningPolicy.VERSIONING_POLICY_NONE)),
                FIXED_CLOCK);
        InMemoryRepositorySinkJobStore jobStore = new InMemoryRepositorySinkJobStore();
        RepositorySinkAuthorizer authorizer = new RepositorySinkAuthorizer() {
            @Override public void checkAccountAccess(String accountId) {}
            @Override public void checkWriteAccess(EntryAddress d, String ds, WriteAttribution w) {}
            @Override
            public CapturedCaller captureCaller() {
                return new CapturedCaller() {
                    @Override
                    public <T> T callForRead(String accountId, Supplier<T> action) {
                        boolean prev = inReadScope.getAndSet(true);
                        try {
                            return action.get();
                        } finally {
                            inReadScope.set(prev);
                        }
                    }

                    @Override
                    public <T> T callForCommit(EntryAddress d, String ds, WriteAttribution w, Supplier<T> action) {
                        boolean prev = inCommitScope.getAndSet(true);
                        try {
                            return action.get();
                        } finally {
                            inCommitScope.set(prev);
                        }
                    }
                };
            }
        };

        try (RepositorySink sink = new RepositorySink(
                "owner-A", archive, new RenditionUploads(archive, docChannel),
                new RenditionReads(archive), RepositorySinkRenderers::none,
                jobStore, authorizer, () -> RepositorySink.LeaseConfig.DEFAULT, FIXED_CLOCK)) {
            assertThatThrownBy(() -> sink.publish(request))
                    .isInstanceOf(StatusRuntimeException.class)
                    .satisfies(err -> assertThat(((StatusRuntimeException) err).getStatus().getCode())
                            .isEqualTo(Status.Code.DATA_LOSS));

            assertThat(getDocumentInReadScope).containsExactly(true);
            var stored = jobStore.find(ACCOUNT_ID, OP_ID).orElseThrow();
            assertThat(stored.job().getState())
                    .isEqualTo(RepositorySinkJobState.REPOSITORY_SINK_JOB_STATE_FAILED);
            assertThat(stored.job().getFailure().getGrpcCode())
                    .isEqualTo(Status.Code.DATA_LOSS.value());
            assertThat(stored.job().hasProvenance()).isFalse();
        }
    }

    private static GetDocumentResponse documentWithoutSinkProvenance(
            NodeAddress address, ByteString blobBytes) {
        SaveOwner owner = SaveOwner.newBuilder()
                .setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds-archive")).build();
        String sha = RenditionReads.sha256Hex(blobBytes);
        return GetDocumentResponse.newBuilder()
                .setManifest(DocumentManifest.newBuilder()
                        .setAddress(address).setRevision(1L).setCommittedAt(NOW)
                        .addParts(PartManifestEntry.newBuilder()
                                .setSelector(ArchiveCoordinates.CORE).setState(PartState.PART_STATE_PRESENT)
                                .setSizeBytes(32).setSha256("a".repeat(64))
                                .setWrittenInRevision(1L).setWrittenAt(NOW).setOwner(owner))
                        .addParts(PartManifestEntry.newBuilder()
                                .setSelector(ArchiveCoordinates.BLOBS).setState(PartState.PART_STATE_PRESENT)
                                .setSizeBytes(blobBytes.size()).setSha256("b".repeat(64))
                                .setWrittenInRevision(1L).setWrittenAt(NOW).setOwner(owner)))
                .setDocument(Document.newBuilder()
                        .setDocId(address.getDocId())
                        .setOwnership(OwnershipContext.newBuilder()
                                .setAccountId(address.getAccountId()).setDatasourceId("ds-archive"))
                        .setSearchMetadata(SearchMetadata.newBuilder().setTitle("Committed").setCreationDate(NOW))
                        .setBlobBag(BlobBag.newBuilder().setBlobs(Blobs.newBuilder().addBlob(
                                Blob.newBuilder()
                                        .setBlobId("state")
                                        .setMimeType(RepositorySink.PROTOBUF_MEDIA_TYPE)
                                        .setSizeBytes(blobBytes.size())
                                        .setChecksum(sha)
                                        .setChecksumType(ChecksumType.CHECKSUM_TYPE_SHA256)
                                        .setWritten(BlobWrite.newBuilder().setRevision(1L).setCommittedAt(NOW))))))
                .setValidation(RevisionValidation.newBuilder()
                        .setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                        .setCandidateSha256("c".repeat(64)).setValidatorProfile("v1"))
                .build();
    }
}
