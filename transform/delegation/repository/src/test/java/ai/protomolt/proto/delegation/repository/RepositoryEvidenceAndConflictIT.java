package ai.protomolt.proto.delegation.repository;

import ai.protomolt.proto.delegation.lifecycle.EvidenceAccessException;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore;
import ai.protomolt.proto.delegation.lifecycle.TranscriptConflictException;
import ai.protomolt.proto.delegation.v1.AdmissionDecision;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.Lane;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.Accession;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.GetManifestRequest;
import ai.protomolt.proto.repo.v2.GetManifestResponse;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.ProcessAuthorityEvidence;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentResponse;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration test for {@link RepositoryServiceTranscriptRepository} CAS conflict fencing +
 * fresh-instance recovery and {@link RepositoryServiceEvidenceStore} manifest verification over
 * gRPC {@code DocumentService}.
 */
class RepositoryEvidenceAndConflictIT {

    private static final String DRIVE = "delegation-it-drive";
    private static final String OBJECT_KEY = "transcript-it-key";
    private static final String KEY_REF = "env:TEST_DELEGATION_KEY";
    private static final byte[] KEY_BYTES = new byte[32];

    private Server server;
    private ManagedChannel channel;

    @AfterEach
    void tearDown() throws Exception {
        if (channel != null) {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
        if (server != null) {
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void repositoryTranscriptCasConflictThrowsTypedConflictAndFreshViewRecovers() throws Exception {
        FakeDocumentService service = new FakeDocumentService();
        DocumentServiceGrpc.DocumentServiceBlockingStub stub = startServer(service);
        RepositoryStateKeyResolver keys = ref -> new SecretKeySpec(KEY_BYTES, "AES");

        RepositoryServiceTranscriptRepository repoA = new RepositoryServiceTranscriptRepository(
                stub, DRIVE, OBJECT_KEY, KEY_REF, keys);
        RepositoryServiceTranscriptRepository repoB = new RepositoryServiceTranscriptRepository(
                stub, DRIVE, OBJECT_KEY, KEY_REF, keys);

        Transcript first = transcriptWithHello("worker-a");
        repoA.save(first);
        assertThat(repoB.load()).contains(first);

        // Repo B commits revision 2 with admission frame.
        Transcript second = transcriptWithHelloAndAdmit(first, "worker-a");
        repoB.save(second);

        // Stale Repo A tries to commit against revision 1 -> CAS conflict + fenced.
        assertThatThrownBy(() -> repoA.save(second))
                .isInstanceOf(StatusRuntimeException.class)
                .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThatThrownBy(repoA::load)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("recovery");

        // Fresh recovery adapter loads authoritative revision 2 cleanly.
        RepositoryServiceTranscriptRepository recovered = repoA.freshForRecovery();
        assertThat(recovered.load()).contains(second);
    }

    @Test
    void repositoryEvidenceStoreVerifiesPinnedManifestAndMapsUnauthorizedAndMissing()
            throws Exception {
        FakeDocumentService service = new FakeDocumentService();
        String partDigest = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256")
                        .digest("verified-part".getBytes(StandardCharsets.UTF_8)));
        NodeAddress address = NodeAddress.newBuilder()
                .setAccountId("acct-it").setGraphId("graph-it")
                .setGraphAddressId("doc-1").setDocId("doc-1").build();
        service.putManifest(address, 2L, partDigest, 13L);
        service.denyAddress(NodeAddress.newBuilder()
                .setAccountId("acct-secret").setGraphId("graph-it")
                .setGraphAddressId("doc-secret").setDocId("doc-secret").build());

        DocumentServiceGrpc.DocumentServiceBlockingStub stub = startServer(service);
        RepositoryServiceEvidenceStore evidenceStore = new RepositoryServiceEvidenceStore(stub);
        assertThatThrownBy(() -> evidenceStore.fetchDocument(
                RepositoryEvidenceStore.DocumentKey.of("acct-1", "graph-it", "offline", 1L)))
                .isInstanceOfSatisfying(EvidenceAccessException.class, failure -> {
                    assertThat(failure.reason()).isEqualTo(EvidenceAccessException.Reason.UNAVAILABLE);
                    assertThat(failure.getMessage()).doesNotContain("internal-host");
                    assertThat(Status.fromThrowable(failure.getCause()).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
                });


        RepositoryEvidenceStore.StoredDocument doc = evidenceStore.fetchDocument(
                RepositoryEvidenceStore.DocumentKey.of("acct-it", "graph-it", "doc-1", 2L));
        assertThat(doc.revision()).isEqualTo(2L);
        assertThat(doc.parts()).containsKey("core");
        assertThat(doc.parts().get("core").sha256()).isEqualTo(partDigest);
        assertThat(doc.parts().get("core").sizeBytes()).isEqualTo(13L);

        assertThatThrownBy(() -> evidenceStore.fetchDocument(
                RepositoryEvidenceStore.DocumentKey.of("acct-it", "graph-it", "doc-1", 99L)))
                .isInstanceOf(EvidenceAccessException.class)
                .extracting(e -> ((EvidenceAccessException) e).reason())
                .isEqualTo(EvidenceAccessException.Reason.NOT_FOUND);

        assertThatThrownBy(() -> evidenceStore.fetchDocument(
                RepositoryEvidenceStore.DocumentKey.of("acct-secret", "graph-it", "doc-secret", 1L)))
                .isInstanceOf(EvidenceAccessException.class)
                .extracting(e -> ((EvidenceAccessException) e).reason())
                .isEqualTo(EvidenceAccessException.Reason.UNAUTHORIZED);
    }

    private DocumentServiceGrpc.DocumentServiceBlockingStub startServer(
            FakeDocumentService service) throws Exception {
        String name = "delegation-repo-it-" + UUID.randomUUID();
        server = InProcessServerBuilder.forName(name).directExecutor().addService(service)
                .build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        return DocumentServiceGrpc.newBlockingStub(channel);
    }

    private static Transcript transcriptWithHello(String workerId) {
        Timestamp now = Timestamp.newBuilder().setSeconds(1_700_000_000L).build();
        DelegateRequest hello = DelegateRequest.newBuilder()
                .setFrameId(UUID.randomUUID().toString())
                .setSeq(1)
                .setSentAt(now)
                .setHello(WorkerHello.newBuilder()
                        .setWorkerId(workerId).setProtocolVersion(1).setProvider("codex"))
                .build();
        return Transcript.newBuilder()
                .addEntries(TranscriptEntry.newBuilder()
                        .setLane(Lane.LANE_WORKER)
                        .setWorkerId(workerId)
                        .setWorkerFrame(hello))
                .build();
    }

    private static Transcript transcriptWithHelloAndAdmit(Transcript base, String workerId) {
        Timestamp now = Timestamp.newBuilder().setSeconds(1_700_000_001L).build();
        DelegateResponse admit = DelegateResponse.newBuilder()
                .setFrameId(UUID.randomUUID().toString())
                .setSeq(1)
                .setSentAt(now)
                .setAdmission(AdmissionDecision.newBuilder()
                        .setAdmitted(true).setSessionId(UUID.randomUUID().toString()))
                .build();
        return base.toBuilder()
                .addEntries(TranscriptEntry.newBuilder()
                        .setLane(Lane.LANE_COORDINATOR)
                        .setWorkerId(workerId)
                        .setCoordinatorFrame(admit))
                .build();
    }

    private static final class FakeDocumentService
            extends DocumentServiceGrpc.DocumentServiceImplBase {

        private final Map<NodeAddress, StoredEntry> docs = new ConcurrentHashMap<>();
        private final Map<String, DocumentManifest> manifests = new ConcurrentHashMap<>();
        private final Map<NodeAddress, Boolean> denied = new ConcurrentHashMap<>();

        void putManifest(NodeAddress address, long revision, String sha256, long sizeBytes) {
            Timestamp now = Timestamp.newBuilder().setSeconds(1_700_000_000L).build();
            DocumentManifest manifest = DocumentManifest.newBuilder()
                    .setAddress(address)
                    .setRevision(revision)
                    .setCommittedAt(now)
                    .addParts(PartManifestEntry.newBuilder()
                            .setSelector(PartSelector.newBuilder()
                                    .setPart(DocumentPart.DOCUMENT_PART_CORE))
                            .setState(PartState.PART_STATE_PRESENT)
                            .setSizeBytes(sizeBytes)
                            .setSha256(sha256)
                            .setWrittenInRevision(revision)
                            .setOwner(SaveOwner.newBuilder().setIntake(
                                    IntakeOrigin.newBuilder().setDatasourceId("ds-1"))))
                    .build();
            manifests.put(manifestKey(address, revision), manifest);
        }

        void denyAddress(NodeAddress address) {
            denied.put(address, Boolean.TRUE);
        }

        @Override
        public synchronized void saveDocument(SaveDocumentRequest request,
                                              StreamObserver<SaveDocumentResponse> observer) {
            NodeAddress address = request.getTarget().getAddress();
            StoredEntry current = docs.get(address);
            long currentRev = current == null ? 0 : current.revision();
            long expectedRev = request.getExpected().hasNone() ? 0
                    : request.getExpected().getRevision();
            if (currentRev != expectedRev) {
                observer.onError(Status.FAILED_PRECONDITION
                        .withDescription("revision mismatch").asRuntimeException());
                return;
            }
            long nextRev = currentRev + 1;
            Timestamp now = Timestamp.newBuilder().setSeconds(1_700_000_000L + nextRev).build();
            DocumentManifest manifest = DocumentManifest.newBuilder()
                    .setAddress(address)
                    .setRevision(nextRev)
                    .setCommittedAt(now)
                    .addParts(PartManifestEntry.newBuilder()
                            .setSelector(PartSelector.newBuilder()
                                    .setPart(DocumentPart.DOCUMENT_PART_CORE))
                            .setState(PartState.PART_STATE_PRESENT)
                            .setSizeBytes(128)
                            .setWrittenInRevision(nextRev)
                            .setOwner(request.getOwner()))
                    .build();
            docs.put(address, new StoredEntry(nextRev, request.getDocument(), manifest));
            RevisionValidation validation = RevisionValidation.newBuilder()
                    .setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                    .setCandidateSha256("0".repeat(64))
                    .setValidatorProfile("delegation-repo-it")
                    .setProcessAuthority(ProcessAuthorityEvidence.newBuilder()
                            .setPrincipal("delegation-repo-it"))
                    .build();
            observer.onNext(SaveDocumentResponse.newBuilder()
                    .setOperationId(request.getOperationId())
                    .setAccession(Accession.newBuilder()
                            .setAddress(address)
                            .setRevision(nextRev)
                            .setPreviousRevision(currentRev)
                            .setManifest(manifest)
                            .setValidation(validation)
                            .setCommittedAt(now)
                            .setOwner(request.getOwner()))
                    .build());
            observer.onCompleted();
        }

        @Override
        public synchronized void getDocument(GetDocumentRequest request,
                                             StreamObserver<GetDocumentResponse> observer) {
            StoredEntry current = docs.get(request.getAddress());
            if (current == null) {
                observer.onError(Status.NOT_FOUND.withDescription("not found")
                        .asRuntimeException());
                return;
            }
            observer.onNext(GetDocumentResponse.newBuilder()
                    .setManifest(current.manifest())
                    .setDocument(current.document())
                    .setValidation(RevisionValidation.newBuilder()
                            .setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                            .setCandidateSha256("0".repeat(64))
                            .setValidatorProfile("delegation-repo-it")
                            .setProcessAuthority(ProcessAuthorityEvidence.newBuilder()
                                    .setPrincipal("delegation-repo-it")))
                    .build());
            observer.onCompleted();
        }

        @Override
        public void getManifest(GetManifestRequest request,
                                StreamObserver<GetManifestResponse> observer) {
            if (request.getAddress().getDocId().equals("offline")) {
                observer.onError(Status.UNAVAILABLE.withDescription("internal-host").asRuntimeException());
                return;
            }
            if (Boolean.TRUE.equals(denied.get(request.getAddress()))) {
                observer.onError(Status.PERMISSION_DENIED
                        .withDescription("secret-bearer-must-not-leak")
                        .asRuntimeException());
                return;
            }
            long rev = request.getRevision().getRevision();
            DocumentManifest manifest = manifests.get(manifestKey(request.getAddress(), rev));
            if (manifest == null) {
                observer.onError(Status.NOT_FOUND.withDescription("manifest not found")
                        .asRuntimeException());
                return;
            }
            observer.onNext(GetManifestResponse.newBuilder()
                    .setManifest(manifest)
                    .setValidation(RevisionValidation.newBuilder()
                            .setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID))
                    .build());
            observer.onCompleted();
        }

        private static String manifestKey(NodeAddress address, long revision) {
            return address.getAccountId() + "/" + address.getGraphId() + "/"
                    + address.getDocId() + "@" + revision;
        }

        private record StoredEntry(long revision, Document document, DocumentManifest manifest) {
        }
    }
}
