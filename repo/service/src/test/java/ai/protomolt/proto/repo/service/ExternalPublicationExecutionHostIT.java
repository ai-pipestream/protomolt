package ai.protomolt.proto.repo.service;

import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.ACCOUNT_A;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.ACCOUNT_B;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.ALICE_TOKEN;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.BOB_TOKEN;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.CAROL_TOKEN;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.DRIVE;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.MALLORY_TOKEN;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.OPERATOR;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.PROVIDER_SECRET;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.READER_TOKEN;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.as;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.assertCode;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.bindingRequest;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.saveSourceRevision;
import static ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.sourceAddress;
import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.external.v1.DeleteExternalPublicationRequest;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalProcessingIdentity;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalPurgePreparationTarget;
import ai.protomolt.proto.repo.external.v1.ExternalPurgeSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalServingVisibility;
import ai.protomolt.proto.repo.external.v1.ExternalTombstoneDeletion;
import ai.protomolt.proto.repo.external.v1.GetExternalPublicationLedgerRequest;
import ai.protomolt.proto.repo.external.v1.GetExternalPublicationOperationRequest;
import ai.protomolt.proto.repo.external.v1.ListActiveExternalLinksRequest;
import ai.protomolt.proto.repo.external.v1.PublishExternalDocumentRequest;
import ai.protomolt.proto.repo.external.v1.ReconcileExternalPublicationRequest;
import ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.BindingDraft;
import ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.BootedHost;
import ai.protomolt.proto.repo.service.ExternalPublicationExecutionHarness.StorageBackend;
import ai.protomolt.proto.repo.v1.CreateDriveRequest;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveType;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.GetManifestRequest;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import io.grpc.Status;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Booted-host end-to-end integration tests for {@code PublishExternalDocument},
 * {@code DeleteExternalPublication}, and {@code ReconcileExternalPublication} over Netty TCP
 * against real PostgreSQL, LocalStack S3, and {@link LiveExternalProviderServer}.
 */
@Testcontainers
class ExternalPublicationExecutionHostIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:19-alpine");

    @Container
    static final LocalStackContainer LOCALSTACK =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
                    .withServices("s3");

    private static final String SHA_MANIFEST = "55".repeat(32);
    private static final String SHA_NLP_IN = "11".repeat(32);
    private static final String SHA_NLP_OUT = "22".repeat(32);
    private static final String SHA_NLP_RCPT = "33".repeat(32);

    static ExternalPublicationExecutionHarness harness;
    static BootedHost signedHost;

    @BeforeAll
    static void bootAll() throws Exception {
        harness = new ExternalPublicationExecutionHarness(new StorageBackend(
                new LedgerConfig(
                        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()),
                LOCALSTACK.getEndpoint().toString(),
                LOCALSTACK.getRegion(),
                LOCALSTACK.getAccessKey(),
                LOCALSTACK.getSecretKey()));
        signedHost = harness.startSignedHost();
        var drives = as(OPERATOR, DriveServiceGrpc.newBlockingStub(signedHost.channel));
        for (String acct : List.of(ACCOUNT_A, ACCOUNT_B)) {
            drives.createDrive(CreateDriveRequest.newBuilder()
                    .setAccountId(acct)
                    .setName(DRIVE)
                    .setDriveType(DriveType.DRIVE_TYPE_CUSTOM)
                    .build());
        }
    }

    @AfterAll
    static void tearDownAll() {
        if (signedHost != null) {
            signedHost.close();
        }
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void stagedManagedSearchSignedPublishSeparatesNlpAcceptancePublicationAndServingVisibility() {
        var aliceExt = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobExt = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobDocs = as(BOB_TOKEN, DocumentServiceGrpc.newBlockingStub(signedHost.channel));
        var provider = harness.provider;

        aliceExt.saveExternalBinding(bindingRequest(
                new BindingDraft("managed-signed", "op-bind-signed-1", "search-profile-v1", "ingest", "ns-signed"),
                ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_MANAGED_SEARCH));

        NodeAddress source = sourceAddress(ACCOUNT_A, "staged-doc-1");
        saveSourceRevision(bobDocs, source, 0L, "Staged Signed Document");

        provider.nextExecuteBehavior = req -> provider.acceptOnlyResponse(req, 7L, 501L);
        var accepted = bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-staged-1")
                .setSource(source)
                .setSourceRevision(1L)
                .setBindingId("managed-signed")
                .setBindingRevision(1L)
                .setExternalObjectId("ext:staged-doc-1")
                .setProcessing(ExternalProcessingIdentity.newBuilder()
                        .setMappingId("claims-v1")
                        .setNlpInputSha256(SHA_NLP_IN)
                        .setNlpResultSha256(SHA_NLP_OUT)
                        .setNlpReceiptSha256(SHA_NLP_RCPT))
                .setDisplayUrl("https://search.example.org/items/staged-doc-1")
                .build());
        assertThat(accepted.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
        assertThat(accepted.getOperation().getPendingPhase())
                .isEqualTo(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_ACCEPTED_AWAITING_PUBLICATION);
        assertThat(accepted.hasCurrentLink()).isFalse();
        assertThat(bobExt.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                .setAccountId(ACCOUNT_A).setBindingId("managed-signed").build()).getLinksList()).isEmpty();
        assertThat(provider.lastAuthorizationHeader.get()).isEqualTo("Bearer " + PROVIDER_SECRET);

        provider.commitCatalogPublication("op-staged-1", 42L, SHA_MANIFEST);
        int execBefore = provider.executeCalls.get();
        var confirmed = bobExt.reconcileExternalPublication(ReconcileExternalPublicationRequest.newBuilder()
                .setSource(source).setBindingId("managed-signed").setOperationId("op-staged-1").build());
        assertThat(provider.executeCalls.get()).isEqualTo(execBefore);
        assertThat(confirmed.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
        assertThat(confirmed.getCurrentLink().getConfirmationEvidence().hasSignedWorkRecordBytes()).isTrue();
        assertThat(confirmed.getCurrentLink().getManagedSearch().getServingVisibility())
                .isEqualTo(ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN);

        provider.markServingVisible("op-staged-1", ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_CURRENT_ROWS);
        var refreshed = bobExt.reconcileExternalPublication(ReconcileExternalPublicationRequest.newBuilder()
                .setSource(source).setBindingId("managed-signed").setOperationId("op-staged-1")
                .setIncludeServingObservation(true).build());
        assertThat(refreshed.getCurrentLink().getManagedSearch().getServingVisibility())
                .isEqualTo(ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_CURRENT_ROWS);
        assertThat(bobDocs.getManifest(GetManifestRequest.newBuilder().setAddress(source).build())
                .getManifest().getRevision()).isEqualTo(1L);
        assertThat(bobExt.listActiveExternalLinks(ListActiveExternalLinksRequest.newBuilder()
                .setAccountId(ACCOUNT_A).setBindingId("managed-signed").build()).getLinksList())
                .extracting(ExternalLink::getExternalObjectId).containsExactly("ext:staged-doc-1");
        assertThat(bobExt.getExternalPublicationOperation(GetExternalPublicationOperationRequest.newBuilder()
                .setSource(source).setBindingId("managed-signed").setOperationId("op-staged-1").build())
                .getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
    }

    @Test
    void signedHostRefusesForgedAndMissingSignaturesWhileUnsignedHostConfirmsStructuralReceipts() {
        var aliceExt = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobExt = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobDocs = as(BOB_TOKEN, DocumentServiceGrpc.newBlockingStub(signedHost.channel));
        var provider = harness.provider;

        aliceExt.saveExternalBinding(bindingRequest(
                new BindingDraft("sig-check", "op-bind-sig-1", "search-profile-v1", "ingest", "ns-sig"),
                ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT));

        NodeAddress forgedSource = sourceAddress(ACCOUNT_A, "forged-doc");
        saveSourceRevision(bobDocs, forgedSource, 0L, "Forged Target");
        provider.nextExecuteBehavior = provider::forgedSignatureResponse;
        var forged = bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-forged-1")
                .setSource(forgedSource)
                .setSourceRevision(1L)
                .setBindingId("sig-check")
                .setBindingRevision(1L)
                .setExternalObjectId("ext:forged-doc")
                .build());
        assertThat(forged.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
        assertThat(forged.getOperation().getFailureCode()).isEqualTo("SIGNED_WORK_RECORD_INVALID");
        assertThat(forged.getOperation().getProviderMayHoldObject()).isTrue();
        assertThat(forged.hasCurrentLink()).isFalse();

        provider.signReceipts.set(false);
        try {
            var missingSig = bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                    .setOperationId("op-unsigned-on-signed-host")
                    .setSource(forgedSource)
                    .setSourceRevision(1L)
                    .setBindingId("sig-check")
                    .setBindingRevision(1L)
                    .setExternalObjectId("ext:forged-doc-unsigned")
                    .build());
            assertThat(missingSig.getOperation().getOutcome())
                    .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
            assertThat(missingSig.getOperation().getFailureCode())
                    .isEqualTo("SIGNED_WORK_RECORD_REQUIRED");

            try (BootedHost unsignedHost = harness.startUnsignedHost()) {
                var uAlice = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(unsignedHost.channel));
                var uBob = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(unsignedHost.channel));
                uAlice.saveExternalBinding(bindingRequest(
                        new BindingDraft("receipt-unsigned", "op-bind-unsigned-1", "search-profile-v1", "ingest", "ns-u"),
                        ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                        ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT));
                NodeAddress uSource = sourceAddress(ACCOUNT_A, "unsigned-doc-1");
                saveSourceRevision(bobDocs, uSource, 0L, "Unsigned Receipt Doc");
                var uPub = uBob.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                        .setOperationId("op-unsigned-ok")
                        .setSource(uSource)
                        .setSourceRevision(1L)
                        .setBindingId("receipt-unsigned")
                        .setBindingRevision(1L)
                        .setExternalObjectId("ext:unsigned-doc-1")
                        .build());
                assertThat(uPub.getOperation().getOutcome())
                        .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);
                assertThat(uPub.getCurrentLink().getConfirmationEvidence().hasSignedWorkRecordBytes()).isFalse();
            }
        } finally {
            provider.signReceipts.set(true);
        }
    }

    @Test
    void rejectionLostReplyReconcileAlteredIntentAndEndpointUnavailability() {
        var aliceExt = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobExt = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobDocs = as(BOB_TOKEN, DocumentServiceGrpc.newBlockingStub(signedHost.channel));
        var provider = harness.provider;

        aliceExt.saveExternalBinding(bindingRequest(
                new BindingDraft("rotatable-search", "op-bind-rot-1", "search-profile-v1", "ingest", "ns-v1"),
                ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT));
        aliceExt.saveExternalBinding(bindingRequest(
                new BindingDraft("down-search", "op-bind-down-1", "unreachable-profile", "down", "ns-down"),
                ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT));

        NodeAddress source = sourceAddress(ACCOUNT_A, "lifecycle-doc");
        saveSourceRevision(bobDocs, source, 0L, "Lifecycle Rev 1");

        provider.nextExecuteBehavior = req -> provider.rejectedEvidenceResponse(req, "SCHEMA_REJECTED");
        var rejected = bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-rejected-1").setSource(source).setSourceRevision(1L)
                .setBindingId("rotatable-search").setBindingRevision(1L).setExternalObjectId("ext:rej").build());
        assertThat(rejected.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
        assertThat(rejected.getOperation().getFailureCode()).isEqualTo("SCHEMA_REJECTED");

        var downPub = bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-down-1").setSource(source).setSourceRevision(1L)
                .setBindingId("down-search").setBindingRevision(1L).setExternalObjectId("ext:down").build());
        assertThat(downPub.getOperation().getPendingPhase())
                .isEqualTo(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNRESOLVED_LOST_REPLY);
        var downReconcile = bobExt.reconcileExternalPublication(ReconcileExternalPublicationRequest.newBuilder()
                .setSource(source).setBindingId("down-search").setOperationId("op-down-1").build());
        assertThat(downReconcile.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_PENDING);
        assertThat(downReconcile.getOperation().getAttemptsCount()).isEqualTo(2);

        provider.nextExecuteBehavior = req -> {
            provider.recordPublishedSilently(req);
            throw Status.DEADLINE_EXCEEDED.withDescription("simulated lost reply").asRuntimeException();
        };
        var lost = bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-lost-r1").setSource(source).setSourceRevision(1L)
                .setBindingId("rotatable-search").setBindingRevision(1L).setExternalObjectId("ext:v1").build());
        assertThat(lost.getOperation().getPendingPhase())
                .isEqualTo(ExternalPendingPhase.EXTERNAL_PENDING_PHASE_UNRESOLVED_LOST_REPLY);

        int execCalls = provider.executeCalls.get();
        var settled = bobExt.reconcileExternalPublication(ReconcileExternalPublicationRequest.newBuilder()
                .setSource(source).setBindingId("rotatable-search").setOperationId("op-lost-r1").build());
        assertThat(provider.executeCalls.get()).isEqualTo(execCalls);
        assertThat(settled.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED);

        assertThat(bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-lost-r1").setSource(source).setSourceRevision(1L)
                .setBindingId("rotatable-search").setBindingRevision(1L).setExternalObjectId("ext:v1").build())
                .getReplayed()).isTrue();
        assertCode(() -> bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-lost-r1").setSource(source).setSourceRevision(1L)
                .setBindingId("rotatable-search").setBindingRevision(1L).setExternalObjectId("ext:altered").build()),
                Status.Code.ALREADY_EXISTS);
    }

    @Test
    void bindingRotationRetainsNonSecretHistoryAndFencesStaleSourceRevision() {
        var aliceExt = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobExt = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobDocs = as(BOB_TOKEN, DocumentServiceGrpc.newBlockingStub(signedHost.channel));

        aliceExt.saveExternalBinding(bindingRequest(
                new BindingDraft("rot-history", "op-rot-h-1", "search-profile-v1", "ingest", "ns-v1"),
                ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT));
        NodeAddress source = sourceAddress(ACCOUNT_A, "rotation-doc");
        saveSourceRevision(bobDocs, source, 0L, "Rot Rev 1");
        bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-rot-pub-1").setSource(source).setSourceRevision(1L)
                .setBindingId("rot-history").setBindingRevision(1L).setExternalObjectId("ext:rot-v1").build());

        var rotated = aliceExt.saveExternalBinding(bindingRequest(
                new BindingDraft("rot-history", "op-rot-h-2", "search-profile-v2", "ingest-v2", "ns-v2"),
                ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT));
        assertThat(rotated.getBinding().getBindingRevision()).isEqualTo(2L);

        saveSourceRevision(bobDocs, source, 1L, "Rot Rev 2");
        bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-rot-pub-2").setSource(source).setSourceRevision(2L)
                .setBindingId("rot-history").setBindingRevision(2L).setExternalObjectId("ext:rot-v2").build());

        int beforeStale = harness.provider.executeCalls.get();
        var stale = bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-rot-stale-1").setSource(source).setSourceRevision(1L)
                .setBindingId("rot-history").setBindingRevision(2L).setExternalObjectId("ext:rot-stale").build());
        assertThat(stale.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);
        assertThat(stale.getOperation().getFailureCode()).isEqualTo("FENCED_BY_NEWER_STATE");
        assertThat(harness.provider.executeCalls.get()).isEqualTo(beforeStale);

        var ledger = bobExt.getExternalPublicationLedger(GetExternalPublicationLedgerRequest.newBuilder()
                .setSource(source).setBindingId("rot-history").build());
        assertThat(ledger.getCurrentLink().getSourceRevision()).isEqualTo(2L);
        assertThat(ledger.getCurrentLink().getBindingRevision()).isEqualTo(2L);
        ExternalLink historical = ledger.getHistoricalLinks(0);
        assertThat(historical.getProjectionLifecycle())
                .isEqualTo(ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_SUPERSEDED);
        assertThat(historical.getSourceRevision()).isEqualTo(1L);
        assertThat(historical.getBindingRevision()).isEqualTo(1L);
        assertThat(historical.getBindingSnapshot().getNamespace()).isEqualTo("ns-v1");
    }

    @Test
    void enforcesUnauthenticatedCrossAccountAndReadOnlyCallerRefusalsAcrossExecutionRpcs() {
        var aliceExt = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobExt = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var readerExt = as(READER_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var malloryExt = as(MALLORY_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var carolExt = as(CAROL_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var anonExt = ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel);
        var bobDocs = as(BOB_TOKEN, DocumentServiceGrpc.newBlockingStub(signedHost.channel));

        aliceExt.saveExternalBinding(bindingRequest(
                new BindingDraft("authz-binding", "op-bind-authz-1", "search-profile-v1", "ingest", "ns-authz"),
                ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_MANAGED_SEARCH));
        NodeAddress source = sourceAddress(ACCOUNT_A, "authz-doc");
        saveSourceRevision(bobDocs, source, 0L, "Authz Source");

        var pubReq = PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-authz-pub").setSource(source).setSourceRevision(1L)
                .setBindingId("authz-binding").setBindingRevision(1L).setExternalObjectId("ext:authz").build();
        var prepReq = DeleteExternalPublicationRequest.newBuilder()
                .setSource(source).setBindingId("authz-binding")
                .setPreparePurge(ExternalPurgePreparationTarget.newBuilder().setPurgeId("p-authz")).build();
        var recReq = ReconcileExternalPublicationRequest.newBuilder()
                .setSource(source).setBindingId("authz-binding").setOperationId("op-authz-pub")
                .setIncludeServingObservation(true).build();

        assertCode(() -> anonExt.publishExternalDocument(pubReq), Status.Code.UNAUTHENTICATED);
        assertCode(() -> anonExt.deleteExternalPublication(prepReq), Status.Code.UNAUTHENTICATED);
        assertCode(() -> anonExt.reconcileExternalPublication(recReq), Status.Code.UNAUTHENTICATED);

        for (var denied : List.of(carolExt, malloryExt)) {
            assertCode(() -> denied.publishExternalDocument(pubReq), Status.Code.PERMISSION_DENIED);
            assertCode(() -> denied.deleteExternalPublication(prepReq), Status.Code.PERMISSION_DENIED);
            assertCode(() -> denied.reconcileExternalPublication(recReq), Status.Code.PERMISSION_DENIED);
        }

        int callsBefore = harness.provider.executeCalls.get() + harness.provider.statusCalls.get();
        assertCode(() -> readerExt.publishExternalDocument(pubReq), Status.Code.PERMISSION_DENIED);
        assertThat(harness.provider.executeCalls.get() + harness.provider.statusCalls.get())
                .isEqualTo(callsBefore);

        bobExt.publishExternalDocument(pubReq);
        assertThat(readerExt.getExternalPublicationLedger(GetExternalPublicationLedgerRequest.newBuilder()
                .setSource(source).setBindingId("authz-binding").build()).hasCurrentLink()).isTrue();
        int statusBefore = harness.provider.statusCalls.get();
        assertCode(() -> readerExt.deleteExternalPublication(prepReq), Status.Code.PERMISSION_DENIED);
        assertCode(() -> readerExt.reconcileExternalPublication(recReq), Status.Code.PERMISSION_DENIED);
        assertThat(harness.provider.statusCalls.get()).isEqualTo(statusBefore);
    }

    @Test
    void tombstoneDeletionAndRetainHistoryPurgeEnforceFencingAndPreserveHistory() {
        var aliceExt = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobExt = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobDocs = as(BOB_TOKEN, DocumentServiceGrpc.newBlockingStub(signedHost.channel));
        var operatorDocs = as(OPERATOR, DocumentServiceGrpc.newBlockingStub(signedHost.channel));

        aliceExt.saveExternalBinding(bindingRequest(
                new BindingDraft("retain-binding", "op-bind-retain-1", "search-profile-v1", "ingest", "ns-ret"),
                ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY,
                ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT));

        NodeAddress tombSource = sourceAddress(ACCOUNT_A, "tombstone-doc");
        saveSourceRevision(bobDocs, tombSource, 0L, "Tombstone Doc");
        bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-tomb-pub-1").setSource(tombSource).setSourceRevision(1L)
                .setBindingId("retain-binding").setBindingRevision(1L).setExternalObjectId("ext:tomb").build());
        bobDocs.deleteDocument(DeleteDocumentRequest.newBuilder()
                .setAddress(tombSource).setOperationId("op-repo-tomb-1")
                .setExpected(ExpectedRevision.newBuilder().setRevision(1L)).setReason("retired").build());
        var tombDeleted = bobExt.deleteExternalPublication(DeleteExternalPublicationRequest.newBuilder()
                .setSource(tombSource).setBindingId("retain-binding")
                .setTombstone(ExternalTombstoneDeletion.newBuilder()
                        .setOperationId("op-ext-tomb-del-1").setTombstoneRevision(2L)).build());
        assertThat(tombDeleted.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);
        assertThat(tombDeleted.hasCurrentLink()).isFalse();

        var delayed = bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-delayed-rev1").setSource(tombSource).setSourceRevision(1L)
                .setBindingId("retain-binding").setBindingRevision(1L).setExternalObjectId("ext:tomb").build());
        assertThat(delayed.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_FAILED);

        NodeAddress retainSource = sourceAddress(ACCOUNT_A, "retain-purge-doc");
        saveSourceRevision(bobDocs, retainSource, 0L, "Retain Purge Doc");
        bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-retain-pub-1").setSource(retainSource).setSourceRevision(1L)
                .setBindingId("retain-binding").setBindingRevision(1L).setExternalObjectId("ext:ret").build());
        bobExt.deleteExternalPublication(DeleteExternalPublicationRequest.newBuilder()
                .setSource(retainSource).setBindingId("retain-binding")
                .setPreparePurge(ExternalPurgePreparationTarget.newBuilder().setPurgeId("purge-retain-1")).build());
        assertCode(() -> operatorDocs.purgeDocument(PurgeDocumentRequest.newBuilder()
                .setAddress(retainSource).setPurgeId("purge-retain-1").setReason("retain-audit").build()),
                Status.Code.PERMISSION_DENIED);
        assertCode(() -> bobExt.deleteExternalPublication(DeleteExternalPublicationRequest.newBuilder()
                .setSource(retainSource).setBindingId("retain-binding")
                .setSettlePurge(ExternalPurgeSettlement.newBuilder()
                        .setOperationId("op-retain-purge-del-1").setPurgeId("purge-retain-1")).build()),
                Status.Code.FAILED_PRECONDITION);
        signedHost.purgeSourceAsAdmin(retainSource, "purge-retain-1", "retain-audit");
        var settledRetain = bobExt.deleteExternalPublication(DeleteExternalPublicationRequest.newBuilder()
                .setSource(retainSource).setBindingId("retain-binding")
                .setSettlePurge(ExternalPurgeSettlement.newBuilder()
                        .setOperationId("op-retain-purge-del-1").setPurgeId("purge-retain-1")).build());
        assertThat(settledRetain.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);
        assertThat(settledRetain.getLedgerPurged()).isFalse();
        assertThat(bobExt.getExternalPublicationLedger(GetExternalPublicationLedgerRequest.newBuilder()
                .setSource(retainSource).setBindingId("retain-binding").build()).getHistoricalLinksList())
                .singleElement().satisfies(link -> assertThat(link.getProjectionLifecycle())
                        .isEqualTo(ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_DELETED));
    }

    @Test
    void purgeWithSourceSurvivesLostReplyAndFullHostRestartBeforePurgingLedgerDocument() {
        var aliceExt = as(ALICE_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobExt = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var bobDocs = as(BOB_TOKEN, DocumentServiceGrpc.newBlockingStub(signedHost.channel));

        aliceExt.saveExternalBinding(bindingRequest(
                new BindingDraft("purge-binding", "op-bind-purge-1", "search-profile-v1", "ingest", "ns-purge"),
                ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_PURGE_WITH_SOURCE,
                ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT));

        NodeAddress purgeSource = sourceAddress(ACCOUNT_A, "purge-with-source-doc");
        saveSourceRevision(bobDocs, purgeSource, 0L, "Purge With Source Doc");
        bobExt.publishExternalDocument(PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-pws-pub-1").setSource(purgeSource).setSourceRevision(1L)
                .setBindingId("purge-binding").setBindingRevision(1L).setExternalObjectId("ext:pws").build());
        bobExt.deleteExternalPublication(DeleteExternalPublicationRequest.newBuilder()
                .setSource(purgeSource).setBindingId("purge-binding")
                .setPreparePurge(ExternalPurgePreparationTarget.newBuilder().setPurgeId("purge-pws-1")).build());
        assertCode(() -> bobDocs.purgeDocument(PurgeDocumentRequest.newBuilder()
                .setAddress(purgeSource).setPurgeId("purge-pws-1").setReason("full-removal").build()),
                Status.Code.PERMISSION_DENIED);
        signedHost.purgeSourceAsAdmin(purgeSource, "purge-pws-1", "full-removal");

        harness.provider.nextExecuteBehavior = req -> {
            harness.provider.recordDeletedSilently(req);
            throw Status.DEADLINE_EXCEEDED.withDescription("lost purge deletion reply").asRuntimeException();
        };
        var unresolved = bobExt.deleteExternalPublication(DeleteExternalPublicationRequest.newBuilder()
                .setSource(purgeSource).setBindingId("purge-binding")
                .setSettlePurge(ExternalPurgeSettlement.newBuilder()
                        .setOperationId("op-pws-del-1").setPurgeId("purge-pws-1")).build());
        assertThat(unresolved.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING);
        assertThat(unresolved.getLedgerPurged()).isFalse();

        signedHost.close();
        signedHost = harness.startSignedHost();
        var restartedBobExt = as(BOB_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));
        var restartedReaderExt = as(READER_TOKEN, ExternalPublicationServiceGrpc.newBlockingStub(signedHost.channel));

        assertThat(restartedReaderExt.getExternalPublicationOperation(
                GetExternalPublicationOperationRequest.newBuilder()
                        .setSource(purgeSource).setBindingId("purge-binding").setOperationId("op-pws-del-1")
                        .build()).getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETION_PENDING);
        assertCode(() -> restartedReaderExt.reconcileExternalPublication(
                ReconcileExternalPublicationRequest.newBuilder()
                        .setSource(purgeSource).setBindingId("purge-binding").setOperationId("op-pws-del-1")
                        .build()),
                Status.Code.PERMISSION_DENIED);

        var reconciled = restartedBobExt.reconcileExternalPublication(
                ReconcileExternalPublicationRequest.newBuilder()
                        .setSource(purgeSource).setBindingId("purge-binding").setOperationId("op-pws-del-1")
                        .build());
        assertThat(reconciled.getOperation().getOutcome())
                .isEqualTo(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_DELETED);
        assertThat(reconciled.getLedgerPurged()).isTrue();
        assertCode(() -> restartedBobExt.getExternalPublicationLedger(
                GetExternalPublicationLedgerRequest.newBuilder()
                        .setSource(purgeSource).setBindingId("purge-binding").build()),
                Status.Code.NOT_FOUND);
    }
}
