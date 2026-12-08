package ai.protomolt.proto.repo.proto;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.repo.external.v1.DeleteExternalPublicationRequest;
import ai.protomolt.proto.repo.external.v1.DeleteExternalPublicationResponse;
import ai.protomolt.proto.repo.external.v1.ExecuteExternalOperationRequest;
import ai.protomolt.proto.repo.external.v1.ExecuteExternalOperationResponse;
import ai.protomolt.proto.repo.external.v1.ExternalAttemptTrigger;
import ai.protomolt.proto.repo.external.v1.ExternalBindingLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalEndpointSummary;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalProviderNoRecordedOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalProviderRefusal;
import ai.protomolt.proto.repo.external.v1.ExternalProviderSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAttempt;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationIntent;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalPurgePreparation;
import ai.protomolt.proto.repo.external.v1.ExternalPurgePreparationTarget;
import ai.protomolt.proto.repo.external.v1.ExternalPurgeSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.external.v1.ExternalTombstoneDeletion;
import ai.protomolt.proto.repo.external.v1.PublishExternalDocumentRequest;
import ai.protomolt.proto.repo.external.v1.PublishExternalDocumentResponse;
import ai.protomolt.proto.repo.external.v1.QueryExternalOperationStatusRequest;
import ai.protomolt.proto.repo.external.v1.QueryExternalOperationStatusResponse;
import ai.protomolt.proto.repo.external.v1.ReconcileExternalPublicationRequest;
import ai.protomolt.proto.repo.external.v1.ReconcileExternalPublicationResponse;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Dual-dialect ({@code validate.v1} and {@code buf.validate}) contract validation tests for
 * {@code ExternalPublicationService} execution RPCs and {@code ExternalPublicationProviderService}.
 */
class ExternalPublicationExecutionContractTest {

    private static final ProtoValidator HOUSE_VALIDATOR =
            ProtoValidator.create(List.of(new ProtomoltRuleSource()));
    private static final ProtoValidator PROTOVALIDATE_VALIDATOR =
            ProtoValidator.create(List.of(new ProtovalidateRuleSource()));
    private static final String SHA_A = "a".repeat(64);
    private static final String SHA_B = "b".repeat(64);
    private static final Timestamp TIME = Timestamp.newBuilder().setSeconds(1_760_000_000L).build();

    private static NodeAddress sourceAddress() {
        return NodeAddress.newBuilder()
                .setAccountId("tenant-alpha")
                .setGraphId("pipeline:claims")
                .setGraphAddressId("enriched")
                .setDocId("doc-101")
                .build();
    }

    private static ExternalSystemBinding activeBinding() {
        return ExternalSystemBinding.newBuilder()
                .setBindingId("search-primary")
                .setAccountId("tenant-alpha")
                .setBindingRevision(1L)
                .setProvider("protomolt-search")
                .setServiceProfileId("search-cluster-profile")
                .setServiceEndpointId("grpc-primary")
                .setDataset("claims-index")
                .setNamespace("prod-us")
                .setContractVersion("managed-search/v1")
                .setEndpointSummary(ExternalEndpointSummary.newBuilder()
                        .setHost("search.internal.example.org")
                        .setPort(8443)
                        .setTlsEnabled(true))
                .setLifecycle(ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_ACTIVE)
                .setRetentionPolicy(ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                .setRequiredIdentityProof(ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT)
                .setCreatedAt(TIME)
                .build();
    }

    private static ExternalProviderEvidence publishedEvidence() {
        return ExternalProviderEvidence.newBuilder()
                .setProvider("protomolt-search")
                .setContractVersion("managed-search/v1")
                .setVerifiedServiceProfileId("search-cluster-profile")
                .setVerifiedServiceEndpointId("grpc-primary")
                .setCredentialBindingSha256(SHA_A)
                .setExternalObjectId("claims-index:doc-101")
                .setExternalVersion("v4")
                .setRequestIntentSha256(SHA_A)
                .setReceiptSha256(SHA_B)
                .setProviderReceiptId("decision-99")
                .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                .setVerifiedAt(TIME)
                .build();
    }

    private static ExternalPublicationIntent publishIntent() {
        return ExternalPublicationIntent.newBuilder()
                .setEncodingVersion(1)
                .setAccountId("tenant-alpha")
                .setSourceAddress(sourceAddress())
                .setSourceRevision(5L)
                .setBindingId("search-primary")
                .setBindingRevision(1L)
                .setAction(ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH)
                .setExternalObjectId("claims-index:doc-101")
                .build();
    }

    private static ExternalLink confirmedLink() {
        return ExternalLink.newBuilder()
                .setBindingId("search-primary")
                .setBindingRevision(1L)
                .setBindingSnapshot(activeBinding())
                .setExternalObjectId("claims-index:doc-101")
                .setExternalVersion("v4")
                .setSourceAddress(sourceAddress())
                .setSourceRevision(5L)
                .setConfirmedByOperationId("op-publish-5")
                .setConfirmationEvidence(publishedEvidence())
                .setProjectionLifecycle(ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_ACTIVE)
                .setConfirmedAt(TIME)
                .build();
    }

    private static ExternalPublicationOperationRecord confirmedOperation() {
        return ExternalPublicationOperationRecord.newBuilder()
                .setOperationId("op-publish-5")
                .setIntentSha256(SHA_A)
                .setIntent(publishIntent())
                .setBindingSnapshot(activeBinding())
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED)
                .addAttempts(ExternalPublicationAttempt.newBuilder()
                        .setAttemptNumber(1)
                        .setTrigger(ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_INITIAL)
                        .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED)
                        .setStartedAt(TIME)
                        .setFinishedAt(TIME)
                        .setEvidence(publishedEvidence()))
                .setTerminalEvidence(publishedEvidence())
                .setCreatedAt(TIME)
                .setUpdatedAt(TIME)
                .build();
    }

    private static void checkBothDialects(Message value, boolean expected) throws Exception {
        for (ProtoValidator validator : List.of(HOUSE_VALIDATOR, PROTOVALIDATE_VALIDATOR)) {
            for (Message candidate : List.of(
                    value,
                    DynamicMessage.parseFrom(value.getDescriptorForType(), value.toByteString()))) {
                var result = validator.validate(candidate);
                assertThat(result.valid())
                        .as("%s violations: %s",
                                candidate.getDescriptorForType().getName(),
                                result.violations())
                        .isEqualTo(expected);
            }
        }
    }

    @Test
    void publishExternalDocumentContractsValidateInBothDialects() throws Exception {
        PublishExternalDocumentRequest valid = PublishExternalDocumentRequest.newBuilder()
                .setOperationId("op-pub-1")
                .setSource(sourceAddress())
                .setSourceRevision(5L)
                .setBindingId("search-primary")
                .setBindingRevision(1L)
                .setExternalObjectId("claims-index:doc-101")
                .setDisplayUrl("https://console.example.org/search/claims-index/items/doc-101")
                .build();
        checkBothDialects(valid, true);
        checkBothDialects(valid.toBuilder().clearOperationId().clearDisplayUrl().build(), true);

        checkBothDialects(valid.toBuilder().setOperationId("   ").build(), false);
        checkBothDialects(valid.toBuilder().clearSource().build(), false);
        checkBothDialects(valid.toBuilder()
                .setSource(sourceAddress().toBuilder().setDocId(" "))
                .build(), false);
        checkBothDialects(valid.toBuilder().setSourceRevision(0L).build(), false);
        checkBothDialects(valid.toBuilder().setBindingId("../bad").build(), false);
        checkBothDialects(valid.toBuilder().setBindingRevision(0L).build(), false);
        checkBothDialects(valid.toBuilder().setExternalObjectId(" ").build(), false);
        checkBothDialects(valid.toBuilder()
                .setDisplayUrl("https://user:secret@console.example.org/items/1")
                .build(), false);
        checkBothDialects(valid.toBuilder()
                .setDisplayUrl("https://console.example.org/items/1?access_token=secret")
                .build(), false);

        checkBothDialects(PublishExternalDocumentResponse.newBuilder()
                .setOperation(confirmedOperation())
                .setCurrentLink(confirmedLink())
                .setReplayed(true)
                .build(), true);
    }

    @Test
    void deleteAndReconcileExternalPublicationContractsValidateInBothDialects() throws Exception {
        DeleteExternalPublicationRequest tombstone = DeleteExternalPublicationRequest.newBuilder()
                .setSource(sourceAddress())
                .setBindingId("search-primary")
                .setTombstone(ExternalTombstoneDeletion.newBuilder()
                        .setOperationId("op-del-1")
                        .setTombstoneRevision(6L)
                        .setBindingRevision(0L))
                .build();
        checkBothDialects(tombstone, true);
        checkBothDialects(tombstone.toBuilder().clearTarget().build(), false);
        checkBothDialects(tombstone.toBuilder()
                .setTombstone(ExternalTombstoneDeletion.newBuilder().setTombstoneRevision(0L))
                .build(), false);
        checkBothDialects(tombstone.toBuilder()
                .setTombstone(ExternalTombstoneDeletion.newBuilder()
                        .setTombstoneRevision(6L)
                        .setBindingRevision(-1L))
                .build(), false);

        DeleteExternalPublicationRequest prep = DeleteExternalPublicationRequest.newBuilder()
                .setSource(sourceAddress())
                .setBindingId("search-primary")
                .setPreparePurge(ExternalPurgePreparationTarget.newBuilder().setPurgeId("purge-1"))
                .build();
        checkBothDialects(prep, true);
        checkBothDialects(prep.toBuilder()
                .setPreparePurge(ExternalPurgePreparationTarget.newBuilder().setPurgeId(" "))
                .build(), false);

        DeleteExternalPublicationRequest settle = DeleteExternalPublicationRequest.newBuilder()
                .setSource(sourceAddress())
                .setBindingId("search-primary")
                .setSettlePurge(ExternalPurgeSettlement.newBuilder()
                        .setOperationId("op-purge-del-1")
                        .setPurgeId("purge-1")
                        .setExternalObjectId("claims-index:doc-101"))
                .build();
        checkBothDialects(settle, true);
        checkBothDialects(settle.toBuilder()
                .setSettlePurge(ExternalPurgeSettlement.newBuilder().setPurgeId(""))
                .build(), false);

        ExternalPurgePreparation recordedPrep = ExternalPurgePreparation.newBuilder()
                .setPurgeId("purge-1")
                .setRulesFromSourceRevision(5L)
                .setPreparedAt(TIME)
                .build();
        checkBothDialects(DeleteExternalPublicationResponse.newBuilder()
                .setPurgePreparation(recordedPrep)
                .build(), true);
        checkBothDialects(DeleteExternalPublicationResponse.newBuilder()
                .setOperation(confirmedOperation())
                .setReplayed(true)
                .setLedgerPurged(true)
                .build(), true);
        checkBothDialects(DeleteExternalPublicationResponse.newBuilder()
                .setPurgePreparation(recordedPrep)
                .setOperation(confirmedOperation())
                .build(), false);
        checkBothDialects(DeleteExternalPublicationResponse.newBuilder()
                .setPurgePreparation(recordedPrep)
                .setLedgerPurged(true)
                .build(), false);

        ReconcileExternalPublicationRequest reconcile =
                ReconcileExternalPublicationRequest.newBuilder()
                        .setSource(sourceAddress())
                        .setBindingId("search-primary")
                        .setOperationId("op-publish-5")
                        .setIncludeServingObservation(true)
                        .build();
        checkBothDialects(reconcile, true);
        checkBothDialects(reconcile.toBuilder().setBindingId("../bad").build(), false);
        checkBothDialects(reconcile.toBuilder().setOperationId(" ").build(), false);
        checkBothDialects(reconcile.toBuilder()
                .setSource(sourceAddress().toBuilder().setAccountId(""))
                .build(), false);
        checkBothDialects(ReconcileExternalPublicationResponse.newBuilder()
                .setOperation(confirmedOperation())
                .setCurrentLink(confirmedLink())
                .build(), true);
    }

    @Test
    void externalPublicationProviderServiceContractsValidateInBothDialects() throws Exception {
        ExecuteExternalOperationRequest execReq = ExecuteExternalOperationRequest.newBuilder()
                .setOperationId("op-publish-5")
                .setIntentSha256(SHA_A)
                .setIntent(publishIntent())
                .setBinding(activeBinding())
                .setCredentialBindingSha256(SHA_B)
                .build();
        checkBothDialects(execReq, true);
        checkBothDialects(execReq.toBuilder().setIntentSha256("bad").build(), false);
        checkBothDialects(execReq.toBuilder()
                .setBinding(activeBinding().toBuilder().setBindingRevision(2L))
                .build(), false);

        checkBothDialects(ExecuteExternalOperationResponse.getDefaultInstance(), false);
        checkBothDialects(ExecuteExternalOperationResponse.newBuilder()
                .setEvidence(publishedEvidence())
                .build(), true);
        checkBothDialects(ExecuteExternalOperationResponse.newBuilder()
                .setRefused(ExternalProviderRefusal.newBuilder()
                        .setDiagnosticCode("UNSUPPORTED_DATASET")
                        .setDiagnosticMessage("Dataset claims-index is read-only"))
                .build(), true);
        checkBothDialects(ExecuteExternalOperationResponse.newBuilder()
                .setRefused(ExternalProviderRefusal.newBuilder()
                        .setDiagnosticCode("bad code with spaces")
                        .setDiagnosticMessage("Dataset claims-index is read-only"))
                .build(), false);

        QueryExternalOperationStatusRequest statusReq =
                QueryExternalOperationStatusRequest.newBuilder()
                        .setOperationId("op-publish-5")
                        .setIntentSha256(SHA_A)
                        .setIntent(publishIntent())
                        .setBinding(activeBinding())
                        .setCredentialBindingSha256(SHA_B)
                        .setIncludeServingObservation(true)
                        .build();
        checkBothDialects(statusReq, true);
        checkBothDialects(statusReq.toBuilder()
                .setBinding(activeBinding().toBuilder().setAccountId("tenant-other"))
                .build(), false);

        checkBothDialects(QueryExternalOperationStatusResponse.getDefaultInstance(), false);
        checkBothDialects(QueryExternalOperationStatusResponse.newBuilder()
                .setEvidence(publishedEvidence())
                .build(), true);
        checkBothDialects(QueryExternalOperationStatusResponse.newBuilder()
                .setNoRecordedOutcome(ExternalProviderNoRecordedOutcome.newBuilder()
                        .setDiagnosticMessage("Not yet observed"))
                .build(), true);
    }
}
