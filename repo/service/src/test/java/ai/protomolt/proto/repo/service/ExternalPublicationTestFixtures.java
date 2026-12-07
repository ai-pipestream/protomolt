package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.DescriptorArtifact;
import ai.protomolt.proto.grpc.profile.v1.HealthProbe;
import ai.protomolt.proto.grpc.profile.v1.MethodPolicy;
import ai.protomolt.proto.grpc.profile.v1.Operation;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.repo.accession.external.ExternalPublicationCoordinates;
import ai.protomolt.proto.repo.external.v1.ExternalAttemptTrigger;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalProviderSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAttempt;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationIntent;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationLedger;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.external.v1.SaveExternalBindingRequest;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.ValidationMode;
import ai.protomolt.proto.repo.v2.WriteAction;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/** Shared profiles, requests, and typed ledger fixtures for external publication host ITs. */
final class ExternalPublicationTestFixtures {

    private static final String SHA_INTENT = "11".repeat(32);
    private static final String SHA_CRED = "22".repeat(32);
    private static final String SHA_RECEIPT = "33".repeat(32);
    private static final Timestamp VERIFIED_AT =
            Timestamp.newBuilder().setSeconds(1_770_000_000L).build();

    private ExternalPublicationTestFixtures() {
    }

    static SaveExternalBindingRequest saveRequest(
            String accountId, String bindingId, String operationId, String namespace) {
        return SaveExternalBindingRequest.newBuilder()
                .setAccountId(accountId)
                .setOperationId(operationId)
                .setBindingId(bindingId)
                .setProvider("managed-search")
                .setServiceProfileId("search-profile-v1")
                .setServiceEndpointId("ingest")
                .setDataset("corpus-main")
                .setNamespace(namespace)
                .setContractVersion("2026-01")
                .setRetentionPolicy(ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                .setRequiredIdentityProof(ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT)
                .build();
    }

    static void seedSourceDocument(
            DocumentServiceGrpc.DocumentServiceBlockingStub docs,
            String drive,
            String datasourceId,
            NodeAddress address,
            DocumentSecurity security) {
        docs.saveDocument(sourceSave(drive, datasourceId, address, security));
    }

    static SaveDocumentRequest sourceSave(
            String drive, String datasourceId, NodeAddress address, DocumentSecurity security) {
        Document doc = Document.newBuilder()
                .setDocId(address.getDocId())
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(address.getAccountId())
                        .setDatasourceId(datasourceId)
                        .setSecurity(security))
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle(address.getDocId())
                        .setBody("body of " + address.getDocId()))
                .build();
        return SaveDocumentRequest.newBuilder()
                .setOperationId("seed-src-" + address.getDocId())
                .setTarget(DocumentTarget.newBuilder().setAddress(address))
                .setExpected(ExpectedRevision.newBuilder().setNone(true))
                .setDocument(doc)
                .addWrites(PartWrite.newBuilder()
                        .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .setAction(WriteAction.WRITE_ACTION_PUT))
                .setDrive(drive)
                .setOwner(SaveOwner.newBuilder()
                        .setIntake(IntakeOrigin.newBuilder().setDatasourceId(datasourceId)))
                .build();
    }

    static void seedConfirmedLedger(
            DocumentServiceGrpc.DocumentServiceBlockingStub docs,
            String drive,
            String publicationsDatasourceId,
            NodeAddress source,
            ExternalSystemBinding binding,
            String operationId,
            DocumentSecurity ledgerSecurity) {
        String extObjectId = "ext:" + source.getDocId();
        ExternalProviderEvidence evidence = ExternalProviderEvidence.newBuilder()
                .setProvider(binding.getProvider())
                .setContractVersion(binding.getContractVersion())
                .setVerifiedServiceProfileId(binding.getServiceProfileId())
                .setVerifiedServiceEndpointId(binding.getServiceEndpointId())
                .setCredentialBindingSha256(SHA_CRED)
                .setExternalObjectId(extObjectId)
                .setExternalVersion("v1")
                .setRequestIntentSha256(SHA_INTENT)
                .setReceiptSha256(SHA_RECEIPT)
                .setProviderReceiptId("rcpt-" + operationId)
                .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                .setVerifiedAt(VERIFIED_AT)
                .build();
        ExternalLink link = ExternalLink.newBuilder()
                .setBindingId(binding.getBindingId())
                .setBindingRevision(binding.getBindingRevision())
                .setBindingSnapshot(binding)
                .setExternalObjectId(extObjectId)
                .setExternalVersion("v1")
                .setSourceAddress(source)
                .setSourceRevision(1L)
                .setConfirmedByOperationId(operationId)
                .setConfirmationEvidence(evidence)
                .setProjectionLifecycle(ExternalProjectionLifecycle.EXTERNAL_PROJECTION_LIFECYCLE_ACTIVE)
                .setConfirmedAt(VERIFIED_AT)
                .build();
        ExternalPublicationIntent intent = ExternalPublicationIntent.newBuilder()
                .setEncodingVersion(1)
                .setAccountId(source.getAccountId())
                .setSourceAddress(source)
                .setSourceRevision(1L)
                .setBindingId(binding.getBindingId())
                .setBindingRevision(binding.getBindingRevision())
                .setAction(ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH)
                .setExternalObjectId(extObjectId)
                .build();
        ExternalPublicationOperationRecord op = ExternalPublicationOperationRecord.newBuilder()
                .setOperationId(operationId)
                .setIntentSha256(SHA_INTENT)
                .setIntent(intent)
                .setBindingSnapshot(binding)
                .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED)
                .addAttempts(ExternalPublicationAttempt.newBuilder()
                        .setAttemptNumber(1)
                        .setTrigger(ExternalAttemptTrigger.EXTERNAL_ATTEMPT_TRIGGER_INITIAL)
                        .setOutcome(ExternalPublicationOutcome.EXTERNAL_PUBLICATION_OUTCOME_CONFIRMED)
                        .setStartedAt(VERIFIED_AT)
                        .setFinishedAt(VERIFIED_AT)
                        .setEvidence(evidence))
                .setTerminalEvidence(evidence)
                .setCreatedAt(VERIFIED_AT)
                .setUpdatedAt(VERIFIED_AT)
                .build();
        ExternalPublicationLedger ledger = ExternalPublicationLedger.newBuilder()
                .setAccountId(source.getAccountId())
                .setBindingId(binding.getBindingId())
                .setSourceAddress(source)
                .setLogicalSourceKey(ByteString.copyFrom(
                        ExternalPublicationCoordinates.logicalSourceKey(source)))
                .setHighestFencedSourceRevision(1L)
                .setCurrentLink(link)
                .addOperations(op)
                .build();
        NodeAddress ledgerAddr = ExternalPublicationCoordinates.ledgerAddress(
                source.getAccountId(), binding.getBindingId(), source);
        Document doc = Document.newBuilder()
                .setDocId(ledgerAddr.getDocId())
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(source.getAccountId())
                        .setDatasourceId(publicationsDatasourceId)
                        .setSecurity(ledgerSecurity))
                .setSearchMetadata(SearchMetadata.newBuilder()
                        .setTitle(binding.getBindingId() + ":" + source.getDocId())
                        .setDocumentType("external-publication-ledger")
                        .setCreationDate(VERIFIED_AT))
                .setStructuredData(Any.pack(ledger))
                .build();
        docs.saveDocument(SaveDocumentRequest.newBuilder()
                .setOperationId("seed-ledger-" + operationId)
                .setTarget(DocumentTarget.newBuilder().setAddress(ledgerAddr))
                .setExpected(ExpectedRevision.newBuilder().setNone(true))
                .setDocument(doc)
                .addWrites(PartWrite.newBuilder()
                        .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .setAction(WriteAction.WRITE_ACTION_PUT))
                .setValidationMode(ValidationMode.VALIDATION_MODE_TYPED)
                .setDrive(drive)
                .setOwner(SaveOwner.newBuilder()
                        .setIntake(IntakeOrigin.newBuilder()
                                .setDatasourceId(publicationsDatasourceId)))
                .build());
    }

    static final class CountingProfiles implements ServiceProfileRepository {
        private static final String FP =
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

        final AtomicInteger lookups = new AtomicInteger();

        @Override
        public Optional<ServiceProfile> find(String name) {
            lookups.incrementAndGet();
            return "search-profile-v1".equals(name) ? Optional.of(profile()) : Optional.empty();
        }

        @Override
        public List<ServiceProfile> list() {
            return List.of(profile());
        }

        @Override
        public void save(ServiceProfile profile) {
            throw new UnsupportedOperationException("read-only test repository");
        }

        @Override
        public Optional<DescriptorArtifact> findDescriptorArtifact(String fingerprint) {
            return Optional.empty();
        }

        @Override
        public void saveDescriptorArtifact(DescriptorArtifact artifact) {
            throw new UnsupportedOperationException("read-only test repository");
        }

        static ServiceProfile profile() {
            return ServiceProfile.newBuilder()
                    .setName("search-profile-v1")
                    .addEndpoints(ServiceEndpoint.newBuilder()
                            .setName("ingest")
                            .setHost("search.example.com")
                            .setPort(443)
                            .setTransport(Transport.TRANSPORT_TLS)
                            .setCredentialRef("env:SEARCH_BEARER_TOKEN")
                            .build())
                    .setSchemaSource(SchemaSource.newBuilder()
                            .setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                            .setSourceRef("registry://descriptors/search-profile-v1")
                            .setDescriptorFingerprint(FP)
                            .setDescriptorArtifactRef(FP)
                            .build())
                    .setHealthProbe(HealthProbe.newBuilder()
                            .setMethod("grpc.health.v1.Health/Check")
                            .setService("protomolt.search.v1.ManagedSearchService")
                            .setTimeout(Duration.newBuilder().setSeconds(2).build())
                            .setEnabled(true)
                            .build())
                    .addMethodPolicies(MethodPolicy.newBuilder()
                            .setMethod("protomolt.search.v1.ManagedSearchService/Publish")
                            .addOperation(Operation.OPERATION_MUTATING)
                            .addOperation(Operation.OPERATION_IDEMPOTENT)
                            .setDeadline(Duration.newBuilder().setSeconds(5).build())
                            .setMaxAttempts(2)
                            .build())
                    .setDescription("External publication host IT profile")
                    .build();
        }
    }
}
