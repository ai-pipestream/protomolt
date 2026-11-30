package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver;
import ai.protomolt.proto.repo.container.ledger.LedgerConfig;
import ai.protomolt.proto.repo.external.v1.ExternalBindingLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.GetExternalBindingRequest;
import ai.protomolt.proto.repo.external.v1.GetExternalPublicationLedgerRequest;
import ai.protomolt.proto.repo.external.v1.ListExternalBindingsRequest;
import ai.protomolt.proto.repo.external.v1.RetireExternalBindingRequest;
import ai.protomolt.proto.repo.external.v1.SaveExternalBindingRequest;
import ai.protomolt.proto.repo.v1.CreateDriveRequest;
import ai.protomolt.proto.repo.v1.DriveServiceGrpc;
import ai.protomolt.proto.repo.v1.DriveType;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.Principal;
import com.google.protobuf.Duration;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * External bindings through the booted host's public surface: save, rotate, read and retire
 * over {@code ExternalPublicationService} against real Postgres and S3, with the feature
 * composed exactly as a deployment composes it (explicit config, profile repository and
 * credential resolver supplied by the composition root).
 */
@Testcontainers
class ExternalPublicationHostIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18-alpine");

    @Container
    static final LocalStackContainer LOCALSTACK =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
                    .withServices("s3");

    private static final String ACCOUNT = "acct-external";
    private static final String DRIVE = "ext-drive";

    static RepoServices services;
    static ManagedChannel channel;
    static ExternalPublicationServiceGrpc.ExternalPublicationServiceBlockingStub external;

    @BeforeAll
    static void boot() {
        RepoServiceConfig config = new RepoServiceConfig(
                0,
                new LedgerConfig(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                        POSTGRES.getPassword()),
                LOCALSTACK.getEndpoint().toString(),
                LOCALSTACK.getRegion(),
                LOCALSTACK.getAccessKey(),
                LOCALSTACK.getSecretKey(),
                "it-external",
                0,
                null, null, 0, 0L);
        var hostConfig = new ExternalPublicationHostConfig(
                DRIVE,
                "ds-external-bindings",
                "ds-external-publications",
                Set.of(Principal.newBuilder()
                        .setIdentityType("service")
                        .setIdentity("external-admin")
                        .build()),
                "unsigned");
        services = RepoServices.buildWithExternalPublications(
                config, hostConfig, new FakeProfiles(), (profile, endpoint) -> new Metadata(),
                null);
        services.startInProcess("external-it");
        channel = InProcessChannelBuilder.forName("external-it").build();
        external = ExternalPublicationServiceGrpc.newBlockingStub(channel);
        DriveServiceGrpc.newBlockingStub(channel).createDrive(CreateDriveRequest.newBuilder()
                .setName(DRIVE)
                .setAccountId(ACCOUNT)
                .setDriveType(DriveType.DRIVE_TYPE_CUSTOM)
                .build());
    }

    @AfterAll
    static void tearDown() {
        channel.shutdownNow();
        services.close();
    }

    @Test
    void bindingsSaveRotateReadAndRetireOverThePublicSurface() {
        var saved = external.saveExternalBinding(saveRequest("op-bind-1", "ns-alpha"));
        assertThat(saved.getBinding().getBindingRevision()).isEqualTo(1L);
        assertThat(saved.getBinding().getLifecycle())
                .isEqualTo(ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_ACTIVE);
        assertThat(saved.getBinding().getEndpointSummary().getHost()).isEqualTo("search.example.com");
        assertThat(saved.getBinding().getEndpointSummary().getPort()).isEqualTo(443);

        var rotated = external.saveExternalBinding(saveRequest("op-bind-2", "ns-beta"));
        assertThat(rotated.getBinding().getBindingRevision()).isEqualTo(2L);
        assertThat(rotated.getBinding().getNamespace()).isEqualTo("ns-beta");

        var current = external.getExternalBinding(GetExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT).setBindingId("rust-search").build());
        assertThat(current.getBinding().getBindingRevision()).isEqualTo(2L);
        var first = external.getExternalBinding(GetExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT).setBindingId("rust-search").setBindingRevision(1L).build());
        assertThat(first.getBinding().getNamespace()).isEqualTo("ns-alpha");

        var listed = external.listExternalBindings(
                ListExternalBindingsRequest.newBuilder().setAccountId(ACCOUNT).build());
        assertThat(listed.getBindingsList()).hasSize(1);

        var retired = external.retireExternalBinding(RetireExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT)
                .setOperationId("op-bind-retire")
                .setBindingId("rust-search")
                .setReason("provider decommissioned")
                .build());
        assertThat(retired.getBinding().getLifecycle())
                .isEqualTo(ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_RETIRED);
        assertThat(retired.getBinding().getBindingRevision()).isEqualTo(3L);
    }

    @Test
    void ledgerReadsAnswerNotFoundBeforeAnyPublication() {
        assertThatThrownBy(() -> external.getExternalPublicationLedger(
                GetExternalPublicationLedgerRequest.newBuilder()
                        .setSource(NodeAddress.newBuilder()
                                .setAccountId(ACCOUNT)
                                .setGraphId("documents")
                                .setGraphAddressId("entries")
                                .setDocId("doc-1"))
                        .setBindingId("rust-search")
                        .build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, failure ->
                        assertThat(failure.getStatus().getCode())
                                .isEqualTo(Status.Code.NOT_FOUND));
    }

    private static SaveExternalBindingRequest saveRequest(String operationId, String namespace) {
        return SaveExternalBindingRequest.newBuilder()
                .setAccountId(ACCOUNT)
                .setOperationId(operationId)
                .setBindingId("rust-search")
                .setProvider("managed-search")
                .setServiceProfileId("search-profile-v1")
                .setServiceEndpointId("ingest")
                .setDataset("corpus-main")
                .setNamespace(namespace)
                .setContractVersion("2026-01")
                .setRetentionPolicy(
                        ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                .setRequiredIdentityProof(
                        ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_MANAGED_SEARCH)
                .build();
    }

    /** One static profile; descriptor artifacts are not needed to save a binding. */
    private static final class FakeProfiles implements ServiceProfileRepository {
        private static final String FP =
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

        @Override
        public Optional<ServiceProfile> find(String name) {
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

        private static ServiceProfile profile() {
            return ServiceProfile.newBuilder()
                    .setName("search-profile-v1")
                    .addEndpoints(ServiceEndpoint.newBuilder()
                            .setName("ingest")
                            .setHost("search.example.com")
                            .setPort(443)
                            .setTransport(Transport.TRANSPORT_TLS)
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
