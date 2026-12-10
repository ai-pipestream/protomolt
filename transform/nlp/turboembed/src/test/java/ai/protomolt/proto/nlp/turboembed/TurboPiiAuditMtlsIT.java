package ai.protomolt.proto.nlp.turboembed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.workspace.FileProfileTlsResolver;
import ai.protomolt.proto.grpc.workspace.ProfileTlsConfigs;
import ai.protomolt.proto.grpc.workspace.v1.ProfileTlsConfig;
import ai.protomolt.proto.nlp.v1.NlpProcessingStatus;
import ai.protomolt.proto.nlp.v1.PiiAuditAckRecord;
import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsServerCredentials;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import turbo.audit.v1.PiiAccessEvent;
import turbo.audit.v1.PiiAccessForm;
import turbo.audit.v1.PiiAccessKindGrant;
import turbo.audit.v1.PiiAccessMention;
import turbo.audit.v1.RecordPiiAccessRequest;
import turbo.audit.v1.RecordPiiAccessResponse;
import turbo.audit.v1.TurboAuditServiceGrpc;

class TurboPiiAuditMtlsIT {

    private static final String PROFILE_NAME = "turbo-audit";
    private static final String ENDPOINT_NAME = "mtls";
    private static final int BUILTIN_SSN_KIND = 7;

    @TempDir
    Path tempDir;

    private TurboTestPki pki;
    private Path auditStoreDir;
    private PiiServiceGrantPolicy grantPolicy;
    private Server auditServer;

    @BeforeEach
    void setUp() throws Exception {
        pki = TurboTestPki.issue(tempDir.resolve("pki"));
        auditStoreDir = tempDir.resolve("audit-store");
        grantPolicy = PiiServiceGrantPolicy.builder()
                .grant(pki.grantedClient.sha256Fingerprint(),
                        PiiServiceGrantPolicy.PiiKindKey.builtin(BUILTIN_SSN_KIND),
                        PiiAccessForm.PII_ACCESS_FORM_TOKEN,
                        PiiAccessForm.PII_ACCESS_FORM_CIPHERTEXT)
                .grant(pki.rotatedClient.sha256Fingerprint(),
                        PiiServiceGrantPolicy.PiiKindKey.builtin(BUILTIN_SSN_KIND),
                        PiiAccessForm.PII_ACCESS_FORM_TOKEN)
                .build();
        auditServer = startAuditServer(0);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (auditServer != null) {
            auditServer.shutdownNow();
            auditServer.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void enforcesGrantedAndUngrantedMtlsServicesSpoofedMetadataIdempotentRetryAndRestart()
            throws Exception {
        int port = auditServer.getPort();
        ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        ServiceEndpoint endpoint = profile.getEndpoints(0);

        // 1. Granted service succeeds for granted form (TOKEN)
        ProfileTlsConfig grantedCfg = pki.tlsConfig(
                PROFILE_NAME, ENDPOINT_NAME, port,
                pki.grantedClient.certPem(), pki.grantedClient.keyPem());
        FileProfileTlsResolver grantedResolver = ProfileTlsConfigs.toResolver(grantedCfg, pki.pkiDir);

        String eventId = HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("event-1"));
        PiiAccessEvent eventAttempt1 = sampleEvent(
                eventId, "op-pii-1", "attempt-1",
                pki.grantedClient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 100L);

        try (TurboMtlsChannelSupport channelSupport =
                     new TurboMtlsChannelSupport(profile, endpoint, grantedResolver)) {
            PiiReleaseAuditGate gate = new PiiReleaseAuditGate(channelSupport);
            PiiReleaseAuditGate.AuthorizedRelease<String> released = gate.releaseProtected(
                    eventAttempt1, Duration.ofSeconds(5), () -> "tok_abc123");
            assertThat(released.payload()).isEqualTo("tok_abc123");
            assertThat(released.ackRecord().getEventId()).isEqualTo(eventId);

            // 2. Granted service requesting UNGRANTED form (CLEAR) is denied with zero values released
            AtomicBoolean supplierCalled = new AtomicBoolean(false);
            PiiAccessEvent ungrantedForm = sampleEvent(
                    HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("event-clear")),
                    "op-pii-clear", "attempt-clear",
                    pki.grantedClient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_CLEAR, 200L);
            assertThatThrownBy(() -> gate.releaseProtected(ungrantedForm, Duration.ofSeconds(5), () -> {
                supplierCalled.set(true);
                return "123-45-6789";
            }))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.PERMISSION_DENIED);
            assertThat(supplierCalled).isFalse();

            // 3. Spoofed metadata headers + spoofed service_fingerprint cannot override mTLS cert
            Metadata spoofed = new Metadata();
            spoofed.put(Metadata.Key.of("x-service-fingerprint", Metadata.ASCII_STRING_MARSHALLER),
                    HexAndDigestSupport.toLowerHex(pki.rotatedClient.sha256Fingerprint()));
            TurboAuditServiceGrpc.TurboAuditServiceBlockingStub spoofStub =
                    TurboAuditServiceGrpc.newBlockingStub(channelSupport.channel())
                            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(spoofed));
            PiiAccessEvent mismatchedFp = sampleEvent(
                    HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("event-spoof")),
                    "op-spoof", "attempt-spoof",
                    pki.rotatedClient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 300L);
            assertThatThrownBy(() -> spoofStub.recordPiiAccess(
                    RecordPiiAccessRequest.newBuilder().setEvent(mismatchedFp).build()))
                    .isInstanceOf(StatusRuntimeException.class)
                    .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
                    .isEqualTo(Status.Code.PERMISSION_DENIED);
        }

        // 4. Ungranted service certificate is denied fail-closed
        ProfileTlsConfig ungrantedCfg = pki.tlsConfig(
                PROFILE_NAME, ENDPOINT_NAME, port,
                pki.ungrantedClient.certPem(), pki.ungrantedClient.keyPem());
        FileProfileTlsResolver ungrantedResolver = ProfileTlsConfigs.toResolver(ungrantedCfg, pki.pkiDir);
        try (TurboMtlsChannelSupport ungrantedSupport =
                     new TurboMtlsChannelSupport(profile, endpoint, ungrantedResolver)) {
            PiiReleaseAuditGate ungrantedGate = new PiiReleaseAuditGate(ungrantedSupport);
            AtomicBoolean supplierCalled = new AtomicBoolean(false);
            PiiAccessEvent ungrantedEvent = sampleEvent(
                    HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("event-ungranted")),
                    "op-ungranted", "attempt-u1",
                    pki.ungrantedClient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 400L);
            assertThatThrownBy(() -> ungrantedGate.releaseProtected(ungrantedEvent, Duration.ofSeconds(5), () -> {
                supplierCalled.set(true);
                return "secret-token";
            }))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.PERMISSION_DENIED);
            assertThat(supplierCalled).isFalse();
        }

        // 5. Restart audit server on same port + durable store; retry same event_id with new attempt_id & time
        auditServer.shutdownNow();
        auditServer.awaitTermination(5, TimeUnit.SECONDS);
        auditServer = startAuditServer(port);

        try (TurboMtlsChannelSupport retrySupport =
                     new TurboMtlsChannelSupport(profile, endpoint, grantedResolver)) {
            PiiReleaseAuditGate gate = new PiiReleaseAuditGate(retrySupport);
            PiiAccessEvent retryEvent = sampleEvent(
                    eventId, "op-pii-1", "attempt-2-retry",
                    pki.grantedClient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 999L);
            PiiAuditAckRecord ack = gate.authorizeAndRecord(retryEvent, Duration.ofSeconds(5));
            assertThat(ack.getEventId()).isEqualTo(eventId);

            // Conflicting immutable field (different doc_id) for same event_id must fail closed
            PiiAccessEvent conflicting = retryEvent.toBuilder().setDocId("different-doc").build();
            assertThatThrownBy(() -> gate.authorizeAndRecord(conflicting, Duration.ofSeconds(5)))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.AUDIT_FAILED);
        }

        // Exactly ONE logical audit event retained across retry and restart
        FilePiiAuditStore verifyStore = new FilePiiAuditStore(auditStoreDir);
        assertThat(verifyStore.listAll()).hasSize(1);
        assertThat(verifyStore.findByEventId(eventId)).isPresent();
    }

    @Test
    void supportsLiveCertificateRotationAndFailsExplicitlyOnInvalidCredentialsWithoutLeakingKey()
            throws Exception {
        int port = auditServer.getPort();
        Path activeCert = tempDir.resolve("active-client.pem");
        Path activeKey = tempDir.resolve("active-client.key");
        Files.copy(pki.grantedClient.certPem(), activeCert, StandardCopyOption.REPLACE_EXISTING);
        Files.copy(pki.grantedClient.keyPem(), activeKey, StandardCopyOption.REPLACE_EXISTING);

        ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        ServiceEndpoint endpoint = profile.getEndpoints(0);
        ProfileTlsConfig cfg = pki.tlsConfig(PROFILE_NAME, ENDPOINT_NAME, port, activeCert, activeKey);
        FileProfileTlsResolver resolver = ProfileTlsConfigs.toResolver(cfg, pki.pkiDir);

        try (TurboMtlsChannelSupport support = new TurboMtlsChannelSupport(profile, endpoint, resolver)) {
            PiiReleaseAuditGate gate = new PiiReleaseAuditGate(support);

            // Call with initial granted client certificate
            String ev1 = HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("rot-1"));
            PiiAuditAckRecord ack1 = gate.authorizeAndRecord(
                    sampleEvent(ev1, "op-rot-1", "a1", pki.grantedClient.sha256Fingerprint(),
                            PiiAccessForm.PII_ACCESS_FORM_TOKEN, 1L),
                    Duration.ofSeconds(5));
            assertThat(ack1.getEventId()).isEqualTo(ev1);

            // Rotate client certificate and key on disk and advance timestamp
            Files.copy(pki.rotatedClient.certPem(), activeCert, StandardCopyOption.REPLACE_EXISTING);
            Files.copy(pki.rotatedClient.keyPem(), activeKey, StandardCopyOption.REPLACE_EXISTING);
            FileTime future = FileTime.from(Instant.now().plusSeconds(5));
            Files.setLastModifiedTime(activeCert, future);
            Files.setLastModifiedTime(activeKey, future);

            // Subsequent call automatically uses rotated cert and succeeds with rotated fingerprint
            String ev2 = HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("rot-2"));
            PiiAuditAckRecord ack2 = gate.authorizeAndRecord(
                    sampleEvent(ev2, "op-rot-2", "a2", pki.rotatedClient.sha256Fingerprint(),
                            PiiAccessForm.PII_ACCESS_FORM_TOKEN, 2L),
                    Duration.ofSeconds(5));
            assertThat(ack2.getEventId()).isEqualTo(ev2);

            // Corrupt key file on disk -> fails explicitly with zero raw key material in error
            Files.writeString(activeKey, "CORRUPTED-SECRET-MATERIAL-DO-NOT-LEAK");
            Files.setLastModifiedTime(activeKey, FileTime.from(Instant.now().plusSeconds(10)));
            assertThatThrownBy(() -> support.resolveCredentials())
                    .isInstanceOf(NlpRetentionException.class)
                    .satisfies(ex -> {
                        NlpRetentionException nre = (NlpRetentionException) ex;
                        assertThat(nre.code()).isEqualTo(NlpRetentionException.Code.CREDENTIAL_UNAVAILABLE);
                        assertThat(nre.getMessage()).doesNotContain("CORRUPTED-SECRET-MATERIAL");
                        assertThat(nre.getMessage()).doesNotContain(pki.grantedClient.keyBodyLine());
                    });
        }
    }

    @Test
    void abortsProtectedReleaseOnAuditFailureOrMismatchWhileFindingsOnlyRemainsUnaffected()
            throws Exception {
        // Boot a misbehaving audit server that returns the wrong event_id
        Server mismatchServer = Grpc.newServerBuilderForPort(0, TlsServerCredentials.newBuilder()
                        .keyManager(pki.serverCertPem.toFile(), pki.serverKeyPem.toFile())
                        .trustManager(pki.caCertPem.toFile())
                        .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
                        .build())
                .addService(new TurboAuditServiceGrpc.TurboAuditServiceImplBase() {
                    @Override
                    public void recordPiiAccess(
                            RecordPiiAccessRequest request,
                            StreamObserver<RecordPiiAccessResponse> responseObserver) {
                        responseObserver.onNext(RecordPiiAccessResponse.newBuilder()
                                .setEventId("0".repeat(64))
                                .build());
                        responseObserver.onCompleted();
                    }
                })
                .build()
                .start();
        try {
            int port = mismatchServer.getPort();
            ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
            ServiceEndpoint endpoint = profile.getEndpoints(0);
            FileProfileTlsResolver resolver = ProfileTlsConfigs.toResolver(
                    pki.tlsConfig(PROFILE_NAME, ENDPOINT_NAME, port,
                            pki.grantedClient.certPem(), pki.grantedClient.keyPem()),
                    pki.pkiDir);
            try (TurboMtlsChannelSupport support = new TurboMtlsChannelSupport(profile, endpoint, resolver)) {
                PiiReleaseAuditGate gate = new PiiReleaseAuditGate(support);
                AtomicBoolean supplierCalled = new AtomicBoolean(false);
                PiiAccessEvent event = sampleEvent(
                        HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("ev-mismatch")),
                        "op-mm", "a1", pki.grantedClient.sha256Fingerprint(),
                        PiiAccessForm.PII_ACCESS_FORM_TOKEN, 1L);
                assertThatThrownBy(() -> gate.releaseProtected(event, Duration.ofSeconds(5), () -> {
                    supplierCalled.set(true);
                    return "must-not-release";
                }))
                        .isInstanceOf(NlpRetentionException.class)
                        .extracting(e -> ((NlpRetentionException) e).code())
                        .isEqualTo(NlpRetentionException.Code.AUDIT_FAILED);
                assertThat(supplierCalled).isFalse();
            }
        } finally {
            mismatchServer.shutdownNow();
            mismatchServer.awaitTermination(5, TimeUnit.SECONDS);
        }

        // Shut down primary audit server completely: findings-only retention still works unaffected
        auditServer.shutdownNow();
        auditServer.awaitTermination(5, TimeUnit.SECONDS);
        auditServer = null;

        NlpEnvelopeRetentionService retention =
                new NlpEnvelopeRetentionService(new FileNlpEnvelopeStore(tempDir.resolve("findings-store")));
        RetainedNlpEnvelope findingsOnly = NlpEnvelopeValidatorAndDigestTest.sampleEnvelope(
                NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0);
        RetainedNlpEnvelope saved = retention.retain(findingsOnly);
        assertThat(NlpEnvelopeRetentionService.canPublishAsComplete(saved)).isTrue();
    }

    private Server startAuditServer(int port) throws Exception {
        TurboAuditGrpcService service =
                new TurboAuditGrpcService(new FilePiiAuditStore(auditStoreDir), grantPolicy);
        return Grpc.newServerBuilderForPort(port, TlsServerCredentials.newBuilder()
                        .keyManager(pki.serverCertPem.toFile(), pki.serverKeyPem.toFile())
                        .trustManager(pki.caCertPem.toFile())
                        .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
                        .build())
                .addService(service.bindWithMtlsIdentity())
                .build()
                .start();
    }

    @Test
    void rejectsMentionsOutsideTheEffectiveReleaseEvenWhenTheCertificateAllowsBothForms() throws Exception {
        int port = auditServer.getPort();
        ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        ProfileTlsConfig config = pki.tlsConfig(
                PROFILE_NAME, ENDPOINT_NAME, port, pki.grantedClient.certPem(), pki.grantedClient.keyPem());
        PiiAccessEvent tokenOnly = sampleEvent(
                HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("mismatched-forms")),
                "op-forms", "attempt-1", pki.grantedClient.sha256Fingerprint(),
                PiiAccessForm.PII_ACCESS_FORM_TOKEN, 100L);
        PiiAccessEvent ciphertext = tokenOnly.toBuilder()
                .setMentions(0, tokenOnly.getMentions(0).toBuilder().setForm(PiiAccessForm.PII_ACCESS_FORM_CIPHERTEXT))
                .build();
        AtomicBoolean released = new AtomicBoolean();
        try (TurboMtlsChannelSupport channel = new TurboMtlsChannelSupport(
                profile, profile.getEndpoints(0), ProfileTlsConfigs.toResolver(config, pki.pkiDir))) {
            PiiReleaseAuditGate gate = new PiiReleaseAuditGate(channel);
            assertThatThrownBy(() -> gate.releaseProtected(
                    ciphertext, Duration.ofSeconds(5), () -> released.getAndSet(true)))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.PERMISSION_DENIED);
        }
        assertThat(released).isFalse();
        assertThat(new FilePiiAuditStore(auditStoreDir).listAll()).isEmpty();
    }

    @Test
    void refusesOpaqueAuditFieldsBeforeWritingAnyEventBytes() throws Exception {
        int port = auditServer.getPort();
        ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        ProfileTlsConfig config = pki.tlsConfig(
                PROFILE_NAME, ENDPOINT_NAME, port, pki.grantedClient.certPem(), pki.grantedClient.keyPem());
        PiiAccessEvent event = sampleEvent(
                HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("opaque")),
                "op-opaque", "attempt-1", pki.grantedClient.sha256Fingerprint(),
                PiiAccessForm.PII_ACCESS_FORM_TOKEN, 100L);
        UnknownFieldSet unknown = UnknownFieldSet.newBuilder()
                .mergeLengthDelimitedField(100, ByteString.copyFromUtf8("unreviewed-payload"))
                .build();
        try (TurboMtlsChannelSupport channel = new TurboMtlsChannelSupport(
                profile, profile.getEndpoints(0), ProfileTlsConfigs.toResolver(config, pki.pkiDir))) {
            var stub = TurboAuditServiceGrpc.newBlockingStub(channel.channel())
                    .withDeadlineAfter(5, TimeUnit.SECONDS);
            for (PiiAccessEvent altered : List.of(
                    event.toBuilder().setUnknownFields(unknown).build(),
                    event.toBuilder().setEffective(0, event.getEffective(0).toBuilder().setUnknownFields(unknown)).build(),
                    event.toBuilder().setMentions(0, event.getMentions(0).toBuilder().setUnknownFields(unknown)).build())) {
                assertThatThrownBy(() -> stub.recordPiiAccess(
                        RecordPiiAccessRequest.newBuilder().setEvent(altered).build()))
                        .isInstanceOf(StatusRuntimeException.class)
                        .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT);
            }
        }
        assertThat(new FilePiiAuditStore(auditStoreDir).listAll()).isEmpty();
    }

    private static PiiAccessEvent sampleEvent(
            String eventId,
            String operationKey,
            String attemptId,
            byte[] serviceFingerprint,
            PiiAccessForm form,
            long timeNanos) {
        return PiiAccessEvent.newBuilder()
                .setEventId(eventId)
                .setOperationKey(operationKey)
                .setAttemptId(attemptId)
                .setServiceFingerprint(ByteString.copyFrom(serviceFingerprint))
                .addEffective(PiiAccessKindGrant.newBuilder()
                        .setBuiltinKind(BUILTIN_SSN_KIND)
                        .addForms(form))
                .addMentions(PiiAccessMention.newBuilder()
                        .setLayerInstance("default")
                        .setIndex(0)
                        .setBuiltinKind(BUILTIN_SSN_KIND)
                        .setForm(form))
                .setPolicyId("turbo-kserve.pii-output-allow.v1")
                .setPolicyDigest(ByteString.copyFrom(HexAndDigestSupport.sha256Utf8("policy-v1")))
                .setTimeUnixNanos(timeNanos)
                .setDocId("doc-1")
                .setInputDigest(ByteString.copyFrom(HexAndDigestSupport.sha256Utf8("source-text")))
                .build();
    }
}
