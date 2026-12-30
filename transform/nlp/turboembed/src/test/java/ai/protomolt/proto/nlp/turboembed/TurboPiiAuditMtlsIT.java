package ai.protomolt.proto.nlp.turboembed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
    private List<byte[]> allowedProducers;
    private Server auditServer;
    private final AtomicReference<DurableFileSupport.Stage> failOnceAt = new AtomicReference<>();

    @BeforeEach
    void setUp() throws Exception {
        pki = TurboTestPki.issue(tempDir.resolve("pki"));
        auditStoreDir = tempDir.resolve("audit-store");
        allowedProducers = List.of(
                pki.auditProducer.sha256Fingerprint(),
                pki.rotatedAuditProducer.sha256Fingerprint());
        // Release recipient cert is distinct from the Turboembed audit producer cert
        grantPolicy = PiiServiceGrantPolicy.builder()
                .grant(pki.grantedRecipient.sha256Fingerprint(),
                        PiiServiceGrantPolicy.PiiKindKey.builtin(BUILTIN_SSN_KIND),
                        PiiAccessForm.PII_ACCESS_FORM_TOKEN,
                        PiiAccessForm.PII_ACCESS_FORM_CIPHERTEXT)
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
    void matchesRustCanonicalEventIdGoldenVectorAndOrdering() {
        byte[] serviceFp = new byte[32];
        byte[] inputDigest = new byte[32];
        byte[] policyDigest = new byte[32];
        byte[] redactionDigest = new byte[32];
        Arrays.fill(serviceFp, (byte) 0x11);
        Arrays.fill(inputDigest, (byte) 0x22);
        Arrays.fill(policyDigest, (byte) 0x33);
        Arrays.fill(redactionDigest, (byte) 0x44);

        // Intentionally supply mentions and effective grants out of canonical order
        PiiAccessEvent event = PiiAccessEvent.newBuilder()
                .setOperationKey("op-golden-1")
                .setAttemptId("attempt-ignored")
                .setServiceFingerprint(ByteString.copyFrom(serviceFp))
                .setInputDigest(ByteString.copyFrom(inputDigest))
                .setPolicyDigest(ByteString.copyFrom(policyDigest))
                .setPolicyId("turbo-kserve.pii-output-allow.v1")
                .setDocId("doc-ignored")
                .setTimeUnixNanos(123456789L)
                .addMentions(PiiAccessMention.newBuilder()
                        .setLayerInstance("b")
                        .setIndex(1)
                        .setCustomKind("MRN")
                        .setForm(PiiAccessForm.PII_ACCESS_FORM_CIPHERTEXT)
                        .setRedactionPolicyDigest(ByteString.copyFrom(redactionDigest))
                        .setPolicyRevision(9L)
                        .setRuleId("r-1"))
                .addMentions(PiiAccessMention.newBuilder()
                        .setLayerInstance("a")
                        .setIndex(2)
                        .setBuiltinKind(BUILTIN_SSN_KIND)
                        .setForm(PiiAccessForm.PII_ACCESS_FORM_TOKEN))
                .addEffective(PiiAccessKindGrant.newBuilder()
                        .setBuiltinKind(BUILTIN_SSN_KIND)
                        .addForms(PiiAccessForm.PII_ACCESS_FORM_TOKEN)
                        .addForms(PiiAccessForm.PII_ACCESS_FORM_CIPHERTEXT))
                .addEffective(PiiAccessKindGrant.newBuilder()
                        .setCustomKind("MRN")
                        .addForms(PiiAccessForm.PII_ACCESS_FORM_CIPHERTEXT))
                .build();

        String expectedRustGolden = "28e84e60764c2806ec305c0b7fecfb0a853960d1c3f3b57b1f0ac4c3713bd966";
        assertThat(TurboAuditEventId.compute(event)).isEqualTo(expectedRustGolden);

        // Retry with different attempt_id, doc_id, and timestamp yields identical canonical event_id
        PiiAccessEvent retry = event.toBuilder()
                .setAttemptId("attempt-2")
                .setDocId("doc-other")
                .setTimeUnixNanos(999999999L)
                .build();
        assertThat(TurboAuditEventId.compute(retry)).isEqualTo(expectedRustGolden);
    }

    @Test
    void separatesAuditProducerFromReleaseRecipientMtlsEnforcesCanonicalDigestAndSurvivesRestart()
            throws Exception {
        int port = auditServer.getPort();
        ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        ServiceEndpoint endpoint = profile.getEndpoints(0);

        ProfileTlsConfig producerCfg = pki.tlsConfig(
                PROFILE_NAME, ENDPOINT_NAME, port,
                pki.auditProducer.certPem(), pki.auditProducer.keyPem());
        FileProfileTlsResolver producerResolver = ProfileTlsConfigs.toResolver(producerCfg, pki.pkiDir);

        PiiAccessEvent eventAttempt1 = canonicalEvent(
                "op-pii-1", "attempt-1",
                pki.grantedRecipient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 100L);

        try (TurboMtlsChannelSupport channelSupport =
                     new TurboMtlsChannelSupport(profile, endpoint, producerResolver)) {
            PiiReleaseAuditGate gate = new PiiReleaseAuditGate(channelSupport);

            // 1. Authorized producer + granted recipient (distinct certs) succeeds
            PiiReleaseAuditGate.AuthorizedRelease<String> released = gate.releaseProtected(
                    eventAttempt1, Duration.ofSeconds(5), () -> "tok_abc123");
            assertThat(released.payload()).isEqualTo("tok_abc123");
            assertThat(released.ackRecord().getEventId()).isEqualTo(eventAttempt1.getEventId());

            // 2. Granted recipient requesting UNGRANTED form (CLEAR) is denied
            AtomicBoolean supplierCalled = new AtomicBoolean(false);
            PiiAccessEvent ungrantedForm = canonicalEvent(
                    "op-pii-clear", "attempt-clear",
                    pki.grantedRecipient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_CLEAR, 200L);
            assertThatThrownBy(() -> gate.releaseProtected(ungrantedForm, Duration.ofSeconds(5), () -> {
                supplierCalled.set(true);
                return "123-45-6789";
            }))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.PERMISSION_DENIED);
            assertThat(supplierCalled).isFalse();

            // 3. Authorized producer reporting UNGRANTED release recipient is denied
            PiiAccessEvent ungrantedRecipientEvent = canonicalEvent(
                    "op-ungranted-recip", "attempt-u1",
                    pki.ungrantedRecipient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 300L);
            assertThatThrownBy(() -> gate.releaseProtected(ungrantedRecipientEvent, Duration.ofSeconds(5), () -> {
                supplierCalled.set(true);
                return "secret-token";
            }))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.PERMISSION_DENIED);
            assertThat(supplierCalled).isFalse();

            // 4. Forged non-canonical event_id is rejected with INVALID_ARGUMENT
            PiiAccessEvent forgedEventId = eventAttempt1.toBuilder()
                    .setEventId(HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8("forged-id")))
                    .build();
            TurboAuditServiceGrpc.TurboAuditServiceBlockingStub rawStub =
                    TurboAuditServiceGrpc.newBlockingStub(channelSupport.channel());
            assertThatThrownBy(() -> rawStub.recordPiiAccess(
                    RecordPiiAccessRequest.newBuilder().setEvent(forgedEventId).build()))
                    .isInstanceOf(StatusRuntimeException.class)
                    .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
                    .isEqualTo(Status.Code.INVALID_ARGUMENT);
        }

        // 5. Unallowed producer cert is denied even with granted recipient fingerprint + spoofed headers
        ProfileTlsConfig unallowedCfg = pki.tlsConfig(
                PROFILE_NAME, ENDPOINT_NAME, port,
                pki.unallowedProducer.certPem(), pki.unallowedProducer.keyPem());
        FileProfileTlsResolver unallowedResolver = ProfileTlsConfigs.toResolver(unallowedCfg, pki.pkiDir);
        try (TurboMtlsChannelSupport unallowedSupport =
                     new TurboMtlsChannelSupport(profile, endpoint, unallowedResolver)) {
            Metadata spoofed = new Metadata();
            spoofed.put(Metadata.Key.of("x-service-fingerprint", Metadata.ASCII_STRING_MARSHALLER),
                    HexAndDigestSupport.toLowerHex(pki.auditProducer.sha256Fingerprint()));
            TurboAuditServiceGrpc.TurboAuditServiceBlockingStub spoofStub =
                    TurboAuditServiceGrpc.newBlockingStub(unallowedSupport.channel())
                            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(spoofed));
            assertThatThrownBy(() -> spoofStub.recordPiiAccess(
                    RecordPiiAccessRequest.newBuilder().setEvent(eventAttempt1).build()))
                    .isInstanceOf(StatusRuntimeException.class)
                    .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
                    .isEqualTo(Status.Code.PERMISSION_DENIED);
        }
    }

    @Test
    void retriesSameCanonicalEventIdAcrossServerRestartAndRejectsConflictingImmutableFields()
            throws Exception {
        int port = auditServer.getPort();
        ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        ServiceEndpoint endpoint = profile.getEndpoints(0);
        ProfileTlsConfig producerCfg = pki.tlsConfig(
                PROFILE_NAME, ENDPOINT_NAME, port,
                pki.auditProducer.certPem(), pki.auditProducer.keyPem());
        FileProfileTlsResolver producerResolver = ProfileTlsConfigs.toResolver(producerCfg, pki.pkiDir);

        PiiAccessEvent initial = canonicalEvent(
                "op-restart-1", "attempt-1",
                pki.grantedRecipient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 100L);
        try (TurboMtlsChannelSupport first =
                     new TurboMtlsChannelSupport(profile, endpoint, producerResolver)) {
            PiiAuditAckRecord ack = new PiiReleaseAuditGate(first)
                    .authorizeAndRecord(initial, Duration.ofSeconds(5));
            assertThat(ack.getEventId()).isEqualTo(initial.getEventId());
        }

        auditServer.shutdownNow();
        auditServer.awaitTermination(5, TimeUnit.SECONDS);
        // The restarted receiver binds a fresh ephemeral port: rebinding the old one
        // races any other process that took it meanwhile. Same store, new profile.
        auditServer = startAuditServer(0);
        int restartedPort = auditServer.getPort();
        ServiceProfile restartedProfile =
                TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, restartedPort);
        FileProfileTlsResolver restartedResolver = ProfileTlsConfigs.toResolver(
                pki.tlsConfig(PROFILE_NAME, ENDPOINT_NAME, restartedPort,
                        pki.auditProducer.certPem(), pki.auditProducer.keyPem()),
                pki.pkiDir);

        try (TurboMtlsChannelSupport retrySupport = new TurboMtlsChannelSupport(
                restartedProfile, restartedProfile.getEndpoints(0), restartedResolver)) {
            PiiReleaseAuditGate gate = new PiiReleaseAuditGate(retrySupport);
            PiiAccessEvent retryEvent = initial.toBuilder()
                    .setAttemptId("attempt-2-retry")
                    .setTimeUnixNanos(999L)
                    .build();
            PiiAuditAckRecord ack = gate.authorizeAndRecord(retryEvent, Duration.ofSeconds(5));
            assertThat(ack.getEventId()).isEqualTo(initial.getEventId());

            PiiAccessEvent conflicting = retryEvent.toBuilder().setDocId("different-doc").build();
            assertThatThrownBy(() -> gate.authorizeAndRecord(conflicting, Duration.ofSeconds(5)))
                    .isInstanceOf(NlpRetentionException.class)
                    .extracting(e -> ((NlpRetentionException) e).code())
                    .isEqualTo(NlpRetentionException.Code.AUDIT_FAILED);
        }

        FilePiiAuditStore verifyStore = new FilePiiAuditStore(auditStoreDir);
        assertThat(verifyStore.listAll()).hasSize(1);
        assertThat(verifyStore.findByEventId(initial.getEventId())).isPresent();
    }

    @Test
    void acceptsMentionsInUnsignedUtf8LayerOrderOverMtls() throws Exception {
        int port = auditServer.getPort();
        var profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        var config = pki.tlsConfig(PROFILE_NAME, ENDPOINT_NAME, port,
                pki.auditProducer.certPem(), pki.auditProducer.keyPem());
        var base = canonicalEvent("unicode", "attempt-1",
                pki.grantedRecipient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 100L);
        var builder = base.toBuilder().clearMentions()
                .addMentions(base.getMentions(0).toBuilder().setLayerInstance("\uE000"))
                .addMentions(base.getMentions(0).toBuilder().setLayerInstance("\uD800\uDC00"));
        var event = builder.setEventId(TurboAuditEventId.compute(builder.build())).build();
        try (var channel = new TurboMtlsChannelSupport(profile, profile.getEndpoints(0),
                ProfileTlsConfigs.toResolver(config, pki.pkiDir))) {
            var gate = new PiiReleaseAuditGate(channel);
            assertThat(gate.authorizeAndRecord(event, Duration.ofSeconds(5)).getEventId())
                    .isEqualTo(event.getEventId());
        }
    }

    @Test
    void changedPolicyDigestRequiresANewEventIdBeforeRelease() throws Exception {
        int port = auditServer.getPort();
        var profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        var config = pki.tlsConfig(PROFILE_NAME, ENDPOINT_NAME, port,
                pki.auditProducer.certPem(), pki.auditProducer.keyPem());
        var original = canonicalEvent("op-policy", "attempt-1",
                pki.grantedRecipient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 100L);
        var stale = original.toBuilder()
                .setPolicyDigest(ByteString.copyFrom(HexAndDigestSupport.sha256Utf8("policy-v2")))
                .build();
        var updated = stale.toBuilder().setEventId(TurboAuditEventId.compute(stale)).build();
        assertThat(updated.getEventId()).isNotEqualTo(original.getEventId());

        try (var channel = new TurboMtlsChannelSupport(profile, profile.getEndpoints(0),
                ProfileTlsConfigs.toResolver(config, pki.pkiDir))) {
            var gate = new PiiReleaseAuditGate(channel);
            var timeout = Duration.ofSeconds(5);
            assertThat(gate.authorizeAndRecord(original, timeout).getEventId()).isEqualTo(original.getEventId());

            AtomicBoolean released = new AtomicBoolean();
            assertThatThrownBy(() -> gate.releaseProtected(stale, timeout, () -> released.getAndSet(true)))
                    .isInstanceOfSatisfying(NlpRetentionException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(NlpRetentionException.Code.AUDIT_FAILED);
                        assertThat(Status.fromThrowable(failure).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                    });
            assertThat(released).isFalse();
            assertThat(new FilePiiAuditStore(auditStoreDir).listAll()).containsExactly(original);

            var release = gate.releaseProtected(updated, timeout, () -> "token");
            assertThat(release.payload()).isEqualTo("token");
            assertThat(release.ackRecord().getEventId()).isEqualTo(updated.getEventId());
            assertThat(release.ackRecord().getPolicyDigest()).isEqualTo(updated.getPolicyDigest());
            var retry = updated.toBuilder().setAttemptId("attempt-2").setTimeUnixNanos(200L).build();
            assertThat(gate.authorizeAndRecord(retry, timeout).getEventId()).isEqualTo(updated.getEventId());
        }
        assertThat(new FilePiiAuditStore(auditStoreDir).listAll()).containsExactlyInAnyOrder(original, updated);
    }

    @Test
    void identicalEffectiveGrantsInDifferentOrderReplayOneEvent() {
        var base = canonicalEvent("grants", "attempt-1",
                pki.grantedRecipient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 100L);
        var builder = base.toBuilder().addEffective(base.getEffective(0).toBuilder().setBuiltinKind(8));
        var event = builder.setEventId(TurboAuditEventId.compute(builder.build())).build();
        var retry = builder.setAttemptId("attempt-2").clearEffective()
                .addEffective(event.getEffective(1)).addEffective(event.getEffective(0)).build();
        assertThat(TurboAuditEventId.compute(retry)).isEqualTo(event.getEventId());
        var store = new FilePiiAuditStore(auditStoreDir);
        assertThat(store.record(event)).isEqualTo(PiiAuditStore.RecordOutcome.RECORDED_NEW);
        assertThat(store.record(retry)).isEqualTo(PiiAuditStore.RecordOutcome.IDEMPOTENT_REPLAY);
        assertThat(store.listAll()).containsExactly(event);
    }

    @Test
    void deduplicatesSafelyAcrossCompetingIndependentAuditStoreInstancesAndRestart() throws Exception {
        Path sharedDir = tempDir.resolve("multi-writer-audit");
        FilePiiAuditStore storeA = new FilePiiAuditStore(sharedDir);
        FilePiiAuditStore storeB = new FilePiiAuditStore(sharedDir);

        PiiAccessEvent canonical = canonicalEvent(
                "op-race-1", "attempt-base",
                pki.grantedRecipient.sha256Fingerprint(), PiiAccessForm.PII_ACCESS_FORM_TOKEN, 500L);

        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        int recordedNewCount = 0;
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Future<PiiAuditStore.RecordOutcome>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                FilePiiAuditStore targetStore = (i % 2 == 0) ? storeA : storeB;
                Callable<PiiAuditStore.RecordOutcome> task = () -> {
                    PiiAccessEvent retry = canonical.toBuilder()
                            .setAttemptId("attempt-" + idx)
                            .setTimeUnixNanos(500L + idx)
                            .build();
                    ready.countDown();
                    start.await();
                    return targetStore.record(retry);
                };
                futures.add(pool.submit(task));
            }
            ready.await();
            start.countDown();
            for (Future<PiiAuditStore.RecordOutcome> f : futures) {
                if (f.get() == PiiAuditStore.RecordOutcome.RECORDED_NEW) {
                    recordedNewCount++;
                }
            }
        }
        assertThat(recordedNewCount).isEqualTo(1);

        // Fresh store instance after restart sees exactly 1 record and rejects conflicting payload
        FilePiiAuditStore reopened = new FilePiiAuditStore(sharedDir);
        assertThat(reopened.listAll()).hasSize(1);
        assertThat(reopened.findByEventId(canonical.getEventId())).isPresent();
        PiiAccessEvent conflict = canonical.toBuilder().setDocId("tampered-doc").build();
        assertThatThrownBy(() -> reopened.record(conflict))
                .isInstanceOf(NlpRetentionException.class)
                .extracting(e -> ((NlpRetentionException) e).code())
                .isEqualTo(NlpRetentionException.Code.OPERATION_KEY_CONFLICT);
    }

    @Test
    void supportsLiveProducerCertificateRotationAndFailsExplicitlyWithoutLeakingKey()
            throws Exception {
        int port = auditServer.getPort();
        Path activeCert = tempDir.resolve("active-producer.pem");
        Path activeKey = tempDir.resolve("active-producer.key");
        Files.copy(pki.auditProducer.certPem(), activeCert, StandardCopyOption.REPLACE_EXISTING);
        Files.copy(pki.auditProducer.keyPem(), activeKey, StandardCopyOption.REPLACE_EXISTING);

        ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        ServiceEndpoint endpoint = profile.getEndpoints(0);
        ProfileTlsConfig cfg = pki.tlsConfig(PROFILE_NAME, ENDPOINT_NAME, port, activeCert, activeKey);
        FileProfileTlsResolver resolver = ProfileTlsConfigs.toResolver(cfg, pki.pkiDir);

        try (TurboMtlsChannelSupport support = new TurboMtlsChannelSupport(profile, endpoint, resolver)) {
            PiiReleaseAuditGate gate = new PiiReleaseAuditGate(support);

            PiiAccessEvent ev1 = canonicalEvent(
                    "op-rot-1", "a1", pki.grantedRecipient.sha256Fingerprint(),
                    PiiAccessForm.PII_ACCESS_FORM_TOKEN, 1L);
            PiiAuditAckRecord ack1 = gate.authorizeAndRecord(ev1, Duration.ofSeconds(5));
            assertThat(ack1.getEventId()).isEqualTo(ev1.getEventId());

            Files.copy(pki.rotatedAuditProducer.certPem(), activeCert, StandardCopyOption.REPLACE_EXISTING);
            Files.copy(pki.rotatedAuditProducer.keyPem(), activeKey, StandardCopyOption.REPLACE_EXISTING);
            FileTime future = FileTime.from(Instant.now().plusSeconds(5));
            Files.setLastModifiedTime(activeCert, future);
            Files.setLastModifiedTime(activeKey, future);

            PiiAccessEvent ev2 = canonicalEvent(
                    "op-rot-2", "a2", pki.grantedRecipient.sha256Fingerprint(),
                    PiiAccessForm.PII_ACCESS_FORM_TOKEN, 2L);
            PiiAuditAckRecord ack2 = gate.authorizeAndRecord(ev2, Duration.ofSeconds(5));
            assertThat(ack2.getEventId()).isEqualTo(ev2.getEventId());

            Files.writeString(activeKey, "CORRUPTED-SECRET-MATERIAL-DO-NOT-LEAK");
            Files.setLastModifiedTime(activeKey, FileTime.from(Instant.now().plusSeconds(10)));
            assertThatThrownBy(() -> support.resolveCredentials())
                    .isInstanceOf(NlpRetentionException.class)
                    .satisfies(ex -> {
                        NlpRetentionException nre = (NlpRetentionException) ex;
                        assertThat(nre.code()).isEqualTo(NlpRetentionException.Code.CREDENTIAL_UNAVAILABLE);
                        assertThat(nre.getMessage()).doesNotContain("CORRUPTED-SECRET-MATERIAL");
                        assertThat(nre.getMessage()).doesNotContain(pki.auditProducer.keyBodyLine());
                        // The cause is chained now; nothing in the chain may carry key text either.
                        assertThat(nre.getCause()).isNotNull();
                        for (Throwable t = nre.getCause(); t != null; t = t.getCause()) {
                            assertThat(String.valueOf(t.getMessage()))
                                    .doesNotContain("CORRUPTED-SECRET-MATERIAL")
                                    .doesNotContain(pki.auditProducer.keyBodyLine());
                        }
                    });
        }
    }

    @Test
    void refusesAnEndpointWithoutAClientCertificateAsMtls() throws Exception {
        int port = auditServer.getPort();
        ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        ServiceEndpoint trustOnly = profile.getEndpoints(0).toBuilder().clearClientCertificateRef().build();
        FileProfileTlsResolver resolver = ProfileTlsConfigs.toResolver(
                pki.tlsConfig(PROFILE_NAME, ENDPOINT_NAME, port,
                        pki.auditProducer.certPem(), pki.auditProducer.keyPem()),
                pki.pkiDir);
        try (TurboMtlsChannelSupport support = new TurboMtlsChannelSupport(profile, trustOnly, resolver)) {
            assertThatThrownBy(support::channel)
                    .isInstanceOf(NlpRetentionException.class)
                    .satisfies(ex -> {
                        NlpRetentionException nre = (NlpRetentionException) ex;
                        assertThat(nre.code()).isEqualTo(NlpRetentionException.Code.CREDENTIAL_UNAVAILABLE);
                        assertThat(nre.getMessage()).contains("client_certificate_ref");
                    });
        }
    }

    @Test
    void abortsProtectedReleaseOnAuditFailureOrMismatchWhileFindingsOnlyRemainsUnaffected()
            throws Exception {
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
                            pki.auditProducer.certPem(), pki.auditProducer.keyPem()),
                    pki.pkiDir);
            try (TurboMtlsChannelSupport support = new TurboMtlsChannelSupport(profile, endpoint, resolver)) {
                PiiReleaseAuditGate gate = new PiiReleaseAuditGate(support);
                AtomicBoolean supplierCalled = new AtomicBoolean(false);
                PiiAccessEvent event = canonicalEvent(
                        "op-mm", "a1", pki.grantedRecipient.sha256Fingerprint(),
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

        try (InProcessDocumentRepository repo = new InProcessDocumentRepository()) {
            RetainedNlpEnvelope base = NlpEnvelopeValidatorAndDigestTest.sampleEnvelope(
                    NlpProcessingStatus.NLP_PROCESSING_STATUS_COMPLETE, true, 0);
            byte[] parseDigest = repo.putRevision(
                    base.getInputBinding().getDocumentAddress(),
                    1L,
                    base.getInputBinding().getParseArtifactId(),
                    NlpEnvelopeValidatorAndDigestTest.SAMPLE_TEXT);
            RetainedNlpEnvelope findingsOnly = base.toBuilder()
                    .setInputBinding(base.getInputBinding().toBuilder()
                            .setParseArtifactDigest(ByteString.copyFrom(parseDigest)))
                    .build();
            NlpEnvelopeRetentionService retention = new NlpEnvelopeRetentionService(
                    new FileNlpEnvelopeStore(tempDir.resolve("findings-store")),
                    repo.lookup());
            RetainedNlpEnvelope saved = retention.retain(findingsOnly);
            assertThat(NlpEnvelopeRetentionService.canPublishAsComplete(saved)).isTrue();
        }
    }

    @Test
    void failedAuditPersistenceReleasesNoValue() throws Exception {
        int port = auditServer.getPort();
        ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        ProfileTlsConfig config = pki.tlsConfig(
                PROFILE_NAME, ENDPOINT_NAME, port, pki.auditProducer.certPem(), pki.auditProducer.keyPem());
        PiiAccessEvent event = canonicalEvent(
                "op-storage", "attempt-1", pki.grantedRecipient.sha256Fingerprint(),
                PiiAccessForm.PII_ACCESS_FORM_TOKEN, 100L);
        AtomicInteger releases = new AtomicInteger();
        try (TurboMtlsChannelSupport channel = new TurboMtlsChannelSupport(
                profile, profile.getEndpoints(0), ProfileTlsConfigs.toResolver(config, pki.pkiDir))) {
            PiiReleaseAuditGate gate = new PiiReleaseAuditGate(channel);
            // Fail before the rename, then fail directory sync on both the first write and replay.
            for (var stage : List.of(DurableFileSupport.Stage.TEMP_WRITTEN,
                    DurableFileSupport.Stage.DIRECTORY_SYNC, DurableFileSupport.Stage.DIRECTORY_SYNC)) {
                failOnceAt.set(stage);
                var failure = assertThrows(NlpRetentionException.class, () ->
                        gate.releaseProtected(event, Duration.ofSeconds(5), releases::incrementAndGet));
                assertThat(failOnceAt.get()).as("injected failure reached at %s", stage).isNull();
                assertThat(failure.code()).isEqualTo(NlpRetentionException.Code.AUDIT_FAILED);
                assertThat(Status.fromThrowable(failure).getCode()).isEqualTo(Status.Code.INTERNAL);
                assertThat(releases.get()).isZero();
                var stored = new FilePiiAuditStore(auditStoreDir).listAll();
                if (stage == DurableFileSupport.Stage.TEMP_WRITTEN) {
                    assertThat(stored).isEmpty();
                } else {
                    assertThat(stored).containsExactly(event);
                }
            }

            var recovered = gate.releaseProtected(event, Duration.ofSeconds(5), releases::incrementAndGet);
            assertThat(recovered.ackRecord().getEventId()).isEqualTo(event.getEventId());
            assertThat(recovered.payload()).isEqualTo(1);
            assertThat(releases.get()).isOne();
            assertThat(new FilePiiAuditStore(auditStoreDir).listAll()).containsExactly(event);
        }
    }

    @Test
    void rejectsMentionsOutsideTheEffectiveReleaseEvenWhenTheCertificateAllowsBothForms() throws Exception {
        int port = auditServer.getPort();
        ServiceProfile profile = TurboTestPki.serviceProfile(PROFILE_NAME, ENDPOINT_NAME, port);
        ProfileTlsConfig config = pki.tlsConfig(
                PROFILE_NAME, ENDPOINT_NAME, port, pki.auditProducer.certPem(), pki.auditProducer.keyPem());
        PiiAccessEvent tokenOnly = canonicalEvent(
                "op-forms", "attempt-1", pki.grantedRecipient.sha256Fingerprint(),
                PiiAccessForm.PII_ACCESS_FORM_TOKEN, 100L);
        PiiAccessEvent.Builder altered = tokenOnly.toBuilder()
                .setMentions(0, tokenOnly.getMentions(0).toBuilder()
                        .setForm(PiiAccessForm.PII_ACCESS_FORM_CIPHERTEXT));
        PiiAccessEvent ciphertext = altered.setEventId(TurboAuditEventId.compute(altered.build())).build();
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
                PROFILE_NAME, ENDPOINT_NAME, port, pki.auditProducer.certPem(), pki.auditProducer.keyPem());
        PiiAccessEvent event = canonicalEvent(
                "op-opaque", "attempt-1", pki.grantedRecipient.sha256Fingerprint(),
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

    private Server startAuditServer(int port) throws Exception {
        var store = new FilePiiAuditStore(auditStoreDir, stage -> {
            if (failOnceAt.compareAndSet(stage, null)) {
                throw new IOException("Injected audit store failure at " + stage);
            }
        });
        TurboAuditGrpcService service = new TurboAuditGrpcService(store, grantPolicy, allowedProducers);
        return Grpc.newServerBuilderForPort(port, TlsServerCredentials.newBuilder()
                        .keyManager(pki.serverCertPem.toFile(), pki.serverKeyPem.toFile())
                        .trustManager(pki.caCertPem.toFile())
                        .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
                        .build())
                .addService(service.bindWithMtlsIdentity())
                .build()
                .start();
    }

    private static PiiAccessEvent canonicalEvent(
            String operationKey,
            String attemptId,
            byte[] recipientFingerprint,
            PiiAccessForm form,
            long timeNanos) {
        PiiAccessEvent.Builder builder = PiiAccessEvent.newBuilder()
                .setOperationKey(operationKey)
                .setAttemptId(attemptId)
                .setServiceFingerprint(ByteString.copyFrom(recipientFingerprint))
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
                .setInputDigest(ByteString.copyFrom(HexAndDigestSupport.sha256Utf8("source-text")));
        return builder.setEventId(TurboAuditEventId.compute(builder.build())).build();
    }
}
