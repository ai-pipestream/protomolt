package ai.protomolt.proto.serve;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.authz.CallerResolver;
import ai.protomolt.proto.delegation.CandidateReviewer;
import ai.protomolt.proto.delegation.DelegationActions;
import ai.protomolt.proto.delegation.DelegationBridge;
import ai.protomolt.proto.delegation.InProcessDelegationCoordinator;
import ai.protomolt.proto.delegation.lifecycle.InMemoryTranscriptRepository;
import ai.protomolt.proto.delegation.receipt.DelegationReceiptPipeline;
import ai.protomolt.proto.delegation.receipt.v1.DelegationReceiptServiceGrpc;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordRequest;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordResponse;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.CheckVerdict;
import ai.protomolt.proto.delegation.v1.CommitReference;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import ai.protomolt.proto.grpc.service.ProtoMoltCatalog;
import ai.protomolt.proto.grpc.service.ProtoMoltGrpcServer;
import ai.protomolt.proto.http.rest.ProtoRestGateway;
import ai.protomolt.proto.receipt.KeyState;
import ai.protomolt.proto.receipt.RecordKeys;
import ai.protomolt.proto.receipt.RecordSigner;
import ai.protomolt.proto.receipt.SignatureAlgorithm;
import ai.protomolt.proto.receipt.TrustSnapshot;
import ai.protomolt.proto.receipt.TrustedIssuer;
import ai.protomolt.proto.receipt.TrustedKey;
import ai.protomolt.proto.receipt.WorkRecordLog;
import ai.protomolt.proto.receipt.WorkRecords;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import ai.protomolt.proto.server.ProtoToolsServerConfig;
import ai.protomolt.proto.server.jdk.JdkProtoRestServer;
import ai.protomolt.proto.workflow.RecordSigning;
import ai.protomolt.receipt.verify.ExternalVerifier;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies {@code export-delegation-work-record} and {@code DelegationReceiptService} across
 * gRPC, JSON/REST, ActionCatalog, TaskConsole HTTP, and {@link GitSchemaRegistryStore}
 * {@code work-records} transparency-log publication, checking every emitted receipt with
 * {@link ExternalVerifier}.
 */
class DelegationReceiptServeTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final byte[] SEED = HexFormat.of().parseHex(
            "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
    private static final byte[] PUBLIC_KEY = HexFormat.of().parseHex(
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
    private static final String ISSUER = "records.protomolt.dev";
    private static final String KEY_ID = "key-serve-delegation";
    private static final String OPERATOR_TOKEN = "operator-token-for-receipt-test";
    private static final String WORKFLOW_ONLY_TOKEN = "workflow-only-token";
    private static final String WORKER = "serve-receipt-worker";
    private static final Instant NOW = Instant.parse("2026-09-03T10:00:00Z");
    private static final Metadata.Key<String> API_TOKEN_HEADER =
            Metadata.Key.of("api_token", Metadata.ASCII_STRING_MARSHALLER);

    @TempDir
    Path tempDir;

    @Test
    void exportsAndDisclosesDelegationReceiptsAcrossGrpcRestCatalogAndGitTransparencyLog()
            throws Exception {
        InMemoryTranscriptRepository transcripts = new InMemoryTranscriptRepository();
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
        RecordSigning signing = new RecordSigning(
                ISSUER, new RecordSigner(KEY_ID, RecordKeys.privateKey(SEED)));

        try (var coordinator = new InProcessDelegationCoordinator(
                     ai.protomolt.proto.delegation.AdmissionPolicy.allowAll(),
                     CandidateReviewer.manual(), clock, transcripts);
             var bridge = new DelegationBridge(coordinator);
             var gitStore = GitSchemaRegistryStore.builder()
                     .repositoryDir(tempDir.resolve("registry.git"))
                     .bareInit(true)
                     .build()) {

            ActionContext context = ActionContext.create();
            ActionCatalog catalog = ProtoMoltCatalog.full(
                    context, null, null, null, 0, null, null, null, null,
                    null, null, gitStore, () -> trust());
            DelegationActions.register(catalog, bridge);
            RegistryWorkRecordLogSink logSink = new RegistryWorkRecordLogSink(gitStore);
            DelegationReceiptPipeline receiptPipeline = new DelegationReceiptPipeline(
                    transcripts, ISSUER, new RecordSigner(KEY_ID, RecordKeys.privateKey(SEED)),
                    logSink);
            DelegationReceiptActions.register(catalog, transcripts, signing, receiptPipeline);

            CallerResolver callers = credential -> WORKFLOW_ONLY_TOKEN.equals(credential)
                    ? Optional.of(Caller.scoped("workflow-runner", Set.of(Scopes.WORKFLOW_RUN)))
                    : Optional.empty();
            var contributed = GrpcMount.contributedServices(false, false, false);

            try (ProtoMoltGrpcServer grpc = ProtoMoltGrpcServer.start(
                         "127.0.0.1", 0, catalog, OPERATOR_TOKEN, callers, contributed);
                 JdkProtoRestServer http = startHttp(catalog, callers, contributed,
                         bridge, signing, receiptPipeline)) {
                ManagedChannel channel = ManagedChannelBuilder
                        .forAddress("127.0.0.1", grpc.port())
                        .usePlaintext()
                        .build();
                try {
                    verifySurfaces(channel, http.start(), bridge, catalog, logSink);
                } finally {
                    channel.shutdownNow();
                }
            }
        }
    }

    private static void verifySurfaces(ManagedChannel channel, int httpPort,
                                       DelegationBridge bridge, ActionCatalog catalog,
                                       RegistryWorkRecordLogSink logSink) throws Exception {
        bridge.registerWorker(WorkerHello.newBuilder()
                .setWorkerId(WORKER)
                .setProtocolVersion(1)
                .setProvider("kimi")
                .setModel("kimi-k2")
                .build());
        String taskId = UUID.randomUUID().toString();
        bridge.offer(WORKER, taskId, TaskSpec.newBuilder()
                        .setObjective("Prove multi-surface delegation receipt export")
                        .addRequiredChecks(AcceptanceCheck.newBuilder()
                                .setName("unit-tests")
                                .setDescription("receipts verify offline"))
                        .build(),
                Duration.ofMinutes(5), null);
        bridge.accept(WORKER, taskId, 1);

        // 1. In-flight task is refused over gRPC before terminal settlement.
        var operatorStub = stub(channel, OPERATOR_TOKEN);
        StatusRuntimeException inFlight = catchThrowableOfType(
                () -> operatorStub.exportDelegationWorkRecord(
                        ExportDelegationWorkRecordRequest.newBuilder().setTaskId(taskId).build()),
                StatusRuntimeException.class);
        assertThat(inFlight.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(inFlight.getStatus().getDescription()).contains("still in flight");

        // 2. Scope gate: WORKFLOW_RUN caller without WORKER_COORDINATE is refused.
        var deniedStub = stub(channel, WORKFLOW_ONLY_TOKEN);
        StatusRuntimeException denied = catchThrowableOfType(
                () -> deniedStub.exportDelegationWorkRecord(
                        ExportDelegationWorkRecordRequest.newBuilder().setTaskId(taskId).build()),
                StatusRuntimeException.class);
        assertThat(denied.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);

        // Settle the task to ACCEPTED.
        bridge.submitCandidate(WORKER, taskId, CompletionCandidate.newBuilder()
                .setAttempt(1)
                .setRevision(1)
                .setSummary("wired delegation receipt export")
                .addEvidence(CheckEvidence.newBuilder()
                        .setCheckName("unit-tests")
                        .setVerdict(CheckVerdict.CHECK_VERDICT_PASSED)
                        .setRanAt(Timestamp.newBuilder().setSeconds(NOW.getEpochSecond())))
                .addCommits(CommitReference.newBuilder()
                        .setRepository("protomolt")
                        .setCommit("0123456789abcdef0123456789abcdef01234567")
                        .setSubject("delegation receipt"))
                .build());
        bridge.review(taskId, 1, 1, CandidateReviewer.ReviewDecision.accept("verified"));

        // 3. First export over gRPC appends to git-backed work-records log and verifies offline.
        ExportDelegationWorkRecordResponse grpcExport = operatorStub.exportDelegationWorkRecord(
                ExportDelegationWorkRecordRequest.newBuilder().setTaskId(taskId).build());
        assertThat(grpcExport.getLogAppended()).isTrue();
        assertThat(grpcExport.getRecordId()).isEqualTo("record-" + taskId);

        byte[] recordBytes = Base64.getDecoder().decode(grpcExport.getRecordBase64());
        byte[] transcriptBytes = Base64.getDecoder().decode(grpcExport.getTranscriptBase64());
        ExternalVerifier.Result offline = ExternalVerifier.verify(
                recordBytes,
                trust().toByteArray(),
                Map.of(WorkRecords.sha256Hex(transcriptBytes), transcriptBytes));
        assertThat(offline.verified()).as(offline.checks().toString()).isTrue();
        assertThat(offline.manifestDigest()).isEqualTo(grpcExport.getManifestDigest());

        // Platform verify-work-record verb agrees using the server's live trust pin.
        ObjectNode verifyInput = JSON.createObjectNode()
                .put("recordBase64", grpcExport.getRecordBase64());
        verifyInput.putObject("artifacts")
                .put(WorkRecords.sha256Hex(transcriptBytes), grpcExport.getTranscriptBase64());
        ObjectNode verifyOutput = catalog.execute("verify-work-record", verifyInput);
        assertThat(verifyOutput.path("verified").asBoolean()).isTrue();

        // 4. Replay over JSON/REST returns identical digest and does not duplicate log entry.
        HttpClient httpClient = HttpClient.newHttpClient();
        HttpResponse<String> restReplay = httpClient.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + httpPort
                                + "/grpc-json/DelegationReceiptService/ExportDelegationWorkRecord"))
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + OPERATOR_TOKEN)
                        .POST(HttpRequest.BodyPublishers.ofString(
                                JSON.createObjectNode().put("taskId", taskId).toString()))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(restReplay.statusCode()).isEqualTo(200);
        JsonNode restJson = JSON.readTree(restReplay.body());
        assertThat(restJson.path("manifestDigest").asText())
                .isEqualTo(grpcExport.getManifestDigest());
        assertThat(restJson.path("logAppended").asBoolean()).isFalse();

        WorkRecordLog storedLog = logSink.load().orElseThrow();
        assertThat(storedLog.getEntriesCount()).isEqualTo(1);
        assertThat(storedLog.getEntries(0).getManifestSha256())
                .isEqualTo(grpcExport.getManifestDigest());

        // 5. Task console disclosure route strips internal prose and verifies offline.
        ObjectNode consoleBody = JSON.createObjectNode()
                .put("recordId", "record-" + taskId + "-disclosed")
                .put("discloseOf", grpcExport.getManifestDigest());
        consoleBody.putArray("maskClasses").add("internal");
        HttpResponse<String> consoleDisclosed = httpClient.send(
                HttpRequest.newBuilder(URI.create(
                                "http://127.0.0.1:" + httpPort + "/api/tasks/" + taskId + "/record"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(consoleBody.toString()))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(consoleDisclosed.statusCode()).isEqualTo(200);
        JsonNode disclosedJson = JSON.readTree(consoleDisclosed.body());
        assertThat(disclosedJson.path("maskedPaths").size()).isPositive();
        byte[] disclosedRecord =
                Base64.getDecoder().decode(disclosedJson.path("recordBase64").asText());
        byte[] disclosedTranscript =
                Base64.getDecoder().decode(disclosedJson.path("transcriptBase64").asText());
        ExternalVerifier.Result disclosedVerdict = ExternalVerifier.verify(
                disclosedRecord,
                trust().toByteArray(),
                Map.of(WorkRecords.sha256Hex(disclosedTranscript), disclosedTranscript));
        assertThat(disclosedVerdict.verified()).as(disclosedVerdict.checks().toString()).isTrue();

        // 6. The console disclosure publishes through the shared pipeline: the log holds
        // both the full record and the disclosure.
        WorkRecordLog afterConsole = logSink.load().orElseThrow();
        assertThat(afterConsole.getEntriesCount()).isEqualTo(2);
        assertThat(afterConsole.getEntries(1).getRecordId())
                .isEqualTo("record-" + taskId + "-disclosed");
        assertThat(afterConsole.getEntries(1).getManifestSha256())
                .isEqualTo(disclosedJson.path("manifestDigest").asText());

        // 7. A console disclosure reusing the full record's id for a different digest is
        // refused as a conflict and appends nothing (anti-equivocation).
        ObjectNode consoleEquivocation = JSON.createObjectNode()
                .put("recordId", "record-" + taskId)
                .put("discloseOf", grpcExport.getManifestDigest());
        consoleEquivocation.putArray("maskClasses").add("internal");
        HttpResponse<String> consoleConflict = httpClient.send(
                HttpRequest.newBuilder(URI.create(
                                "http://127.0.0.1:" + httpPort + "/api/tasks/" + taskId + "/record"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(consoleEquivocation.toString()))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(consoleConflict.statusCode()).isEqualTo(409);
        assertThat(logSink.load().orElseThrow().getEntriesCount()).isEqualTo(2);
    }

    @Test
    void unconfiguredSigningAnswersUnavailableWithRemediation() {
        ActionCatalog catalog = ActionCatalog.defaults(ActionContext.create());
        DelegationReceiptActions.register(
                catalog, new InMemoryTranscriptRepository(), null,
                (DelegationReceiptPipeline) null);
        ActionException unavailable = catchThrowableOfType(
                () -> catalog.execute(
                        DelegationReceiptActions.EXPORT_ACTION_NAME,
                        JSON.createObjectNode().put("taskId", UUID.randomUUID().toString())),
                ActionException.class);
        assertThat(unavailable.code()).isEqualTo("unavailable");
        assertThat(unavailable.getMessage()).contains(RecordSigning.ENV_KEY_FILE);
    }

    private static JdkProtoRestServer startHttp(
            ActionCatalog catalog, CallerResolver callers,
            java.util.List<com.google.protobuf.Descriptors.ServiceDescriptor> contributed,
            DelegationBridge bridge, RecordSigning signing,
            DelegationReceiptPipeline receiptPipeline) {
        ProtoRestGateway gateway = RestGatewayMount.mount(
                ActionContext.create(), catalog, OPERATOR_TOKEN, callers, contributed, Map.of());
        ProtoToolsServerConfig config = ProtoToolsServerConfig.defaults()
                .withHost("127.0.0.1")
                .withPort(0);
        return new JdkProtoRestServer(config, gateway)
                .withContext("/api/tasks", new TaskConsoleApiHandler(
                        bridge, TaskConsoleSessions.open(), signing, receiptPipeline));
    }

    private static DelegationReceiptServiceGrpc.DelegationReceiptServiceBlockingStub stub(
            ManagedChannel channel, String token) {
        Metadata headers = new Metadata();
        headers.put(API_TOKEN_HEADER, token);
        return DelegationReceiptServiceGrpc.newBlockingStub(channel)
                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    private static TrustSnapshot trust() {
        return TrustSnapshot.newBuilder()
                .addIssuers(TrustedIssuer.newBuilder()
                        .setIssuer(ISSUER)
                        .addKeys(TrustedKey.newBuilder()
                                .setKeyId(KEY_ID)
                                .setAlgorithm(SignatureAlgorithm.SIGNATURE_ALGORITHM_ED25519)
                                .setPublicKey(ByteString.copyFrom(PUBLIC_KEY))
                                .setState(KeyState.KEY_STATE_ACTIVE))
                        .addSubjectKinds(WorkRecords.SUBJECT_KIND_DELEGATION_TASK)
                        .addSubjectKinds(WorkRecords.SUBJECT_KIND_WORKFLOW_RUN))
                .build();
    }
}
