package ai.protomolt.proto.serve;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.delegation.DelegationActions;
import ai.protomolt.proto.delegation.DelegationBridge;
import ai.protomolt.proto.delegation.lifecycle.DelegationReducer;
import ai.protomolt.proto.delegation.repository.RepositoryServiceTranscriptRepository;
import ai.protomolt.proto.delegation.repository.RepositoryStateKeyResolver;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.WorkerCapability;
import ai.protomolt.proto.delegation.v1.WorkerHello;
import ai.protomolt.proto.mcp.CompositeResources;
import ai.protomolt.proto.mcp.DelegationResources;
import ai.protomolt.proto.mcp.McpServer;
import ai.protomolt.proto.repo.v2.Accession;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartManifestEntry;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartState;
import ai.protomolt.proto.repo.v2.ProcessAuthorityEvidence;
import ai.protomolt.proto.repo.v2.RevisionConflict;
import ai.protomolt.proto.repo.v2.RevisionValidation;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentResponse;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.ValidationStatus;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The serve delegation wiring: in-memory by default, durable through the repository
 * service when an endpoint is configured. The durable path is exercised end to end
 * against an in-process fake repository service, including a full "restart" (close
 * the runtime, open it again over the same stored blob).
 */
class DelegationRuntimeTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String WORKER = "serve-worker";
    private static final byte[] KEY = "0123456789abcdef0123456789abcdef"
            .getBytes(StandardCharsets.US_ASCII);
    private static final RepositoryStateKeyResolver KEYS =
            ignored -> new SecretKeySpec(KEY, "AES");

    private FakeDocumentService documents;
    private Server repoServer;
    private String endpoint;

    @BeforeEach
    void startRepoService() throws Exception {
        documents = new FakeDocumentService();
        String name = InProcessServerBuilder.generateName();
        repoServer = InProcessServerBuilder.forName(name).directExecutor()
                .addService(documents).build().start();
        endpoint = DelegationRuntime.IN_PROCESS_PREFIX + name;
    }

    @AfterEach
    void stopRepoService() {
        repoServer.shutdownNow();
    }

    @Test
    void defaultWiringIsInMemoryAndKeepsNothingAcrossARestart() {
        String taskId = UUID.randomUUID().toString();
        try (DelegationRuntime runtime = DelegationRuntime.open(null, KEYS)) {
            DelegationBridge bridge = runtime.bridge();
            assertThat(bridge.registerWorker(hello()).admitted()).isTrue();
            bridge.offer(WORKER, taskId, spec(), Duration.ofMinutes(5), null);
            bridge.accept(WORKER, taskId, 1);
            assertThat(bridge.coordinator().state().tasks().get(taskId).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
        }
        assertThat(documents.lastSave).isNull();

        try (DelegationRuntime reopened = DelegationRuntime.open(null, KEYS)) {
            assertThat(reopened.bridge().coordinator().workers()).isEmpty();
            assertThat(reopened.bridge().coordinator().transcript().getEntriesCount()).isZero();
            assertThat(reopened.bridge().coordinator().state().tasks()).isEmpty();
        }
    }

    @Test
    void durableWiringRestoresTasksCursorsAndWorkerScopesAcrossARestart() {
        ProtoMoltServe.DelegationOptions options = options();
        String taskId = UUID.randomUUID().toString();
        long cursorBeforeRestart;
        int entriesBeforeRestart;
        try (DelegationRuntime runtime = DelegationRuntime.open(options, KEYS)) {
            DelegationBridge bridge = runtime.bridge();
            assertThat(bridge.registerWorker(hello()).admitted()).isTrue();
            bridge.offer(WORKER, taskId, spec(), Duration.ofMinutes(5), null);
            bridge.accept(WORKER, taskId, 1);
            assertThat(bridge.progress(WORKER, taskId, 1, "mapped the envelope")).isEqualTo(1);
            cursorBeforeRestart = bridge.coordinator().eventsAfter("", 0).getLast().cursor();
            entriesBeforeRestart = bridge.coordinator().transcript().getEntriesCount();
        }

        // The repository service saw only the encrypted envelope.
        assertThat(documents.lastSave).isNotNull();
        assertThat(documents.lastSave.getTarget().getAddress().getAccountId())
                .isEqualTo(ProtoMoltServe.DelegationOptions.DEFAULT_DRIVE);
        assertThat(documents.lastSave.getDocument().getStructuredData().getValue().toStringUtf8())
                .doesNotContain("prove the bounded change");

        try (DelegationRuntime restored = DelegationRuntime.open(options, KEYS)) {
            DelegationBridge bridge = restored.bridge();
            assertThat(bridge.coordinator().transcript().getEntriesCount())
                    .isEqualTo(entriesBeforeRestart);
            assertThat(bridge.coordinator().state().tasks().get(taskId).phase())
                    .isEqualTo(DelegationReducer.Phase.LEASED);
            assertThat(bridge.coordinator().workers()).singleElement().satisfies(worker -> {
                assertThat(worker.workerId()).isEqualTo(WORKER);
                assertThat(worker.admitted()).isTrue();
                assertThat(worker.connected()).isFalse();
            });

            // The same worker re-registers and resumes its sequence scopes.
            assertThat(bridge.registerWorker(hello()).admitted()).isTrue();
            assertThat(bridge.progress(WORKER, taskId, 1, "wired the stream")).isEqualTo(2);

            // A watcher resuming from the pre-restart cursor sees exactly the tail.
            var tail = bridge.coordinator().eventsAfter("", cursorBeforeRestart);
            assertThat(tail).hasSize(3);
            assertThat(tail.get(0).cursor()).isEqualTo(cursorBeforeRestart + 1);
            assertThat(tail.get(0).entry().getWorkerFrame().hasHello()).isTrue();
            assertThat(tail.get(0).entry().getWorkerFrame().getSeq()).isEqualTo(2);

            assertThat(bridge.coordinator().state().clean())
                    .as(bridge.coordinator().state().findings().toString()).isTrue();
        }
    }

    @Test
    void parseLeavesDelegationInMemoryByDefault() {
        ProtoMoltServe.Options options = ProtoMoltServe.Options.parse(new String[]{});
        assertThat(options.delegation()).isNull();
    }

    @Test
    void parseBuildsDurableDelegationWithDefaultsFromTheEndpointAlone() {
        ProtoMoltServe.Options options = ProtoMoltServe.Options.parse(new String[]{
                "--delegation-repo-endpoint", "repo.example.test:9443"});
        assertThat(options.delegation()).isNotNull();
        assertThat(options.delegation().repoEndpoint()).isEqualTo("repo.example.test:9443");
        assertThat(options.delegation().repoTls()).isFalse();
        assertThat(options.delegation().drive())
                .isEqualTo(ProtoMoltServe.DelegationOptions.DEFAULT_DRIVE);
        assertThat(options.delegation().objectKey())
                .isEqualTo(ProtoMoltServe.DelegationOptions.DEFAULT_OBJECT_KEY);
        assertThat(options.delegation().keyReference())
                .isEqualTo(ProtoMoltServe.DelegationOptions.DEFAULT_KEY_REFERENCE);
    }

    @Test
    void parseReadsEveryDelegationFlag() {
        ProtoMoltServe.Options options = ProtoMoltServe.Options.parse(new String[]{
                "--delegation-repo-endpoint", "repo.example.test:9443",
                "--delegation-repo-tls", "true",
                "--delegation-repo-drive", "state",
                "--delegation-transcript-object", "delegation/a/transcript.pb.enc",
                "--delegation-state-key-ref", "env:ALT_KEY"});
        assertThat(options.delegation().repoTls()).isTrue();
        assertThat(options.delegation().drive()).isEqualTo("state");
        assertThat(options.delegation().objectKey())
                .isEqualTo("delegation/a/transcript.pb.enc");
        assertThat(options.delegation().keyReference()).isEqualTo("env:ALT_KEY");
    }

    @Test
    void delegationOptionsRejectBlankCoordinates() {
        assertThatThrownBy(() -> new ProtoMoltServe.DelegationOptions(" ", false,
                "protomolt", "k", "env:X"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("endpoint");
        assertThatThrownBy(() -> new ProtoMoltServe.DelegationOptions("repo:443", false,
                "protomolt", " ", "env:X"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("object key");
    }

    @Test
    void unreachableRepositoryFailsWithinTheConfiguredDeadline() {
        documents.hangReads = true;

        long started = System.nanoTime();
        assertThatThrownBy(() -> DelegationRuntime.open(options(), KEYS,
                Duration.ofMillis(50), DelegationRuntime::channel))
                .isInstanceOf(StatusRuntimeException.class)
                .extracting(error -> ((StatusRuntimeException) error).getStatus().getCode())
                .isEqualTo(Status.Code.DEADLINE_EXCEEDED);
        assertThat(Duration.ofNanos(System.nanoTime() - started))
                .isLessThan(Duration.ofSeconds(5));
    }

    @Test
    void startupFailureClosesTheRepositoryChannel() throws InterruptedException {
        AtomicReference<io.grpc.ManagedChannel> opened = new AtomicReference<>();

        assertThatThrownBy(() -> DelegationRuntime.open(
                new ProtoMoltServe.DelegationOptions(endpoint, false,
                        ProtoMoltServe.DelegationOptions.DEFAULT_DRIVE,
                        ProtoMoltServe.DelegationOptions.DEFAULT_OBJECT_KEY,
                        "not-a-key-reference"),
                KEYS, Duration.ofSeconds(1), ignored -> {
                    io.grpc.ManagedChannel channel =
                            io.grpc.inprocess.InProcessChannelBuilder
                                    .forName(endpoint.substring(
                                            DelegationRuntime.IN_PROCESS_PREFIX.length()))
                                    .build();
                    opened.set(channel);
                    return channel;
                }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("configuration is invalid");

        assertThat(opened.get()).isNotNull();
        assertThat(opened.get().isShutdown()).isTrue();
        assertThat(opened.get().awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void mcpIdempotentOfferSurvivesLostAckAfterCommitWithoutDuplicatingTask() {
        ProtoMoltServe.DelegationOptions options = options();
        try (DelegationRuntime runtime = DelegationRuntime.open(options, KEYS)) {
            McpServer.Session session = openMcpSession(runtime.bridge());
            assertThat(callTool(session, 2, "delegation-worker-register", workerRegisterArgs())
                    .path("result").path("isError").asBoolean()).isFalse();

            // Inject a lost acknowledgement right after the transcript commit lands in storage.
            documents.dropNextSaveAckForDoc(options.objectKey());
            ObjectNode offerArgs = offerArgs("deliver atomic idempotent task", "offer-lost-ack-1");
            // The call itself reloads the authoritative transcript, finds its committed offer
            // under its key, and answers with it instead of failing or offering again.
            ObjectNode first = callTool(session, 3, "delegation-offer", offerArgs);
            assertThat(first.path("result").path("isError").asBoolean()).as(first.toString())
                    .isFalse();
            String taskId = first.path("result").path("structuredContent").path("taskId").asText();
            assertThat(taskId).isNotBlank();
            assertThat(runtime.bridge().coordinator().isPublicationFenced()).isFalse();

            // Retrying the exact keyed offer replays the same committed task.
            ObjectNode retry = callTool(session, 4, "delegation-offer", offerArgs);
            assertThat(retry.has("result")).as(retry.toString()).isTrue();
            assertThat(retry.path("result").path("isError").asBoolean()).isFalse();
            assertThat(retry.path("result").path("structuredContent").path("taskId").asText())
                    .isEqualTo(taskId);
            assertThat(runtime.bridge().coordinator().state().tasks()).hasSize(1);
            assertThat(runtime.bridge().coordinator().state().tasks()).containsKey(taskId);

            // Conflicting payload under the same key fails closed without adding a second task.
            ObjectNode conflict = callTool(session, 5, "delegation-offer",
                    offerArgs("different objective", "offer-lost-ack-1"));
            assertThat(conflict.path("result").path("isError").asBoolean()).isTrue();
            assertThat(conflict.path("result").path("structuredContent").path("error").asText())
                    .isEqualTo("idempotency-conflict");
            assertThat(runtime.bridge().coordinator().state().tasks()).hasSize(1);
        }
    }

    @Test
    void eachPosterReplaysOnlyItsOwnMessageOnTheSameTaskAfterRestart() {
        var options = options();
        var alice = Caller.scoped("poster-a", Set.of(Scopes.WORKER_COORDINATE));
        var bob = Caller.scoped("poster-b", Set.of(Scopes.WORKER_COORDINATE));
        String task = UUID.randomUUID().toString();
        var args = MAPPER.createObjectNode().put("taskId", task)
                .put("sender", "coordinator").put("recipient", WORKER)
                .put("kind", "TASK_MESSAGE_KIND_GUIDANCE").put("text", "build")
                .put("idempotencyKey", "note");
        String first;
        String second;
        int entries;
        try (var runtime = DelegationRuntime.open(options, KEYS);
             var a = openMcpSession(runtime.bridge(), alice);
             var b = openMcpSession(runtime.bridge(), bob)) {
            runtime.bridge().registerWorker(hello());
            runtime.bridge().offer(WORKER, task, spec(), Duration.ofMinutes(5), null);
            first = messageId(a, 2, args);
            documents.dropNextSaveAckForDoc(options.objectKey());
            second = messageId(b, 2, args);
            assertThat(second).isNotEqualTo(first);
            entries = runtime.bridge().coordinator().transcript().getEntriesCount();
        }
        try (var restarted = DelegationRuntime.open(options, KEYS);
             var a = openMcpSession(restarted.bridge(), alice);
             var b = openMcpSession(restarted.bridge(), bob)) {
            assertThat(messageId(b, 2, args)).isEqualTo(second);
            assertThat(messageId(a, 2, args)).isEqualTo(first);
            var changed = callTool(a, 3, "delegation-message", args.deepCopy().put("text", "other"));
            assertThat(changed.at("/result/structuredContent/error").asText())
                    .isEqualTo("idempotency-conflict");
            assertThat(restarted.bridge().coordinator().transcript().getEntriesCount()).isEqualTo(entries);
        }
    }

    private static String messageId(McpServer.Session session, int id, ObjectNode args) {
        var result = callTool(session, id, "delegation-message", args);
        String messageId = result.at("/result/structuredContent/message/messageId").asText();
        assertThat(messageId).as(result.toString()).isNotBlank();
        return messageId;
    }

    @Test
    void mcpIdempotentOfferSurvivesCleanRestartOfRepositoryBackedRuntime() {
        ProtoMoltServe.DelegationOptions options = options();
        ObjectNode offerArgs = offerArgs("survive clean serve restart", "offer-restart-1");
        String taskId;
        int entriesAfterFirst;
        try (DelegationRuntime runtime = DelegationRuntime.open(options, KEYS)) {
            McpServer.Session session = openMcpSession(runtime.bridge());
            assertThat(callTool(session, 2, "delegation-worker-register", workerRegisterArgs())
                    .path("result").path("isError").asBoolean()).isFalse();
            ObjectNode first = callTool(session, 3, "delegation-offer", offerArgs);
            assertThat(first.path("result").path("isError").asBoolean()).isFalse();
            taskId = first.path("result").path("structuredContent").path("taskId").asText();
            entriesAfterFirst = runtime.bridge().coordinator().transcript().getEntriesCount();
            assertThat(runtime.bridge().coordinator().state().tasks()).hasSize(1);
        }

        // A clean restart over the same repository service replays the keyed offer from the
        // transcript entry that committed it.
        try (DelegationRuntime restarted = DelegationRuntime.open(options, KEYS)) {
            McpServer.Session session = openMcpSession(restarted.bridge());
            ObjectNode replay = callTool(session, 2, "delegation-offer", offerArgs);
            assertThat(replay.path("result").path("isError").asBoolean()).isFalse();
            assertThat(replay.path("result").path("structuredContent").path("taskId").asText())
                    .isEqualTo(taskId);
            assertThat(restarted.bridge().coordinator().state().tasks()).hasSize(1);
            assertThat(restarted.bridge().coordinator().transcript().getEntriesCount())
                    .isEqualTo(entriesAfterFirst);
        }
    }

    @Test
    void concurrentWritersRacingOnSameIdempotencyKeyCreateSingleTask() throws Exception {
        ProtoMoltServe.DelegationOptions options = options();
        try (DelegationRuntime bootstrap = DelegationRuntime.open(options, KEYS)) {
            assertThat(bootstrap.bridge().registerWorker(hello()).admitted()).isTrue();
        }

        try (DelegationRuntime writerA = DelegationRuntime.open(options, KEYS);
             DelegationRuntime writerB = DelegationRuntime.open(options, KEYS);
             ExecutorService pool = Executors.newFixedThreadPool(2)) {
            // Writer A registers at rev 2; Writer B reloads and registers at rev 4. Both hold
            // connected sessions while racing on the same idempotency key over shared CAS storage.
            assertThat(writerA.bridge().registerWorker(hello()).admitted()).isTrue();
            writerB.bridge().coordinator().reloadFromTranscript();
            assertThat(writerB.bridge().registerWorker(hello()).admitted()).isTrue();

            McpServer.Session sessionA = openMcpSession(writerA.bridge());
            McpServer.Session sessionB = openMcpSession(writerB.bridge());
            ObjectNode offerArgs = offerArgs("race on same key", "offer-race-1");
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch go = new CountDownLatch(1);

            Future<ObjectNode> futA = pool.submit(() -> {
                ready.countDown();
                go.await(5, TimeUnit.SECONDS);
                return callTool(sessionA, 10, "delegation-offer", offerArgs);
            });
            Future<ObjectNode> futB = pool.submit(() -> {
                ready.countDown();
                go.await(5, TimeUnit.SECONDS);
                return callTool(sessionB, 11, "delegation-offer", offerArgs);
            });
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            ObjectNode respA = futA.get(10, TimeUnit.SECONDS);
            ObjectNode respB = futB.get(10, TimeUnit.SECONDS);
            assertThat(respA.path("result").path("isError").asBoolean()).isFalse();
            assertThat(respB.path("result").path("isError").asBoolean()).isFalse();
            String taskIdA = respA.path("result").path("structuredContent").path("taskId").asText();
            String taskIdB = respB.path("result").path("structuredContent").path("taskId").asText();
            assertThat(taskIdA).isNotBlank().isEqualTo(taskIdB);
        }

        try (DelegationRuntime verify = DelegationRuntime.open(options, KEYS)) {
            assertThat(verify.bridge().coordinator().state().tasks()).hasSize(1);
        }
    }

    private static McpServer.Session openMcpSession(DelegationBridge bridge) {
        return openMcpSession(bridge, Caller.operator());
    }

    private static McpServer.Session openMcpSession(DelegationBridge bridge, Caller caller) {
        ActionCatalog catalog = DelegationActions.register(
                ActionCatalog.defaults(ActionContext.create()), bridge);
        McpServer server = new McpServer(catalog,
                CompositeResources.of(new DelegationResources(bridge)),
                "protomolt-serve-test", "0.0-test");
        McpServer.Session session = server.openSession(caller);
        ObjectNode init = MAPPER.createObjectNode();
        init.put("jsonrpc", "2.0");
        init.put("id", 1);
        init.put("method", "initialize");
        init.putObject("params").put("protocolVersion", McpServer.PROTOCOL_VERSION);
        session.handle(init);
        ObjectNode initialized = MAPPER.createObjectNode();
        initialized.put("jsonrpc", "2.0");
        initialized.put("method", "notifications/initialized");
        session.handle(initialized);
        return session;
    }

    private static ObjectNode callTool(McpServer.Session session, int id,
                                       String toolName, ObjectNode arguments) {
        ObjectNode req = MAPPER.createObjectNode();
        req.put("jsonrpc", "2.0");
        req.put("id", id);
        req.put("method", "tools/call");
        ObjectNode params = req.putObject("params");
        params.put("name", toolName);
        params.set("arguments", arguments);
        return session.handle(req).orElseThrow();
    }

    private static ObjectNode workerRegisterArgs() {
        ObjectNode args = MAPPER.createObjectNode();
        args.put("workerId", WORKER);
        args.put("provider", "kimi");
        return args;
    }

    private static ObjectNode offerArgs(String objective, String idempotencyKey) {
        ObjectNode args = MAPPER.createObjectNode();
        args.put("workerId", WORKER);
        args.put("leaseSeconds", 60);
        args.put("idempotencyKey", idempotencyKey);
        ObjectNode spec = args.putObject("spec");
        spec.put("objective", objective);
        spec.putArray("allowedScope").add("apps/serve/**");
        ObjectNode check = spec.putArray("requiredChecks").addObject();
        check.put("name", "unit-tests");
        check.put("description", "serve tests pass");
        return args;
    }

    private ProtoMoltServe.DelegationOptions options() {
        return new ProtoMoltServe.DelegationOptions(endpoint, false,
                ProtoMoltServe.DelegationOptions.DEFAULT_DRIVE,
                ProtoMoltServe.DelegationOptions.DEFAULT_OBJECT_KEY,
                ProtoMoltServe.DelegationOptions.DEFAULT_KEY_REFERENCE);
    }

    private static WorkerHello hello() {
        return WorkerHello.newBuilder()
                .setWorkerId(WORKER)
                .setProtocolVersion(1)
                .setProvider("kimi")
                .addCapabilities(WorkerCapability.newBuilder().setName("java-build"))
                .build();
    }

    private static TaskSpec spec() {
        return TaskSpec.newBuilder()
                .setObjective("prove the bounded change")
                .addRequiredChecks(AcceptanceCheck.newBuilder()
                        .setName("unit-tests")
                        .setDescription("the module tests pass"))
                .build();
    }

    private static final class FakeDocumentService
            extends DocumentServiceGrpc.DocumentServiceImplBase {
        private final Map<String, ai.protomolt.proto.repo.v1.Document> stored =
                new ConcurrentHashMap<>();
        private final Map<String, Long> revisions = new ConcurrentHashMap<>();
        private volatile SaveDocumentRequest lastSave;
        private volatile boolean hangReads;
        private final AtomicReference<String> dropNextSaveAckDoc = new AtomicReference<>();

        private static final Timestamp COMMITTED_AT =
                Timestamp.newBuilder().setSeconds(1786449600L).build();
        private static final SaveOwner OWNER = SaveOwner.newBuilder()
                .setIntake(IntakeOrigin.newBuilder().setDatasourceId("serve-test")).build();
        private static final RevisionValidation VALIDATION = RevisionValidation.newBuilder()
                .setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                .setCandidateSha256("0".repeat(64))
                .setValidatorProfile("serve-test")
                .setProcessAuthority(ProcessAuthorityEvidence.newBuilder().setPrincipal("serve-test"))
                .build();

        void dropNextSaveAckForDoc(String docId) {
            dropNextSaveAckDoc.set(docId);
        }

        private static String key(ai.protomolt.proto.repo.v1.NodeAddress address) {
            return address.getAccountId() + "/" + address.getDocId();
        }

        @Override
        public synchronized void getDocument(GetDocumentRequest request,
                                             StreamObserver<GetDocumentResponse> observer) {
            if (hangReads) {
                return;
            }
            String k = key(request.getAddress());
            ai.protomolt.proto.repo.v1.Document doc = stored.get(k);
            if (doc == null) {
                observer.onError(Status.NOT_FOUND.asRuntimeException());
                return;
            }
            observer.onNext(GetDocumentResponse.newBuilder().setDocument(doc)
                    .setManifest(manifest(request.getAddress(), revisions.get(k)))
                    .setValidation(VALIDATION).build());
            observer.onCompleted();
        }

        @Override
        public synchronized void saveDocument(SaveDocumentRequest request,
                                              StreamObserver<SaveDocumentResponse> observer) {
            lastSave = request;
            String k = key(request.getTarget().getAddress());
            long current = revisions.getOrDefault(k, 0L);
            long expected = request.getExpected().hasNone() ? 0 : request.getExpected().getRevision();
            if (current != expected) {
                var detail = RevisionConflict.newBuilder().setAddress(request.getTarget().getAddress())
                        .setExpected(request.getExpected()).setCurrentRevision(current).build();
                observer.onError(StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                        .setCode(Status.Code.ABORTED.value()).setMessage("conditional write conflict")
                        .addDetails(Any.pack(detail)).build()));
                return;
            }
            stored.put(k, request.getDocument());
            long next = current + 1;
            revisions.put(k, next);
            String dropDoc = dropNextSaveAckDoc.get();
            if (dropDoc != null && dropDoc.equals(request.getTarget().getAddress().getDocId())
                    && dropNextSaveAckDoc.compareAndSet(dropDoc, null)) {
                observer.onError(Status.UNAVAILABLE
                        .withDescription("simulated lost acknowledgement after commit")
                        .asRuntimeException());
                return;
            }
            observer.onNext(SaveDocumentResponse.newBuilder().setOperationId(request.getOperationId())
                    .setAccession(Accession.newBuilder().setAddress(request.getTarget().getAddress())
                            .setRevision(next).setPreviousRevision(expected)
                            .setCommittedAt(COMMITTED_AT)
                            .setManifest(manifest(request.getTarget().getAddress(), next))
                            .setValidation(VALIDATION)
                            .setOwner(OWNER))
                    .build());
            observer.onCompleted();
        }

        private static DocumentManifest manifest(
                ai.protomolt.proto.repo.v1.NodeAddress address, long revision) {
            return DocumentManifest.newBuilder().setAddress(address).setRevision(revision)
                    .setCommittedAt(COMMITTED_AT)
                    .addParts(PartManifestEntry.newBuilder()
                            .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                            .setState(PartState.PART_STATE_PRESENT).setWrittenInRevision(revision)
                            .setOwner(OWNER).setWrittenAt(COMMITTED_AT))
                    .build();
        }
    }
}
