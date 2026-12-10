package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.CancelWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskResponse;
import ai.protomolt.proto.delegation.v1.HealthCheckResponse;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.WorkerWorkspaceExecutionServiceGrpc;
import ai.protomolt.proto.delegation.v1.WorkspacePathPolicy;
import ai.protomolt.proto.delegation.v1.WorkspaceResourceLimits;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskResult;
import ai.protomolt.proto.grpc.workflow.v1.ArtifactReference;
import ai.protomolt.proto.serve.ProtoMoltServe;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.grpc.Context;
import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Key;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration test for real Netty mTLS gRPC sidecar execution, peer workload-identity refusal,
 * workspace path confinement, ProfileTlsConfig JSON loading, and reconnect/session continuity.
 */
class WorkerSidecarMtlsIT {

    @Test
    void realNettyMtlsSidecarExecutesStreamsAndEnforcesWorkloadIdentity(@TempDir Path dir)
            throws Exception {
        Path workspace = Files.createDirectories(dir.resolve("workspace"));
        Pki pki = issueTestPki(dir.resolve("pki"));

        SidecarWorkloadIdentity.PeerIdentity serverId =
                SidecarWorkloadIdentity.fromPemFile(pki.serverCert());
        SidecarWorkloadIdentity.PeerIdentity clientId =
                SidecarWorkloadIdentity.fromPemFile(pki.clientCert());
        SidecarWorkloadIdentity.Policy allowClient = new SidecarWorkloadIdentity.Policy(
                Set.of(clientId.subjectDn()), Set.of(clientId.sha256Fingerprint()));
        SidecarWorkloadIdentity.Policy allowServer = new SidecarWorkloadIdentity.Policy(
                Set.of(serverId.subjectDn()), Set.of(serverId.sha256Fingerprint()));

        SidecarWorkloadIdentity.TlsMaterial serverTls = new SidecarWorkloadIdentity.TlsMaterial(
                pki.serverCert(), pki.serverKey(), pki.caCert());
        SidecarWorkloadIdentity.TlsMaterial clientTls = new SidecarWorkloadIdentity.TlsMaterial(
                pki.clientCert(), pki.clientKey(), pki.caCert());
        SidecarWorkloadIdentity.TlsMaterial rogueTls = new SidecarWorkloadIdentity.TlsMaterial(
                pki.rogueCert(), pki.rogueKey(), pki.caCert());

        AtomicReference<ExecuteWorkspaceTaskRequest> lastRequest = new AtomicReference<>();
        List<WorkspaceTaskProgress> observedProgress = new ArrayList<>();
        List<WorkspaceTaskCheckpoint> observedCheckpoints = new ArrayList<>();

        try (WorkerSidecarServer server = WorkerSidecarServer.startLoopback(
                0, "local-worker-1", workspace, serverTls, allowClient,
                (req, emitter, cancelled) -> {
                    lastRequest.set(req);
                    if (req.getPrompt().equals("measure result")) {
                        return WorkspaceTaskResult.newBuilder()
                                .setResponseText("é")
                                .addArtifacts(ArtifactReference.newBuilder()
                                        .setSha256("a".repeat(64))
                                        .setMediaType("text/plain")
                                        .setSizeBytes(1))
                                .build();
                    }
                    emitter.progress(1, "inspecting workspace");
                    emitter.checkpoint(WorkspaceTaskCheckpoint.newBuilder()
                            .setCheckpointSeq(1)
                            .setResumeToken("sidecar-cp-" + req.getAttempt())
                            .setNote("saved state")
                            .build());
                    String nextSession = req.getSessionId().isEmpty()
                            ? "sidecar-session-1" : req.getSessionId();
                    return WorkspaceTaskResult.newBuilder()
                            .setResponseText("{\"commands\":[]}")
                            .setSessionId(nextSession)
                            .setModelUsed("gpt-5.2-codex")
                            .setPromptTokens(120)
                            .setOutputTokens(45)
                            .build();
                })) {

            // 1. Authorized mTLS client executes turn through SidecarAgentProvider.
            String persistedSessionId;
            try (WorkerSidecarClient client = WorkerSidecarClient.connect(
                         server.endpoint(), clientTls, allowServer, Duration.ofSeconds(15));
                 SidecarAgentProvider provider = new SidecarAgentProvider(
                         client, workspace, "", Duration.ofSeconds(15),
                         List.of("src"), List.of("src/private"), true,
                         observedProgress::add, observedCheckpoints::add)) {
                HealthCheckResponse health = client.healthCheck();
                assertThat(health.getHealthy()).isTrue();
                assertThat(health.getWorkerIdentity()).isEqualTo("local-worker-1");

                provider.selectProfile(ModelProfile.newBuilder()
                        .setProfileId("codex-fast").setProvider("codex")
                        .setModelId("gpt-5.2-codex").build());
                String reply = provider.prompt("run bounded check");
                assertThat(reply).isEqualTo("{\"commands\":[]}");
                assertThat(provider.sessionId()).isEqualTo("sidecar-session-1");
                assertThat(provider.modelUsed()).contains("gpt-5.2-codex");
                assertThat(provider.usage()).isPresent();
                assertThat(provider.usage().get().promptTokens()).isEqualTo(120);
                assertThat(provider.usage().get().outputTokens()).isEqualTo(45);
                assertThat(observedProgress).hasSize(1);
                assertThat(observedCheckpoints).hasSize(1);
                assertThat(observedCheckpoints.getFirst().getResumeToken())
                        .isEqualTo("sidecar-cp-1");
                persistedSessionId = provider.sessionId();
                verifyResultBounds(client, workspace);
                verifyTurnBounds(provider, lastRequest);

                // Path traversal inside allowed_paths is refused with PERMISSION_DENIED.
                ExecuteWorkspaceTaskRequest escapeReq = ExecuteWorkspaceTaskRequest.newBuilder()
                        .setTaskId(UUID.randomUUID().toString())
                        .setAttempt(1)
                        .setPrompt("escape")
                        .setPathPolicy(WorkspacePathPolicy.newBuilder()
                                .setWorkspaceRoot(workspace.toString())
                                .addAllowedPaths("../outside"))
                        .setLimits(WorkspaceResourceLimits.newBuilder()
                                .setTimeout(com.google.protobuf.Duration.newBuilder().setSeconds(10))
                                .setMaxOutputBytes(1024))
                        .build();
                assertThatThrownBy(() -> client.executeTask(escapeReq, e -> { }))
                        .isInstanceOf(AgentHostException.class)
                        .hasMessageContaining("PERMISSION_DENIED");

                // Cancel on non-running attempt returns cancelled=false cleanly.
                var cancelResp = client.cancelTask(CancelWorkspaceTaskRequest.newBuilder()
                        .setTaskId(UUID.randomUUID().toString())
                        .setAttempt(1)
                        .setReason("noop cancel")
                        .build());
                assertThat(cancelResp.getCancelled()).isFalse();
            }

            // 2. Reconnect with persisted cursor/session continuity via ProfileTlsConfig JSON.
            Path profileTlsJson = dir.resolve("profile-tls.json");
            Files.writeString(profileTlsJson, """
                    {
                      "root_directory": "%s",
                      "trust_bundles": [{"ref": "sidecar-ca", "bundle_path": "ca.pem"}],
                      "client_certificates": [{
                        "ref": "sidecar-client",
                        "certificate_chain_path": "client.pem",
                        "private_key_path": "client.key"
                      }]
                    }
                    """.formatted(pki.dir().toString()), StandardCharsets.UTF_8);
            SidecarWorkloadIdentity.TlsMaterial fromProfileJson =
                    SidecarWorkloadIdentity.TlsMaterial.fromProfileTlsConfigJson(
                            profileTlsJson, "sidecar-ca", "sidecar-client");
            try (WorkerSidecarClient reconnected = WorkerSidecarClient.connect(
                         server.endpoint(), fromProfileJson, allowServer, Duration.ofSeconds(15));
                 SidecarAgentProvider resumed = new SidecarAgentProvider(
                         reconnected, workspace, persistedSessionId, Duration.ofSeconds(15))) {
                assertThat(resumed.prompt("second turn after reconnect"))
                        .isEqualTo("{\"commands\":[]}");
                assertThat(resumed.sessionId()).isEqualTo(persistedSessionId);
            }

            // 3. Unauthorized client cert (same CA, wrong identity) is refused by server.
            try (WorkerSidecarClient rogueClient = WorkerSidecarClient.connect(
                    server.endpoint(), rogueTls, allowServer, Duration.ofSeconds(10))) {
                assertThatThrownBy(rogueClient::healthCheck)
                        .isInstanceOf(AgentHostException.class)
                        .hasMessageContaining("PERMISSION_DENIED");
            }

            // 4. Client with mismatched server identity policy refuses connection during handshake.
            SidecarWorkloadIdentity.Policy wrongServerPolicy =
                    SidecarWorkloadIdentity.Policy.fingerprints("0".repeat(64));
            try (WorkerSidecarClient wrongPeerClient = WorkerSidecarClient.connect(
                    server.endpoint(), clientTls, wrongServerPolicy, Duration.ofSeconds(10))) {
                assertThatThrownBy(wrongPeerClient::healthCheck)
                        .isInstanceOf(AgentHostException.class);
            }
        }

        // 5. Non-loopback remote endpoint is refused by endpoint policy; registry includes sidecar.
        assertThatThrownBy(() -> SidecarWorkloadIdentity.Endpoint.parse(
                URI.create("https://10.0.0.5:8443")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("loopback");
        assertThat(WorkerProviderRegistry.defaults().names()).contains("sidecar");
    }

    @Test
    void agentHostCarriesDelegatedContextResumeProgressAndLiveCancellationEndToEnd(@TempDir Path dir)
            throws Exception {
        Path workspace = Files.createDirectories(dir.resolve("workspace"));
        Files.createDirectories(workspace.resolve("src/main"));
        Pki pki = issueTestPki(dir.resolve("pki"));
        SidecarWorkloadIdentity.PeerIdentity serverId =
                SidecarWorkloadIdentity.fromPemFile(pki.serverCert());
        SidecarWorkloadIdentity.PeerIdentity clientId =
                SidecarWorkloadIdentity.fromPemFile(pki.clientCert());
        SidecarWorkloadIdentity.Policy allowClient = new SidecarWorkloadIdentity.Policy(
                Set.of(clientId.subjectDn()), Set.of(clientId.sha256Fingerprint()));
        SidecarWorkloadIdentity.Policy allowServer = new SidecarWorkloadIdentity.Policy(
                Set.of(serverId.subjectDn()), Set.of(serverId.sha256Fingerprint()));
        SidecarWorkloadIdentity.TlsMaterial serverTls = new SidecarWorkloadIdentity.TlsMaterial(
                pki.serverCert(), pki.serverKey(), pki.caCert());
        SidecarWorkloadIdentity.TlsMaterial clientTls = new SidecarWorkloadIdentity.TlsMaterial(
                pki.clientCert(), pki.clientKey(), pki.caCert());

        ObjectMapper mapper = new ObjectMapper();
        String resumedTaskId = UUID.randomUUID().toString();
        String cancelledTaskId = UUID.randomUUID().toString();
        AtomicReference<ExecuteWorkspaceTaskRequest> capturedResumeReq = new AtomicReference<>();
        AtomicReference<Long> attempt2Cursor = new AtomicReference<>(0L);
        CountDownLatch cancelTaskStarted = new CountDownLatch(1);
        AtomicBoolean cancelTaskSawCancelled = new AtomicBoolean(false);
        AtomicReference<ExecuteWorkspaceTaskRequest> malformedReplyRequest = new AtomicReference<>();
        List<WorkspaceTaskProgress> hostProgress = new CopyOnWriteArrayList<>();
        List<WorkspaceTaskCheckpoint> hostCheckpoints = new CopyOnWriteArrayList<>();

        try (ProtoMoltServe serve = ProtoMoltServe.start(
                     new ProtoMoltServe.Options("127.0.0.1", 0, 0, null, 0));
             WorkerSidecarServer server = WorkerSidecarServer.startLoopback(
                     0, "sidecar-worker-1", workspace, serverTls, allowClient,
                     (req, emitter, cancelled) -> {
                         if (req.getTaskId().equals(cancelledTaskId)) {
                             cancelTaskStarted.countDown();
                             try {
                                 new CountDownLatch(1).await(10, TimeUnit.SECONDS);
                             } catch (InterruptedException e) {
                                 cancelTaskSawCancelled.set(cancelled.get());
                                 Thread.currentThread().interrupt();
                                 throw e;
                             }
                             cancelTaskSawCancelled.set(cancelled.get());
                             throw new IllegalStateException("expected cancellation");
                         }
                         if (malformedReplyRequest.compareAndSet(null, req)) {
                             return WorkspaceTaskResult.newBuilder().setResponseText("invalid reply").build();
                         }
                         capturedResumeReq.set(req);
                         emitter.progress(1, "resuming attempt " + req.getAttempt());
                         emitter.checkpoint(WorkspaceTaskCheckpoint.newBuilder()
                                 .setCheckpointSeq(1)
                                 .setResumeToken("sidecar-attempt2-cp")
                                 .setNote("resumed ok")
                                 .build());
                         return WorkspaceTaskResult.newBuilder()
                                 .setResponseText("{\"handledEventCursors\":["
                                         + attempt2Cursor.get()
                                         + "],\"commands\":[{\"tool\":\"delegation-accept\","
                                         + "\"arguments\":{\"workerId\":\"sidecar-w1\","
                                         + "\"taskId\":\"" + resumedTaskId
                                         + "\",\"attempt\":2}}]}")
                                 .setSessionId("sidecar-host-session")
                                 .setModelUsed("gpt-5.2-codex")
                                 .build();
                     });
             WorkerSidecarClient sidecarClient = WorkerSidecarClient.connect(
                     server.endpoint(), clientTls, allowServer, Duration.ofSeconds(15));
             SidecarAgentProvider provider = new SidecarAgentProvider(
                     sidecarClient, workspace, "", Duration.ofSeconds(15));
             McpHttpClient mcp = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null);
             McpHttpClient coord = new McpHttpClient(
                     URI.create("http://127.0.0.1:" + serve.httpPort() + "/mcp"), () -> null)) {
            AgentHostStateStore states = new AgentHostStateStore(dir.resolve("host-state.json"));
            AgentHostState initialState = states.loadOrCreate(
                    "sidecar-w1", AgentRole.WORKER, "sidecar", workspace);
            AgentHost host = new AgentHost(
                    new AgentHost.Config(AgentRole.WORKER, "sidecar-w1", "gpt-5.2-codex",
                            workspace, Duration.ofMillis(200), 16),
                    mcp, provider, states, initialState)
                    .withTurnListeners(hostProgress::add, hostCheckpoints::add);
            try (host; ExecutorService bg = Executors.newSingleThreadExecutor()) {
                host.connect();

                // Seed attempt 1 -> accept -> checkpoint -> cancel, then offer attempt 2 with resumeFrom.
                ObjectNode spec = mapper.createObjectNode().put("objective", "resume bounded work");
                spec.putArray("allowedScope").add("src/main");
                spec.putArray("requiredChecks").addObject()
                        .put("name", "tests").put("description", "pass");
                coord.callTool("delegation-offer", mapper.createObjectNode()
                        .put("workerId", "sidecar-w1").put("taskId", resumedTaskId)
                        .put("leaseSeconds", 60).set("spec", spec));
                coord.callTool("delegation-accept", mapper.createObjectNode()
                        .put("workerId", "sidecar-w1").put("taskId", resumedTaskId)
                        .put("attempt", 1));
                coord.callTool("delegation-checkpoint", mapper.createObjectNode()
                        .put("workerId", "sidecar-w1").put("taskId", resumedTaskId)
                        .put("attempt", 1).put("resumeToken", "cp-attempt-1")
                        .put("note", "prior checkpoint"));
                coord.callTool("delegation-cancel", mapper.createObjectNode()
                        .put("taskId", resumedTaskId).put("reason", "re-offering attempt 2"));
                // Advance host past attempt 1 events so the next poll delivers attempt 2 cleanly.
                ObjectNode watched = coord.callTool("delegation-watch", mapper.createObjectNode()
                        .put("afterCursor", 0).put("timeoutMs", 0).put("maxEvents", 50));
                long cursorBeforeAttempt2 = watched.path("cursor").asLong();
                attempt2Cursor.set(cursorBeforeAttempt2 + 1);
                states.save(initialState.withCursor(cursorBeforeAttempt2));

                ObjectNode offer2 = mapper.createObjectNode()
                        .put("workerId", "sidecar-w1").put("taskId", resumedTaskId)
                        .put("leaseSeconds", 60);
                offer2.set("spec", spec);
                offer2.putObject("resumeFrom").put("attempt", 1)
                        .put("checkpointSeq", 1).put("resumeToken", "cp-attempt-1");
                coord.callTool("delegation-offer", offer2);

                // Reopen host at cursorBeforeAttempt2 and poll attempt 2 through the real sidecar.
                try (AgentHost host2 = new AgentHost(
                        new AgentHost.Config(AgentRole.WORKER, "sidecar-w1", "gpt-5.2-codex",
                                workspace, Duration.ofMillis(200), 16),
                        mcp, provider, states,
                        states.loadOrCreate("sidecar-w1", AgentRole.WORKER, "sidecar", workspace))
                        .withTurnListeners(hostProgress::add, hostCheckpoints::add)) {
                    assertThat(host2.pollOnce()).isTrue();
                    ExecuteWorkspaceTaskRequest sent = capturedResumeReq.get();
                    assertThat(sent).isNotNull();
                    ExecuteWorkspaceTaskRequest initial = malformedReplyRequest.get();
                    assertThat(sent.getPrompt()).isNotEqualTo(initial.getPrompt());
                    assertThat(sent.getTaskId()).isEqualTo(initial.getTaskId());
                    assertThat(sent.getAttempt()).isEqualTo(initial.getAttempt());
                    assertThat(sent.getPathPolicy()).isEqualTo(initial.getPathPolicy());
                    assertThat(sent.getResumeFrom()).isEqualTo(initial.getResumeFrom());
                    assertThat(sent.getTaskId()).isEqualTo(resumedTaskId);
                    assertThat(sent.getAttempt()).isEqualTo(2);
                    assertThat(sent.getPathPolicy().getWorkspaceRoot())
                            .isEqualTo(workspace.toAbsolutePath().normalize().toString());
                    assertThat(sent.getPathPolicy().getAllowedPathsList())
                            .containsExactly("src/main");
                    assertThat(sent.hasResumeFrom()).isTrue();
                    assertThat(sent.getResumeFrom().getAttempt()).isEqualTo(1);
                    assertThat(sent.getResumeFrom().getResumeToken()).isEqualTo("cp-attempt-1");
                    assertThat(hostProgress).extracting(WorkspaceTaskProgress::getMessage)
                            .containsExactly("resuming attempt 2");
                    assertThat(hostCheckpoints).extracting(WorkspaceTaskCheckpoint::getResumeToken)
                            .containsExactly("sidecar-attempt2-cp");

                    // Now offer a blocking task and cancel it live by its real delegated taskId.
                    coord.callTool("delegation-offer", mapper.createObjectNode()
                            .put("workerId", "sidecar-w1").put("taskId", cancelledTaskId)
                            .put("leaseSeconds", 60).set("spec", spec));
                    Future<?> pollFuture = bg.submit(host2::pollOnce);
                    assertThat(cancelTaskStarted.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(host2.cancelActiveTurn(cancelledTaskId, 1, "live stop")).isTrue();
                    assertThatThrownBy(() -> pollFuture.get(5, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(AgentHostException.class);
                    assertThat(cancelTaskSawCancelled.get()).isTrue();
                }
            }
        }
    }

    @Test
    void serverEnforcesHardWallClockTimeoutClientDisconnectAndNormalCompletion(@TempDir Path dir)
            throws Exception {
        Path workspace = Files.createDirectories(dir.resolve("workspace-timeout"));
        Pki pki = issueTestPki(dir.resolve("pki-timeout"));
        SidecarWorkloadIdentity.PeerIdentity serverId =
                SidecarWorkloadIdentity.fromPemFile(pki.serverCert());
        SidecarWorkloadIdentity.PeerIdentity clientId =
                SidecarWorkloadIdentity.fromPemFile(pki.clientCert());
        SidecarWorkloadIdentity.Policy allowClient = new SidecarWorkloadIdentity.Policy(
                Set.of(clientId.subjectDn()), Set.of(clientId.sha256Fingerprint()));
        SidecarWorkloadIdentity.Policy allowServer = new SidecarWorkloadIdentity.Policy(
                Set.of(serverId.subjectDn()), Set.of(serverId.sha256Fingerprint()));
        SidecarWorkloadIdentity.TlsMaterial serverTls = new SidecarWorkloadIdentity.TlsMaterial(
                pki.serverCert(), pki.serverKey(), pki.caCert());
        SidecarWorkloadIdentity.TlsMaterial clientTls = new SidecarWorkloadIdentity.TlsMaterial(
                pki.clientCert(), pki.clientKey(), pki.caCert());

        List<String> cleanedTaskIds = new CopyOnWriteArrayList<>();
        CountDownLatch resistantStarted = new CountDownLatch(1);
        CountDownLatch releaseResistant = new CountDownLatch(1);
        CountDownLatch timeoutInterrupted = new CountDownLatch(1);
        CountDownLatch disconnectStarted = new CountDownLatch(1);
        CountDownLatch disconnectInterrupted = new CountDownLatch(1);
        AtomicBoolean timeoutSawCancelled = new AtomicBoolean(false);
        AtomicBoolean disconnectSawCancelled = new AtomicBoolean(false);

        try (WorkerSidecarServer server = WorkerSidecarServer.startLoopback(
                0, "timeout-worker", workspace, serverTls, allowClient,
                (req, emitter, cancelled) -> {
                    if (req.getPrompt().equals("resistant")) {
                        resistantStarted.countDown();
                        while (releaseResistant.getCount() != 0) {
                            try {
                                if (!releaseResistant.await(10, TimeUnit.SECONDS)) {
                                    throw new IllegalStateException("test did not release the worker");
                                }
                            } catch (InterruptedException ignored) {
                                // An executor outside the host can keep writing after interruption.
                            }
                        }
                    }
                    if (req.getPrompt().equals("normal") || req.getPrompt().equals("resistant")) {
                        return WorkspaceTaskResult.newBuilder()
                                .setResponseText("ok-within-deadline")
                                .build();
                    }
                    if (req.getPrompt().equals("disconnect")) {
                        disconnectStarted.countDown();
                        try {
                            new CountDownLatch(1).await(30, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            disconnectSawCancelled.set(cancelled.get());
                            disconnectInterrupted.countDown();
                            Thread.currentThread().interrupt();
                            throw e;
                        }
                        throw new IllegalStateException("expected disconnect interrupt");
                    }
                    // Non-cooperative blocking executor: ignores cancelled flag until interrupted.
                    try {
                        new CountDownLatch(1).await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        timeoutSawCancelled.set(cancelled.get());
                        timeoutInterrupted.countDown();
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                    throw new IllegalStateException("expected hard timeout interrupt");
                },
                req -> cleanedTaskIds.add(req.getTaskId()));
             WorkerSidecarClient client = WorkerSidecarClient.connect(
                     server.endpoint(), clientTls, allowServer, Duration.ofSeconds(15))) {

            // 1. Normal completion within deadline.
            String normalId = UUID.randomUUID().toString();
            ExecuteWorkspaceTaskResponse normal = client.executeTask(
                    workspaceReq(normalId, workspace, "normal", Duration.ofSeconds(5)), e -> { });
            assertThat(normal.getCompleted().getResponseText()).isEqualTo("ok-within-deadline");
            awaitWorkerIdle(client);
            assertThat(cleanedTaskIds).containsOnlyOnce(normalId);

            // 2. Server-side hard wall-clock timeout with non-cooperative blocking executor
            //    (client gRPC deadline is 15s, so the server's 250ms timer enforces DEADLINE_EXCEEDED).
            ManagedChannel rawChannel = Grpc.newChannelBuilderForAddress(
                    server.endpoint().host(), server.endpoint().port(),
                    clientTls.toChannelCredentials(allowServer)).build();
            try {
                var rawStub = WorkerWorkspaceExecutionServiceGrpc.newBlockingStub(rawChannel);
                String timeoutId = UUID.randomUUID().toString();
                assertThatThrownBy(() -> {
                    var stream = rawStub.withDeadlineAfter(15, TimeUnit.SECONDS)
                            .executeWorkspaceTask(workspaceReq(
                                    timeoutId, workspace, "block-forever", Duration.ofMillis(250)));
                    while (stream.hasNext()) {
                        stream.next();
                    }
                }).isInstanceOf(StatusRuntimeException.class)
                        .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
                        .isEqualTo(Status.Code.DEADLINE_EXCEEDED);
                assertThat(timeoutInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(timeoutSawCancelled.get()).isTrue();
                awaitWorkerIdle(client);
                assertThat(cleanedTaskIds).containsOnlyOnce(timeoutId);

                String resistantId = UUID.randomUUID().toString();
                try {
                    var stream = rawStub.withDeadlineAfter(10, TimeUnit.SECONDS)
                            .executeWorkspaceTask(workspaceReq(
                                    resistantId, workspace, "resistant", Duration.ofMillis(500)));
                    assertThat(resistantStarted.await(3, TimeUnit.SECONDS)).isTrue();
                    assertThatThrownBy(stream::hasNext).isInstanceOf(StatusRuntimeException.class)
                            .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
                            .isEqualTo(Status.Code.DEADLINE_EXCEEDED);
                    assertThatThrownBy(() -> client.executeTask(workspaceReq(
                            resistantId, workspace, "normal", Duration.ofSeconds(3)), e -> { }))
                            .isInstanceOf(AgentHostException.class).hasMessageContaining("ALREADY_EXISTS");
                    assertThat(client.healthCheck().getActiveTasks()).isOne();
                } finally {
                    releaseResistant.countDown();
                }
                awaitWorkerIdle(client);
                assertThat(cleanedTaskIds).containsOnlyOnce(resistantId);
                assertThat(client.executeTask(workspaceReq(resistantId, workspace, "normal",
                        Duration.ofSeconds(3)), e -> { }).hasCompleted()).isTrue();
                awaitWorkerIdle(client);

                // 3. Client disconnect mid-task triggers server cancellation and cleanup.
                String disconnectId = UUID.randomUUID().toString();
                Context.CancellableContext cancellable = Context.current().withCancellation();
                try (ExecutorService bg = Executors.newSingleThreadExecutor()) {
                    bg.submit(() -> cancellable.run(() -> {
                        try {
                            var stream = rawStub.withDeadlineAfter(15, TimeUnit.SECONDS)
                                    .executeWorkspaceTask(workspaceReq(
                                            disconnectId, workspace, "disconnect",
                                            Duration.ofSeconds(15)));
                            while (stream.hasNext()) {
                                stream.next();
                            }
                        } catch (StatusRuntimeException ignored) {
                            // Expected when client cancels mid-stream.
                        }
                    }));
                    assertThat(disconnectStarted.await(5, TimeUnit.SECONDS)).isTrue();
                    cancellable.cancel(null);
                    assertThat(disconnectInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(disconnectSawCancelled.get()).isTrue();
                    awaitWorkerIdle(client);
                    assertThat(cleanedTaskIds).containsOnlyOnce(disconnectId);
                } finally {
                    cancellable.close();
                }
            } finally {
                rawChannel.shutdownNow();
            }
        }
    }

    private static void awaitWorkerIdle(WorkerSidecarClient client) throws InterruptedException {
        long start = System.nanoTime();
        while (client.healthCheck().getActiveTasks() != 0
                && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5)) {
            Thread.sleep(10);
        }
        assertThat(client.healthCheck().getActiveTasks()).isZero();
    }

    private static ExecuteWorkspaceTaskRequest workspaceReq(
            String taskId, Path workspace, String prompt, Duration timeout) {
        return ExecuteWorkspaceTaskRequest.newBuilder()
                .setTaskId(taskId)
                .setAttempt(1)
                .setPrompt(prompt)
                .setPathPolicy(WorkspacePathPolicy.newBuilder()
                        .setWorkspaceRoot(workspace.toString())
                        .addAllowedPaths("."))
                .setLimits(WorkspaceResourceLimits.newBuilder()
                        .setTimeout(com.google.protobuf.Duration.newBuilder()
                                .setSeconds(timeout.getSeconds())
                                .setNanos(timeout.getNano()))
                        .setMaxOutputBytes(1024)
                        .setMaxArtifacts(4))
                .build();
    }

    private static void verifyTurnBounds(
            SidecarAgentProvider provider, AtomicReference<ExecuteWorkspaceTaskRequest> captured) {
        String task = UUID.randomUUID().toString();
        for (String forbidden : List.of("src-backup", "src/../ops", "other", " ", "src/\0bad")) {
            provider.prepareTurn(new AgentProvider.TurnContext(task, 2, List.of(forbidden),
                    List.of(), false, null, null, null));
            assertThatThrownBy(() -> provider.prompt("outside host policy"))
                    .isInstanceOf(AgentHostException.class);
        }
        provider.prepareTurn(new AgentProvider.TurnContext(task, 2, List.of("src/main"),
                List.of("src/main/private"), false, null, null, null));
        provider.prompt("bounded offer");
        WorkspacePathPolicy sent = captured.get().getPathPolicy();
        assertThat(sent.getAllowedPathsList()).containsExactly("src/main");
        assertThat(sent.getDeniedPathsList()).containsExactly("src/private", "src/main/private");
        assertThat(sent.getReadOnly()).isTrue();
        provider.prompt("independent turn");
        assertThat(captured.get().getTaskId()).isNotEqualTo(task);
        assertThat(captured.get().getAttempt()).isOne();
        assertThat(captured.get().getPathPolicy().getAllowedPathsList()).containsExactly("src");
    }

    private static void verifyResultBounds(WorkerSidecarClient client, Path workspace) {
        var request = ExecuteWorkspaceTaskRequest.newBuilder()
                .setTaskId(UUID.randomUUID().toString())
                .setAttempt(1)
                .setPrompt("measure result")
                .setPathPolicy(WorkspacePathPolicy.newBuilder().setWorkspaceRoot(workspace.toString()))
                .setLimits(WorkspaceResourceLimits.newBuilder()
                        .setTimeout(com.google.protobuf.Duration.newBuilder().setSeconds(10))
                        .setMaxOutputBytes(2)
                        .setMaxArtifacts(1));
        var exact = client.executeTask(request.build(), event -> { });
        assertThat(exact.getCompleted().getResponseText()).isEqualTo("é");
        assertThat(exact.getCompleted().getArtifactsCount()).isOne();

        request.getLimitsBuilder().setMaxOutputBytes(1);
        var oversized = client.executeTask(request.build(), event -> { });
        assertThat(oversized.getFailed().getCode()).isEqualTo("result-limit-exceeded");
        assertThat(oversized.getFailed().getMessage()).doesNotContain("é");

        request.getLimitsBuilder().setMaxOutputBytes(2).setMaxArtifacts(0);
        var unexpectedArtifact = client.executeTask(request.build(), event -> { });
        assertThat(unexpectedArtifact.getFailed().getCode()).isEqualTo("result-limit-exceeded");
    }

    private record Pki(Path dir, Path caCert, Path serverCert, Path serverKey,
                       Path clientCert, Path clientKey, Path rogueCert, Path rogueKey) {
    }

    private static Pki issueTestPki(Path pkiDir) throws Exception {
        Files.createDirectories(pkiDir);
        char[] password = "changeit".toCharArray();
        String pass = new String(password);

        Path caStore = pkiDir.resolve("ca.p12");
        keytool("-genkeypair", "-alias", "ca", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=protomolt-sidecar-ca", "-ext", "bc:c=ca:true", "-validity", "2",
                "-keystore", caStore.toString(), "-storepass", pass, "-storetype", "PKCS12");
        Path caCert = pkiDir.resolve("ca.pem");
        keytool("-exportcert", "-rfc", "-alias", "ca", "-file", caCert.toString(),
                "-keystore", caStore.toString(), "-storepass", pass);

        Path[] server = issueSigned(pkiDir, caStore, pass, password, "server",
                "CN=worker-sidecar,O=ProtoMolt", "SAN=dns:localhost,ip:127.0.0.1");
        Path[] client = issueSigned(pkiDir, caStore, pass, password, "client",
                "CN=protomolt-host,O=ProtoMolt", null);
        Path[] rogue = issueSigned(pkiDir, caStore, pass, password, "rogue",
                "CN=rogue-worker,O=Untrusted", null);

        return new Pki(pkiDir, caCert, server[0], server[1], client[0], client[1],
                rogue[0], rogue[1]);
    }

    private static Path[] issueSigned(Path pkiDir, Path caStore, String pass, char[] password,
                                      String alias, String dname, String ext) throws Exception {
        Path ks = pkiDir.resolve(alias + ".p12");
        keytool("-genkeypair", "-alias", alias, "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", dname, "-validity", "2",
                "-keystore", ks.toString(), "-storepass", pass, "-storetype", "PKCS12");
        Path csr = pkiDir.resolve(alias + ".csr");
        keytool("-certreq", "-alias", alias, "-file", csr.toString(),
                "-keystore", ks.toString(), "-storepass", pass);
        Path certPem = pkiDir.resolve(alias + ".pem");
        List<String> gencert = new ArrayList<>(List.of(
                "-gencert", "-rfc", "-alias", "ca", "-infile", csr.toString(),
                "-outfile", certPem.toString(), "-validity", "2",
                "-keystore", caStore.toString(), "-storepass", pass));
        if (ext != null) {
            gencert.add("-ext");
            gencert.add(ext);
        }
        keytool(gencert.toArray(String[]::new));
        Path keyPem = exportPrivateKeyPem(ks, alias, password, pkiDir.resolve(alias + ".key"));
        return new Path[] {certPem, keyPem};
    }

    private static Path exportPrivateKeyPem(Path ksPath, String alias, char[] password,
                                            Path outPem) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(ksPath)) {
            ks.load(in, password);
        }
        Key key = ks.getKey(alias, password);
        String b64 = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII))
                .encodeToString(key.getEncoded());
        Files.writeString(outPem,
                "-----BEGIN PRIVATE KEY-----\n" + b64 + "\n-----END PRIVATE KEY-----\n",
                StandardCharsets.US_ASCII);
        return outPem;
    }

    private static void keytool(String... args) throws Exception {
        List<String> cmd = new ArrayList<>();
        cmd.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        cmd.addAll(List.of(args));
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String output = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int exit = p.waitFor();
        if (exit != 0) {
            throw new IllegalStateException("keytool failed (" + exit + "): " + output);
        }
    }
}
