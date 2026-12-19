package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.CancelWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.ExecuteWorkspaceTaskRequest;
import ai.protomolt.proto.delegation.v1.HealthCheckResponse;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.WorkspacePathPolicy;
import ai.protomolt.proto.delegation.v1.WorkspaceResourceLimits;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskCheckpoint;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskProgress;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskResult;
import ai.protomolt.proto.grpc.workflow.v1.ArtifactReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration test for real Netty mTLS gRPC sidecar execution, peer workload-identity refusal,
 * workspace path confinement, ProfileTlsConfig JSON loading, and reconnect/session continuity.
 */
class WorkerSidecarMtlsIT {

    @Test
    void endpointPinsLoopbackWithoutDnsAndRejectsUnsupportedTransports() {
        assertThat(SidecarWorkloadIdentity.Endpoint.parse(URI.create("grpcs://LOCALHOST:8443/")))
                .isEqualTo(SidecarWorkloadIdentity.Endpoint.loopback(8443));
        assertThat(SidecarWorkloadIdentity.Endpoint.parse(URI.create("https://[::1]:8443")).host())
                .isEqualTo("::1");
        for (String uri : List.of("unix:///tmp/sidecar.sock", "http://localhost:8443",
                "https://localhost.:8443", "https://127.1:8443", "https://2130706433:8443",
                "https:localhost", "https://localhost", "https://localhost:0", "https://localhost:65536",
                "https://user@localhost:8443", "https://localhost:8443/admin", "https://localhost:8443?q",
                "https://localhost:8443#fragment")) {
            assertThatThrownBy(() -> SidecarWorkloadIdentity.Endpoint.parse(URI.create(uri)))
                    .as(uri).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new SidecarWorkloadIdentity.Endpoint("example.org", 8443))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("loopback");
    }

    @Test
    void realNettyMtlsSidecarExecutesStreamsAndEnforcesWorkloadIdentity(@TempDir Path dir)
            throws Exception {
        Path workspace = Files.createDirectories(dir.resolve("workspace"));
        SidecarTestPki pki = SidecarTestPki.issue(dir.resolve("pki"));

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
}
