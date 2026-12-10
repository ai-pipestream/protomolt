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

        List<WorkspaceTaskProgress> observedProgress = new ArrayList<>();
        List<WorkspaceTaskCheckpoint> observedCheckpoints = new ArrayList<>();

        try (WorkerSidecarServer server = WorkerSidecarServer.startLoopback(
                0, "local-worker-1", workspace, serverTls, allowClient,
                (req, emitter, cancelled) -> {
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
                         List.of("src"), observedProgress::add, observedCheckpoints::add)) {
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
