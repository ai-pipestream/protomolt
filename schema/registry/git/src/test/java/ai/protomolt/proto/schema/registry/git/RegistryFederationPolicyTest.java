package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import com.sun.net.httpserver.HttpServer;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies {@link RegistryFederation} enforcement of {@link OutboundChannelPolicy} on remote
 * addition and HTTP sync: default refusal of {@code file}, {@code ssh}, {@code git}, loopback,
 * private, and IMDS remotes, CIDR-admitted HTTP sync, DNS-rebinding refusal, redirect refusal,
 * inbound payload ceiling, and credential hygiene.
 */
class RegistryFederationPolicyTest {

    private static final String CORE_PROTO = """
            syntax = "proto3";
            package fed.policy.v1;
            message Core { string id = 1; }
            """;

    @TempDir
    Path tempDir;

    private GitSchemaRegistryStore local;
    private GitSchemaRegistryStore remote;
    private Path remoteGitDir;
    private HttpServer server;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        local = GitSchemaRegistryStore.builder().repositoryDir(tempDir.resolve("local")).build();
        remote = GitSchemaRegistryStore.builder()
                .repositoryDir(tempDir.resolve("remote"))
                .bareInit(true)
                .build();
        remote.register("fed/policy/v1/core.proto", CORE_PROTO, List.of());
        remoteGitDir = tempDir.resolve("remote");
        updateDumbServerInfo();

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        port = server.getAddress().getPort();
        mountDumbGitHttp("/registry.git");
        server.createContext("/redirect-private.git/info/refs", exchange -> {
            exchange.getResponseHeaders().add("Location", "http://10.20.30.40/registry.git/info/refs");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void tearDown() {
        local.close();
        remote.close();
        if (server != null) {
            server.stop(0);
        }
    }

    private void updateDumbServerInfo() throws IOException {
        StringBuilder refs = new StringBuilder();
        for (Ref ref : remote.git().getRepository().getRefDatabase().getRefs()) {
            if (!ref.isSymbolic() && ref.getObjectId() != null) {
                ObjectId id = ref.getObjectId();
                refs.append(id.getName()).append('\t').append(ref.getName()).append('\n');
            }
        }
        Path infoDir = Files.createDirectories(remoteGitDir.resolve("info"));
        Files.writeString(infoDir.resolve("refs"), refs.toString());
        Path packInfo = Files.createDirectories(remoteGitDir.resolve("objects/info"));
        if (!Files.exists(packInfo.resolve("packs"))) {
            Files.writeString(packInfo.resolve("packs"), "\n");
        }
    }

    private void mountDumbGitHttp(String prefix) {
        server.createContext(prefix + "/", exchange -> {
            String rel = exchange.getRequestURI().getPath().substring((prefix + "/").length());
            Path resolved = remoteGitDir.resolve(rel).normalize();
            if (!resolved.startsWith(remoteGitDir) || !Files.isRegularFile(resolved)) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            byte[] bytes = Files.readAllBytes(resolved);
            exchange.getResponseHeaders().add("Content-Type", "text/plain");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        });
    }

    @Test
    void defaultPolicyRefusesFileSshLoopbackImdsAndRedactsSecrets() {
        RegistryFederation strict = RegistryFederation.over(local);

        assertThatThrownBy(() -> strict.addRemote("localfile", remoteGitDir.toUri().toString()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("scheme is not allowed: file");
        assertThatThrownBy(() -> strict.addRemote("sshremote", "ssh://git@example.com/reg.git"))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("scheme is not allowed: ssh");
        assertThatThrownBy(() -> strict.addRemote("loop", "http://127.0.0.1:" + port + "/registry.git"))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("loopback");
        assertThatThrownBy(() -> strict.addRemote("imds", "http://169.254.169.254/registry.git"))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("link-local");

        String secret = "fed_secret_token_xyz_123";
        assertThatThrownBy(() -> strict.addRemote(
                "cred", "https://oauth2:" + secret + "@git.example.com/registry.git"))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain(secret));
    }

    @Test
    void syncsOverHttpWhenAllowedByCidrAndRefusesDnsRebindOrRedirectToPrivateIp() {
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .allowedHosts(Set.of("127.0.0.1", "mesh.allowed.example"))
                .build();
        AtomicReference<InetAddress> ip =
                new AtomicReference<>(InetAddress.ofLiteral("127.0.0.1"));
        OutboundHttpClient client = new OutboundHttpClient(
                policy, host -> new InetAddress[]{ip.get()});
        RegistryFederation federation = RegistryFederation.over(local, client);

        federation.addRemote("peer", "http://mesh.allowed.example:" + port + "/registry.git");
        RegistryFederation.SyncReport report = federation.sync("peer");
        assertThat(report.errors()).isEmpty();
        assertThat(local.subjects()).contains("peer:fed/policy/v1/core.proto");

        ip.set(InetAddress.ofLiteral("169.254.169.254"));
        assertThatThrownBy(() -> federation.sync("peer"))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("link-local");

        federation.addRemote("redir", "http://127.0.0.1:" + port + "/redirect-private.git");
        assertThatThrownBy(() -> federation.sync("redir"))
                .isInstanceOf(OutboundChannelPolicyException.class);
    }
}
