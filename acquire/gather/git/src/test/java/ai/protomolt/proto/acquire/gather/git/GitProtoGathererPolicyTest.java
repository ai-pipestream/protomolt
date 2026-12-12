package ai.protomolt.proto.acquire.gather.git;

import ai.protomolt.proto.acquire.gather.GatherException;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.grpc.policy.OutboundTransferLimits;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.sun.net.httpserver.HttpServer;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.transport.PacketLineOut;
import org.eclipse.jgit.transport.RefAdvertiser;
import org.eclipse.jgit.transport.UploadPack;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies {@link GitProtoGatherer} and {@link GatherGitAction} enforcement of
 * {@link OutboundChannelPolicy}: scheme restrictions ({@code file}, {@code ssh}, {@code git},
 * SCP syntax), default loopback/private/IMDS refusal, CIDR-admitted HTTP clone and fetch,
 * warm-cache re-fetch policy refusal on DNS rebinding, redirect refusal, the transfer ceiling,
 * a smart-HTTP pack larger than the gRPC message cap, and credential secret hygiene.
 */
class GitProtoGathererPolicyTest {

    private static final String PROTO_V1 = """
            syntax = "proto3";
            package git.policy.v1;
            message Account { string id = 1; }
            """;

    private static final String PROTO_V2 = """
            syntax = "proto3";
            package git.policy.v1;
            message Account { string id = 1; string email = 2; }
            """;

    @TempDir
    Path tempDir;

    private Path bareGitDir;
    private Git workingGit;
    private HttpServer server;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        Path working = Files.createDirectories(tempDir.resolve("upstream-work"));
        workingGit = Git.init().setDirectory(working.toFile()).setInitialBranch("main").call();
        Path protoFile = working.resolve("proto/git/policy/v1/account.proto");
        Files.createDirectories(protoFile.getParent());
        Files.writeString(protoFile, PROTO_V1);
        workingGit.add().addFilepattern(".").call();
        workingGit.commit()
                .setMessage("v1")
                .setAuthor("Test", "test@example.com")
                .setCommitter("Test", "test@example.com")
                .setSign(false)
                .call();
        bareGitDir = working.resolve(".git");
        updateDumbServerInfo();

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        port = server.getAddress().getPort();
        mountDumbGitHttp("/repo.git");
        server.createContext("/redirect-imds.git/info/refs", exchange -> {
            exchange.getResponseHeaders().add("Location", "http://169.254.169.254/latest/meta-data");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void tearDown() {
        if (workingGit != null) {
            workingGit.close();
        }
        if (server != null) {
            server.stop(0);
        }
    }

    private void updateDumbServerInfo() throws IOException {
        StringBuilder refs = new StringBuilder();
        for (Ref ref : workingGit.getRepository().getRefDatabase().getRefs()) {
            if (!ref.isSymbolic() && ref.getObjectId() != null) {
                ObjectId id = ref.getObjectId();
                refs.append(id.getName()).append('\t').append(ref.getName()).append('\n');
            }
        }
        Path infoDir = Files.createDirectories(bareGitDir.resolve("info"));
        Files.writeString(infoDir.resolve("refs"), refs.toString());
        Path packInfo = Files.createDirectories(bareGitDir.resolve("objects/info"));
        if (!Files.exists(packInfo.resolve("packs"))) {
            Files.writeString(packInfo.resolve("packs"), "\n");
        }
    }

    private void mountDumbGitHttp(String prefix) {
        server.createContext(prefix + "/", exchange -> {
            String rel = exchange.getRequestURI().getPath().substring((prefix + "/").length());
            Path resolved = bareGitDir.resolve(rel).normalize();
            if (!resolved.startsWith(bareGitDir) || !Files.isRegularFile(resolved)) {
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
    void refusesDisallowedSchemesLoopbackImdsAndRedactsEmbeddedSecrets() {
        String fileUrl = bareGitDir.getParent().toUri().toString();
        assertThatThrownBy(() -> GitProtoGatherer.builder()
                .repo(fileUrl)
                .cacheDir(tempDir.resolve("c-file"))
                .build()
                .gather())
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("scheme is not allowed: file")
                .hasCauseInstanceOf(OutboundChannelPolicyException.class);

        for (String forbidden : new String[]{
                "ssh://git@example.com/org/protos.git",
                "git://example.com/org/protos.git",
                "git@example.com:org/protos.git",
                "http://127.0.0.1:" + port + "/repo.git",
                "http://169.254.169.254/repo.git"
        }) {
            assertThatThrownBy(() -> GitProtoGatherer.builder()
                    .repo(forbidden)
                    .cacheDir(tempDir.resolve("c-" + Math.abs(forbidden.hashCode())))
                    .build()
                    .gather())
                    .isInstanceOf(GatherException.class)
                    .hasCauseInstanceOf(OutboundChannelPolicyException.class);
        }

        String secret = "ghp_secret_git_token_value_42";
        assertThatThrownBy(() -> GitProtoGatherer.builder()
                .repo("https://token:" + secret + "@github.com/acme/protos.git")
                .cacheDir(tempDir.resolve("c-secret"))
                .build()
                .gather())
                .isInstanceOf(GatherException.class)
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain(secret));
    }

    @Test
    void clonesOverHttpWithAllowedCidrAndRefusesWarmCacheFetchAfterDnsRebindOrRedirect()
            throws Exception {
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .allowedHosts(Set.of("git.allowed.example", "127.0.0.1"))
                .build();
        AtomicReference<InetAddress> resolvedIp =
                new AtomicReference<>(InetAddress.ofLiteral("127.0.0.1"));
        OutboundHttpClient client = new OutboundHttpClient(
                policy, host -> new InetAddress[]{resolvedIp.get()});

        Path cacheDir = tempDir.resolve("rebind-cache");
        String repoUrl = "http://git.allowed.example:" + port + "/repo.git";
        ProtoSourceSet first = GitProtoGatherer.builder()
                .repo(repoUrl)
                .cacheDir(cacheDir)
                .outboundHttpClient(client)
                .build()
                .gather();
        assertThat(first.paths()).containsExactly("git/policy/v1/account.proto");
        assertThat(first.get("git/policy/v1/account.proto").orElseThrow().content())
                .isEqualTo(PROTO_V1);

        Files.writeString(
                bareGitDir.getParent().resolve("proto/git/policy/v1/account.proto"), PROTO_V2);
        workingGit.add().addFilepattern(".").call();
        workingGit.commit()
                .setMessage("v2")
                .setAuthor("Test", "test@example.com")
                .setCommitter("Test", "test@example.com")
                .setSign(false)
                .call();
        updateDumbServerInfo();

        // Rebind DNS to private 10.0.0.1: warm cache MUST NOT mask a policy refusal.
        resolvedIp.set(InetAddress.ofLiteral("10.0.0.1"));
        assertThatThrownBy(() -> GitProtoGatherer.builder()
                .repo(repoUrl)
                .cacheDir(cacheDir)
                .outboundHttpClient(client)
                .build()
                .gather())
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("private");

        // Redirect to IMDS fails closed without following to 169.254.169.254.
        assertThatThrownBy(() -> GitProtoGatherer.builder()
                .repo("http://127.0.0.1:" + port + "/redirect-imds.git")
                .cacheDir(tempDir.resolve("redirect-cache"))
                .outboundPolicy(policy)
                .build()
                .gather())
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("host is not allowed");

        // The transfer ceiling refuses oversized git objects/refs.
        assertThatThrownBy(() -> GitProtoGatherer.builder()
                .repo("http://127.0.0.1:" + port + "/repo.git")
                .cacheDir(tempDir.resolve("tiny-cache"))
                .outboundPolicy(policy)
                .transferLimits(OutboundTransferLimits.defaults().withMaxBytes(16))
                .build()
                .gather())
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("exceeds the transfer maximum of 16 bytes");
    }

    /**
     * A smart-HTTP clone whose pack is larger than the policy's 4 MiB message cap: the pack
     * streams into JGit's parser under the transfer budget, chunked, as a real
     * {@code git-upload-pack} endpoint sends it. A transfer ceiling below the pack size still
     * refuses it.
     */
    @Test
    void clonesASmartHttpPackLargerThanTheGrpcMessageCapAndRefusesItOverTheTransferCeiling()
            throws Exception {
        Path bigWork = Files.createDirectories(tempDir.resolve("big-work"));
        byte[] filler = new byte[6 * 1024 * 1024];
        new Random(11).nextBytes(filler);
        try (Git big = Git.init().setDirectory(bigWork.toFile()).setInitialBranch("main").call()) {
            Path proto = bigWork.resolve("proto/git/policy/v1/account.proto");
            Files.createDirectories(proto.getParent());
            Files.writeString(proto, PROTO_V1);
            Files.write(bigWork.resolve("filler.bin"), filler);
            big.add().addFilepattern(".").call();
            big.commit()
                    .setMessage("big")
                    .setAuthor("Test", "test@example.com")
                    .setCommitter("Test", "test@example.com")
                    .setSign(false)
                    .call();
            mountSmartGitHttp("/big.git", big.getRepository());

            OutboundChannelPolicy loopback = OutboundChannelPolicy.builder()
                    .allowCidr("127.0.0.1/32")
                    .build();
            assertThat(loopback.maxInboundMessageBytes())
                    .isEqualTo(OutboundChannelPolicy.DEFAULT_MAX_MESSAGE_BYTES);
            Path cacheDir = tempDir.resolve("big-cache");
            ProtoSourceSet gathered = GitProtoGatherer.builder()
                    .repo("http://127.0.0.1:" + port + "/big.git")
                    .cacheDir(cacheDir)
                    .outboundPolicy(loopback)
                    .transferLimits(OutboundTransferLimits.defaults())
                    .build()
                    .gather();

            assertThat(gathered.paths()).containsExactly("git/policy/v1/account.proto");
            assertThat(Files.readAllBytes(cacheDir.resolve("filler.bin"))).isEqualTo(filler);
            assertThat(smartPackBytes.get())
                    .as("the upload-pack response really was larger than one gRPC message")
                    .isGreaterThan(OutboundChannelPolicy.DEFAULT_MAX_MESSAGE_BYTES);

            assertThatThrownBy(() -> GitProtoGatherer.builder()
                    .repo("http://127.0.0.1:" + port + "/big.git")
                    .cacheDir(tempDir.resolve("big-capped-cache"))
                    .outboundPolicy(loopback)
                    .transferLimits(OutboundTransferLimits.defaults().withMaxBytes(1024 * 1024))
                    .build()
                    .gather())
                    .isInstanceOf(GatherException.class)
                    .hasMessageContaining("exceeds the transfer maximum of 1048576 bytes");
        }
    }

    private final AtomicLong smartPackBytes = new AtomicLong();

    /** A minimal smart-HTTP (protocol v0, stateless RPC) {@code git-upload-pack} endpoint. */
    private void mountSmartGitHttp(String prefix, Repository repository) {
        server.createContext(prefix + "/info/refs", exchange -> {
            try (exchange) {
                exchange.getResponseHeaders().add(
                        "Content-Type", "application/x-git-upload-pack-advertisement");
                exchange.sendResponseHeaders(200, 0);
                OutputStream out = exchange.getResponseBody();
                PacketLineOut pkt = new PacketLineOut(out);
                pkt.writeString("# service=git-upload-pack\n");
                pkt.end();
                UploadPack upload = new UploadPack(repository);
                upload.setBiDirectionalPipe(false);
                upload.sendAdvertisedRefs(new RefAdvertiser.PacketLineOutRefAdvertiser(pkt), null);
                out.flush();
            }
        });
        server.createContext(prefix + "/git-upload-pack", exchange -> {
            try (exchange) {
                InputStream body = exchange.getRequestBody();
                if ("gzip".equalsIgnoreCase(exchange.getRequestHeaders().getFirst("Content-Encoding"))) {
                    body = new GZIPInputStream(body);
                }
                exchange.getResponseHeaders().add(
                        "Content-Type", "application/x-git-upload-pack-result");
                exchange.sendResponseHeaders(200, 0);
                CountingOutputStream counted = new CountingOutputStream(exchange.getResponseBody());
                UploadPack upload = new UploadPack(repository);
                upload.setBiDirectionalPipe(false);
                try {
                    upload.upload(body, counted, null);
                } catch (IOException clientGone) {
                    // A client that refuses the pack over its ceiling closes mid-stream.
                }
                smartPackBytes.set(counted.count);
            }
        });
    }

    private static final class CountingOutputStream extends java.io.FilterOutputStream {
        private long count;

        private CountingOutputStream(OutputStream out) {
            super(out);
        }

        @Override
        public void write(int b) throws IOException {
            out.write(b);
            count++;
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            out.write(b, off, len);
            count += len;
        }
    }
}
