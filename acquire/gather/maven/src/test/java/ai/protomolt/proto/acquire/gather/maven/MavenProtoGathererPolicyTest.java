package ai.protomolt.proto.acquire.gather.maven;

import ai.protomolt.proto.acquire.gather.GatherException;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.grpc.policy.OutboundTransferLimits;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.jar.JarOutputStream;
import java.util.zip.ZipEntry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies {@link MavenProtoGatherer} enforcement of {@link OutboundChannelPolicy} across HTTP
 * remote repositories: default loopback/private/IMDS refusal, DNS-rebinding and redirect checks,
 * streamed artifacts larger than the gRPC message cap under the transfer budget (ceiling, idle
 * timeout, deadline), explicit local {@code file:} repository admission, and allowed CIDR
 * pass-through.
 */
class MavenProtoGathererPolicyTest {

    private static final String PROTO = """
            syntax = "proto3";
            package maven.policy.v1;
            message Item { string id = 1; }
            """;

    private static final String POM = """
            <?xml version="1.0" encoding="UTF-8"?>
            <project xmlns="http://maven.apache.org/POM/4.0.0">
              <modelVersion>4.0.0</modelVersion>
              <groupId>com.example</groupId>
              <artifactId>policy-protos</artifactId>
              <version>1.0.0</version>
              <packaging>jar</packaging>
            </project>
            """;

    @TempDir
    Path tempDir;

    private Path localRepo;
    private HttpServer server;
    private int port;
    private byte[] jarBytes;

    @BeforeEach
    void setUp() throws IOException {
        localRepo = Files.createDirectories(tempDir.resolve("local-m2"));
        jarBytes = buildJar(Map.of("maven/policy/v1/item.proto", PROTO));
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        port = server.getAddress().getPort();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    private static byte[] buildJar(Map<String, String> entries) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (JarOutputStream jar = new JarOutputStream(baos)) {
            for (Map.Entry<String, String> entry : entries.entrySet()) {
                jar.putNextEntry(new ZipEntry(entry.getKey()));
                jar.write(entry.getValue().getBytes(StandardCharsets.UTF_8));
                jar.closeEntry();
            }
        }
        return baos.toByteArray();
    }

    private void mountStandardRepo(String prefix) {
        String base = prefix + "/com/example/policy-protos/1.0.0/";
        byte[] pomBytes = POM.getBytes(StandardCharsets.UTF_8);
        server.createContext(base + "policy-protos-1.0.0.pom", exchange -> {
            if ("HEAD".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(200, pomBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(pomBytes);
            }
        });
        server.createContext(base + "policy-protos-1.0.0.jar", exchange -> {
            if ("HEAD".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(200, jarBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(jarBytes);
            }
        });
    }

    @Test
    void refusesLoopbackPrivateImdsAndFileRepositoryWithoutExplicitAllowance() throws Exception {
        mountStandardRepo("/maven2");
        server.start();

        MavenProtoGatherer loopbackDenied = MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of("http://127.0.0.1:" + port + "/maven2/"))
                .localRepository(localRepo)
                .build();
        assertThatThrownBy(loopbackDenied::gather)
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("loopback")
                .hasRootCauseInstanceOf(OutboundChannelPolicyException.class);

        MavenProtoGatherer imdsDenied = MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of("http://169.254.169.254/maven2/"))
                .localRepository(localRepo)
                .build();
        assertThatThrownBy(imdsDenied::gather)
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("link-local");

        Path fileRepo = Files.createDirectories(tempDir.resolve("unconfigured-file-repo"));
        MavenProtoGatherer fileWithoutLocalRepo = MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of(fileRepo.toUri().toString()))
                .build();
        assertThatThrownBy(fileWithoutLocalRepo::gather)
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("scheme is not allowed: file");
    }

    @Test
    void gathersOverHttpWhenAllowedByCidrAndRefusesRedirectOrDnsRebindToPrivateIp() throws Exception {
        mountStandardRepo("/maven2");
        server.createContext("/redirect-imds/", exchange -> {
            exchange.getResponseHeaders().add("Location", "http://169.254.169.254/latest/meta-data");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        server.start();

        OutboundChannelPolicy allowLoopback = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .allowedHosts(Set.of("127.0.0.1", "repo.allowed.example"))
                .build();

        ProtoSourceSet gathered = MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of("http://127.0.0.1:" + port + "/maven2/"))
                .localRepository(localRepo)
                .outboundPolicy(allowLoopback)
                .build()
                .gather();
        assertThat(gathered.paths()).containsExactly("maven/policy/v1/item.proto");

        MavenProtoGatherer redirectedToImds = MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of("http://127.0.0.1:" + port + "/redirect-imds/"))
                .localRepository(Files.createDirectories(tempDir.resolve("local-redirect")))
                .outboundPolicy(allowLoopback)
                .build();
        assertThatThrownBy(redirectedToImds::gather)
                .isInstanceOf(GatherException.class)
                .satisfies(e -> assertThat(e).hasMessageContaining("host is not allowed"));

        java.util.concurrent.atomic.AtomicReference<InetAddress> resolvedIp =
                new java.util.concurrent.atomic.AtomicReference<>(InetAddress.ofLiteral("127.0.0.1"));
        OutboundHttpClient rebindingClient = new OutboundHttpClient(
                allowLoopback, host -> new InetAddress[]{resolvedIp.get()});
        ProtoSourceSet initialGather = MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of("http://repo.allowed.example:" + port + "/maven2/"))
                .localRepository(Files.createDirectories(tempDir.resolve("local-rebind-1")))
                .outboundHttpClient(rebindingClient)
                .build()
                .gather();
        assertThat(initialGather.paths()).containsExactly("maven/policy/v1/item.proto");

        resolvedIp.set(InetAddress.ofLiteral("10.0.0.55"));
        MavenProtoGatherer rebound = MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of("http://repo.allowed.example:" + port + "/maven2/"))
                .localRepository(Files.createDirectories(tempDir.resolve("local-rebind-2")))
                .outboundHttpClient(rebindingClient)
                .build();
        assertThatThrownBy(rebound::gather)
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("private");
    }

    @Test
    void streamsAJarLargerThanTheGrpcMessageCapUnderTheTransferBudget() throws Exception {
        // 5 MiB of incompressible bytes next to the proto: the jar is larger than the policy's
        // 4 MiB message cap, which used to bound every artifact download.
        byte[] filler = new byte[5 * 1024 * 1024 + 321];
        new Random(42).nextBytes(filler);
        ByteArrayOutputStream big = new ByteArrayOutputStream();
        try (JarOutputStream jar = new JarOutputStream(big)) {
            jar.putNextEntry(new ZipEntry("maven/policy/v1/item.proto"));
            jar.write(PROTO.getBytes(StandardCharsets.UTF_8));
            jar.closeEntry();
            jar.putNextEntry(new ZipEntry("blobs/filler.bin"));
            jar.write(filler);
            jar.closeEntry();
        }
        jarBytes = big.toByteArray();
        assertThat(jarBytes.length).isGreaterThan(OutboundChannelPolicy.DEFAULT_MAX_MESSAGE_BYTES);
        mountStandardRepo("/maven2");
        server.start();
        OutboundChannelPolicy loopback = OutboundChannelPolicy.builder().allowCidr("127.0.0.1/32").build();
        assertThat(loopback.maxInboundMessageBytes()).isEqualTo(OutboundChannelPolicy.DEFAULT_MAX_MESSAGE_BYTES);
        Path cache = Files.createDirectories(tempDir.resolve("local-big"));

        ProtoSourceSet gathered = MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of("http://127.0.0.1:" + port + "/maven2/"))
                .localRepository(cache)
                .outboundPolicy(loopback)
                .transferLimits(OutboundTransferLimits.defaults())
                .build()
                .gather();

        assertThat(gathered.paths()).containsExactly("maven/policy/v1/item.proto");
        Path stored = cache.resolve("com/example/policy-protos/1.0.0/policy-protos-1.0.0.jar");
        assertThat(Files.readAllBytes(stored)).isEqualTo(jarBytes);

        // The same jar against a transfer ceiling below its size is refused by name.
        assertThatThrownBy(() -> MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of("http://127.0.0.1:" + port + "/maven2/"))
                .localRepository(Files.createDirectories(tempDir.resolve("local-big-capped")))
                .outboundPolicy(loopback)
                .transferLimits(OutboundTransferLimits.defaults().withMaxBytes(1024 * 1024))
                .build()
                .gather())
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("exceeds the transfer maximum of 1048576 bytes")
                .hasMessageContaining(OutboundTransferLimits.MAX_BYTES_VARIABLE);
    }

    @Test
    void aChunkedArtifactOverTheTransferCeilingIsRefusedWhileStreaming() throws Exception {
        byte[] filler = new byte[3 * 1024 * 1024];
        new Random(7).nextBytes(filler);
        server.createContext("/chunked/com/example/policy-protos/1.0.0/policy-protos-1.0.0.jar",
                exchange -> {
                    exchange.sendResponseHeaders(200, 0);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(filler);
                    } catch (IOException clientClosed) {
                        // The client stops reading once the ceiling is crossed.
                    }
                });
        server.start();

        assertThatThrownBy(() -> MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of("http://127.0.0.1:" + port + "/chunked/"))
                .localRepository(Files.createDirectories(tempDir.resolve("local-chunked")))
                .outboundPolicy(OutboundChannelPolicy.builder().allowCidr("127.0.0.1/32").build())
                .transferLimits(OutboundTransferLimits.defaults().withMaxBytes(2 * 1024 * 1024))
                .build()
                .gather())
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("exceeds the transfer maximum of 2097152 bytes");
    }

    @Test
    void aStalledArtifactFailsOnTheIdleTimeoutAndASlowOneOnTheTransferDeadline() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        server.createContext("/stalled/", exchange -> {
            try {
                // Holds the reply until the test ends; the bound only keeps a broken timeout
                // from hanging the build, and its empty 200 would fail differently.
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        server.start();
        OutboundChannelPolicy loopback = OutboundChannelPolicy.builder().allowCidr("127.0.0.1/32").build();
        try {
            assertThatThrownBy(() -> MavenProtoGatherer.builder()
                    .coordinate("com.example:policy-protos:1.0.0")
                    .repositories(List.of("http://127.0.0.1:" + port + "/stalled/"))
                    .localRepository(Files.createDirectories(tempDir.resolve("local-idle")))
                    .outboundPolicy(loopback)
                    .transferLimits(OutboundTransferLimits.defaults()
                            .withIdleTimeout(Duration.ofMillis(200)))
                    .build()
                    .gather())
                    .isInstanceOf(GatherException.class)
                    .satisfies(e -> assertThat(causeChain(e))
                            .anyMatch(t -> t instanceof SocketTimeoutException
                                    && t.getMessage().contains("idle timeout")
                                    && t.getMessage().contains(OutboundTransferLimits.IDLE_TIMEOUT_VARIABLE)));

            assertThatThrownBy(() -> MavenProtoGatherer.builder()
                    .coordinate("com.example:policy-protos:1.0.0")
                    .repositories(List.of("http://127.0.0.1:" + port + "/stalled/"))
                    .localRepository(Files.createDirectories(tempDir.resolve("local-deadline")))
                    .outboundPolicy(loopback)
                    .transferLimits(OutboundTransferLimits.defaults()
                            .withIdleTimeout(Duration.ofSeconds(20))
                            .withDeadline(Duration.ofMillis(300)))
                    .build()
                    .gather())
                    .isInstanceOf(GatherException.class)
                    .satisfies(e -> assertThat(causeChain(e))
                            .anyMatch(t -> t instanceof SocketTimeoutException
                                    && t.getMessage().contains("deadline of 300 ms exceeded")));
        } finally {
            release.countDown();
        }
    }

    @Test
    void aLocalCacheDoesNotAdmitFileRepositoriesWithoutAnExplicitAllowance() throws Exception {
        Path fileRepo = Files.createDirectories(tempDir.resolve("file-repo/com/example/policy-protos/1.0.0"));
        Files.writeString(fileRepo.resolve("policy-protos-1.0.0.pom"), POM);
        Files.write(fileRepo.resolve("policy-protos-1.0.0.jar"), jarBytes);
        String repoUrl = tempDir.resolve("file-repo").toUri().toString();

        assertThatThrownBy(() -> MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of(repoUrl))
                .localRepository(Files.createDirectories(tempDir.resolve("local-file-denied")))
                .build()
                .gather())
                .isInstanceOf(GatherException.class)
                .hasMessageContaining("scheme is not allowed: file");

        ProtoSourceSet gathered = MavenProtoGatherer.builder()
                .coordinate("com.example:policy-protos:1.0.0")
                .repositories(List.of(repoUrl))
                .localRepository(Files.createDirectories(tempDir.resolve("local-file-allowed")))
                .allowLocalFileRepositories(true)
                .build()
                .gather();
        assertThat(gathered.paths()).containsExactly("maven/policy/v1/item.proto");
    }

    private static List<Throwable> causeChain(Throwable error) {
        List<Throwable> chain = new ArrayList<>();
        for (Throwable cur = error; cur != null && !chain.contains(cur); cur = cur.getCause()) {
            chain.add(cur);
            chain.addAll(List.of(cur.getSuppressed()));
        }
        return chain;
    }
}
