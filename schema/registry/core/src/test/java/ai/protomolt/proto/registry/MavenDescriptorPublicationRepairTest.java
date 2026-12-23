package ai.protomolt.proto.registry;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.jar.JarInputStream;
import java.util.jar.Manifest;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Write-once publication that does not depend on the JVM's zlib, a POM shared by every classifier,
 * repair of a publication that failed part-way, serialized remote publishes, and the coordinate,
 * manifest and metadata rules around them.
 */
class MavenDescriptorPublicationRepairTest {

    /**
     * SHA-256 of {@link #artifact(MavenCoordinate, String)} for {@code com.example:golden:1.0.0}.
     * The JAR is built from a hand-made descriptor set, so the hash depends only on this module's
     * code and protobuf-java's serializer: a change here means published bytes changed.
     */
    private static final String GOLDEN_JAR_SHA256 =
            "12f19f77fb5bbabe6ff91b32af16e5800ad0077137457be303c256f81abaaea0";

    @TempDir
    Path tempDir;

    private HttpServer server;
    private URI remote;
    private final Map<String, byte[]> stored = new ConcurrentHashMap<>();
    private final Set<String> failPuts = ConcurrentHashMap.newKeySet();
    private final OutboundChannelPolicy loopback =
            OutboundChannelPolicy.builder().allowCidr("127.0.0.1/32").build();

    @BeforeEach
    void startRepository() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newFixedThreadPool(8));
        server.createContext("/maven2/", this::handle);
        server.start();
        remote = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/maven2/");
    }

    @AfterEach
    void stopRepository() {
        server.stop(0);
        ((ExecutorService) server.getExecutor()).shutdownNow();
    }

    @Test
    void everyJarEntryIsStoredAndTheJarHashIsPinned() throws Exception {
        MavenDescriptorArtifact golden =
                artifact(new MavenCoordinate("com.example", "golden", "1.0.0"), "golden/v1/item.proto");

        try (ZipInputStream zip = new ZipInputStream(
                new ByteArrayInputStream(golden.jarBytes().toByteArray()))) {
            int entries = 0;
            for (ZipEntry entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry()) {
                assertThat(entry.getMethod()).as(entry.getName()).isEqualTo(ZipEntry.STORED);
                entries++;
            }
            assertThat(entries).isGreaterThanOrEqualTo(4);
        }
        assertThat(golden.jarSha256()).isEqualTo(GOLDEN_JAR_SHA256);
    }

    @Test
    void aClassifierAndTheMainArtifactShareOnePomInEitherOrder() throws Exception {
        MavenDescriptorPublisher publisher =
                MavenDescriptorPublisher.builder().outboundPolicy(loopback).build();
        for (boolean classifierFirst : List.of(true, false)) {
            String version = classifierFirst ? "2.0.0" : "2.0.1";
            MavenDescriptorArtifact main = artifact(
                    new MavenCoordinate("com.example", "shared-pom", version), "shared/v1/item.proto");
            MavenDescriptorArtifact classified = artifact(
                    new MavenCoordinate("com.example", "shared-pom", version, "protos"),
                    "shared/v1/other.proto");
            assertThat(classified.pomXml()).isEqualTo(main.pomXml());
            List<MavenDescriptorArtifact> order = classifierFirst
                    ? List.of(classified, main)
                    : List.of(main, classified);

            Path dir = tempDir.resolve("shared-" + version);
            for (MavenDescriptorArtifact each : order) {
                assertThat(publisher.publishToDirectory(dir, each).replayed()).isFalse();
            }
            assertThat(Files.readString(dir.resolve(main.coordinate().pomRelativePath())))
                    .isEqualTo(main.pomXml());
            for (MavenDescriptorArtifact each : order) {
                assertThat(publisher.publishToRemote(remote, each).replayed()).isFalse();
            }
            assertThat(new String(stored.get("/maven2/" + main.coordinate().pomRelativePath()),
                    StandardCharsets.UTF_8)).isEqualTo(main.pomXml());
        }

        // A POM another tool wrote for the same version is not silently accepted.
        MavenCoordinate foreign = new MavenCoordinate("com.example", "shared-pom", "3.0.0", "protos");
        stored.put("/maven2/" + foreign.pomRelativePath(),
                "<project>other</project>".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> publisher.publishToRemote(
                remote, artifact(foreign, "shared/v1/item.proto")))
                .isInstanceOf(MavenPublicationConflictException.class);
    }

    @Test
    void aRetryCompletesAPublicationThatFailedAfterTheJar() throws Exception {
        MavenDescriptorPublisher publisher =
                MavenDescriptorPublisher.builder().outboundPolicy(loopback).build();
        MavenCoordinate coord = new MavenCoordinate("com.example", "repaired", "1.0.0");
        MavenDescriptorArtifact artifact = artifact(coord, "repaired/v1/item.proto");

        // Directory: a directory squatting on the metadata's .sha1 sidecar fails the last write.
        Path dir = tempDir.resolve("repair-dir");
        Path metadata = dir.resolve(coord.metadataRelativePath());
        Path metadataSha1 = dir.resolve(coord.metadataRelativePath() + ".sha1");
        Files.createDirectories(metadataSha1);
        Files.writeString(metadataSha1.resolve("blocker"), "x");
        assertThatThrownBy(() -> publisher.publishToDirectory(dir, artifact))
                .isInstanceOf(RegistryStoreException.class);
        assertThat(dir.resolve(coord.jarRelativePath())).exists();
        Files.delete(metadataSha1.resolve("blocker"));
        Files.delete(metadataSha1);
        Files.delete(dir.resolve(coord.jarRelativePath() + ".md5"));

        assertThat(publisher.publishToDirectory(dir, artifact).replayed()).isTrue();
        assertThat(Files.readString(metadata)).contains("<version>1.0.0</version>");
        assertThat(Files.readString(metadataSha1)).isEqualTo(
                MavenDescriptorArtifact.digest("SHA-1", Files.readAllBytes(metadata)));
        assertThat(Files.readString(dir.resolve(coord.jarRelativePath() + ".md5")))
                .isEqualTo(artifact.jarMd5());

        // Remote: the metadata PUT fails once, after the JAR landed.
        String metadataPath = "/maven2/" + coord.metadataRelativePath();
        failPuts.add(metadataPath);
        assertThatThrownBy(() -> publisher.publishToRemote(remote, artifact))
                .isInstanceOf(RegistryStoreException.class);
        assertThat(stored).containsKey("/maven2/" + coord.jarRelativePath());
        assertThat(stored).doesNotContainKey(metadataPath);
        failPuts.clear();
        stored.remove("/maven2/" + coord.jarRelativePath() + ".sha1");

        assertThat(publisher.publishToRemote(remote, artifact).replayed()).isTrue();
        assertThat(new String(stored.get(metadataPath), StandardCharsets.UTF_8))
                .contains("<version>1.0.0</version>");
        assertThat(stored).containsKey(metadataPath + ".sha256");
        assertThat(new String(stored.get("/maven2/" + coord.jarRelativePath() + ".sha1"),
                StandardCharsets.UTF_8)).isEqualTo(artifact.jarSha1());
    }

    @Test
    void concurrentRemotePublishesKeepEveryVersionAndRefuseADivergentCopy() throws Exception {
        List<MavenDescriptorArtifact> versions = new ArrayList<>();
        for (int minor = 1; minor <= 12; minor++) {
            versions.add(artifact(
                    new MavenCoordinate("com.example", "raced", "1." + minor), "raced/v1/item.proto"));
        }
        MavenCoordinate same = new MavenCoordinate("com.example", "raced-once", "1.0.0");
        MavenDescriptorArtifact left = artifact(same, "raced/v1/left.proto");
        MavenDescriptorArtifact right = artifact(same, "raced/v1/right.proto");

        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(6)) {
            List<Future<?>> published = new ArrayList<>();
            for (MavenDescriptorArtifact each : versions) {
                // A publisher per request, as the server builds them.
                published.add(pool.submit(() -> {
                    start.await();
                    return MavenDescriptorPublisher.builder().outboundPolicy(loopback).build()
                            .publishToRemote(remote, each);
                }));
            }
            List<Future<Throwable>> divergent = new ArrayList<>();
            for (MavenDescriptorArtifact each : List.of(left, right)) {
                divergent.add(pool.submit(() -> {
                    start.await();
                    try {
                        MavenDescriptorPublisher.builder().outboundPolicy(loopback).build()
                                .publishToRemote(remote, each);
                        return null;
                    } catch (Throwable t) {
                        return t;
                    }
                }));
            }
            start.countDown();
            for (Future<?> each : published) {
                each.get();
            }
            List<Throwable> failures = new ArrayList<>();
            for (Future<Throwable> each : divergent) {
                if (each.get() != null) {
                    failures.add(each.get());
                }
            }
            assertThat(failures).singleElement()
                    .isInstanceOf(MavenPublicationConflictException.class);
        }

        String metadata = new String(
                stored.get("/maven2/" + versions.getFirst().coordinate().metadataRelativePath()),
                StandardCharsets.UTF_8);
        for (MavenDescriptorArtifact each : versions) {
            assertThat(metadata).contains("<version>" + each.coordinate().version() + "</version>");
        }
    }

    @Test
    void everySnapshotSpellingMavenRecognizesIsRefused() {
        for (String snapshot : List.of(
                "1.0-SNAPSHOT", "1.0.SNAPSHOT", "1.0SNAPSHOT", "1.0-snapshot",
                "20240101.120000-1", "1.0-20240101.120000-1", "2.3.4-20991231.235959-17")) {
            assertThatThrownBy(() -> new MavenCoordinate("com.example", "snap", snapshot))
                    .as(snapshot)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("SNAPSHOT");
        }
        for (String release : List.of("1.0.0", "1.0-20240101", "1.0-20240101.1200-1", "1.0-rc-1")) {
            assertThat(new MavenCoordinate("com.example", "snap", release).version())
                    .isEqualTo(release);
        }
    }

    @Test
    void aSubjectCannotInjectManifestHeadersAndUnregisteredSetsClaimNoVersion() throws Exception {
        MavenDescriptorArtifact artifact = MavenDescriptorArtifact.fromDescriptorSet(
                new MavenCoordinate("com.example", "headers", "1.0.0"),
                "evil\r\nInjected-Header: yes,other@v9",
                descriptorSet("headers/v1/item.proto"),
                "headers/v1/item.proto");

        try (JarInputStream jar = new JarInputStream(
                new ByteArrayInputStream(artifact.jarBytes().toByteArray()))) {
            Manifest manifest = jar.getManifest();
            assertThat(manifest.getMainAttributes().getValue("Injected-Header")).isNull();
            assertThat(manifest.getMainAttributes().getValue("Protomolt-Subjects"))
                    .isEqualTo("evil%0D%0AInjected-Header: yes%2Cother%40v9@unregistered");
        }
        assertThat(artifact.subjects()).singleElement().satisfies(subject -> {
            assertThat(subject.registered()).isFalse();
            assertThat(subject.version())
                    .isEqualTo(MavenDescriptorArtifact.SubjectProvenance.UNREGISTERED);
        });
    }

    @Test
    void unreadableExistingMetadataFailsBeforeAnythingIsWritten() throws Exception {
        MavenCoordinate coord = new MavenCoordinate("com.example", "foreign-meta", "1.1.0");
        Path dir = tempDir.resolve("foreign-meta");
        Path metadata = dir.resolve(coord.metadataRelativePath());
        Files.createDirectories(metadata.getParent());
        Files.writeString(metadata, "<metadata><versioning><versions>"
                + "<version>1.0&amp;x</version></versions></versioning></metadata>");

        assertThatThrownBy(() -> MavenDescriptorPublisher.builder().build()
                .publishToDirectory(dir, artifact(coord, "foreign/v1/item.proto")))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("cannot be kept");
        assertThat(dir.resolve(coord.jarRelativePath())).doesNotExist();
        assertThat(dir.resolve(coord.pomRelativePath())).doesNotExist();
    }

    @Test
    void onlyActualPublishedVersionsCanSuppressMetadataRepair() throws Exception {
        var coord = new MavenCoordinate("com.example", "repair", "2.0");
        Path dir = tempDir.resolve("commented");
        Path metadata = dir.resolve(coord.metadataRelativePath());
        Files.createDirectories(metadata.getParent());
        Files.writeString(metadata, """
                <metadata modelVersion="1.1.0">
                  <version>9.0</version>
                  <versioning><versions>
                    <version>1.0</version>
                    <!-- <version>2.0</version> -->
                    <![CDATA[<version>3.0</version>]]>
                  </versions></versioning>
                </metadata>
                """);
        var publisher = MavenDescriptorPublisher.builder().build();
        var descriptor = artifact(coord, "repair/v1/item.proto");
        publisher.publishToDirectory(dir, descriptor);
        String repaired = Files.readString(metadata);
        assertThat(repaired).contains("<version>1.0</version>", "<version>2.0</version>")
                .doesNotContain("<!--", "3.0", "9.0");
        publisher.publishToDirectory(dir, descriptor);
        assertThat(Files.readString(metadata)).isEqualTo(repaired);
    }

    @Test
    void malformedOrUnsafeMetadataFailsBeforePublishing() throws Exception {
        var coord = new MavenCoordinate("com.example", "invalid", "2.0");
        Path dir = tempDir.resolve("invalid");
        Path metadata = dir.resolve(coord.metadataRelativePath());
        Files.createDirectories(metadata.getParent());
        var descriptor = artifact(coord, "invalid/v1/item.proto");
        for (String xml : List.of("<metadata><versioning>", "<other/>",
                "<!DOCTYPE metadata SYSTEM 'file:///not-readable'><metadata/>",
                "<metadata><versioning><versions><version><bad/></version></versions></versioning></metadata>",
                "<metadata>" + "<x>".repeat(100) + "</x>".repeat(100) + "</metadata>")) {
            Files.writeString(metadata, xml);
            assertThatThrownBy(() -> MavenDescriptorPublisher.builder().build()
                    .publishToDirectory(dir, descriptor)).isInstanceOf(RegistryStoreException.class);
            assertThat(dir.resolve(coord.jarRelativePath())).doesNotExist();
            assertThat(dir.resolve(coord.pomRelativePath())).doesNotExist();
            assertThat(Files.readString(metadata)).isEqualTo(xml);
        }
    }

    @Test
    void anAttributedVersionElementFailsBeforeAnythingIsWritten() throws Exception {
        MavenCoordinate coord = new MavenCoordinate("com.example", "attributed-meta", "1.1.0");
        Path dir = tempDir.resolve("attributed-meta");
        Path metadata = dir.resolve(coord.metadataRelativePath());
        Files.createDirectories(metadata.getParent());
        Files.writeString(metadata, "<metadata><versioning><versions>"
                + "<version xml:space=\"preserve\">1.0.0</version></versions></versioning></metadata>");

        assertThatThrownBy(() -> MavenDescriptorPublisher.builder().build()
                .publishToDirectory(dir, artifact(coord, "attributed/v1/item.proto")))
                .isInstanceOf(RegistryStoreException.class)
                .hasMessageContaining("cannot be kept");
        assertThat(dir.resolve(coord.jarRelativePath())).doesNotExist();
        assertThat(dir.resolve(coord.pomRelativePath())).doesNotExist();
        assertThat(Files.readString(metadata)).contains("xml:space");
    }

    @Test
    void anExplicitPromotionIteratesItsSubjectsInSortedOrder() {
        ScopedSchemaRegistryStore.ScopePromotionRequest request =
                ScopedSchemaRegistryStore.ScopePromotionRequest.selectedSubjects(
                        "team-a", List.of("c.proto", "a.proto", "b.proto"));
        assertThat(request.subjects()).containsExactly("a.proto", "b.proto", "c.proto");
    }

    private static MavenDescriptorArtifact artifact(MavenCoordinate coordinate, String file) {
        return MavenDescriptorArtifact.fromDescriptorSet(
                coordinate, file, descriptorSet(file), file);
    }

    /** One message in one file, built by hand so no compiler takes part in the bytes. */
    private static ByteString descriptorSet(String file) {
        return FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName(file)
                        .setPackage("golden.v1")
                        .setSyntax("proto3")
                        .addMessageType(DescriptorProto.newBuilder()
                                .setName("Item")
                                .addField(FieldDescriptorProto.newBuilder()
                                        .setName("id")
                                        .setNumber(1)
                                        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                                        .setType(FieldDescriptorProto.Type.TYPE_STRING))))
                .build()
                .toByteString();
    }

    private void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getRawPath();
        String method = exchange.getRequestMethod();
        if ("PUT".equals(method)) {
            byte[] body;
            try (InputStream in = exchange.getRequestBody()) {
                body = in.readAllBytes();
            }
            if (failPuts.contains(path)) {
                exchange.sendResponseHeaders(500, -1);
            } else {
                stored.put(path, body);
                exchange.sendResponseHeaders(201, -1);
            }
            exchange.close();
            return;
        }
        byte[] existing = stored.get(path);
        if (!"GET".equals(method) || existing == null) {
            exchange.sendResponseHeaders("GET".equals(method) ? 404 : 405, -1);
            exchange.close();
            return;
        }
        exchange.sendResponseHeaders(200, existing.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(existing);
        }
    }
}
