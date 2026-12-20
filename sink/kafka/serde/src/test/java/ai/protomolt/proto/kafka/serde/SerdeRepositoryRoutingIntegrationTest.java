package ai.protomolt.proto.kafka.serde;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end check that {@code gradle/public-maven.init.gradle} rewrites {@code mavenCentral()} to
 * {@code PROTOMOLT_PUBLIC_MAVEN_URL} while leaving {@code :protomolt-kafka-serde}'s exclusive
 * Confluent repository intact, so Confluent-only coordinates never hit the Central mirror and stock
 * {@code org.apache.kafka:kafka-clients} coordinates never hit {@code packages.confluent.io}.
 *
 * <p>The check runs a nested {@code ./gradlew} build against two loopback stubs. The nested build
 * shares the outer build's Gradle user home ({@code GRADLE_USER_HOME} or {@code ~/.gradle}); the
 * Central stub serves whatever that home's module cache already holds and fetches everything else
 * live from Maven Central and the Plugin Portal (or from {@code PROTOMOLT_PUBLIC_MAVEN_URL} when
 * the outer build was given a mirror). It therefore needs a warm Gradle cache or network access,
 * within a fixed 180 second budget, which is why it runs under {@code integrationTest} and not the
 * default {@code test} task.
 */
class SerdeRepositoryRoutingIntegrationTest {

    private static final String PUBLIC_MAVEN_ENV = "PROTOMOLT_PUBLIC_MAVEN_URL";
    private static final String CONFLUENT_STUB_ENV = "PROTOMOLT_TEST_CONFLUENT_STUB_URL";
    private static final String PROBE_VERSION_ENV = "PROTOMOLT_TEST_ROUTING_PROBE_VERSION";
    private static final String MAVEN_CENTRAL_URL = "https://repo.maven.apache.org/maven2";
    private static final String GRADLE_PLUGINS_URL = "https://plugins.gradle.org/m2";
    private static final Path INIT_SCRIPT = Path.of("gradle", "public-maven.init.gradle");
    private static final Path SERDE_BUILD = Path.of("sink", "kafka", "serde", "build.gradle");

    private static final String PROBE_INIT_SCRIPT = """
            gradle.projectsEvaluated { g ->
                def serde = g.rootProject.project(':protomolt-kafka-serde')
                serde.tasks.register('verifyConfluentRepositoryRouting') {
                    doLast {
                        def expectedMirror = URI.create(System.getenv('PROTOMOLT_PUBLIC_MAVEN_URL'))
                        def expectedConfluent = URI.create('https://packages.confluent.io/maven/')
                        def stubConfluent = URI.create(System.getenv('PROTOMOLT_TEST_CONFLUENT_STUB_URL'))
                        def probeVersion = System.getenv('PROTOMOLT_TEST_ROUTING_PROBE_VERSION')

                        def mavenRepos = serde.repositories.withType(MavenArtifactRepository).toList()
                        if (!mavenRepos.any { it.url == expectedMirror }) {
                            throw new GradleException(
                                    'Expected mavenCentral() rewritten to ' + expectedMirror + ', saw ' + mavenRepos*.url)
                        }
                        def confluentMatches = mavenRepos.findAll { it.url == expectedConfluent }
                        if (confluentMatches.size() != 1) {
                            throw new GradleException(
                                    'Expected one untouched Confluent repository at ' + expectedConfluent
                                    + ', saw ' + mavenRepos*.url)
                        }

                        def expectedKafka = g.rootProject.extensions.getByType(VersionCatalogsExtension)
                                .named('libs').findVersion('kafka').orElseThrow().requiredVersion
                        ['testCompileClasspath', 'testRuntimeClasspath'].each { cfgName ->
                            def forced = serde.configurations.getByName(cfgName).resolutionStrategy.forcedModules
                            if (!forced.any {
                                it.group == 'org.apache.kafka' && it.name == 'kafka-clients' && it.version == expectedKafka
                            }) {
                                throw new GradleException(
                                        cfgName + ' must force stock org.apache.kafka:kafka-clients:' + expectedKafka
                                        + ', saw ' + forced)
                            }
                        }

                        confluentMatches[0].url = stubConfluent

                        [
                            "io.confluent:kafka-protobuf-serializer:${probeVersion}",
                            "io.confluent:kafka-schema-registry-client:${probeVersion}",
                            "io.confluent.networking:cc-custom-dns-resolver:${probeVersion}",
                            "org.apache.kafka:kafka-clients:${probeVersion}-ccs",
                            "org.apache.kafka:kafka-clients:${probeVersion}"
                        ].each { coord ->
                            def dep = serde.dependencies.create(coord)
                            def cfg = serde.configurations.detachedConfiguration(dep)
                            cfg.transitive = false
                            cfg.resolutionStrategy.cacheDynamicVersionsFor(0, 'seconds')
                            cfg.resolutionStrategy.cacheChangingModulesFor(0, 'seconds')
                            // The probe coordinates exist nowhere, so every lookup ends unresolved and the
                            // lenient resolution only drives the HTTP requests. The test judges routing by
                            // what each stub recorded, never by Gradle's failure text: that text carries
                            // the probe UUID and the stubs' ephemeral ports, so it can contain any digits.
                            def unresolved = cfg.resolvedConfiguration.lenientConfiguration.unresolvedModuleDependencies
                            if (unresolved.size() != 1) {
                                throw new GradleException(
                                        'Expected exactly one unresolved probe for ' + coord + ', saw ' + unresolved)
                            }
                        }
                    }
                }
            }
            """;

    private record CentralMirrorContext(
            List<String> recordedRequests,
            String probeVersion,
            Path gradleFilesCache,
            HttpClient upstreamClient,
            List<String> upstreamBases,
            List<String> upstreamFailures) {
    }

    private record RoutingRunConfig(
            Path repoRoot,
            Path tempDir,
            String centralUrl,
            String confluentUrl,
            String probeVersion) {
    }

    @Test
    void routesConfluentCoordinatesExclusivelyAwayFromPublicMavenMirror() throws Exception {
        Path repoRoot = findRepositoryRoot();
        String probeVersion = "0.0.0-probe-" + UUID.randomUUID();
        List<String> centralRequests = new CopyOnWriteArrayList<>();
        List<String> confluentRequests = new CopyOnWriteArrayList<>();
        List<String> upstreamFailures = new CopyOnWriteArrayList<>();
        CentralMirrorContext centralContext = new CentralMirrorContext(
                centralRequests,
                probeVersion,
                resolveGradleFilesCache(),
                HttpClient.newBuilder()
                        .connectTimeout(Duration.ofSeconds(15))
                        .followRedirects(HttpClient.Redirect.NORMAL)
                        .build(),
                resolveUpstreamBases(),
                upstreamFailures);

        ExecutorService httpPool = Executors.newCachedThreadPool();
        HttpServer centralMirror = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        HttpServer confluentMirror = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        Path tempDir = Files.createTempDirectory("serde-repo-routing-");
        try {
            centralMirror.setExecutor(httpPool);
            centralMirror.createContext("/releases", exchange -> handleCentralRequest(exchange, centralContext));
            centralMirror.start();

            confluentMirror.setExecutor(httpPool);
            confluentMirror.createContext("/maven", exchange -> {
                String path = exchange.getRequestURI().getPath();
                confluentRequests.add(path);
                respondEmpty(exchange, isConfluentOnlyPath(path) ? 404 : 500);
            });
            confluentMirror.start();

            String centralUrl = "http://127.0.0.1:" + centralMirror.getAddress().getPort() + "/releases";
            String confluentUrl = "http://127.0.0.1:" + confluentMirror.getAddress().getPort() + "/maven/";
            runRoutingVerificationBuild(new RoutingRunConfig(
                    repoRoot, tempDir, centralUrl, confluentUrl, probeVersion), upstreamFailures);
            assertRecordedRouting(probeVersion, centralRequests, confluentRequests);
        } finally {
            centralMirror.stop(0);
            confluentMirror.stop(0);
            httpPool.shutdownNow();
            deleteRecursively(tempDir);
        }
    }

    private static List<String> resolveUpstreamBases() {
        String outerMirror = System.getenv(PUBLIC_MAVEN_ENV);
        return (outerMirror != null && !outerMirror.isBlank())
                ? List.of(stripTrailingSlash(outerMirror))
                : List.of(MAVEN_CENTRAL_URL, GRADLE_PLUGINS_URL);
    }

    private static void runRoutingVerificationBuild(RoutingRunConfig config, List<String> upstreamFailures)
            throws Exception {
        Path probeInit = config.tempDir().resolve("routing-probe.init.gradle");
        Path projectCache = config.tempDir().resolve("project-cache");
        Path emptyMavenLocal = config.tempDir().resolve("empty-m2");
        Files.writeString(probeInit, PROBE_INIT_SCRIPT, StandardCharsets.UTF_8);

        ProcessBuilder builder = new ProcessBuilder(
                config.repoRoot().resolve("gradlew").toString(),
                "--init-script", config.repoRoot().resolve(INIT_SCRIPT).toString(),
                "--init-script", probeInit.toString(),
                "--project-cache-dir", projectCache.toString(),
                "-Dmaven.repo.local=" + emptyMavenLocal,
                "-Dorg.gradle.internal.repository.max.tentatives=1",
                "--no-daemon",
                "--max-workers=2",
                "--console=plain",
                ":protomolt-kafka-serde:verifyConfluentRepositoryRouting");
        builder.directory(config.repoRoot().toFile());
        builder.redirectErrorStream(true);
        builder.environment().put(PUBLIC_MAVEN_ENV, config.centralUrl());
        builder.environment().put(CONFLUENT_STUB_ENV, config.confluentUrl());
        builder.environment().put(PROBE_VERSION_ENV, config.probeVersion());

        Process process = builder.start();
        ByteArrayOutputStream stdout = new ByteArrayOutputStream();
        Thread reader = Thread.ofVirtual().start(() -> {
            try (var in = process.getInputStream()) {
                in.transferTo(stdout);
            } catch (IOException ignored) {
                // Stream closes when the subprocess exits.
            }
        });
        boolean finished = process.waitFor(180, TimeUnit.SECONDS);
        if (!finished) {
            process.destroyForcibly();
            reader.join(5_000);
            throw new AssertionError(
                    "Gradle routing verification timed out; upstream fetch failures: " + upstreamFailures
                    + "\n" + stdout.toString(StandardCharsets.UTF_8));
        }
        reader.join(5_000);
        String output = stdout.toString(StandardCharsets.UTF_8);
        assertThat(process.exitValue())
                .as("Gradle routing verification exit code; upstream fetch failures: %s; output:\n%s",
                        upstreamFailures, output)
                .isZero();
    }

    private static void assertRecordedRouting(
            String probeVersion,
            List<String> centralRequests,
            List<String> confluentRequests) {
        String stockPathPrefix = "/releases/org/apache/kafka/kafka-clients/" + probeVersion + "/";
        String ccsPathPrefix = "/maven/org/apache/kafka/kafka-clients/" + probeVersion + "-ccs/";
        String serializerPrefix = "/maven/io/confluent/kafka-protobuf-serializer/" + probeVersion + "/";
        String registryPrefix = "/maven/io/confluent/kafka-schema-registry-client/" + probeVersion + "/";
        String subgroupPrefix = "/maven/io/confluent/networking/cc-custom-dns-resolver/" + probeVersion + "/";

        assertThat(centralRequests)
                .as("Central mirror requests must never include Confluent or -ccs coordinates")
                .noneMatch(SerdeRepositoryRoutingIntegrationTest::isConfluentOnlyPath)
                .anyMatch(path -> path.startsWith(stockPathPrefix));

        assertThat(confluentRequests)
                .as("Confluent repository must receive Confluent and -ccs lookups and never stock kafka-clients")
                .anyMatch(path -> path.startsWith(serializerPrefix))
                .anyMatch(path -> path.startsWith(registryPrefix))
                .anyMatch(path -> path.startsWith(subgroupPrefix))
                .anyMatch(path -> path.startsWith(ccsPathPrefix))
                .noneMatch(path -> path.startsWith("/maven/org/apache/kafka/kafka-clients/" + probeVersion + "/"));
    }

    private static void handleCentralRequest(HttpExchange exchange, CentralMirrorContext context) throws IOException {
        String path = exchange.getRequestURI().getPath();
        context.recordedRequests().add(path);
        if (isConfluentOnlyPath(path)) {
            respondEmpty(exchange, 429);
            return;
        }
        if (path.contains("/" + context.probeVersion() + "/") || !path.startsWith("/releases/")) {
            respondEmpty(exchange, 404);
            return;
        }
        String relativePath = path.substring("/releases/".length());
        byte[] cached = readFromLocalGradleCache(context.gradleFilesCache(), relativePath);
        if (cached != null) {
            respondBytes(exchange, 200, cached);
            return;
        }
        boolean upstreamFailed = false;
        for (String base : context.upstreamBases()) {
            URI upstream = URI.create(base + "/" + relativePath);
            try {
                HttpRequest request = HttpRequest.newBuilder(upstream)
                        .timeout(Duration.ofSeconds(20))
                        .GET()
                        .build();
                HttpResponse<byte[]> response = context.upstreamClient()
                        .send(request, HttpResponse.BodyHandlers.ofByteArray());
                if (response.statusCode() == 200) {
                    respondBytes(exchange, 200, response.body());
                    return;
                }
                if (response.statusCode() != 404) {
                    upstreamFailed = true;
                    context.upstreamFailures().add(upstream + " -> HTTP " + response.statusCode());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                respondEmpty(exchange, 502);
                return;
            } catch (IOException e) {
                // Remember why this upstream failed and try the next one; a real dependency that
                // ends up missing must not look like a plain 404 to the nested build.
                upstreamFailed = true;
                context.upstreamFailures().add(upstream + " -> " + e);
            }
        }
        // Every upstream answered 404: the file does not exist. Anything else is a fetch failure,
        // and 502 makes the nested build name it instead of reporting "could not find".
        respondEmpty(exchange, upstreamFailed ? 502 : 404);
    }

    private static byte[] readFromLocalGradleCache(Path filesCache, String relativePath) throws IOException {
        if (!Files.isDirectory(filesCache)) {
            return null;
        }
        boolean sha1Request = relativePath.endsWith(".sha1");
        String targetRel = sha1Request
                ? relativePath.substring(0, relativePath.length() - ".sha1".length())
                : relativePath;
        int fileSep = targetRel.lastIndexOf('/');
        if (fileSep <= 0) {
            return null;
        }
        int versionSep = targetRel.lastIndexOf('/', fileSep - 1);
        if (versionSep <= 0) {
            return null;
        }
        int artifactSep = targetRel.lastIndexOf('/', versionSep - 1);
        if (artifactSep <= 0) {
            return null;
        }
        String group = targetRel.substring(0, artifactSep).replace('/', '.');
        String artifact = targetRel.substring(artifactSep + 1, versionSep);
        String version = targetRel.substring(versionSep + 1, fileSep);
        String fileName = targetRel.substring(fileSep + 1);
        Path versionDir = filesCache.resolve(group).resolve(artifact).resolve(version);
        if (!Files.isDirectory(versionDir)) {
            return null;
        }
        try (Stream<Path> hashes = Files.list(versionDir)) {
            Path match = hashes
                    .map(dir -> dir.resolve(fileName))
                    .filter(Files::isRegularFile)
                    .findFirst()
                    .orElse(null);
            if (match == null) {
                return null;
            }
            byte[] content = Files.readAllBytes(match);
            if (!sha1Request) {
                return content;
            }
            try {
                byte[] digest = MessageDigest.getInstance("SHA-1").digest(content);
                return HexFormat.of().formatHex(digest).getBytes(StandardCharsets.US_ASCII);
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    private static Path resolveGradleFilesCache() {
        String configured = System.getenv("GRADLE_USER_HOME");
        Path home = (configured != null && !configured.isBlank())
                ? Path.of(configured)
                : Path.of(System.getProperty("user.home"), ".gradle");
        return home.resolve("caches").resolve("modules-2").resolve("files-2.1");
    }

    private static String stripTrailingSlash(String url) {
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }

    private static boolean isConfluentOnlyPath(String path) {
        return path.contains("/io/confluent/") || path.contains("-ccs/");
    }

    private static void respondEmpty(HttpExchange exchange, int status) throws IOException {
        try (exchange) {
            exchange.sendResponseHeaders(status, -1);
        }
    }

    private static void respondBytes(HttpExchange exchange, int status, byte[] body) throws IOException {
        try (exchange) {
            exchange.getResponseHeaders().set("Content-Length", Integer.toString(body.length));
            if ("HEAD".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(status, -1);
                return;
            }
            exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
            if (body.length > 0) {
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            }
        }
    }

    private static Path findRepositoryRoot() {
        Path start = Path.of("").toAbsolutePath();
        for (Path dir = start; dir != null; dir = dir.getParent()) {
            if (Files.isRegularFile(dir.resolve("gradlew"))
                    && Files.isRegularFile(dir.resolve(INIT_SCRIPT))
                    && Files.isRegularFile(dir.resolve(SERDE_BUILD))) {
                return dir;
            }
        }
        throw new AssertionError("Could not locate repository root from " + start);
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.deleteIfExists(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
                Files.deleteIfExists(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }
}
