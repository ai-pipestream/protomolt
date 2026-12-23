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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end check that {@code gradle/public-maven.init.gradle} rewrites {@code mavenCentral()} to
 * {@code PROTOMOLT_PUBLIC_MAVEN_URL} while leaving {@code :protomolt-kafka-serde}'s exclusive
 * Confluent repository intact. A nested {@code ./gradlew} build resolves the dependency graph of
 * every resolvable configuration of the module, without downloading artifacts, against two loopback stubs: one stands in for Central's mirror and answers 429 for any
 * Confluent path, the other for {@code packages.confluent.io}. The stubs' addresses change every
 * run and Gradle caches module metadata per repository, so the real dependency graph is looked up
 * anew even from a warm Gradle home.
 *
 * <p>Each configuration that sees an {@code io.confluent} module must select the stock
 * {@code kafka-clients} version, and Confluent's {@code -ccs} fork must never be requested.
 *
 * <p>The stubs serve what the module cache under {@code GRADLE_USER_HOME} (or {@code ~/.gradle})
 * already holds and fetch the rest live: from Confluent's repository, and from Maven Central and
 * the Plugin Portal (or {@code PROTOMOLT_PUBLIC_MAVEN_URL} when the outer build was given a
 * mirror). The outer build does not cache everything this check resolves, so it needs network
 * access even from a warm Gradle home, within a fixed 180 second budget. That is why it runs
 * under {@code integrationTest} and not the default {@code test} task.
 */
class SerdeRepositoryRoutingIntegrationTest {

    private static final String PUBLIC_MAVEN_ENV = "PROTOMOLT_PUBLIC_MAVEN_URL";
    private static final String CONFLUENT_STUB_ENV = "PROTOMOLT_TEST_CONFLUENT_STUB_URL";
    private static final String PROBE_VERSION_ENV = "PROTOMOLT_TEST_ROUTING_PROBE_VERSION";
    private static final String MAVEN_CENTRAL_URL = "https://repo.maven.apache.org/maven2";
    private static final String GRADLE_PLUGINS_URL = "https://plugins.gradle.org/m2";
    private static final String CONFLUENT_URL = "https://packages.confluent.io/maven";
    private static final Path INIT_SCRIPT = Path.of("gradle", "public-maven.init.gradle");
    private static final Path SERDE_BUILD = Path.of("sink", "kafka", "serde", "build.gradle");

    private static final String PROBE_INIT_SCRIPT = """
            import org.gradle.api.artifacts.result.UnresolvedDependencyResult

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
                        confluentMatches[0].url = stubConfluent

                        def confluentConfigurations = [] as Set
                        serde.configurations.findAll { it.canBeResolved }.each { cfg ->
                            def graph = cfg.incoming.resolutionResult
                            def unresolved = graph.allDependencies.findAll { it instanceof UnresolvedDependencyResult }
                            if (!unresolved.isEmpty()) {
                                throw new GradleException(
                                        cfg.name + ' has unresolved dependencies: ' + unresolved*.failure*.message,
                                        unresolved.first().failure)
                            }
                            def modules = graph.allComponents*.moduleVersion
                            if (!modules.any { it.group.startsWith('io.confluent') }) {
                                return
                            }
                            confluentConfigurations << cfg.name
                            def kafka = modules.findAll { it.group == 'org.apache.kafka' && it.name == 'kafka-clients' }
                            if (kafka*.version != [expectedKafka]) {
                                throw new GradleException(
                                        cfg.name + ' must select stock org.apache.kafka:kafka-clients:' + expectedKafka
                                        + ', saw ' + kafka)
                            }
                        }
                        def expectedConfigurations =
                                ['testCompileClasspath', 'testRuntimeClasspath', 'testCompileProtoPath'] as Set
                        if (!confluentConfigurations.containsAll(expectedConfigurations)) {
                            throw new GradleException('Expected io.confluent modules on ' + expectedConfigurations
                                    + ', saw them on ' + confluentConfigurations)
                        }

                        [
                            "io.confluent:kafka-protobuf-serializer:${probeVersion}",
                            "io.confluent:kafka-schema-registry-client:${probeVersion}",
                            "io.confluent.networking:cc-custom-dns-resolver:${probeVersion}",
                            "org.apache.kafka:kafka-clients:${probeVersion}",
                            "org.example.unrelated:routing-probe:${probeVersion}"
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

    private record StubContext(
            String pathPrefix,
            Predicate<String> refused,
            int refusedStatus,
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
        HttpClient upstreamClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(15))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
        StubContext centralContext = new StubContext("/releases/",
                SerdeRepositoryRoutingIntegrationTest::isConfluentOnlyPath, 429,
                centralRequests, probeVersion, resolveGradleFilesCache(), upstreamClient,
                resolveUpstreamBases(), upstreamFailures);
        StubContext confluentContext = new StubContext("/maven/",
                path -> !path.startsWith("/maven/io/confluent/"), 500,
                confluentRequests, probeVersion, resolveGradleFilesCache(), upstreamClient,
                List.of(CONFLUENT_URL), upstreamFailures);

        Path tempDir = Files.createTempDirectory("serde-repo-routing-");
        ExecutorService httpPool = Executors.newCachedThreadPool();
        List<HttpServer> stubs = new ArrayList<>();
        try {
            String centralUrl = startStub(stubs, httpPool, centralContext) + "/releases";
            String confluentUrl = startStub(stubs, httpPool, confluentContext) + "/maven/";
            runRoutingVerificationBuild(new RoutingRunConfig(
                    repoRoot, tempDir, centralUrl, confluentUrl, probeVersion),
                    centralRequests, confluentRequests, upstreamFailures);
            assertRecordedRouting(probeVersion, centralRequests, confluentRequests);
        } finally {
            stubs.forEach(stub -> stub.stop(0));
            httpPool.shutdownNow();
            deleteRecursively(tempDir);
        }
    }

    @Test
    void stopsEverythingATimedOutBuildStarted() throws Exception {
        assertStopsChildren("sleep 60 & wait", Duration.ofSeconds(1), false);
    }

    @Test
    void stopsChildrenThatOutliveTheNestedBuild() throws Exception {
        assertStopsChildren("sleep 60 & sleep 1", Duration.ofSeconds(30), true);
    }

    private static void assertStopsChildren(String script, Duration budget, boolean exitsByItself) throws Exception {
        Process parent = new ProcessBuilder("bash", "-c", script).start();
        Set<ProcessHandle> started = new HashSet<>();
        try {
            assertThat(awaitExit(parent, budget, started)).isEqualTo(exitsByItself);
            assertThat(started).as("a child still running").anyMatch(
                    handle -> handle.isAlive() && handle.pid() != parent.pid());
        } finally {
            stopAll(started);
        }
        assertThat(started).noneMatch(ProcessHandle::isAlive);
    }

    @Test
    void asksAThrottledUpstreamAgain() throws Exception {
        List<Integer> answers = new CopyOnWriteArrayList<>(List.of(429, 503, 200));
        HttpServer upstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        try (HttpClient client = HttpClient.newHttpClient()) {
            upstream.createContext("/", exchange -> respondEmpty(exchange, answers.removeFirst()));
            upstream.start();
            URI uri = URI.create("http://127.0.0.1:" + upstream.getAddress().getPort() + "/throttled.pom");

            assertThat(fetch(client, uri, Duration.ofMillis(1)).statusCode()).isEqualTo(200);
            assertThat(answers).as("answers not asked for").isEmpty();

            answers.addAll(List.of(404, 200));
            assertThat(fetch(client, uri, Duration.ofMillis(1)).statusCode()).as("a missing file is final").isEqualTo(404);
        } finally {
            upstream.stop(0);
        }
    }

    private static String startStub(List<HttpServer> stubs, ExecutorService httpPool, StubContext context)
            throws IOException {
        HttpServer stub = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        stubs.add(stub);
        stub.setExecutor(httpPool);
        stub.createContext("/", exchange -> handleRequest(exchange, context));
        stub.start();
        return "http://127.0.0.1:" + stub.getAddress().getPort();
    }

    private static List<String> resolveUpstreamBases() {
        String outerMirror = System.getenv(PUBLIC_MAVEN_ENV);
        return (outerMirror != null && !outerMirror.isBlank())
                ? List.of(stripTrailingSlash(outerMirror))
                : List.of(MAVEN_CENTRAL_URL, GRADLE_PLUGINS_URL);
    }

    private static void runRoutingVerificationBuild(
            RoutingRunConfig config,
            List<String> centralRequests,
            List<String> confluentRequests,
            List<String> upstreamFailures) throws Exception {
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
        AtomicReference<IOException> outputFailure = new AtomicReference<>();
        Thread reader = Thread.ofVirtual().start(() -> {
            try (var in = process.getInputStream()) {
                in.transferTo(stdout);
            } catch (IOException e) {
                outputFailure.set(e);
            }
        });
        boolean finished;
        Set<ProcessHandle> started = new HashSet<>();
        try {
            finished = awaitExit(process, Duration.ofSeconds(180), started);
            if (finished) {
                reader.join(5_000);
            }
        } finally {
            stopAll(started);
        }
        reader.join(5_000);
        String diagnostics = "upstream fetch failures: " + upstreamFailures
                + "; output read failure: " + outputFailure.get()
                + "; output:\n" + stdout.toString(StandardCharsets.UTF_8);
        if (!finished) {
            throw new AssertionError("Gradle routing verification timed out; " + diagnostics);
        }
        assertNoMisroutedRequest(centralRequests, confluentRequests, diagnostics);
        assertThat(outputFailure.get()).as("reading the nested build's output").isNull();
        assertThat(process.exitValue())
                .as("Gradle routing verification exit code; %s", diagnostics)
                .isZero();
    }

    /**
     * Waits for the process and records it and every descendant seen meanwhile. They must be recorded
     * while it runs: once it is gone, a surviving child such as the single-use daemon of
     * {@code --no-daemon} is no longer its descendant.
     */
    private static boolean awaitExit(Process process, Duration budget, Set<ProcessHandle> started)
            throws InterruptedException {
        started.add(process.toHandle());
        long deadline = System.nanoTime() + budget.toNanos();
        do {
            process.descendants().forEach(started::add);
            if (process.waitFor(100, TimeUnit.MILLISECONDS)) {
                return true;
            }
        } while (System.nanoTime() < deadline);
        process.descendants().forEach(started::add);
        return false;
    }

    /** Asks the processes to exit, since they share the Gradle user home, and kills any that have not after ten seconds. */
    private static void stopAll(Set<ProcessHandle> processes) {
        processes.forEach(ProcessHandle::destroy);
        awaitAll(processes);
        processes.forEach(ProcessHandle::destroyForcibly);
        awaitAll(processes);
    }

    private static void awaitAll(Set<ProcessHandle> processes) {
        CompletableFuture.allOf(processes.stream().map(ProcessHandle::onExit).toArray(CompletableFuture[]::new))
                .completeOnTimeout(null, 10, TimeUnit.SECONDS)
                .join();
    }

    /** Runs before the exit code check, since a misrouted request also fails the nested build. */
    private static void assertNoMisroutedRequest(
            List<String> centralRequests, List<String> confluentRequests, String diagnostics) {
        assertThat(centralRequests.stream().filter(SerdeRepositoryRoutingIntegrationTest::isConfluentOnlyPath))
                .as("Central mirror requests must never include Confluent or -ccs coordinates; %s", diagnostics)
                .isEmpty();
        assertThat(confluentRequests.stream().filter(path -> !path.startsWith("/maven/io/confluent/")))
                .as("Confluent repository must receive io.confluent lookups only; %s", diagnostics)
                .isEmpty();
    }

    private static void assertRecordedRouting(
            String probeVersion,
            List<String> centralRequests,
            List<String> confluentRequests) {
        String probe = "/" + probeVersion + "/";
        assertThat(centralRequests)
                .as("Central mirror must be asked for stock kafka-clients and the unrelated probe")
                .anyMatch(path -> path.startsWith("/releases/org/apache/kafka/kafka-clients" + probe))
                .anyMatch(path -> path.startsWith("/releases/org/example/unrelated/routing-probe" + probe));
        assertThat(confluentRequests)
                .as("Confluent repository must be asked for the probes and the real interop artifacts")
                .anyMatch(path -> path.startsWith("/maven/io/confluent/kafka-protobuf-serializer" + probe))
                .anyMatch(path -> path.startsWith("/maven/io/confluent/kafka-schema-registry-client" + probe))
                .anyMatch(path -> path.startsWith("/maven/io/confluent/networking/cc-custom-dns-resolver" + probe))
                .anyMatch(path -> path.startsWith("/maven/io/confluent/kafka-protobuf-serializer/")
                        && !path.contains(probe));
    }

    private static void handleRequest(HttpExchange exchange, StubContext context) throws IOException {
        String path = exchange.getRequestURI().getPath();
        context.recordedRequests().add(path);
        if (context.refused().test(path)) {
            respondEmpty(exchange, context.refusedStatus());
            return;
        }
        if (path.contains("/" + context.probeVersion() + "/") || !path.startsWith(context.pathPrefix())) {
            respondEmpty(exchange, 404);
            return;
        }
        String relativePath = path.substring(context.pathPrefix().length());
        byte[] cached = readFromLocalGradleCache(context.gradleFilesCache(), relativePath);
        if (cached != null) {
            respondBytes(exchange, 200, cached);
            return;
        }
        boolean upstreamFailed = false;
        for (String base : context.upstreamBases()) {
            URI upstream = URI.create(base + "/" + relativePath);
            try {
                HttpResponse<byte[]> response = fetch(context.upstreamClient(), upstream, Duration.ofSeconds(2));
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

    /** Asks a throttled or failing upstream up to three times; the last answer stands. */
    private static HttpResponse<byte[]> fetch(HttpClient client, URI upstream, Duration backoff)
            throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(upstream)
                .timeout(Duration.ofSeconds(20))
                .GET()
                .build();
        HttpResponse<byte[]> response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
        for (int retry = 1; retry <= 2 && isTransient(response.statusCode()); retry++) {
            Thread.sleep(backoff.multipliedBy(retry));
            response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
        }
        return response;
    }

    private static boolean isTransient(int status) {
        return status == 429 || status >= 500;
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
                if (exc != null) {
                    throw exc;
                }
                Files.deleteIfExists(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }
}
