import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * MirrorFront.java must pass on what the mirror serves, remember the release paths that no upstream has, and answer
 * those from memory: always with the exact cache key, otherwise only when upstream refuses.
 */
class MirrorFrontTest {
    private static final Path FRONT = Path.of(".github", "actions", "public-maven-cache", "MirrorFront.java");
    private static final String FOUND = "/releases/a/b/1.0/b-1.0.pom";
    private static final String MISSING = "/releases/a/b/1.0/b-1.0.jar";
    private static final String REFUSED = "/releases/a/c/1.0/c-1.0.jar";
    private static final String METADATA = "/releases/a/b/maven-metadata.xml";

    /** The status that the stand-in mirror gives each path, and how often it was asked. */
    private static final Map<String, Integer> STATUS = new ConcurrentHashMap<>();
    private static final Map<String, Integer> ASKED = new ConcurrentHashMap<>();

    public static void main(String[] args) throws Exception {
        var directory = Files.createTempDirectory("mirror-front-test");
        var mirror = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mirror.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            ASKED.merge(path, 1, Integer::sum);
            int status = STATUS.getOrDefault(path, 200);
            byte[] body = ("body of " + path).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("ETag", "\"tag\"");
            if (exchange.getRequestMethod().equals("HEAD")) {
                exchange.getResponseHeaders().set("Content-Length", Integer.toString(body.length));
                exchange.sendResponseHeaders(status, -1);
            } else {
                exchange.sendResponseHeaders(status, body.length);
                exchange.getResponseBody().write(body);
            }
            exchange.close();
        });
        mirror.start();
        try {
            int port = mirror.getAddress().getPort();
            var first = directory.resolve("first");
            STATUS.put(MISSING, 404);
            STATUS.put(METADATA, 404);
            STATUS.put(REFUSED, 429);
            try (var front = new Front(port, first, directory.resolve("none"), false)) {
                front.expect("GET", FOUND, 200);
                front.expect("HEAD", FOUND, 200);
                front.expect("HEAD", MISSING, 404);
                front.expect("GET", MISSING, 404);
                front.expect("GET", METADATA, 404);
                front.expect("HEAD", REFUSED, 429);
            }
            expectRecord(first, List.of(MISSING));

            // Not the exact key: upstream is asked, and only its refusal falls back to what is known.
            var second = directory.resolve("second");
            STATUS.put(MISSING, 429);
            try (var front = new Front(port, second, first, false)) {
                ASKED.clear();
                front.expect("HEAD", MISSING, 404);
                front.expect("HEAD", REFUSED, 429);
                expectAsked(MISSING, 1);
            }
            expectRecord(second, List.of(MISSING));
            STATUS.put(MISSING, 200);
            var third = directory.resolve("third");
            try (var front = new Front(port, third, first, false)) {
                front.expect("GET", MISSING, 200);
            }
            expectRecord(third, List.of());

            // The exact key: no request leaves for a known path.
            try (var front = new Front(port, directory.resolve("fourth"), first, true)) {
                ASKED.clear();
                front.expect("HEAD", MISSING, 404);
                front.expect("GET", FOUND, 200);
                expectAsked(MISSING, 0);
                expectAsked(FOUND, 1);
            }
        } finally {
            mirror.stop(0);
            try (var files = Files.walk(directory)) {
                for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(file);
                }
            }
        }
    }

    private static void expectAsked(String path, int times) {
        if (ASKED.getOrDefault(path, 0) != times) {
            throw new AssertionError("Expected " + times + " requests for " + path + " but saw " + ASKED);
        }
    }

    private static void expectRecord(Path record, List<String> paths) throws Exception {
        List<String> actual = Files.exists(record) ? Files.readAllLines(record) : List.of();
        if (!actual.equals(paths)) {
            throw new AssertionError("Expected the record " + paths + " but was " + actual);
        }
    }

    /** One running front. */
    private static final class Front implements AutoCloseable {
        private final HttpClient client =
                HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build();
        private final Process process;
        private final int port;

        Front(int mirrorPort, Path record, Path known, boolean exact) throws Exception {
            try (var free = new ServerSocket(0)) {
                port = free.getLocalPort();
            }
            process = new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                            source().toString(),
                            Integer.toString(port),
                            Integer.toString(mirrorPort),
                            record.toString(),
                            known.toString(),
                            Boolean.toString(exact))
                    .inheritIO()
                    .start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (true) {
                try {
                    send("HEAD", "/ready");
                    return;
                } catch (java.net.ConnectException e) {
                    if (!process.isAlive() || System.nanoTime() > deadline) {
                        throw new AssertionError("The front did not start", e);
                    }
                    Thread.sleep(100);
                }
            }
        }

        private HttpResponse<String> send(String method, String path) throws Exception {
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                    .method(method, HttpRequest.BodyPublishers.noBody())
                    .build();
            return client.send(request, HttpResponse.BodyHandlers.ofString());
        }

        void expect(String method, String path, int status) throws Exception {
            var response = send(method, path);
            if (response.statusCode() != status) {
                throw new AssertionError(
                        method + " " + path + ": expected " + status + " but was " + response.statusCode());
            }
            if (status != 200) {
                return;
            }
            String body = "body of " + path;
            boolean head = method.equals("HEAD");
            if (!response.body().equals(head ? "" : body)
                    || response.headers().firstValueAsLong("content-length").orElse(-1) != body.length()
                    || !response.headers().firstValue("etag").orElse("").equals("\"tag\"")) {
                throw new AssertionError(method + " " + path + " was not passed on whole: " + response.headers().map()
                        + " " + response.body());
            }
        }

        @Override
        public void close() throws Exception {
            process.destroy();
            process.waitFor();
        }
    }

    /** Finds the source from the working directory or any parent, so the check runs from anywhere in the checkout. */
    private static Path source() {
        Path start = Path.of("").toAbsolutePath();
        for (Path dir = start; dir != null; dir = dir.getParent()) {
            if (Files.isRegularFile(dir.resolve(FRONT))) {
                return dir.resolve(FRONT);
            }
        }
        throw new AssertionError("No " + FRONT + " in " + start + " or any parent; run this check inside the repository");
    }
}
