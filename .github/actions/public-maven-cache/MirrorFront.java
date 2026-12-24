import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;

/**
 * Stands before the job-local mirror and remembers which release paths no upstream has.
 *
 * <p>Gradle asks for files that do not exist, such as the jar of every plugin marker. The mirror stores what
 * upstream serves but not what it lacks, so even a full cache asks Central for those paths in every run. A
 * throttled Central answers 429 instead of 404, and Gradle then gives up on the repository.
 *
 * <p>Arguments: port, mirror port, file to record missing paths in, file with the paths known from the restored
 * cache, and whether that cache has the exact key. With the exact key a known path is answered 404 without asking.
 * Otherwise upstream is asked again, and the known answer is used only when it refuses.
 */
class MirrorFront {
    private static final String RELEASES = "/releases/";
    private static final Set<String> CONNECTION_HEADERS =
            Set.of("connection", "content-length", "date", "keep-alive", "transfer-encoding");

    private final HttpClient client = HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build();
    private final Set<String> recorded = ConcurrentHashMap.newKeySet();
    private final URI mirror;
    private final Path record;
    private final Set<String> known;
    private final boolean exact;

    private MirrorFront(int mirrorPort, Path record, Set<String> known, boolean exact) {
        this.mirror = URI.create("http://127.0.0.1:" + mirrorPort);
        this.record = record;
        this.known = known;
        this.exact = exact;
    }

    public static void main(String[] args) throws IOException {
        var knownFile = Path.of(args[3]);
        Set<String> known = Files.exists(knownFile) ? Set.copyOf(Files.readAllLines(knownFile)) : Set.of();
        var front = new MirrorFront(
                Integer.parseInt(args[1]), Path.of(args[2]), known, Boolean.parseBoolean(args[4]));
        var address = new InetSocketAddress(InetAddress.getByName("127.0.0.1"), Integer.parseInt(args[0]));
        var server = HttpServer.create(address, 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", front::handle);
        server.start();
        System.out.println("MirrorFront | listening on " + server.getAddress().getPort() + ", known missing paths: "
                + known.size());
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String method = exchange.getRequestMethod();
            if (!method.equals("GET") && !method.equals("HEAD")) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            String path = exchange.getRequestURI().getRawPath();
            boolean canBeMissing = path.startsWith(RELEASES) && isImmutable(path);
            if (canBeMissing && exact && known.contains(path)) {
                answerMissing(exchange, path);
                return;
            }
            var request = HttpRequest.newBuilder(mirror.resolve(exchange.getRequestURI().toString()))
                    .method(method, HttpRequest.BodyPublishers.noBody())
                    .build();
            HttpResponse<InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            try (InputStream body = response.body()) {
                int status = response.statusCode();
                if (canBeMissing && status == 404) {
                    remember(path);
                } else if (canBeMissing && (status == 429 || status >= 500) && known.contains(path)) {
                    answerMissing(exchange, path);
                    return;
                }
                forward(exchange, response, body, method.equals("HEAD"));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for the mirror", e);
        }
    }

    /** A published release never changes. Metadata and snapshots do, so their absence is not remembered. */
    private static boolean isImmutable(String path) {
        return !path.endsWith("/")
                && !path.substring(path.lastIndexOf('/') + 1).startsWith("maven-metadata")
                && !path.contains("-SNAPSHOT");
    }

    private void answerMissing(HttpExchange exchange, String path) throws IOException {
        remember(path);
        System.out.println("MirrorFront | known to be missing: " + path);
        exchange.sendResponseHeaders(404, -1);
    }

    private void remember(String path) throws IOException {
        if (recorded.add(path)) {
            synchronized (recorded) {
                Files.write(record, List.of(path), StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
        }
    }

    private static void forward(
            HttpExchange exchange, HttpResponse<InputStream> response, InputStream body, boolean head)
            throws IOException {
        response.headers().map().forEach((name, values) -> {
            if (!CONNECTION_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
                exchange.getResponseHeaders().put(name, values);
            }
        });
        long length = response.headers().firstValueAsLong("content-length").orElse(-1);
        if (head) {
            if (length >= 0) {
                exchange.getResponseHeaders().set("Content-Length", Long.toString(length));
            }
            exchange.sendResponseHeaders(response.statusCode(), -1);
            return;
        }
        // For the JDK server 0 means chunked and -1 means no body.
        exchange.sendResponseHeaders(response.statusCode(), length > 0 ? length : length == 0 ? -1 : 0);
        if (length != 0) {
            body.transferTo(exchange.getResponseBody());
        }
    }
}
