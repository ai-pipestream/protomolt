package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Stands between a host and its coordinator: passes MCP requests on, and answers chosen ones with a
 * failure instead.
 */
final class LossyLink implements AutoCloseable {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final List<String> PASSED_ON =
            List.of("Content-Type", "Accept", "Authorization", "Mcp-Session-Id", "MCP-Protocol-Version");

    private final URI coordinator;
    private final HttpClient client = HttpClient.newHttpClient();
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final List<Rule> rules = new CopyOnWriteArrayList<>();
    private final Map<String, Runnable> before = new ConcurrentHashMap<>();
    private final Set<String> unanswered = ConcurrentHashMap.newKeySet();
    private final List<String> calls = new CopyOnWriteArrayList<>();
    private final List<String> bodies = new CopyOnWriteArrayList<>();
    private final AtomicInteger lost = new AtomicInteger();
    private final HttpServer server;
    private volatile Budget budget;

    private record Answer(int status, String body, Duration delay) {
        Answer(int status, String body) {
            this(status, body, Duration.ZERO);
        }
    }

    /** Answers the next {@code left} requests whose body holds {@code text}. */
    private record Rule(String text, Answer answer, AtomicInteger left) {
        boolean takes(String body) {
            return body.contains(text) && left.getAndUpdate(now -> Math.max(0, now - 1)) > 0;
        }
    }

    /** Admits a number of calls per window, as the coordinator's request budgets do. */
    private static final class Budget {
        private final int calls;
        private final long window;
        private long start;
        private int admitted;

        Budget(int calls, Duration window) {
            this.calls = calls;
            this.window = window.toNanos();
        }

        synchronized boolean admits() {
            long now = System.nanoTime();
            if (admitted == 0 || now - start >= window) {
                start = now;
                admitted = 0;
            }
            if (admitted == calls) {
                return false;
            }
            admitted++;
            return true;
        }
    }

    LossyLink(URI coordinator) throws IOException {
        this.coordinator = coordinator;
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(workers);
        server.createContext("/", this::pass);
        server.start();
    }

    URI endpoint() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + coordinator.getPath());
    }

    /** Answers 503 to every request whose body holds {@code text}, until {@link #restore()}. */
    void lose(String text) {
        lose(text, 503, Integer.MAX_VALUE);
    }

    /** Answers {@code status} to the next {@code times} requests whose body holds {@code text}. */
    void lose(String text, int status, int times) {
        rules.add(new Rule(text, new Answer(status, ""), new AtomicInteger(times)));
    }

    /** Answers {@code status} to the next request whose body holds {@code text}, but only after a while. */
    void loseLate(String text, int status, Duration delay) {
        rules.add(new Rule(text, new Answer(status, "", delay), new AtomicInteger(1)));
    }

    /** Fails the next {@code times} tool calls whose body holds {@code text} with this error code. */
    void failTool(String text, String code, int times) {
        rules.add(new Rule(text, toolFailure(code), new AtomicInteger(times)));
    }

    /** Answers the next {@code times} requests whose body holds {@code text} with this JSON-RPC error. */
    void failRequest(String text, int code, int times) {
        rules.add(new Rule(text, new Answer(200, "{\"error\":{\"code\":" + code
                + ",\"message\":\"MCP session is closed\"}}"), new AtomicInteger(times)));
    }

    /** Answers the next {@code times} tool calls whose body holds {@code text} with this content. */
    void answerTool(String text, String structuredContent, int times) {
        rules.add(new Rule(text, new Answer(200, "{\"result\":{\"structuredContent\":"
                + structuredContent + "}}"), new AtomicInteger(times)));
    }

    /** Passes the next request whose body holds {@code text} on, and loses the answer. */
    void loseAnswer(String text) {
        unanswered.add(text);
    }

    /** Runs {@code action} before it answers or passes on a request whose body holds {@code text}. */
    void before(String text, Runnable action) {
        before.put(text, action);
    }

    /**
     * From now on admits {@code calls} frames per {@code window}. The coordinator counts every call,
     * but the watch of a test host polls so often that it alone would use up any budget.
     */
    void budget(int calls, Duration window) {
        budget = new Budget(calls, window);
    }

    /** Passes everything on again. */
    void restore() {
        rules.clear();
        budget = null;
    }

    /** How many requests of the host held {@code text} so far, passed on or not. */
    long sent(String text) {
        return bodies.stream().filter(body -> body.contains(text)).count();
    }

    /** How many requests were not passed on so far. */
    int lost() {
        return lost.get();
    }

    /** How many calls of {@code tool} the host sent so far, passed on or not. */
    long calls(String tool) {
        return calls.stream().filter(tool::equals).count();
    }

    private static Answer toolFailure(String code) {
        return new Answer(200, "{\"result\":{\"isError\":true,\"structuredContent\":"
                + "{\"error\":\"" + code + "\",\"message\":\"not now\"}}}");
    }

    private Answer ownAnswer(String body) throws IOException {
        bodies.add(body);
        JsonNode request = MAPPER.readTree(body);
        if ("tools/call".equals(request.path("method").asText())) {
            calls.add(request.path("params").path("name").asText());
        }
        before.forEach((text, action) -> {
            if (body.contains(text)) {
                action.run();
            }
        });
        for (Rule rule : rules) {
            if (rule.takes(body)) {
                return rule.answer();
            }
        }
        Budget now = budget;
        boolean frame = request.path("params").path("arguments").has("idempotencyKey");
        return frame && now != null && !now.admits() ? toolFailure("resource-exhausted") : null;
    }

    private void pass(HttpExchange exchange) throws IOException {
        try (exchange) {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            Answer own = ownAnswer(body);
            if (own != null) {
                Thread.sleep(own.delay());
                lost.incrementAndGet();
                answer(exchange, own.status(), own.body().getBytes(StandardCharsets.UTF_8));
                return;
            }
            var request = HttpRequest.newBuilder(coordinator)
                    .method(exchange.getRequestMethod(), HttpRequest.BodyPublishers.ofString(body));
            for (String name : PASSED_ON) {
                String value = exchange.getRequestHeaders().getFirst(name);
                if (value != null) {
                    request.header(name, value);
                }
            }
            HttpResponse<byte[]> response =
                    client.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
            if (unanswered.removeIf(body::contains)) {
                lost.incrementAndGet();
                answer(exchange, 503, new byte[0]);
                return;
            }
            for (String name : PASSED_ON) {
                response.headers().firstValue(name)
                        .ifPresent(value -> exchange.getResponseHeaders().set(name, value));
            }
            answer(exchange, response.statusCode(), response.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while passing a request on", e);
        }
    }

    private static void answer(HttpExchange exchange, int status, byte[] body) throws IOException {
        exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        if (body.length > 0) {
            exchange.getResponseBody().write(body);
        }
    }

    @Override
    public void close() {
        server.stop(0);
        workers.shutdownNow();
        client.shutdownNow();
    }
}
