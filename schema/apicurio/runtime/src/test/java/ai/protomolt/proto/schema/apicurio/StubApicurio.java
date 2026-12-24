package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.IntFunction;
import java.util.stream.Stream;

/**
 * An Apicurio v3 endpoint with fixed answers. It records every request, answers 404 for what it
 * does not hold, and accepts every registration, so an unwanted one is seen and not refused.
 */
final class StubApicurio implements AutoCloseable {

    static final OutboundChannelPolicy LOOPBACK = OutboundAllowedCidrs.policy("127.0.0.0/8,::1/128", "test");
    static final String API = "/apis/registry/v3";

    private static final Answer NOT_FOUND = new Answer(404, "{\"status\":404}", null);

    private record Answer(int status, String body, String location) {
    }

    /** The method and the path of each request, without the base path of the API. */
    final List<String> requests = new CopyOnWriteArrayList<>();
    /** The path and the query of each request that has a query. */
    final List<String> queries = new CopyOnWriteArrayList<>();

    private final Map<String, Deque<Answer>> answers = new ConcurrentHashMap<>();
    private final Map<String, IntFunction<String>> lists = new ConcurrentHashMap<>();
    private final HttpServer server;
    private volatile Answer registered =
            new Answer(200, "{\"version\":{\"version\":\"2\",\"globalId\":2}}", null);

    StubApicurio() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            String path = exchange.getRequestURI().getPath();
            int api = path.indexOf(API);
            path = api < 0 ? path : path.substring(api + API.length());
            requests.add(exchange.getRequestMethod() + " " + path);
            if (exchange.getRequestURI().getQuery() != null) {
                queries.add(path + "?" + exchange.getRequestURI().getQuery());
            }
            String page = laterPage(exchange.getRequestURI());
            Answer answer;
            if ("POST".equals(exchange.getRequestMethod())) {
                answer = registered;
            } else if (lists.containsKey(path)) {
                int offset = page.isEmpty() ? 0 : Integer.parseInt(page.substring("?offset=".length()));
                answer = new Answer(200, lists.get(path).apply(offset), null);
            } else {
                answer = next(path + page);
            }
            byte[] body = answer.body().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            if (answer.location() != null) {
                exchange.getResponseHeaders().set("Location", answer.location());
            }
            exchange.sendResponseHeaders(answer.status(), body.length == 0 ? -1 : body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
    }

    private Answer next(String path) {
        Deque<Answer> left = answers.get(path);
        if (left == null) {
            return NOT_FOUND;
        }
        return left.size() > 1 ? left.removeFirst() : left.getFirst();
    }

    /** {@code ?offset=N} for a page after the first one, else empty. */
    private static String laterPage(URI uri) {
        String query = uri.getQuery() == null ? "" : uri.getQuery();
        return Stream.of(query.split("&"))
                .filter(part -> part.startsWith("offset=") && !part.equals("offset=0"))
                .map("?"::concat).findFirst().orElse("");
    }

    /** Answers a path, or a later page of it when {@code path} ends with {@code ?offset=N}. */
    void answers(String path, String body) {
        answers(path, 200, body);
    }

    void answers(String path, int status, String body) {
        answers.put(path, new ConcurrentLinkedDeque<>(List.of(new Answer(status, body, null))));
    }

    /** Answers a path with one body after the other, or 404 for a null. The last one stays. */
    void answersInTurn(String path, String... bodies) {
        answers.put(path, new ConcurrentLinkedDeque<>(
                Stream.of(bodies).map(body -> body == null ? NOT_FOUND : new Answer(200, body, null)).toList()));
    }

    /** Answers each page of a list with the body for its offset. */
    void lists(String path, IntFunction<String> page) {
        lists.put(path, page);
    }

    /** Answers every registration with this body. */
    void registersWith(String body) {
        registered = new Answer(200, body, null);
    }

    void answersNoMore(String path) {
        answers.remove(path);
    }

    void redirects(String path, String location) {
        answers.put(path, new ConcurrentLinkedDeque<>(List.of(new Answer(302, "", location))));
    }

    /** Holds version 1 of an artifact with this text and this JSON list of references. */
    void holdsVersion(String group, String artifact, String text, String references) {
        String versions = "/groups/" + group + "/artifacts/" + artifact + "/versions";
        answers(versions, "{\"count\":1,\"versions\":[{\"version\":\"1\",\"globalId\":1,"
                + "\"artifactType\":\"PROTOBUF\"}]}");
        answers(versions + "/branch=latest", "{\"version\":\"1\",\"globalId\":1}");
        answers(versions + "/1/content", text);
        answers(versions + "/1/references", references);
    }

    List<String> registrations() {
        return requests.stream().filter(request -> !request.startsWith("GET ")).toList();
    }

    String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    ApicurioFederationPeer peer(String group) {
        return ApicurioFederationPeer.builder()
                .registryUrl(url())
                .groupId(group)
                .outboundPolicy(LOOPBACK)
                .build();
    }

    ApicurioDescriptorLoader loader(String group) {
        return ApicurioDescriptorLoader.builder()
                .registryUrl(url())
                .groupId(group)
                .outboundPolicy(LOOPBACK)
                .build();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
