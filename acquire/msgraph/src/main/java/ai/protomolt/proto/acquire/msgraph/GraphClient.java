package ai.protomolt.proto.acquire.msgraph;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient.Request;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient.Response;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A thin authorized client for the Microsoft Graph REST API: JSON in, JSON out, bearer token
 * from a supplier (so token refresh lives with {@link GraphAuth}, not here), and Graph's
 * throttling contract honored — 429/503 responses are retried after the server-directed
 * {@code Retry-After}. No Microsoft SDK: the surface this toolkit needs is a handful of
 * routes, and the whole client stays inspectable.
 */
public final class GraphClient {

    /** A Graph error, with the service's own code and message (client-relevant by design). */
    public static final class GraphApiException extends IOException {

        /** {@link #status()} for a failure Graph never expressed as an HTTP status. */
        public static final int NO_HTTP_STATUS = 0;

        private final int status;
        private final String code;
        private final String body;

        GraphApiException(int status, String code, String message) {
            this(status, code, message, "");
        }

        GraphApiException(int status, String code, String message, String body) {
            super("Graph " + (status == NO_HTTP_STATUS ? "operation" : Integer.toString(status))
                    + (code.isEmpty() ? "" : " (" + code + ")") + ": " + message);
            this.status = status;
            this.code = code;
            this.body = body;
        }

        /**
         * The HTTP status of the failing Graph response, or {@link #NO_HTTP_STATUS} when the
         * failure was not an HTTP one — an async operation that reported failure, or one this
         * client stopped waiting on. Both arrive over a 200 poll, so reporting 200 would name
         * a success.
         */
        public int status() {
            return status;
        }

        public String code() {
            return code;
        }

        /** Graph's full error response body; {@code innerError} often names the real cause. */
        public String body() {
            return body;
        }
    }

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_THROTTLE_RETRIES = 3;

    private final URI baseUrl;
    private final Supplier<String> bearer;
    private final OutboundHttpClient http;

    public GraphClient(Supplier<String> bearer) {
        this("https://graph.microsoft.com/v1.0", bearer);
    }

    /** {@code baseUrl} is overridable for tests and national-cloud endpoints. */
    public GraphClient(String baseUrl, Supplier<String> bearer) {
        this(baseUrl, bearer, new OutboundHttpClient(OutboundAllowedCidrs.policyFromEnvironment()));
    }

    public GraphClient(String baseUrl, Supplier<String> bearer, OutboundHttpClient http) {
        this.baseUrl = URI.create(GraphFiles.stripTrailingSlashes(
                Objects.requireNonNull(baseUrl, "baseUrl")));
        this.bearer = Objects.requireNonNull(bearer, "bearer");
        this.http = Objects.requireNonNull(http, "http");
    }

    public JsonNode get(String path) throws IOException, InterruptedException {
        return json(send(request("GET", path).build()));
    }

    public byte[] getBytes(String path) throws IOException, InterruptedException {
        return send(request("GET", path).build()).body();
    }

    public JsonNode post(String path, JsonNode body) throws IOException, InterruptedException {
        return json(sendJson("POST", path, body));
    }

    /** POST that answers 202 with a Location header (Graph's async operations). */
    public Optional<String> postAsync(String path, JsonNode body)
            throws IOException, InterruptedException {
        return Optional.ofNullable(sendJson("POST", path, body).firstHeader("Location"));
    }

    public JsonNode patch(String path, JsonNode body) throws IOException, InterruptedException {
        return json(sendJson("PATCH", path, body));
    }

    public JsonNode put(String path, JsonNode body) throws IOException, InterruptedException {
        return json(sendJson("PUT", path, body));
    }

    private Response sendJson(String method, String path, JsonNode body)
            throws IOException, InterruptedException {
        return send(request(method, path).header("content-type", "application/json")
                .bodyUtf8(body.toString()).build());
    }

    public JsonNode putBytes(String path, byte[] content, String contentType)
            throws IOException, InterruptedException {
        return json(send(request("PUT", path).header("content-type", contentType)
                .body(Objects.requireNonNull(content, "content")).build()));
    }

    public void delete(String path) throws IOException, InterruptedException {
        send(request("DELETE", path).build());
    }

    /** Follows an async-operation URL until it reports {@code completed} (or fails). */
    public JsonNode awaitOperation(String operationUrl, Duration timeout)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        // A monitor may be hosted outside Graph. Never acquire or forward a bearer for it.
        Request monitor = unsignedRequest("GET", resolve(operationUrl)).build();
        while (true) {
            JsonNode operation = json(send(monitor));
            String status = operation.path("status").asText("");
            if (status.equalsIgnoreCase("completed")) {
                return operation;
            }
            if (status.equalsIgnoreCase("failed")) {
                throw new GraphApiException(GraphApiException.NO_HTTP_STATUS, "operationFailed",
                        operation.path("error").path("message").asText("operation failed"),
                        operation.toString());
            }
            if (System.nanoTime() >= deadline) {
                throw new GraphApiException(GraphApiException.NO_HTTP_STATUS, "operationTimeout",
                        "Async operation still " + status + " after " + timeout);
            }
            Thread.sleep(Duration.ofSeconds(2));
        }
    }

    private URI resolve(String path) {
        URI reference = URI.create(path);
        if (reference.isAbsolute() || reference.getRawAuthority() != null) {
            return baseUrl.resolve(reference);
        }
        return URI.create(baseUrl + (path.startsWith("/") ? path : "/" + path));
    }

    private Request.Builder request(String method, String path) {
        URI uri = resolve(path);
        var origin = http.validateHttpUri(baseUrl);
        var target = http.validateHttpUri(uri);
        if (origin.tls() != target.tls() || origin.port() != target.port()
                || !origin.host().equalsIgnoreCase(target.host())) {
            throw new OutboundChannelPolicyException("Refusing cross-origin Graph URL");
        }
        return unsignedRequest(method, uri).header("authorization", "Bearer " + bearer.get());
    }

    private static Request.Builder unsignedRequest(String method, URI uri) {
        return Request.builder(method, uri)
                .connectTimeout(Duration.ofSeconds(20))
                .defaultTimeout(Duration.ofSeconds(60))
                .followRedirects(false);
    }

    /** Sends with Graph's throttling contract: 429/503 retried after Retry-After. */
    private Response send(Request req) throws IOException, InterruptedException {
        Response response = http.execute(req);
        int retries = 0;
        while ((response.statusCode() == 429 || response.statusCode() == 503)
                && retries < MAX_THROTTLE_RETRIES) {
            long waitSeconds = Optional.ofNullable(response.firstHeader("Retry-After"))
                    .map(Long::parseLong).orElse(2L);
            Thread.sleep(Duration.ofSeconds(Math.min(waitSeconds, 60)));
            response = http.execute(req);
            retries++;
        }
        if (response.statusCode() >= 400) {
            throw error(response.statusCode(), response.bodyUtf8());
        }
        return response;
    }

    private static JsonNode json(Response response) throws IOException {
        String body = response.bodyUtf8();
        if (body == null || body.isBlank()) {
            return JSON.createObjectNode();
        }
        return JSON.readTree(body);
    }

    private static GraphApiException error(int status, String body) {
        String code = "";
        String message = body == null ? "" : body;
        try {
            JsonNode node = JSON.readTree(body);
            code = node.path("error").path("code").asText("");
            message = node.path("error").path("message").asText(message);
        } catch (Exception ignored) {
            // not JSON; keep the raw body as the message
        }
        return new GraphApiException(status, code, message, body == null ? "" : body);
    }

    static ObjectNode object() {
        return JSON.createObjectNode();
    }
}
