package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.http.client.HttpRequests;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/** Minimal streamable-HTTP MCP client with a pooled connection, which is HTTP/2 over TLS. */
final class McpHttpClient implements AutoCloseable {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String PROTOCOL_VERSION = "2025-06-18";
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(40);
    /** The least time between two new sessions for an answer that can have another cause as well. */
    private static final Duration BETWEEN_REPLACEMENTS = Duration.ofMinutes(5);
    /** JSON-RPC: invalid request, invalid parameters. The server gives them for a closed session. */
    private static final Set<Integer> CLOSED_SESSION_CODES = Set.of(-32600, -32602);
    /** The tool error code of a used-up rate; the same limit is HTTP 429 on other surfaces. */
    private static final String RESOURCE_EXHAUSTED = "resource-exhausted";

    private final URI endpoint;
    private final Supplier<String> bearerToken;
    private final HttpClient http;
    private final Duration betweenReplacements;
    private final Duration requestTimeout;
    private final AtomicLong ids = new AtomicLong();

    private String sessionId;
    private String negotiatedVersion;
    /**
     * When a session that the server may still have was last given up for a tool. A tool that has
     * answered since is not in it.
     */
    private final Map<String, Long> replacedAt = new HashMap<>();

    McpHttpClient(URI endpoint, Supplier<String> bearerToken) {
        this(endpoint, bearerToken, BETWEEN_REPLACEMENTS);
    }

    McpHttpClient(URI endpoint, Supplier<String> bearerToken, Duration betweenReplacements) {
        this(endpoint, bearerToken, betweenReplacements, REQUEST_TIMEOUT);
    }

    McpHttpClient(URI endpoint, Supplier<String> bearerToken, Duration betweenReplacements, Duration requestTimeout) {
        this.endpoint = validateEndpoint(endpoint);
        this.bearerToken = Objects.requireNonNull(bearerToken, "bearer token supplier");
        this.betweenReplacements = betweenReplacements;
        this.requestTimeout = requestTimeout;
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_2)
                .connectTimeout(Duration.ofSeconds(10))
                .build();
    }

    /**
     * A second client for the same endpoint and credentials with its own MCP session, for a
     * caller that must not wait behind this client's calls, such as a long poll that runs
     * while a turn publishes progress.
     */
    McpHttpClient fork() {
        return new McpHttpClient(endpoint, bearerToken, betweenReplacements, requestTimeout);
    }

    static McpHttpClient usingTokenEnvironment(URI endpoint, String tokenEnvironment) {
        if (tokenEnvironment != null
                && !isTokenEnvironmentName(tokenEnvironment)) {
            throw new IllegalArgumentException("token environment name is invalid");
        }
        return new McpHttpClient(endpoint, () -> {
            if (tokenEnvironment == null) {
                return null;
            }
            String value = System.getenv(tokenEnvironment);
            if (value == null || value.isBlank()) {
                throw new AgentHostException(
                        "configured MCP token environment is unset");
            }
            return value;
        });
    }

    /**
     * The token environment variable grammar: 1 to 128 ASCII characters, an uppercase
     * letter first, then uppercase letters, digits or {@code '_'}.
     */
    static boolean isTokenEnvironmentName(String name) {
        int length = name.length();
        if (length < 1 || length > 128 || !HostText.isAsciiUpper(name.charAt(0))) {
            return false;
        }
        for (int i = 1; i < length; i++) {
            char c = name.charAt(i);
            if (!HostText.isAsciiUpper(c) && !HostText.isAsciiDigit(c) && c != '_') {
                return false;
            }
        }
        return true;
    }

    /**
     * Calls one tool, opening an MCP session first when there is none. A call that finds its
     * session gone forgets it, so the next call opens a new one. An answer that can also have
     * another cause, such as HTTP 400, does that at most once in {@link #BETWEEN_REPLACEMENTS} for
     * each tool, unless the tool has answered on the new session.
     *
     * @throws ToolRefusedException when the tool fails, or the body is too large for the server
     * @throws ThrottledException when the caller has used up a limit
     * @throws AgentHostException when the call did not get through or the server failed on it
     */
    synchronized ObjectNode callTool(String name, ObjectNode arguments) {
        Objects.requireNonNull(name, "tool name");
        Objects.requireNonNull(arguments, "tool arguments");
        ensureSession();
        ObjectNode params = MAPPER.createObjectNode();
        params.put("name", name);
        params.set("arguments", arguments);
        HttpResponse<String> response = send(request("tools/call", params), true);
        int status = response.statusCode();
        if (status != 200) {
            // The server has no such session.
            if (status == 404 || status == 410) {
                forgetSession();
            }
            // 400 is the answer to a protocol version that is not the one of the session, and 403
            // also the one to a session that belongs to an earlier credential.
            if (status == 400 || status == 403) {
                replaceSession(name);
            }
            if (status == 413) {
                throw new ToolRefusedException(
                        ToolRefusedException.BODY_TOO_LARGE, "MCP tool call returned HTTP 413");
            }
            throw httpFailure("MCP tool call", status);
        }
        JsonNode envelope = read(response.body());
        if (envelope.has("error")) {
            JsonNode error = envelope.path("error");
            if (CLOSED_SESSION_CODES.contains(error.path("code").asInt())) {
                forgetSession();
            }
            throw new AgentHostException("MCP tool call failed: "
                    + error.path("message").asText("unknown error"));
        }
        JsonNode result = envelope.path("result");
        if (result.path("isError").asBoolean()) {
            replacedAt.remove(name);
            JsonNode refusal = result.path("structuredContent");
            String code = refusal.path("error").asText("");
            String failure = "MCP tool '" + name + "' failed: "
                    + refusal.path("message").asText("tool rejected the command");
            throw RESOURCE_EXHAUSTED.equals(code)
                    ? new ThrottledException(failure)
                    : new ToolRefusedException(code, failure);
        }
        JsonNode structured = result.path("structuredContent");
        if (!structured.isObject()) {
            throw new AgentHostException("MCP tool '" + name
                    + "' returned no structured object");
        }
        replacedAt.remove(name);
        return (ObjectNode) structured;
    }

    private static AgentHostException httpFailure(String request, int status) {
        String failure = request + " returned HTTP " + status;
        return status == 429 ? new ThrottledException(failure) : new AgentHostException(failure);
    }

    synchronized void reconnect() {
        forgetSession();
        ensureSession();
    }

    private void ensureSession() {
        if (sessionId != null) {
            return;
        }
        ObjectNode params = MAPPER.createObjectNode();
        params.put("protocolVersion", PROTOCOL_VERSION);
        params.putObject("capabilities");
        params.putObject("clientInfo").put("name", "protomolt-agent-host")
                .put("version", "1");
        HttpResponse<String> initialized = send(request("initialize", params), false);
        if (initialized.statusCode() != 200) {
            throw httpFailure("MCP initialize", initialized.statusCode());
        }
        String nextSession = initialized.headers().firstValue("Mcp-Session-Id")
                .orElseThrow(() -> new AgentHostException(
                        "MCP initialize returned no session id"));
        JsonNode envelope = read(initialized.body());
        if (envelope.has("error")) {
            throw new AgentHostException("MCP initialize failed: "
                    + envelope.path("error").path("message").asText("unknown error"));
        }
        String version = envelope.path("result").path("protocolVersion").asText();
        if (version.isBlank()) {
            throw new AgentHostException("MCP initialize returned no protocol version");
        }
        sessionId = nextSession;
        negotiatedVersion = version;
        ObjectNode notification = MAPPER.createObjectNode();
        notification.put("jsonrpc", "2.0");
        notification.put("method", "notifications/initialized");
        HttpResponse<String> ready = send(notification, true);
        if (ready.statusCode() != 202) {
            forgetSession();
            throw httpFailure("MCP initialized notification", ready.statusCode());
        }
    }

    private ObjectNode request(String method, ObjectNode params) {
        ObjectNode request = MAPPER.createObjectNode();
        request.put("jsonrpc", "2.0");
        request.put("id", ids.incrementAndGet());
        request.put("method", method);
        request.set("params", params);
        return request;
    }

    private HttpResponse<String> send(ObjectNode body, boolean includeSession) {
        HttpRequest.Builder request = HttpRequests.newBuilder(endpoint)
                .timeout(requestTimeout)
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString()));
        if (includeSession && sessionId != null) {
            request.header("Mcp-Session-Id", sessionId);
            request.header("MCP-Protocol-Version", negotiatedVersion);
        }
        String token = bearerToken.get();
        if (token != null && !token.isBlank()) {
            request.header("Authorization", "Bearer " + token);
        }
        try {
            return HttpRequests.sendForString(http, request.build());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AgentHostException("MCP request was interrupted", e);
        } catch (HttpTimeoutException e) {
            forgetSession();
            throw new AgentHostException("MCP endpoint did not answer in time: " + e.getMessage(), e);
        } catch (IOException e) {
            forgetSession();
            throw new AgentHostException("MCP endpoint is unavailable", e);
        }
    }

    private static JsonNode read(String body) {
        try {
            return MAPPER.readTree(body);
        } catch (IOException e) {
            throw new AgentHostException("MCP endpoint returned invalid JSON", e);
        }
    }

    /**
     * Forgets a session that the server may still have. When the answer stays the same on a new one,
     * it is about something else. The server has room for a limited number of sessions, and with a
     * new one for each call it would close those of other clients.
     */
    private void replaceSession(String tool) {
        long now = System.nanoTime();
        Long last = replacedAt.get(tool);
        if (last == null || now - last >= betweenReplacements.toNanos()) {
            replacedAt.put(tool, now);
            forgetSession();
        }
    }

    private void forgetSession() {
        sessionId = null;
        negotiatedVersion = null;
    }

    private static URI validateEndpoint(URI endpoint) {
        Objects.requireNonNull(endpoint, "MCP endpoint");
        if (!("http".equalsIgnoreCase(endpoint.getScheme())
                || "https".equalsIgnoreCase(endpoint.getScheme()))
                || endpoint.getHost() == null || endpoint.getFragment() != null) {
            throw new IllegalArgumentException("MCP endpoint must be an HTTP(S) URI");
        }
        return endpoint;
    }

    @Override
    public synchronized void close() {
        forgetSession();
        http.close();
    }
}
