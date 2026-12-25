package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.http.client.HttpRequests;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/**
 * OpenAI-compatible chat-completions provider for local sidecar or authenticated remote
 * endpoints. When {@code tokenEnv} is supplied, resolves the bearer credential at call time
 * from that named environment variable without storing, logging, or echoing token material.
 * Endpoint response bodies are never copied into exceptions.
 */
final class OpenAiAgentProvider implements AgentProvider {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int MAX_RESPONSE_CHARS = 1024 * 1024;
    private static final int MAX_HISTORY_MESSAGES = 64;

    record EndpointAuth(URI endpoint, String tokenEnv) {
        EndpointAuth {
            Objects.requireNonNull(endpoint, "endpoint");
            if (tokenEnv != null && !McpHttpClient.isTokenEnvironmentName(tokenEnv)) {
                throw new IllegalArgumentException(
                        "provider token environment name is invalid");
            }
        }
    }

    record ModelSession(String model, AgentRole role, String savedSessionId, Duration timeout) {
        ModelSession {
            Objects.requireNonNull(role, "agent role");
            Objects.requireNonNull(timeout, "turn timeout");
        }
    }

    private final URI chatCompletions;
    private final String tokenEnv;
    private final Function<String, String> envReader;
    private final ObjectNode responseFormat;
    private final Duration timeout;
    private final HttpClient http;
    private final List<ObjectNode> history = new ArrayList<>();

    private String model;
    private String lastModelUsed;
    private Usage usage = new Usage(0, 0);
    private String sessionId;

    OpenAiAgentProvider(URI endpoint, String model, AgentRole role, String savedSessionId,
                        Duration timeout) {
        this(new EndpointAuth(endpoint, null),
                new ModelSession(model, role, savedSessionId, timeout),
                System::getenv);
    }

    OpenAiAgentProvider(EndpointAuth auth, ModelSession session,
                        Function<String, String> envReader) {
        Objects.requireNonNull(auth, "auth");
        Objects.requireNonNull(session, "session");
        this.chatCompletions = chatCompletions(validateEndpoint(auth.endpoint()));
        this.tokenEnv = auth.tokenEnv();
        this.envReader = Objects.requireNonNull(envReader, "envReader");
        this.model = validateModel(session.model());
        this.lastModelUsed = this.model;
        this.responseFormat = MAPPER.createObjectNode();
        outputSchema(AgentTurn.outputSchema(session.role()));
        this.timeout = session.timeout();
        this.sessionId = session.savedSessionId() == null || session.savedSessionId().isBlank()
                ? "openai-" + UUID.randomUUID() : session.savedSessionId();
        this.http = HttpClient.newBuilder()
                // OpenAI-compatible local sidecars commonly expose HTTP/1.1 only.
                // Java's cleartext HTTP/2 upgrade is rejected by Intel vLLM before
                // the JSON request reaches the chat-completions handler.
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .build();
    }

    @Override
    public String name() {
        return "openai";
    }

    @Override
    public synchronized String sessionId() {
        return sessionId;
    }

    @Override
    public synchronized Optional<Usage> usage() {
        return Optional.of(usage);
    }

    @Override
    public synchronized Optional<String> modelUsed() {
        return lastModelUsed == null || lastModelUsed.isBlank()
                ? Optional.empty()
                : Optional.of(lastModelUsed);
    }

    @Override
    public synchronized void selectProfile(ModelProfile profile) {
        Objects.requireNonNull(profile, "profile");
        this.model = validateModel(profile.getModelId());
        this.lastModelUsed = this.model;
    }

    @Override
    public synchronized void outputSchema(ObjectNode schema) {
        ObjectNode jsonSchema = MAPPER.createObjectNode();
        jsonSchema.put("name", "protomolt_agent_turn");
        jsonSchema.put("strict", true);
        jsonSchema.set("schema", schema.deepCopy());
        responseFormat.removeAll();
        responseFormat.put("type", "json_schema");
        responseFormat.set("json_schema", jsonSchema);
    }

    @Override
    public synchronized String prompt(String prompt) {
        String bearer = resolveBearerToken();
        ObjectNode user = message("user", prompt);
        ArrayNode messages = MAPPER.createArrayNode();
        history.forEach(messages::add);
        messages.add(user);
        ObjectNode body = MAPPER.createObjectNode();
        body.put("model", model);
        body.set("messages", messages);
        body.put("stream", false);
        body.set("response_format", responseFormat.deepCopy());
        HttpRequest.Builder requestBuilder = HttpRequests.newBuilder(chatCompletions)
                .timeout(timeout)
                .header("content-type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString()));
        if (bearer != null) {
            requestBuilder.header("Authorization", "Bearer " + bearer);
        }
        HttpResponse<String> response;
        try {
            response = HttpRequests.sendForString(http, requestBuilder.build());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AgentHostException("chat completions request was interrupted", e);
        } catch (HttpTimeoutException e) {
            throw new AgentHostException("chat completions endpoint did not answer in time: " + e.getMessage(), e);
        } catch (IOException e) {
            throw new AgentHostException("chat completions endpoint is unavailable", e);
        }
        if (response.statusCode() != 200) {
            // The body is endpoint-controlled and can echo request or model detail.
            throw new AgentHostException("chat completions endpoint returned HTTP "
                    + response.statusCode());
        }
        String responseBody = response.body();
        if (responseBody == null || responseBody.length() > MAX_RESPONSE_CHARS) {
            throw new AgentHostException(
                    "chat completions response exceeded the bounded size");
        }
        String content = readContentAndTelemetry(responseBody);
        history.add(user);
        history.add(message("assistant", content));
        while (history.size() > MAX_HISTORY_MESSAGES) {
            history.removeFirst();
        }
        return content.trim();
    }

    private String resolveBearerToken() {
        if (tokenEnv == null) {
            return null;
        }
        String raw = envReader.apply(tokenEnv);
        if (raw == null || raw.isBlank()) {
            throw new AgentHostException(
                    "configured OpenAI provider token environment " + tokenEnv + " is unset");
        }
        String trimmed = raw.trim();
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c < 0x20 || c == 0x7f) {
                throw new AgentHostException(
                        "configured OpenAI provider token environment "
                                + tokenEnv + " contains control characters");
            }
        }
        return trimmed;
    }

    private String readContentAndTelemetry(String responseBody) {
        JsonNode parsed;
        try {
            parsed = MAPPER.readTree(responseBody);
        } catch (IOException e) {
            throw new AgentHostException(
                    "chat completions endpoint returned invalid JSON", e);
        }
        String servedModel = parsed.path("model").asText("");
        if (!servedModel.isEmpty() && isModelName(servedModel)) {
            this.lastModelUsed = servedModel;
        } else {
            this.lastModelUsed = this.model;
        }
        JsonNode usageNode = parsed.path("usage");
        if (usageNode.isObject()) {
            long promptTokens = Math.max(0L, usageNode.path("prompt_tokens")
                    .asLong(usageNode.path("input_tokens").asLong(0L)));
            long completionTokens = Math.max(0L, usageNode.path("completion_tokens")
                    .asLong(usageNode.path("output_tokens").asLong(0L)));
            this.usage = this.usage.plus(promptTokens, completionTokens);
        }
        String content = parsed.path("choices").path(0).path("message")
                .path("content").asText("");
        if (content.isBlank()) {
            throw new AgentHostException(
                    "chat completions endpoint returned no message content");
        }
        return content;
    }

    private static ObjectNode message(String role, String content) {
        ObjectNode message = MAPPER.createObjectNode();
        message.put("role", role);
        message.put("content", content);
        return message;
    }

    private static URI chatCompletions(URI endpoint) {
        String path = endpoint.getPath() == null ? "" : endpoint.getPath();
        if (path.endsWith("/chat/completions")) {
            return endpoint;
        }
        String base = path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
        return endpoint.resolve(base + "/chat/completions");
    }

    private static URI validateEndpoint(URI endpoint) {
        Objects.requireNonNull(endpoint, "provider endpoint");
        if (!("http".equalsIgnoreCase(endpoint.getScheme())
                || "https".equalsIgnoreCase(endpoint.getScheme()))
                || endpoint.getHost() == null || endpoint.getUserInfo() != null
                || endpoint.getFragment() != null) {
            throw new IllegalArgumentException("provider endpoint must be an HTTP(S) URI "
                    + "without user info or a fragment");
        }
        return endpoint;
    }

    private static String validateModel(String model) {
        if (model == null || !isModelName(model)) {
            throw new IllegalArgumentException("provider model must be a bounded "
                    + "identifier such as meta-models/Muse-Glimmer-30B");
        }
        return model;
    }

    /**
     * The model name grammar: 1 to 256 ASCII characters, a letter or digit first, then
     * letters, digits, {@code '.'}, {@code '_'}, {@code ':'}, {@code '/'} or {@code '-'}.
     */
    static boolean isModelName(String model) {
        int length = model.length();
        if (length < 1 || length > 256 || !HostText.isAsciiLetterOrDigit(model.charAt(0))) {
            return false;
        }
        for (int i = 1; i < length; i++) {
            char c = model.charAt(i);
            if (!HostText.isAsciiLetterOrDigit(c)
                    && c != '.' && c != '_' && c != ':' && c != '/' && c != '-') {
                return false;
            }
        }
        return true;
    }

    @Override
    public synchronized String toString() {
        return "OpenAiAgentProvider[endpoint=" + chatCompletions
                + ", model=" + model
                + ", tokenEnv=" + (tokenEnv == null ? "none" : tokenEnv) + "]";
    }

    @Override
    public synchronized void close() {
        history.clear();
        http.close();
    }
}
