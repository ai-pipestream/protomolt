package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.acp.AcpClient;
import ai.protomolt.proto.acp.AcpError;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Dedicated Cursor CLI ({@code agent acp}) provider adapter supporting both explicit model
 * profiles ({@code agent acp --model <id>}) and Cursor's provider-selected {@code auto}
 * profile, while capturing the concrete {@code model_used} and token usage reported by the
 * ACP session for settlement evidence.
 *
 * <p>Authentication stays inside Cursor's CLI login or {@code CURSOR_API_KEY} environment
 * variable through ACP {@code cursor_login}; credential values never enter the host.
 */
final class CursorAgentProvider implements AgentProvider {

    static final String AUTO_MODEL = "auto";
    private static final int MAX_RESPONSE_CHARS = 256 * 1024;
    private static final int INVALID_PARAMS = -32602;
    private static final String UNKNOWN_SESSION_PREFIX = "Unknown sessionId: ";
    private static final String UNKNOWN_SESSION_NESTED_PREFIX =
            "Invalid params: Unknown sessionId: ";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    record LaunchSpec(Path workspace, String savedSessionId, List<String> baseCommand,
                      Duration timeout, AcpClient.PermissionPolicy permissionPolicy) {
        LaunchSpec {
            Objects.requireNonNull(workspace, "workspace");
            Objects.requireNonNull(baseCommand, "baseCommand");
            Objects.requireNonNull(timeout, "timeout");
            Objects.requireNonNull(permissionPolicy, "permissionPolicy");
        }
    }

    private final Path workspace;
    private final List<String> baseCommand;
    private final Duration timeout;
    private final AcpClient.PermissionPolicy permissionPolicy;
    private final List<String> messageChunks = new ArrayList<>();

    private String requestedModel;
    private boolean providerSelected;
    private String observedModelUsed = "";
    private Usage usage = new Usage(0, 0);
    private AcpClient client;
    private String sessionId;
    private int responseChars;
    private boolean responseTooLarge;

    CursorAgentProvider(LaunchSpec spec, String initialModel) {
        this.workspace = spec.workspace().toAbsolutePath().normalize();
        this.sessionId = spec.savedSessionId() == null ? "" : spec.savedSessionId();
        this.baseCommand = List.copyOf(spec.baseCommand());
        this.timeout = spec.timeout();
        this.permissionPolicy = spec.permissionPolicy();
        configureRequestedModel(initialModel, initialModel == null || AUTO_MODEL.equals(initialModel));
        connect();
    }

    @Override
    public String name() {
        return "cursor";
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
        if (!observedModelUsed.isEmpty()) {
            return Optional.of(observedModelUsed);
        }
        if (!providerSelected && requestedModel != null && !requestedModel.isEmpty()
                && !AUTO_MODEL.equals(requestedModel)) {
            return Optional.of(requestedModel);
        }
        return Optional.empty();
    }

    @Override
    public synchronized void selectProfile(ModelProfile profile) {
        Objects.requireNonNull(profile, "profile");
        String nextModel = profile.getModelId();
        boolean nextAuto = profile.getProviderSelected() || AUTO_MODEL.equals(nextModel);
        String previousEffective = effectiveCliModel();
        configureRequestedModel(nextModel, nextAuto);
        if (!Objects.equals(previousEffective, effectiveCliModel())) {
            closeClient();
            connect();
        }
    }

    @Override
    public String prompt(String prompt) {
        resetResponse();
        JsonNode result;
        try {
            result = activeClient().prompt(sessionId(), prompt);
        } catch (AcpError first) {
            reconnect();
            resetResponse();
            try {
                result = activeClient().prompt(sessionId(), prompt);
            } catch (AcpError second) {
                throw new AgentHostException(
                        "Cursor ACP prompt failed after reconnect", second);
            }
        }
        recordTelemetry(result);
        return completedResponse();
    }

    private synchronized AcpClient activeClient() {
        if (client == null) {
            throw new AgentHostException("Cursor ACP session is closed");
        }
        return client;
    }

    private synchronized void reconnect() {
        closeClient();
        connect();
    }

    private void configureRequestedModel(String model, boolean autoSelected) {
        if (model != null && !model.isBlank()) {
            if (!OpenAiAgentProvider.isModelName(model)) {
                throw new IllegalArgumentException(
                        "Cursor model must be a bounded model identifier: " + model);
            }
            this.requestedModel = model;
            this.providerSelected = autoSelected || AUTO_MODEL.equals(model);
        } else {
            this.requestedModel = AUTO_MODEL;
            this.providerSelected = true;
        }
    }

    private String effectiveCliModel() {
        if (providerSelected || requestedModel == null || requestedModel.isBlank()
                || AUTO_MODEL.equals(requestedModel)) {
            return null;
        }
        return requestedModel;
    }

    private List<String> buildLaunchCommand() {
        if (baseCommand.isEmpty()) {
            throw new AgentHostException("Cursor ACP command is empty");
        }
        String cliModel = effectiveCliModel();
        if (cliModel == null) {
            return baseCommand;
        }
        List<String> cmd = new ArrayList<>(baseCommand.size() + 2);
        cmd.addAll(baseCommand);
        cmd.add("--model");
        cmd.add(cliModel);
        return List.copyOf(cmd);
    }

    private void connect() {
        List<String> command = buildLaunchCommand();
        try {
            client = AcpClient.launch(command.toArray(String[]::new))
                    .withRequestTimeout(timeout)
                    .withPermissionPolicy(permissionPolicy)
                    .withExtensionHandler(AcpAgentProvider::extension)
                    .onSessionUpdate(this::sessionUpdate);
            JsonNode initialized = client.initialize();
            authenticate(initialized);
            boolean canLoad = initialized.path("agentCapabilities")
                    .path("loadSession").asBoolean();
            if (!sessionId.isBlank() && canLoad) {
                sessionId = loadOrFreshSession();
            } else {
                sessionId = client.newSession(workspace.toString());
            }
        } catch (IOException | RuntimeException e) {
            closeClient();
            throw new AgentHostException("could not start Cursor ACP", e);
        }
    }

    private void authenticate(JsonNode initialized) {
        JsonNode methods = initialized.path("authMethods");
        String methodId = null;
        if (AcpClient.advertisesAuthMethod(initialized, "cursor_login")) {
            methodId = "cursor_login";
        } else if (methods.isArray() && methods.size() == 1) {
            methodId = methods.get(0).path("id").asText(null);
        }
        if (methodId != null && !methodId.isBlank()) {
            client.authenticate(methodId);
        }
    }

    private String loadOrFreshSession() {
        try {
            return client.loadSession(sessionId, workspace.toString());
        } catch (AcpError e) {
            if (!isUnknownSession(e, sessionId)) {
                throw e;
            }
            return client.newSession(workspace.toString());
        }
    }

    private static boolean isUnknownSession(AcpError error, String sessionId) {
        if (error.code() != INVALID_PARAMS) {
            return false;
        }
        String message = error.getMessage();
        return message != null
                && (message.equals(UNKNOWN_SESSION_PREFIX + sessionId)
                || message.equals(UNKNOWN_SESSION_NESTED_PREFIX + sessionId));
    }

    private synchronized void sessionUpdate(JsonNode params) {
        captureModelFromNode(params);
        JsonNode update = params.path("update");
        captureModelFromNode(update);
        if ("usage_update".equals(update.path("sessionUpdate").asText())) {
            recordUsageNode(update.has("usage") ? update.path("usage") : update);
        }
        if ("agent_message_chunk".equals(update.path("sessionUpdate").asText())) {
            JsonNode text = update.path("content").path("text");
            if (text.isTextual()) {
                String chunk = text.asText();
                responseChars += chunk.length();
                if (responseChars <= MAX_RESPONSE_CHARS) {
                    messageChunks.add(chunk);
                } else {
                    responseTooLarge = true;
                }
            }
        }
    }

    private synchronized void recordTelemetry(JsonNode promptResult) {
        if (promptResult == null || !promptResult.isObject()) {
            return;
        }
        captureModelFromNode(promptResult);
        if (promptResult.has("usage")) {
            recordUsageNode(promptResult.path("usage"));
        } else if (promptResult.path("_meta").has("usage")) {
            recordUsageNode(promptResult.path("_meta").path("usage"));
        }
    }

    private void captureModelFromNode(JsonNode node) {
        if (node == null || !node.isObject()) {
            return;
        }
        for (String key : List.of("modelUsed", "model_used", "modelId", "model_id", "model")) {
            String candidate = node.path(key).asText("");
            if (isResolvedConcreteModel(candidate)) {
                observedModelUsed = candidate;
                return;
            }
        }
        String current = node.path("models").path("currentModelId").asText("");
        if (isResolvedConcreteModel(current)) {
            observedModelUsed = current;
            return;
        }
        JsonNode meta = node.path("_meta");
        if (meta.isObject()) {
            for (String key : List.of("modelUsed", "model_used", "modelId", "model")) {
                String candidate = meta.path(key).asText("");
                if (isResolvedConcreteModel(candidate)) {
                    observedModelUsed = candidate;
                    return;
                }
            }
        }
    }

    private static boolean isResolvedConcreteModel(String candidate) {
        return !candidate.isEmpty()
                && !AUTO_MODEL.equalsIgnoreCase(candidate)
                && OpenAiAgentProvider.isModelName(candidate);
    }

    private void recordUsageNode(JsonNode usageNode) {
        if (usageNode == null || !usageNode.isObject()) {
            return;
        }
        long input = firstPositiveLong(usageNode,
                "inputTokens", "input_tokens", "promptTokens", "prompt_tokens");
        long output = firstPositiveLong(usageNode,
                "outputTokens", "output_tokens", "completionTokens", "completion_tokens");
        if (input > 0L || output > 0L) {
            usage = usage.plus(input, output);
        }
    }

    private static long firstPositiveLong(JsonNode node, String... names) {
        for (String name : names) {
            long v = node.path(name).asLong(0L);
            if (v > 0L) {
                return v;
            }
        }
        return 0L;
    }

    private synchronized void resetResponse() {
        messageChunks.clear();
        responseChars = 0;
        responseTooLarge = false;
        observedModelUsed = "";
    }

    private synchronized String completedResponse() {
        if (responseTooLarge) {
            throw new AgentHostException("Cursor ACP response exceeds the 256 KiB limit");
        }
        String response = String.join("", messageChunks).trim();
        if (response.isEmpty()) {
            throw new AgentHostException("Cursor ACP returned no agent message");
        }
        return response;
    }

    private void closeClient() {
        if (client != null) {
            client.close();
            client = null;
        }
    }

    @Override
    public synchronized String toString() {
        return "CursorAgentProvider[requestedModel=" + requestedModel
                + ", providerSelected=" + providerSelected + "]";
    }

    @Override
    public synchronized void close() {
        closeClient();
    }
}
