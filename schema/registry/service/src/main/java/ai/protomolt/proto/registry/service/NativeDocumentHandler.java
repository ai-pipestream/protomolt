package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.registry.ConfigDocumentStore;
import ai.protomolt.proto.registry.ConfigSupport;
import ai.protomolt.proto.registry.InvalidConfigException;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.WorkflowDocumentStore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Native operational handlers for gated config documents, verified workflow documents, and
 * mounted {@link ActionCatalog} listing and execution.
 */
final class NativeDocumentHandler {

    private static final String CHECK_WORKFLOW_ACTION = "check-workflow";

    private final SchemaRegistryStore store;
    private final ActionCatalog actions;
    private final RegistryHttpSupport http;

    /**
     * Creates a native document and action handler.
     *
     * @param store   backing registry store (inspected for config and workflow capabilities)
     * @param actions optional mounted action catalog
     * @param http    shared HTTP request/response support
     */
    NativeDocumentHandler(
            SchemaRegistryStore store,
            ActionCatalog actions,
            RegistryHttpSupport http) {
        this.store = store;
        this.actions = actions;
        this.http = http;
    }

    /**
     * Serves {@code GET {nativePrefix}/configs}.
     *
     * @param exchange active HTTP exchange
     * @throws IOException if writing the response fails
     */
    void listConfigs(HttpExchange exchange) throws IOException {
        if (!(store instanceof ConfigDocumentStore documentStore)) {
            http.writeError(exchange, 404, 40401, "This store does not hold configs");
            return;
        }
        ArrayNode array = http.json().createArrayNode();
        documentStore.configs().forEach(array::add);
        http.writeJson(exchange, 200, array);
    }

    /**
     * Serves {@code GET {nativePrefix}/configs/{name}}, re-gating the stored envelope against the
     * declared message type's validation rules on read so an invalid hand-edited document is
     * refused rather than served.
     *
     * @param exchange active HTTP exchange
     * @param name     config document name
     * @throws IOException if writing the response fails
     */
    void getConfig(HttpExchange exchange, String name) throws IOException {
        if (!(store instanceof ConfigDocumentStore documentStore)) {
            http.writeError(exchange, 404, 40401, "This store does not hold configs");
            return;
        }
        try {
            var envelope = documentStore.config(name);
            if (envelope.isEmpty()) {
                http.writeError(exchange, 404, 40401, "Config not found: " + name);
                return;
            }
            ConfigSupport.Gated gated;
            try {
                gated = ConfigSupport.gate(store, envelope.get());
            } catch (InvalidConfigException e) {
                http.writeError(exchange, 422, 42202,
                        "Stored config '" + name + "' no longer gates: " + e.getMessage());
                return;
            }
            ObjectNode body = http.json().createObjectNode();
            body.put("name", name);
            body.put("messageType", gated.messageType());
            body.put("version", documentStore.configVersion(name).orElse(""));
            body.put("payloadBase64", Base64.getEncoder()
                    .encodeToString(gated.message().toByteArray()));
            body.set("config", http.json().readTree(envelope.get()).path(ConfigSupport.CONFIG));
            http.writeJson(exchange, 200, body);
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 422, 42201, e.getMessage());
        }
    }

    /**
     * Serves {@code PUT {nativePrefix}/configs/{name}}, enforcing strict protobuf parse and
     * schema-declared validation rules before committing to the store.
     *
     * @param exchange active HTTP exchange
     * @param name     config document name
     * @throws IOException if reading the request or writing the response fails
     */
    void putConfig(HttpExchange exchange, String name) throws IOException {
        if (!(store instanceof ConfigDocumentStore documentStore)) {
            http.writeError(exchange, 404, 40401, "This store does not hold configs");
            return;
        }
        JsonNode body = http.readJsonBody(exchange);
        if (!(body instanceof ObjectNode envelope)) {
            http.writeError(exchange, 422, 42201, "The body must be a config envelope object");
            return;
        }
        try {
            ConfigSupport.gate(store, envelope.toString());
            String version = documentStore.putConfig(name, envelope.toString());
            ObjectNode response = http.json().createObjectNode();
            response.put("name", name);
            response.put("version", version);
            http.writeJson(exchange, 200, response);
        } catch (InvalidConfigException e) {
            http.writeError(exchange, 422, 42202, e.getMessage());
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 422, 42201, e.getMessage());
        }
    }

    /**
     * Serves {@code GET {nativePrefix}/workflows}.
     *
     * @param exchange active HTTP exchange
     * @throws IOException if writing the response fails
     */
    void listWorkflows(HttpExchange exchange) throws IOException {
        if (!(store instanceof WorkflowDocumentStore documentStore)) {
            http.writeError(exchange, 404, 40401, "This store does not hold workflows");
            return;
        }
        try {
            http.writeJson(exchange, 200, http.json().valueToTree(documentStore.workflows()));
        } catch (Exception e) {
            http.internalError(exchange, "listing workflows", e);
        }
    }

    /**
     * Serves {@code GET {nativePrefix}/workflows/{name}}, writing the stored JSON definition
     * verbatim.
     *
     * @param exchange active HTTP exchange
     * @param name     workflow document name
     * @throws IOException if writing the response fails
     */
    void getWorkflow(HttpExchange exchange, String name) throws IOException {
        if (!(store instanceof WorkflowDocumentStore documentStore)) {
            http.writeError(exchange, 404, 40401, "This store does not hold workflows");
            return;
        }
        try {
            var workflow = documentStore.workflow(name);
            if (workflow.isEmpty()) {
                http.writeError(exchange, 404, 40401, "Workflow not found: " + name);
                return;
            }
            http.writeBytes(exchange, 200, RegistryHttpSupport.WORKFLOW_JSON_CONTENT_TYPE,
                    workflow.get().getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            http.internalError(exchange, "reading a workflow", e);
        }
    }

    /**
     * Serves {@code PUT {nativePrefix}/workflows/{name}}, gating the definition through the
     * {@code check-workflow} action when an action catalog is mounted.
     *
     * @param exchange active HTTP exchange
     * @param name     workflow document name
     * @throws IOException if reading the request or writing the response fails
     */
    void putWorkflow(HttpExchange exchange, String name) throws IOException {
        if (!(store instanceof WorkflowDocumentStore documentStore)) {
            http.writeError(exchange, 404, 40401, "This store does not hold workflows");
            return;
        }
        JsonNode body = http.readJsonBody(exchange);
        if (!(body instanceof ObjectNode workflow)) {
            http.writeError(exchange, 422, 42201, "The body must be a workflow definition object");
            return;
        }
        if (actions != null && !verifyWorkflow(exchange, workflow)) {
            return;
        }
        try {
            documentStore.putWorkflow(name, workflow.toString());
            http.writeJson(exchange, 200, http.json().createObjectNode().put("name", name));
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 422, 42201, e.getMessage());
        } catch (Exception e) {
            http.internalError(exchange, "storing a workflow", e);
        }
    }

    /**
     * Serves {@code GET {nativePrefix}/actions} scoped to the authenticated caller.
     *
     * @param exchange active HTTP exchange
     * @param caller   authenticated caller
     * @throws IOException if writing the response fails
     */
    void listActions(HttpExchange exchange, Caller caller) throws IOException {
        http.writeJson(exchange, 200, actions.list(caller));
    }

    /**
     * Serves {@code POST {nativePrefix}/actions/{name}}, mapping {@link ActionException} error
     * codes to their corresponding HTTP status codes.
     *
     * @param exchange active HTTP exchange
     * @param name     action name
     * @param caller   authenticated caller
     * @throws IOException if reading the request or writing the response fails
     */
    void executeAction(HttpExchange exchange, String name, Caller caller) throws IOException {
        JsonNode body = http.readJsonBody(exchange);
        if (body == null || !body.isObject()) {
            http.writeError(exchange, 400, 400, "Action input must be a JSON object");
            return;
        }
        try {
            http.writeJson(exchange, 200, actions.execute(name, (ObjectNode) body, caller));
        } catch (ActionException e) {
            int status = switch (e.code()) {
                case "unknown-action", "version-not-found" -> 404;
                case "invalid-input" -> 400;
                case "invalid-response", "score-read-failed" -> 500;
                case "permission-denied" -> 403;
                case "request-too-large" -> 413;
                case "resource-exhausted" -> 429;
                default -> 422;
            };
            http.writeJson(exchange, status, e.toJson(http.json()));
        }
    }

    private boolean verifyWorkflow(HttpExchange exchange, ObjectNode workflow) throws IOException {
        try {
            ObjectNode request = http.json().createObjectNode();
            request.set("workflow", workflow);
            ObjectNode checked = actions.execute(CHECK_WORKFLOW_ACTION, request);
            if (!checked.path("ok").asBoolean()) {
                ObjectNode error = http.json().createObjectNode();
                error.put("error_code", 42202);
                error.put("message", "Workflow does not verify");
                error.set("findings", checked.get("findings"));
                http.writeJson(exchange, 422, error);
                return false;
            }
            return true;
        } catch (ActionException e) {
            http.writeError(exchange, 422, 42202, "Workflow does not verify: " + e.getMessage());
            return false;
        }
    }
}
