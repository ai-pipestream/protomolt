package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.registry.CompatibilityModes;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.IncompatibleRegistrationException;
import ai.protomolt.proto.registry.InvalidSchemaException;
import ai.protomolt.proto.registry.ReferenceConflictException;
import ai.protomolt.proto.registry.ReferenceNotFoundException;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.StoredSchema;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Confluent Schema Registry protocol HTTP handlers covering subjects, versions, registration,
 * content lookup, global-ID lookup, and global/subject compatibility configuration.
 */
final class ConfluentRegistryHandler {

    private static final String PROTOBUF_SCHEMA_TYPE = "PROTOBUF";
    private static final String LATEST_VERSION = "latest";
    private static final String FIELD_COMPATIBILITY = "compatibility";
    private static final String FIELD_COMPATIBILITY_LEVEL = "compatibilityLevel";

    private final SchemaRegistryStore store;
    private final RegistryHttpSupport http;

    /**
     * Creates a Confluent protocol handler backed by {@code store} and {@code http}.
     *
     * @param store schema registry store
     * @param http  shared HTTP request/response support
     */
    ConfluentRegistryHandler(SchemaRegistryStore store, RegistryHttpSupport http) {
        this.store = store;
        this.http = http;
    }

    /**
     * Serves {@code GET /subjects}.
     *
     * @param exchange active HTTP exchange
     * @throws IOException if writing the response fails
     */
    void listSubjects(HttpExchange exchange) throws IOException {
        ArrayNode array = http.json().createArrayNode();
        store.subjects().forEach(array::add);
        http.writeJson(exchange, 200, array);
    }

    /**
     * Serves {@code GET /subjects/{subject}/versions}.
     *
     * @param exchange active HTTP exchange
     * @param subject  decoded subject name
     * @throws IOException if writing the response fails
     */
    void listVersions(HttpExchange exchange, String subject) throws IOException {
        List<Integer> versions = store.versions(subject);
        if (versions.isEmpty()) {
            http.subjectNotFound(exchange, subject);
            return;
        }
        ArrayNode array = http.json().createArrayNode();
        versions.forEach(array::add);
        http.writeJson(exchange, 200, array);
    }

    /**
     * Serves {@code GET /subjects/{subject}/versions/{version|latest}}.
     *
     * @param exchange    active HTTP exchange
     * @param subject     decoded subject name
     * @param versionSpec version number or {@code "latest"}
     * @throws IOException if writing the response fails
     */
    void getVersion(HttpExchange exchange, String subject, String versionSpec) throws IOException {
        if (store.versions(subject).isEmpty()) {
            http.subjectNotFound(exchange, subject);
            return;
        }
        Optional<StoredSchema> schema;
        if (LATEST_VERSION.equals(versionSpec)) {
            schema = store.latest(subject);
        } else {
            int version;
            try {
                version = Integer.parseInt(versionSpec);
            } catch (NumberFormatException e) {
                http.writeError(exchange, 422, 42202, "The specified version '" + versionSpec
                        + "' is not a valid version id.");
                return;
            }
            schema = store.version(subject, version);
        }
        if (schema.isEmpty()) {
            http.writeError(exchange, 404, 40402, "Version " + versionSpec + " not found.");
            return;
        }
        http.writeJson(exchange, 200, versionEnvelope(schema.get()));
    }

    /**
     * Serves {@code POST /subjects/{subject}/versions}, enforcing PROTOBUF schema type, reference
     * resolution, compilation, and compatibility rules through the store.
     *
     * @param exchange active HTTP exchange
     * @param subject  decoded subject name
     * @throws IOException if reading the request or writing the response fails
     */
    void register(HttpExchange exchange, String subject) throws IOException {
        JsonNode body = http.readJsonBody(exchange);
        if (body == null) {
            http.writeError(exchange, 422, 42201, "Invalid schema: request body is not JSON");
            return;
        }
        String schemaType = body.path("schemaType").asText(PROTOBUF_SCHEMA_TYPE);
        if (!PROTOBUF_SCHEMA_TYPE.equals(schemaType)) {
            http.writeError(exchange, 422, 42201,
                    "Invalid schema type " + schemaType + "; this registry serves only PROTOBUF");
            return;
        }
        String schema = body.path("schema").asText("");
        if (schema.isBlank()) {
            http.writeError(exchange, 422, 42201, "Invalid schema: empty schema");
            return;
        }
        List<SchemaReference> references;
        try {
            references = parseReferences(body);
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 422, 42201, "Invalid schema references: " + e.getMessage());
            return;
        }
        try {
            StoredSchema stored = store.register(subject, schema, references);
            http.writeJson(exchange, 200, http.json().createObjectNode().put("id", stored.globalId()));
        } catch (IncompatibleRegistrationException e) {
            http.writeError(exchange, 409, 409,
                    "Schema being registered is incompatible with an earlier schema: "
                            + String.join("; ", e.violations()));
        } catch (ConcurrentRegistrationConflictException e) {
            http.writeError(exchange, 409, 40902, e.getMessage());
        } catch (ReferenceNotFoundException | ReferenceConflictException | InvalidSchemaException e) {
            http.writeError(exchange, 422, 42201, e.getMessage());
        }
    }

    /**
     * Serves {@code POST /subjects/{subject}} content lookup without registering a new version.
     *
     * @param exchange active HTTP exchange
     * @param subject  decoded subject name
     * @throws IOException if reading the request or writing the response fails
     */
    void lookupByContent(HttpExchange exchange, String subject) throws IOException {
        if (store.versions(subject).isEmpty()) {
            http.subjectNotFound(exchange, subject);
            return;
        }
        JsonNode body = http.readJsonBody(exchange);
        if (body == null) {
            http.writeError(exchange, 422, 42201, "Invalid schema: request body is not JSON");
            return;
        }
        List<SchemaReference> references;
        try {
            references = parseReferences(body);
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 422, 42201, "Invalid schema references: " + e.getMessage());
            return;
        }
        Optional<StoredSchema> match =
                store.findByContent(subject, body.path("schema").asText(""), references);
        if (match.isEmpty()) {
            http.writeError(exchange, 404, 40403, "Schema not found");
            return;
        }
        http.writeJson(exchange, 200, versionEnvelope(match.get()));
    }

    /**
     * Serves {@code GET /schemas/ids/{id}}.
     *
     * @param exchange active HTTP exchange
     * @param idSpec   global schema identifier path parameter
     * @throws IOException if writing the response fails
     */
    void getById(HttpExchange exchange, String idSpec) throws IOException {
        Optional<StoredSchema> schema;
        try {
            schema = store.byGlobalId(Integer.parseInt(idSpec));
        } catch (NumberFormatException e) {
            schema = Optional.empty();
        }
        if (schema.isEmpty()) {
            http.writeError(exchange, 404, 40403, "Schema " + idSpec + " not found");
            return;
        }
        ObjectNode node = http.json().createObjectNode()
                .put("schema", schema.get().schemaText())
                .put("schemaType", PROTOBUF_SCHEMA_TYPE);
        appendReferences(node, schema.get());
        http.writeJson(exchange, 200, node);
    }

    /**
     * Serves {@code GET /config}, returning {@code compatibilityLevel} per Confluent convention.
     *
     * @param exchange active HTTP exchange
     * @throws IOException if writing the response fails
     */
    void getGlobalConfig(HttpExchange exchange) throws IOException {
        http.writeJson(exchange, 200, http.json().createObjectNode()
                .put(FIELD_COMPATIBILITY_LEVEL, store.globalCompatibilityMode()));
    }

    /**
     * Serves {@code PUT /config}, echoing {@code compatibility} per Confluent convention.
     *
     * @param exchange active HTTP exchange
     * @throws IOException if reading the request or writing the response fails
     */
    void putGlobalConfig(HttpExchange exchange) throws IOException {
        String mode = compatibilityFromBody(exchange);
        if (mode == null) {
            return;
        }
        writeConfig(exchange, mode, () -> store.setGlobalCompatibilityMode(mode));
    }

    /**
     * Serves {@code GET /config/{subject}}.
     *
     * @param exchange active HTTP exchange
     * @param subject  decoded subject name
     * @throws IOException if writing the response fails
     */
    void getSubjectConfig(HttpExchange exchange, String subject) throws IOException {
        Optional<String> mode = store.compatibilityMode(subject);
        if (mode.isEmpty()) {
            http.writeError(exchange, 404, 40408,
                    "Subject '" + subject + "' does not have subject-level compatibility configured");
            return;
        }
        http.writeJson(exchange, 200, http.json().createObjectNode()
                .put(FIELD_COMPATIBILITY_LEVEL, mode.get()));
    }

    /**
     * Serves {@code PUT /config/{subject}}.
     *
     * @param exchange active HTTP exchange
     * @param subject  decoded subject name
     * @throws IOException if reading the request or writing the response fails
     */
    void putSubjectConfig(HttpExchange exchange, String subject) throws IOException {
        String mode = compatibilityFromBody(exchange);
        if (mode == null) {
            return;
        }
        writeConfig(exchange, mode, () -> store.setCompatibilityMode(subject, mode));
    }

    /** Runs one compatibility write; losing a race to another writer is a conflict to retry. */
    private void writeConfig(HttpExchange exchange, String mode, Runnable write) throws IOException {
        try {
            write.run();
        } catch (ConcurrentRegistrationConflictException e) {
            http.writeError(exchange, 409, 40902, e.getMessage());
            return;
        }
        http.writeJson(exchange, 200, http.json().createObjectNode().put(FIELD_COMPATIBILITY, mode));
    }

    private String compatibilityFromBody(HttpExchange exchange) throws IOException {
        JsonNode body = http.readJsonBody(exchange);
        String mode = body == null ? null : body.path(FIELD_COMPATIBILITY).asText(null);
        if (!CompatibilityModes.isValid(mode)) {
            http.writeError(exchange, 422, 42203, "Invalid compatibility level: " + mode);
            return null;
        }
        return mode;
    }

    private ObjectNode versionEnvelope(StoredSchema schema) {
        ObjectNode node = http.json().createObjectNode()
                .put("subject", schema.subject())
                .put("id", schema.globalId())
                .put("version", schema.version())
                .put("schemaType", PROTOBUF_SCHEMA_TYPE);
        appendReferences(node, schema);
        node.put("schema", schema.schemaText());
        return node;
    }

    /** Adds the references array when non-empty, omitting the key when empty to match Confluent. */
    private static void appendReferences(ObjectNode node, StoredSchema schema) {
        if (schema.references().isEmpty()) {
            return;
        }
        ArrayNode array = node.putArray("references");
        for (SchemaReference reference : schema.references()) {
            array.addObject()
                    .put("name", reference.name())
                    .put("subject", reference.subject())
                    .put("version", reference.version());
        }
    }

    private static List<SchemaReference> parseReferences(JsonNode body) {
        List<SchemaReference> references = new ArrayList<>();
        for (JsonNode reference : body.path("references")) {
            JsonNode version = reference.path("version");
            if (version.isNumber() && !version.canConvertToInt()) {
                throw new IllegalArgumentException("version " + version + " is out of range");
            }
            references.add(new SchemaReference(
                    reference.path("name").asText(),
                    reference.path("subject").asText(),
                    version.asInt()));
        }
        return references;
    }
}
