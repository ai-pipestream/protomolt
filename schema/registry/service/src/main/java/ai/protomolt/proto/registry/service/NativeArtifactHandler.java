package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.emit.parquet.ProtoParquetSchemas;
import ai.protomolt.proto.registry.BinaryDescriptorValidator;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.IncompatibleRegistrationException;
import ai.protomolt.proto.registry.InvalidSchemaException;
import ai.protomolt.proto.registry.OperationConflictException;
import ai.protomolt.proto.registry.ReferenceConflictException;
import ai.protomolt.proto.registry.ReferenceNotFoundException;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.StoredSchema;
import ai.protomolt.proto.registry.StoredSchemaSources;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.sun.net.httpserver.HttpExchange;
import org.apache.parquet.schema.MessageType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Native binary descriptor-set registration, exact descriptor-set serving, and on-demand Parquet
 * schema projection handlers over {@link SchemaRegistryStore}.
 */
final class NativeArtifactHandler {

    private static final String QUERY_MESSAGE = "message";
    private static final String QUERY_VERSION = "version";
    private static final String QUERY_FILE = "file";
    private static final String QUERY_ENTRY_FILE = "entry_file";
    private static final String QUERY_OPERATION_ID = "operation_id";
    private static final String QUERY_OPERATION_ID_CAMEL = "operationId";
    private static final String QUERY_EXPECTED_SHA256 = "expected_sha256";
    private static final String LATEST_VERSION = "latest";

    private static final String HEADER_CONTENT_TYPE = "Content-Type";
    private static final String HEADER_OPERATION_ID = "X-Operation-Id";
    private static final String HEADER_IDEMPOTENCY_KEY = "Idempotency-Key";
    private static final String HEADER_ENTRY_FILE = "X-Entry-File";
    private static final String HEADER_CONTENT_SHA256 = "X-Content-Sha256";
    private static final String HEADER_DESCRIPTOR_SHA256 = "X-Descriptor-Sha256";
    private static final String HEADER_SCHEMA_VERSION = "X-Schema-Version";
    private static final String HEADER_REPLAYED = "X-Replayed";

    private final SchemaRegistryStore store;
    private final RegistryHttpSupport http;
    private final ProtoSourceCompiler compiler = new ProtoSourceCompiler();

    /**
     * Creates a native artifact handler backed by {@code store} and {@code http}.
     *
     * @param store schema registry store
     * @param http  shared HTTP request/response support
     */
    NativeArtifactHandler(SchemaRegistryStore store, RegistryHttpSupport http) {
        this.store = store;
        this.http = http;
    }

    /**
     * Serves {@code GET {nativePrefix}/subjects/{subject}/descriptor-set[?version={n|latest}]}.
     * Returns the exact registered {@link FileDescriptorSet} bytes when the resolved version was
     * registered as a binary descriptor set, or compiles its {@code .proto} sources otherwise.
     *
     * @param exchange active HTTP exchange
     * @param subject  decoded subject name
     * @throws IOException if writing the response fails
     */
    void descriptorSet(HttpExchange exchange, String subject) throws IOException {
        if (store.versions(subject).isEmpty()) {
            http.subjectNotFound(exchange, subject);
            return;
        }
        Map<String, String> query = RegistryHttpSupport.queryParams(exchange);
        String versionSpec = query.getOrDefault(QUERY_VERSION, LATEST_VERSION);
        Optional<StoredSchema> resolved = resolveVersion(exchange, subject, versionSpec);
        if (resolved == null) {
            return;
        }
        if (resolved.isEmpty()) {
            http.writeError(exchange, 404, 40402, "Version " + versionSpec + " not found.");
            return;
        }
        StoredSchema schema = resolved.get();
        Optional<DescriptorRegistrationResult.Artifact> preserved =
                store.versionDescriptorArtifact(subject, schema.version());
        if (preserved.isPresent()) {
            DescriptorRegistrationResult.Artifact artifact = preserved.get();
            exchange.getResponseHeaders().set(HEADER_DESCRIPTOR_SHA256, artifact.descriptorSha256());
            exchange.getResponseHeaders().set(
                    HEADER_ENTRY_FILE, RegistryHttpSupport.encodeHeaderValue(artifact.entryFile()));
            exchange.getResponseHeaders().set(
                    HEADER_SCHEMA_VERSION, Integer.toString(schema.version()));
            http.writeBytes(
                    exchange,
                    200,
                    RegistryHttpSupport.PROTOBUF_CONTENT_TYPE,
                    artifact.descriptorSet().toByteArray());
            return;
        }
        CompiledProtos compiled = compileOrReportError(exchange, subject, schema);
        if (compiled == null) {
            return;
        }
        byte[] bytes = topologicallyOrdered(compiled.descriptorSet()).toByteArray();
        String sha256 = DescriptorSetArtifacts.sha256(ByteString.copyFrom(bytes));
        exchange.getResponseHeaders().set(HEADER_DESCRIPTOR_SHA256, sha256);
        exchange.getResponseHeaders().set(HEADER_SCHEMA_VERSION, Integer.toString(schema.version()));
        http.writeBytes(exchange, 200, RegistryHttpSupport.PROTOBUF_CONTENT_TYPE, bytes);
    }

    /**
     * Serves {@code POST {nativePrefix}/subjects/{subject}/versions/descriptor-set}, accepting
     * binary {@link FileDescriptorSet} bytes with optional entry file selection and operation-id
     * idempotency. Both may come as a query parameter or a header; a request header carries ASCII
     * only, so any other name belongs in the URL-encoded query parameter. Accepted request media
     * types are {@code application/x-protobuf},
     * {@code application/protobuf}, {@code application/vnd.google.protobuf}, and
     * {@code application/octet-stream} (a missing {@code Content-Type} is also accepted).
     *
     * @param exchange active HTTP exchange
     * @param subject  decoded subject name
     * @throws IOException if reading the request or writing the response fails
     */
    void registerDescriptorSet(HttpExchange exchange, String subject) throws IOException {
        if (!isAcceptedProtobufMediaType(exchange.getRequestHeaders().getFirst(HEADER_CONTENT_TYPE))) {
            http.writeError(exchange, 415, 415,
                    "Unsupported Content-Type; expected application/x-protobuf,"
                            + " application/protobuf, application/vnd.google.protobuf,"
                            + " or application/octet-stream");
            return;
        }
        byte[] raw = http.readBinaryBody(exchange);
        if (raw.length == 0) {
            http.writeError(exchange, 400, 400,
                    "Invalid descriptor set: request body must not be empty");
            return;
        }
        Map<String, String> query = RegistryHttpSupport.queryParams(exchange);
        String operationId = extractSingleValue(
                exchange,
                firstNonEmpty(query.get(QUERY_OPERATION_ID), query.get(QUERY_OPERATION_ID_CAMEL)),
                firstNonEmpty(
                        exchange.getRequestHeaders().getFirst(HEADER_OPERATION_ID),
                        exchange.getRequestHeaders().getFirst(HEADER_IDEMPOTENCY_KEY)),
                "operation_id");
        if (operationId == null) {
            return;
        }
        String entryFile = extractSingleValue(
                exchange,
                firstNonEmpty(query.get(QUERY_FILE), query.get(QUERY_ENTRY_FILE)),
                exchange.getRequestHeaders().getFirst(HEADER_ENTRY_FILE),
                "file");
        if (entryFile == null) {
            return;
        }
        ByteString payload = ByteString.copyFrom(raw);
        if (!verifyDeclaredSha256(exchange, query, payload)) {
            return;
        }
        DescriptorRegistrationRequest request;
        try {
            request = new DescriptorRegistrationRequest(subject, payload, entryFile, operationId);
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 400, 400, e.getMessage());
            return;
        }
        executeBinaryRegistration(exchange, request);
    }

    /**
     * Serves {@code GET {nativePrefix}/subjects/{subject}/parquet-schema?message={fqn}[&version={n}]},
     * deriving the Parquet schema text directly from the compiled message descriptor on read.
     *
     * @param exchange active HTTP exchange
     * @param subject  decoded subject name
     * @throws IOException if writing the response fails
     */
    void parquetSchema(HttpExchange exchange, String subject) throws IOException {
        Map<String, String> query = RegistryHttpSupport.queryParams(exchange);
        String message = query.get(QUERY_MESSAGE);
        if (message == null || message.isBlank()) {
            http.writeError(exchange, 400, 400,
                    "The 'message' query parameter is required (a fully qualified message name)");
            return;
        }
        if (store.versions(subject).isEmpty()) {
            http.subjectNotFound(exchange, subject);
            return;
        }
        String versionSpec = query.getOrDefault(QUERY_VERSION, LATEST_VERSION);
        Optional<StoredSchema> schema = resolveVersion(exchange, subject, versionSpec);
        if (schema == null) {
            return;
        }
        if (schema.isEmpty()) {
            http.writeError(exchange, 404, 40402, "Version " + versionSpec + " not found.");
            return;
        }
        Collection<FileDescriptor> files = descriptorsForParquet(exchange, subject, schema.get());
        if (files == null) {
            return;
        }
        Descriptor descriptor = findMessage(files, message);
        if (descriptor == null) {
            http.writeError(exchange, 404, 40403, "Message '" + message
                    + "' is not defined by subject '" + subject + "'.");
            return;
        }
        MessageType parquet;
        try {
            parquet = ProtoParquetSchemas.schema(descriptor);
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 422, 42201, e.getMessage());
            return;
        }
        http.writeBytes(exchange, 200, RegistryHttpSupport.TEXT_CONTENT_TYPE,
                parquet.toString().getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Orders files in {@code set} so every dependency present in the set precedes its dependents,
     * allowing downstream descriptor linkers to resolve imports in one forward pass.
     *
     * @param set unordered descriptor set
     * @return topologically ordered descriptor set
     */
    static FileDescriptorSet topologicallyOrdered(FileDescriptorSet set) {
        Map<String, FileDescriptorProto> byName = new LinkedHashMap<>();
        set.getFileList().forEach(file -> byName.put(file.getName(), file));
        LinkedHashSet<String> ordered = new LinkedHashSet<>();
        byName.keySet().forEach(name -> visitFile(name, byName, ordered, new HashSet<>()));
        FileDescriptorSet.Builder out = FileDescriptorSet.newBuilder();
        ordered.forEach(name -> out.addFile(byName.get(name)));
        return out.build();
    }

    private void executeBinaryRegistration(
            HttpExchange exchange,
            DescriptorRegistrationRequest request) throws IOException {
        try {
            DescriptorRegistrationResult result = store.registerDescriptorSet(request);
            exchange.getResponseHeaders().set(HEADER_DESCRIPTOR_SHA256, result.descriptorSha256());
            exchange.getResponseHeaders().set(
                    HEADER_SCHEMA_VERSION, Integer.toString(result.schema().version()));
            exchange.getResponseHeaders().set(HEADER_REPLAYED, Boolean.toString(result.replayed()));
            if (!result.operationId().isEmpty()) {
                exchange.getResponseHeaders().set(
                        HEADER_OPERATION_ID,
                        RegistryHttpSupport.encodeHeaderValue(result.operationId()));
            }
            ObjectNode body = http.json().createObjectNode()
                    .put("subject", result.schema().subject())
                    .put("id", result.schema().globalId())
                    .put("version", result.schema().version())
                    .put("entryFile", result.entryFile())
                    .put("sha256", result.descriptorSha256())
                    .put("canonicalFingerprint", result.canonicalFingerprint())
                    .put("replayed", result.replayed());
            if (!result.operationId().isEmpty()) {
                body.put("operationId", result.operationId());
            }
            http.writeJson(exchange, 200, body);
        } catch (OperationConflictException e) {
            http.writeError(exchange, 409, 40901, e.getMessage());
        } catch (ConcurrentRegistrationConflictException e) {
            http.writeError(exchange, 409, 40902, e.getMessage());
        } catch (IncompatibleRegistrationException e) {
            http.writeError(exchange, 409, 409,
                    "Schema being registered is incompatible with an earlier schema: "
                            + String.join("; ", e.violations()));
        } catch (InvalidSchemaException e) {
            if (e.getCause() instanceof InvalidProtocolBufferException) {
                http.writeError(exchange, 400, 400, e.getMessage());
            } else {
                http.writeError(exchange, 422, 42201, e.getMessage());
            }
        } catch (ReferenceNotFoundException | ReferenceConflictException e) {
            http.writeError(exchange, 422, 42201, e.getMessage());
        } catch (UnsupportedOperationException e) {
            http.writeError(exchange, 501, 501, e.getMessage());
        }
    }

    private boolean verifyDeclaredSha256(
            HttpExchange exchange,
            Map<String, String> query,
            ByteString payload) throws IOException {
        String declared = extractSingleValue(
                exchange,
                query.get(QUERY_EXPECTED_SHA256),
                exchange.getRequestHeaders().getFirst(HEADER_CONTENT_SHA256),
                "expected_sha256");
        if (declared == null) {
            return false;
        }
        if (declared.isEmpty()) {
            return true;
        }
        String normalized = declared.toLowerCase(Locale.ROOT);
        try {
            DescriptorSetArtifacts.requireFingerprint(normalized);
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 400, 400, e.getMessage());
            return false;
        }
        String actual = DescriptorSetArtifacts.sha256(payload);
        if (!normalized.equals(actual)) {
            http.writeError(exchange, 422, 42201,
                    "Declared SHA-256 '" + normalized + "' does not match payload '" + actual + "'");
            return false;
        }
        return true;
    }

    private String extractSingleValue(
            HttpExchange exchange,
            String queryVal,
            String headerVal,
            String fieldName) throws IOException {
        String q = queryVal == null ? "" : queryVal.trim();
        String h = headerVal == null ? "" : headerVal.trim();
        if (!q.isEmpty() && !h.isEmpty() && !q.equals(h)) {
            http.writeError(exchange, 400, 400,
                    "Conflicting '" + fieldName + "' query parameter and header values");
            return null;
        }
        return !q.isEmpty() ? q : h;
    }

    private static String firstNonEmpty(String primary, String fallback) {
        if (primary != null && !primary.trim().isEmpty()) {
            return primary.trim();
        }
        if (fallback != null && !fallback.trim().isEmpty()) {
            return fallback.trim();
        }
        return "";
    }

    private static boolean isAcceptedProtobufMediaType(String rawHeader) {
        if (rawHeader == null || rawHeader.isBlank()) {
            return true;
        }
        int semi = rawHeader.indexOf(';');
        String mediaType = (semi >= 0 ? rawHeader.substring(0, semi) : rawHeader)
                .trim()
                .toLowerCase(Locale.ROOT);
        return mediaType.equals("application/x-protobuf")
                || mediaType.equals("application/protobuf")
                || mediaType.equals("application/vnd.google.protobuf")
                || mediaType.equals("application/octet-stream");
    }

    private Collection<FileDescriptor> descriptorsForParquet(
            HttpExchange exchange,
            String subject,
            StoredSchema schema) throws IOException {
        Optional<DescriptorRegistrationResult.Artifact> preserved =
                store.versionDescriptorArtifact(subject, schema.version());
        if (preserved.isPresent()) {
            try {
                return BinaryDescriptorValidator.validate(
                        subject,
                        preserved.get().descriptorSet(),
                        preserved.get().entryFile())
                        .linkedFiles()
                        .values();
            } catch (Exception e) {
                http.internalError(exchange, "linking binary descriptor for " + subject, e);
                return null;
            }
        }
        CompiledProtos compiled = compileOrReportError(exchange, subject, schema);
        return compiled == null ? null : compiled.fileDescriptors();
    }

    private Optional<StoredSchema> resolveVersion(
            HttpExchange exchange,
            String subject,
            String versionSpec) throws IOException {
        if (LATEST_VERSION.equals(versionSpec)) {
            return store.latest(subject);
        }
        int version;
        try {
            version = Integer.parseInt(versionSpec);
        } catch (NumberFormatException e) {
            http.writeError(exchange, 422, 42202, "The specified version '" + versionSpec
                    + "' is not a valid version id.");
            return null;
        }
        return store.version(subject, version);
    }

    private CompiledProtos compileOrReportError(
            HttpExchange exchange,
            String subject,
            StoredSchema schema) throws IOException {
        try {
            return compiler.compile(StoredSchemaSources.resolve(store, schema).sources());
        } catch (Exception e) {
            http.internalError(exchange, "compiling subject " + subject, e);
            return null;
        }
    }

    private static Descriptor findMessage(Collection<FileDescriptor> files, String fullName) {
        for (FileDescriptor file : files) {
            Descriptor found = findMessageInList(file.getMessageTypes(), fullName);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static Descriptor findMessageInList(List<Descriptor> messages, String fullName) {
        for (Descriptor message : messages) {
            if (message.getFullName().equals(fullName)) {
                return message;
            }
            Descriptor nested = findMessageInList(message.getNestedTypes(), fullName);
            if (nested != null) {
                return nested;
            }
        }
        return null;
    }

    private static void visitFile(
            String name,
            Map<String, FileDescriptorProto> byName,
            LinkedHashSet<String> ordered,
            Set<String> visiting) {
        if (ordered.contains(name) || !byName.containsKey(name) || !visiting.add(name)) {
            return;
        }
        for (String dependency : byName.get(name).getDependencyList()) {
            visitFile(dependency, byName, ordered, visiting);
        }
        ordered.add(name);
    }
}
