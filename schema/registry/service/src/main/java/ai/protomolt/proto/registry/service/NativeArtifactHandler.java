package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.emit.parquet.ProtoParquetSchemas;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.StoredSchema;
import ai.protomolt.proto.registry.StoredSchemaSources;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.sun.net.httpserver.HttpExchange;
import org.apache.parquet.schema.MessageType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Native read-only derivation handlers over registered subject schemas: compiled topological
 * {@link FileDescriptorSet} bytes and on-demand Parquet schema projection text.
 */
final class NativeArtifactHandler {

    private static final String QUERY_MESSAGE = "message";
    private static final String QUERY_VERSION = "version";
    private static final String LATEST_VERSION = "latest";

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
     * Serves {@code GET {nativePrefix}/subjects/{subject}/descriptor-set}, compiling the latest
     * schema and its transitive references into a dependency-ordered {@link FileDescriptorSet}.
     *
     * @param exchange active HTTP exchange
     * @param subject  decoded subject name
     * @throws IOException if writing the response fails
     */
    void descriptorSet(HttpExchange exchange, String subject) throws IOException {
        Optional<StoredSchema> latest = store.latest(subject);
        if (latest.isEmpty()) {
            http.subjectNotFound(exchange, subject);
            return;
        }
        CompiledProtos compiled = compileOrReportError(exchange, subject, latest.get());
        if (compiled == null) {
            return;
        }
        http.writeBytes(exchange, 200, RegistryHttpSupport.PROTOBUF_CONTENT_TYPE,
                topologicallyOrdered(compiled.descriptorSet()).toByteArray());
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
        CompiledProtos compiled = compileOrReportError(exchange, subject, schema.get());
        if (compiled == null) {
            return;
        }
        Descriptor descriptor = findMessage(compiled, message);
        if (descriptor == null) {
            http.writeError(exchange, 404, 40403, "Message '" + message
                    + "' is not defined by subject '" + subject + "'.");
            return;
        }
        MessageType parquet;
        try {
            parquet = ProtoParquetSchemas.schema(descriptor);
        } catch (IllegalArgumentException e) {
            // A valid protobuf schema can still refuse columnar projection (such as recursive types).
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
            // Registered schemas are compile-verified; failure here indicates store inconsistency.
            http.internalError(exchange, "compiling subject " + subject, e);
            return null;
        }
    }

    private static Descriptor findMessage(CompiledProtos compiled, String fullName) {
        for (FileDescriptor file : compiled.fileDescriptors()) {
            Descriptor found = findMessage(file.getMessageTypes(), fullName);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static Descriptor findMessage(List<Descriptor> messages, String fullName) {
        for (Descriptor message : messages) {
            if (message.getFullName().equals(fullName)) {
                return message;
            }
            Descriptor nested = findMessage(message.getNestedTypes(), fullName);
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
