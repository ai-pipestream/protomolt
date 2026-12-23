package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.IncompatibleRegistrationException;
import ai.protomolt.proto.registry.InvalidSchemaException;
import ai.protomolt.proto.registry.MavenCoordinate;
import ai.protomolt.proto.registry.MavenDescriptorArtifact;
import ai.protomolt.proto.registry.MavenDescriptorPublisher;
import ai.protomolt.proto.registry.MavenPublicationConflictException;
import ai.protomolt.proto.registry.ReferenceConflictException;
import ai.protomolt.proto.registry.ReferenceNotFoundException;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.ScopeNotFoundException;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.PromotedSubject;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopeInfo;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopePromotionRequest;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopePromotionResult;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.net.URI;
import java.util.Base64;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * HTTP handlers for branch-per-scope registry workflows ({@code {nativePrefix}/scopes/...}) and
 * reproducible Maven descriptor publication ({@code {nativePrefix}/maven/publish}).
 */
final class ScopedRegistryHandler {

    private static final String METHOD_GET = "GET";
    private static final String METHOD_POST = "POST";

    private final SchemaRegistryStore store;
    private final RegistryHttpSupport http;
    private final RegistryScopeAuthorizer authorizer;
    private final OutboundChannelPolicy outboundPolicy;

    ScopedRegistryHandler(
            SchemaRegistryStore store,
            RegistryHttpSupport http,
            RegistryScopeAuthorizer authorizer,
            OutboundChannelPolicy outboundPolicy) {
        this.store = store;
        this.http = http;
        this.authorizer = authorizer;
        this.outboundPolicy = outboundPolicy;
    }

    void listScopes(HttpExchange exchange, Caller caller) throws IOException {
        ScopedSchemaRegistryStore scoped = requireScopedStore(exchange);
        if (scoped == null) {
            return;
        }
        ArrayNode out = http.json().createArrayNode();
        for (String scope : scoped.scopes()) {
            if (authorizer.isAuthorized(
                    caller, RegistryScopeAuthorizer.AccessKind.READ_SCOPE, scope)) {
                out.add(scope);
            }
        }
        http.writeJson(exchange, 200, out);
    }

    void handleScopeItem(HttpExchange exchange, String method, String scope) throws IOException {
        ScopedSchemaRegistryStore scoped = requireValidScopeAndStore(exchange, scope);
        if (scoped == null) {
            return;
        }
        try {
            if (METHOD_GET.equals(method)) {
                Optional<ScopeInfo> info = scoped.scopeInfo(scope);
                if (info.isEmpty()) {
                    http.writeError(exchange, 404, 40401,
                            "Registry scope '" + scope + "' not found");
                    return;
                }
                http.writeJson(exchange, 200, scopeInfoJson(info.get()));
                return;
            }
            if (METHOD_POST.equals(method)) {
                ScopeInfo created = scoped.createScope(scope);
                http.writeJson(exchange, 200, scopeInfoJson(created));
                return;
            }
            boolean deleted = scoped.deleteScope(scope);
            if (!deleted) {
                http.writeError(exchange, 404, 40401,
                        "Registry scope '" + scope + "' not found");
                return;
            }
            http.writeJson(exchange, 200, http.json().createObjectNode()
                    .put("scope", scope)
                    .put("deleted", true));
        } catch (ConcurrentRegistrationConflictException e) {
            http.writeError(exchange, 409, 40902, e.getMessage());
        }
    }

    void promoteScope(HttpExchange exchange, String scope) throws IOException {
        ScopedSchemaRegistryStore scoped = requireValidScopeAndStore(exchange, scope);
        if (scoped == null) {
            return;
        }
        ScopePromotionRequest request = parsePromotionRequest(exchange, scope);
        if (request == null) {
            return;
        }
        try {
            ScopePromotionResult result = scoped.promoteScope(request);
            http.writeJson(exchange, 200, promotionResultJson(result));
        } catch (ScopeNotFoundException e) {
            http.writeError(exchange, 404, 40401, e.getMessage());
        } catch (IncompatibleRegistrationException e) {
            http.writeError(exchange, 409, 409,
                    "Scope promotion is incompatible with target HEAD: "
                            + String.join("; ", e.violations()));
        } catch (ConcurrentRegistrationConflictException e) {
            http.writeError(exchange, 409, 40902, e.getMessage());
        } catch (InvalidSchemaException
                | ReferenceNotFoundException
                | ReferenceConflictException
                | IllegalArgumentException e) {
            http.writeError(exchange, 422, 42201, e.getMessage());
        }
    }

    void listScopedSubjects(HttpExchange exchange, String scope) throws IOException {
        SchemaRegistryStore branch = branchStore(exchange, scope);
        if (branch != null) {
            new ConfluentRegistryHandler(branch, http).listSubjects(exchange);
        }
    }

    void lookupScopedSubject(HttpExchange exchange, String scope, String subject)
            throws IOException {
        SchemaRegistryStore branch = branchStore(exchange, scope);
        if (branch != null) {
            new ConfluentRegistryHandler(branch, http).lookupByContent(exchange, subject);
        }
    }

    void handleScopedSubjectVersions(
            HttpExchange exchange,
            String method,
            String scope,
            String subject) throws IOException {
        SchemaRegistryStore branch = branchStore(exchange, scope);
        if (branch == null) {
            return;
        }
        ConfluentRegistryHandler handler = new ConfluentRegistryHandler(branch, http);
        if (METHOD_GET.equals(method)) {
            handler.listVersions(exchange, subject);
        } else {
            handler.register(exchange, subject);
        }
    }

    void getScopedSubjectVersion(
            HttpExchange exchange,
            String scope,
            String subject,
            String versionSpec) throws IOException {
        SchemaRegistryStore branch = branchStore(exchange, scope);
        if (branch != null) {
            new ConfluentRegistryHandler(branch, http).getVersion(exchange, subject, versionSpec);
        }
    }

    void getScopedDescriptorSet(HttpExchange exchange, String scope, String subject)
            throws IOException {
        SchemaRegistryStore branch = branchStore(exchange, scope);
        if (branch != null) {
            new NativeArtifactHandler(branch, http).descriptorSet(exchange, subject);
        }
    }

    void registerScopedDescriptorSet(HttpExchange exchange, String scope, String subject)
            throws IOException {
        SchemaRegistryStore branch = branchStore(exchange, scope);
        if (branch != null) {
            new NativeArtifactHandler(branch, http).registerDescriptorSet(exchange, subject);
        }
    }

    void handleScopedGlobalConfig(HttpExchange exchange, String method, String scope)
            throws IOException {
        SchemaRegistryStore branch = branchStore(exchange, scope);
        if (branch == null) {
            return;
        }
        ConfluentRegistryHandler handler = new ConfluentRegistryHandler(branch, http);
        if (METHOD_GET.equals(method)) {
            handler.getGlobalConfig(exchange);
        } else {
            handler.putGlobalConfig(exchange);
        }
    }

    void handleScopedSubjectConfig(
            HttpExchange exchange,
            String method,
            String scope,
            String subject) throws IOException {
        SchemaRegistryStore branch = branchStore(exchange, scope);
        if (branch == null) {
            return;
        }
        ConfluentRegistryHandler handler = new ConfluentRegistryHandler(branch, http);
        if (METHOD_GET.equals(method)) {
            handler.getSubjectConfig(exchange, subject);
        } else {
            handler.putSubjectConfig(exchange, subject);
        }
    }

    void publishMaven(HttpExchange exchange, Caller caller) throws IOException {
        JsonNode body = http.readJsonBody(exchange);
        String requestedScope = (body != null && body.isObject())
                ? body.path("scope").asText("").trim()
                : "";
        Optional<String> publishRefusal = refusal(
                caller, RegistryScopeAuthorizer.AccessKind.PUBLISH_MAVEN, requestedScope);
        if (publishRefusal.isPresent()) {
            http.writeError(exchange, 403, 403, publishRefusal.get());
            return;
        }
        if (body == null || !body.isObject()) {
            http.writeError(exchange, 400, 400,
                    "Maven publish request body must be a JSON object");
            return;
        }
        MavenCoordinate coordinate;
        try {
            coordinate = new MavenCoordinate(
                    body.path("groupId").asText(""),
                    body.path("artifactId").asText(""),
                    body.path("version").asText(""),
                    body.path("classifier").asText(""));
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 400, 400, e.getMessage());
            return;
        }

        SchemaRegistryStore sourceStore = resolveMavenSourceStore(exchange, caller, requestedScope);
        if (sourceStore == null) {
            return;
        }

        MavenDescriptorArtifact artifact = buildArtifactFromRequest(exchange, sourceStore, coordinate, body);
        if (artifact == null) {
            return;
        }

        String repoUrl = body.path("repositoryUrl").asText("").trim();
        boolean includeArtifacts = body.path("includeArtifacts").asBoolean(false);
        if (repoUrl.isEmpty()) {
            http.writeJson(exchange, 200, mavenResponseJson(artifact, null, includeArtifacts));
            return;
        }
        executeRemoteMavenPublish(exchange, body, repoUrl, artifact, includeArtifacts);
    }

    /** The authorizer's refusal. An unrestricted operator always passes, so it is not asked. */
    private Optional<String> refusal(
            Caller caller, RegistryScopeAuthorizer.AccessKind kind, String scope) {
        return caller.unrestricted() ? Optional.empty() : authorizer.refuse(caller, kind, scope);
    }

    private SchemaRegistryStore resolveMavenSourceStore(
            HttpExchange exchange,
            Caller caller,
            String requestedScope) throws IOException {
        if (requestedScope.isEmpty()) {
            return store;
        }
        Optional<String> readRefusal = refusal(
                caller, RegistryScopeAuthorizer.AccessKind.READ_SCOPE, requestedScope);
        if (readRefusal.isPresent()) {
            http.writeError(exchange, 403, 403, readRefusal.get());
            return null;
        }
        ScopedSchemaRegistryStore scoped = requireValidScopeAndStore(exchange, requestedScope);
        if (scoped == null) {
            return null;
        }
        if (!scoped.scopeExists(requestedScope)) {
            http.writeError(exchange, 404, 40401,
                    "Registry scope '" + requestedScope + "' not found");
            return null;
        }
        return scoped.forExistingScope(requestedScope);
    }

    /** Whether {@code node} is a whole number that fits an int, so reading it cannot wrap. */
    private static boolean isVersionNumber(JsonNode node) {
        return node.isIntegralNumber() && node.canConvertToInt();
    }

    private MavenDescriptorArtifact buildArtifactFromRequest(
            HttpExchange exchange,
            SchemaRegistryStore sourceStore,
            MavenCoordinate coordinate,
            JsonNode body) throws IOException {
        try {
            JsonNode subjectVersionsNode = body.get("subjectVersions");
            if (subjectVersionsNode != null && subjectVersionsNode.isObject()) {
                Map<String, Integer> map = new TreeMap<>();
                Iterator<Map.Entry<String, JsonNode>> fields = subjectVersionsNode.properties().iterator();
                while (fields.hasNext()) {
                    Map.Entry<String, JsonNode> entry = fields.next();
                    if (!isVersionNumber(entry.getValue())) {
                        http.writeError(exchange, 400, 400,
                                "subjectVersions values must be positive integers");
                        return null;
                    }
                    map.put(entry.getKey(), entry.getValue().intValue());
                }
                return MavenDescriptorArtifact.fromSubjectVersions(sourceStore, coordinate, map);
            }
            JsonNode subjectsNode = body.get("subjects");
            if (subjectsNode != null && subjectsNode.isArray()) {
                Set<String> list = new LinkedHashSet<>();
                for (JsonNode item : subjectsNode) {
                    list.add(item.asText(""));
                }
                return MavenDescriptorArtifact.fromSubjects(sourceStore, coordinate, list);
            }
            String singleSubject = body.path("subject").asText("").trim();
            if (singleSubject.isEmpty()) {
                http.writeError(exchange, 400, 400,
                        "Specify 'subject', 'subjects', or 'subjectVersions'");
                return null;
            }
            JsonNode versionNode = body.get("subjectVersion");
            if (versionNode != null && !versionNode.isNull()) {
                if (!isVersionNumber(versionNode)) {
                    http.writeError(exchange, 400, 400, "subjectVersion must be a positive integer");
                    return null;
                }
                return MavenDescriptorArtifact.fromSubjectVersion(
                        sourceStore, coordinate, singleSubject, versionNode.intValue());
            }
            return MavenDescriptorArtifact.fromSubject(sourceStore, coordinate, singleSubject);
        } catch (InvalidSchemaException
                | ReferenceNotFoundException
                | ReferenceConflictException e) {
            http.writeError(exchange, 422, 42201, e.getMessage());
            return null;
        } catch (IllegalArgumentException e) {
            int status = e.getMessage() != null && e.getMessage().contains("not found")
                    || e.getMessage() != null && e.getMessage().contains("does not exist")
                    ? 404 : 400;
            http.writeError(exchange, status, status == 404 ? 40401 : 400, e.getMessage());
            return null;
        }
    }

    private void executeRemoteMavenPublish(
            HttpExchange exchange,
            JsonNode body,
            String repoUrl,
            MavenDescriptorArtifact artifact,
            boolean includeArtifacts) throws IOException {
        MavenDescriptorPublisher.Builder pubBuilder = MavenDescriptorPublisher.builder()
                .outboundPolicy(outboundPolicy);
        String bearer = body.path("bearerToken").asText("").trim();
        String username = body.path("username").asText("");
        if (!bearer.isEmpty()) {
            pubBuilder.bearerToken(bearer);
        } else if (!username.isEmpty()) {
            try {
                pubBuilder.basicAuth(username, body.path("password").asText(""));
            } catch (IllegalArgumentException e) {
                http.writeError(exchange, 400, 400, e.getMessage());
                return;
            }
        }
        URI targetUri;
        try {
            targetUri = URI.create(repoUrl);
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 400, 400, "Malformed repositoryUrl");
            return;
        }
        try {
            MavenDescriptorPublisher.PublicationResult result =
                    pubBuilder.build().publishToRemote(targetUri, artifact);
            http.writeJson(exchange, 200, mavenResponseJson(artifact, result, includeArtifacts));
        } catch (MavenPublicationConflictException e) {
            http.writeError(exchange, 409, 40903, e.getMessage());
        } catch (OutboundChannelPolicyException e) {
            http.writeError(exchange, 422, 42201,
                    "Outbound policy refused Maven repository: " + e.getMessage());
        } catch (RegistryStoreException e) {
            http.writeError(exchange, 502, 50201, e.getMessage());
        }
    }

    private SchemaRegistryStore branchStore(HttpExchange exchange, String scope)
            throws IOException {
        ScopedSchemaRegistryStore scoped = requireValidScopeAndStore(exchange, scope);
        if (scoped == null) {
            return null;
        }
        if (!scoped.scopeExists(scope)) {
            http.writeError(exchange, 404, 40401,
                    "Registry scope '" + scope + "' not found");
            return null;
        }
        return scoped.forExistingScope(scope);
    }

    private ScopedSchemaRegistryStore requireValidScopeAndStore(
            HttpExchange exchange,
            String scope) throws IOException {
        ScopedSchemaRegistryStore scoped = requireScopedStore(exchange);
        if (scoped == null) {
            return null;
        }
        try {
            ScopedSchemaRegistryStore.requireScopeName(scope);
            return scoped;
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 400, 400, e.getMessage());
            return null;
        }
    }

    private ScopedSchemaRegistryStore requireScopedStore(HttpExchange exchange) throws IOException {
        if (store instanceof ScopedSchemaRegistryStore scoped) {
            return scoped;
        }
        http.writeError(exchange, 404, 40401, "This store does not support registry scopes");
        return null;
    }

    private ScopePromotionRequest parsePromotionRequest(HttpExchange exchange, String scope)
            throws IOException {
        byte[] raw = http.readBinaryBody(exchange);
        if (raw.length == 0) {
            return ScopePromotionRequest.allSubjects(scope);
        }
        JsonNode body;
        try {
            body = http.json().readTree(raw);
        } catch (IOException e) {
            http.writeError(exchange, 400, 400, "Promotion request body must be valid JSON");
            return null;
        }
        if (body == null || !body.isObject()) {
            http.writeError(exchange, 400, 400, "Promotion request body must be a JSON object");
            return null;
        }
        for (String pin : Set.of("expectedScopeCommit", "expectedTargetCommit")) {
            if (body.has(pin) && !body.get(pin).isTextual()) {
                http.writeError(exchange, 400, 400, pin + " must be a commit string");
                return null;
            }
        }
        Set<String> subjects = new LinkedHashSet<>();
        JsonNode subjectsNode = body.get("subjects");
        if (subjectsNode != null) {
            if (!subjectsNode.isArray()) {
                http.writeError(exchange, 400, 400, "'subjects' must be a JSON string array");
                return null;
            }
            for (JsonNode s : subjectsNode) {
                if (!s.isTextual()) {
                    http.writeError(exchange, 400, 400, "'subjects' must be a JSON string array");
                    return null;
                }
                subjects.add(s.textValue());
            }
        }
        try {
            return new ScopePromotionRequest(
                    scope,
                    subjects,
                    body.path("expectedScopeCommit").asText(""),
                    body.path("expectedTargetCommit").asText(""));
        } catch (IllegalArgumentException e) {
            http.writeError(exchange, 400, 400, e.getMessage());
            return null;
        }
    }

    private ObjectNode scopeInfoJson(ScopeInfo info) {
        ObjectNode node = http.json().createObjectNode()
                .put("scope", info.scope())
                .put("commitId", info.commitId());
        ArrayNode subjects = node.putArray("subjects");
        info.subjects().forEach(subjects::add);
        return node;
    }

    private ObjectNode promotionResultJson(ScopePromotionResult result) {
        ObjectNode node = http.json().createObjectNode()
                .put("scope", result.scope())
                .put("sourceCommitId", result.sourceCommitId())
                .put("targetCommitId", result.targetCommitId())
                .put("noop", result.noop());
        ArrayNode arr = node.putArray("promoted");
        for (PromotedSubject p : result.promoted()) {
            arr.addObject()
                    .put("subject", p.subject())
                    .put("scopeVersion", p.scopeVersion())
                    .put("targetVersion", p.targetVersion())
                    .put("globalId", p.globalId())
                    .put("binaryDescriptor", p.binaryDescriptor());
        }
        return node;
    }

    private ObjectNode mavenResponseJson(
            MavenDescriptorArtifact artifact,
            MavenDescriptorPublisher.PublicationResult pubResult,
            boolean includeArtifacts) {
        MavenCoordinate c = artifact.coordinate();
        ObjectNode out = http.json().createObjectNode()
                .put("coordinate", c.toCanonicalString())
                .put("groupId", c.groupId())
                .put("artifactId", c.artifactId())
                .put("version", c.version())
                .put("classifier", c.classifier())
                .put("jarFileName", c.jarFileName())
                .put("pomFileName", c.pomFileName())
                .put("jarSha256", artifact.jarSha256())
                .put("jarSha1", artifact.jarSha1())
                .put("pomSha256", artifact.pomSha256())
                .put("pomSha1", artifact.pomSha1())
                .put("descriptorSha256", artifact.descriptorSha256())
                .put("canonicalFingerprint", artifact.canonicalFingerprint())
                .put("published", pubResult != null)
                .put("replayed", pubResult != null && pubResult.replayed());
        if (pubResult != null) {
            out.put("targetRepository", pubResult.targetRepository());
        }
        ArrayNode subjectArr = out.putArray("subjects");
        for (MavenDescriptorArtifact.SubjectProvenance s : artifact.subjects()) {
            subjectArr.addObject()
                    .put("subject", s.subject())
                    .put("version", s.version())
                    .put("contentHash", s.contentHash());
        }
        if (includeArtifacts) {
            out.put("pomXml", artifact.pomXml());
            out.put("jarBase64", Base64.getEncoder()
                    .encodeToString(artifact.jarBytes().toByteArray()));
        }
        return out;
    }
}
