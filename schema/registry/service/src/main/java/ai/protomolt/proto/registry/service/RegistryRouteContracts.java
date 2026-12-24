package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.descriptors.HttpRouteContract;
import ai.protomolt.proto.descriptors.StabilityTier;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Route contract definitions, path-segment matching, and required-scope classification for
 * {@link SchemaRegistryServer}.
 *
 * <p>Centralizes the declared HTTP surface so runtime request dispatch and static compatibility
 * baseline snapshots read from one authoritative table.</p>
 */
final class RegistryRouteContracts {

    private static final String METHOD_GET = "GET";
    private static final String METHOD_POST = "POST";
    private static final String METHOD_PUT = "PUT";
    private static final String METHOD_DELETE = "DELETE";
    private static final String ACTIONS_SEGMENT = "actions";
    private static final String SCOPES_SEGMENT = "scopes";
    private static final String SUBJECTS_SEGMENT = "subjects";

    private RegistryRouteContracts() {
    }

    /**
     * Builds the immutable ordered list of {@link HttpRouteContract}s served by a registry
     * server instance, with the health route always at index {@code 0}.
     *
     * @param config              server configuration supplying paths and token requirement
     * @param includeActionRoutes whether action list and execute routes are mounted
     * @return immutable ordered route contracts
     */
    static List<HttpRouteContract> build(
            SchemaRegistryServerConfig config,
            boolean includeActionRoutes) {
        Objects.requireNonNull(config, "config");
        boolean authRequired = config.apiToken() != null;
        List<HttpRouteContract> routes = new ArrayList<>(16);
        routes.add(healthRoute(config));
        addConfluentRoutes(routes, authRequired);
        addNativeRoutes(routes, config.nativePathPrefix(), authRequired, includeActionRoutes);
        return List.copyOf(routes);
    }

    /**
     * Returns the first route contract whose path template matches the decoded request path
     * segments, or {@code null} if no route matches.
     *
     * @param dispatchRoutes non-health route contracts in priority order
     * @param segments       URL-decoded non-empty path segments
     * @return matching route contract, or {@code null}
     */
    static HttpRouteContract match(List<HttpRouteContract> dispatchRoutes, List<String> segments) {
        for (HttpRouteContract candidate : dispatchRoutes) {
            if (candidate.matchesSegments(segments)) {
                return candidate;
            }
        }
        return null;
    }

    /**
     * Determines the authorization scope required for a request before route dispatch, or
     * {@code null} when the mounted action catalog enforces per-action scope declarations.
     *
     * <p>All {@code GET} routes and the {@code POST /subjects/{subject}} content-lookup route
     * require {@link Scopes#SCHEMA_READ}; every mutating route requires
     * {@link Scopes#SCHEMA_WRITE}.</p>
     *
     * @param segments     URL-decoded non-empty path segments
     * @param method       uppercase HTTP verb
     * @param nativePrefix native path prefix without its leading slash
     * @return required scope name, or {@code null} for action routes
     */
    static String requiredScope(List<String> segments, String method, String nativePrefix) {
        if (segments.size() >= 2
                && segments.get(0).equals(nativePrefix)
                && segments.get(1).equals(ACTIONS_SEGMENT)) {
            return null;
        }
        if (METHOD_GET.equals(method)) {
            return Scopes.SCHEMA_READ;
        }
        if (METHOD_POST.equals(method)
                && segments.size() == 2
                && segments.get(0).equals(SUBJECTS_SEGMENT)) {
            return Scopes.SCHEMA_READ;
        }
        if (METHOD_POST.equals(method)
                && segments.size() == 5
                && segments.get(0).equals(nativePrefix)
                && segments.get(1).equals(SCOPES_SEGMENT)
                && segments.get(3).equals(SUBJECTS_SEGMENT)) {
            return Scopes.SCHEMA_READ;
        }
        return Scopes.SCHEMA_WRITE;
    }

    private static HttpRouteContract healthRoute(SchemaRegistryServerConfig config) {
        return new HttpRouteContract(
                SchemaRegistryServer.ROUTE_HEALTH,
                config.healthPath(),
                List.of(METHOD_GET),
                List.of(),
                List.of(),
                "",
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "",
                "HealthStatusResponse",
                List.of(200),
                false,
                StabilityTier.STABLE);
    }

    private static void addConfluentRoutes(List<HttpRouteContract> routes, boolean authRequired) {
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_SUBJECTS_LIST,
                "/subjects",
                List.of(METHOD_GET),
                List.of(),
                List.of(),
                "",
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "",
                "SubjectList",
                List.of(200),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_SUBJECT_LOOKUP,
                "/subjects/{subject}",
                List.of(METHOD_POST),
                List.of("subject"),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "LookupSchemaRequest",
                "RegisteredSchemaResponse",
                List.of(200, 404, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_SUBJECT_VERSIONS,
                "/subjects/{subject}/versions",
                List.of(METHOD_GET, METHOD_POST),
                List.of("subject"),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "RegisterSchemaRequest",
                "SubjectVersionsOrIdResponse",
                List.of(200, 404, 409, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_SUBJECT_VERSION_GET,
                "/subjects/{subject}/versions/{version}",
                List.of(METHOD_GET),
                List.of("subject", "version"),
                List.of(),
                "",
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "",
                "RegisteredSchemaResponse",
                List.of(200, 404, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_SCHEMAS_BY_ID,
                "/schemas/ids/{id}",
                List.of(METHOD_GET),
                List.of("id"),
                List.of(),
                "",
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "",
                "SchemaByIdResponse",
                List.of(200, 404),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_CONFIG_GLOBAL,
                "/config",
                List.of(METHOD_GET, METHOD_PUT),
                List.of(),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "CompatibilityConfigRequest",
                "CompatibilityConfigResponse",
                List.of(200, 409, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_CONFIG_SUBJECT,
                "/config/{subject}",
                List.of(METHOD_GET, METHOD_PUT),
                List.of("subject"),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "CompatibilityConfigRequest",
                "CompatibilityConfigResponse",
                List.of(200, 404, 409, 422),
                authRequired,
                StabilityTier.STABLE));
    }

    private static void addNativeRoutes(
            List<HttpRouteContract> routes,
            String nativePrefix,
            boolean authRequired,
            boolean includeActionRoutes) {
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_DESCRIPTOR_SET,
                nativePrefix + "/subjects/{subject}/descriptor-set",
                List.of(METHOD_GET),
                List.of("subject"),
                List.of(),
                "",
                RegistryHttpSupport.PROTOBUF_CONTENT_TYPE,
                "",
                "google.protobuf.FileDescriptorSet",
                List.of(200, 404),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_REGISTER_DESCRIPTOR_SET,
                nativePrefix + "/subjects/{subject}/versions/descriptor-set",
                List.of(METHOD_POST),
                List.of("subject"),
                List.of(),
                RegistryHttpSupport.PROTOBUF_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "google.protobuf.FileDescriptorSet",
                "RegisterDescriptorSetResponse",
                List.of(200, 400, 409, 415, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_PARQUET_SCHEMA,
                nativePrefix + "/subjects/{subject}/parquet-schema",
                List.of(METHOD_GET),
                List.of("subject"),
                List.of("message"),
                "",
                RegistryHttpSupport.TEXT_CONTENT_TYPE,
                "",
                "ParquetMessageTypeText",
                List.of(200, 400, 404, 422),
                authRequired,
                StabilityTier.STABLE));
        addNativeDocumentRoutes(routes, nativePrefix, authRequired, includeActionRoutes);
        addNativeScopeAndMavenRoutes(routes, nativePrefix, authRequired);
    }

    private static void addNativeScopeAndMavenRoutes(
            List<HttpRouteContract> routes,
            String nativePrefix,
            boolean authRequired) {
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPES_LIST,
                nativePrefix + "/scopes",
                List.of(METHOD_GET),
                List.of(),
                List.of(),
                "",
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "",
                "RegistryScopeListResponse",
                List.of(200, 404),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPE_ITEM,
                nativePrefix + "/scopes/{scope}",
                List.of(METHOD_GET, METHOD_POST, METHOD_DELETE),
                List.of("scope"),
                List.of(),
                "",
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "",
                "RegistryScopeInfoResponse",
                List.of(200, 400, 403, 404, 409),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPE_PROMOTE,
                nativePrefix + "/scopes/{scope}/promote",
                List.of(METHOD_POST),
                List.of("scope"),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "ScopePromotionRequest",
                "ScopePromotionResponse",
                List.of(200, 400, 403, 404, 409, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPE_SUBJECTS_LIST,
                nativePrefix + "/scopes/{scope}/subjects",
                List.of(METHOD_GET),
                List.of("scope"),
                List.of(),
                "",
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "",
                "SubjectList",
                List.of(200, 400, 403, 404),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPE_SUBJECT_LOOKUP,
                nativePrefix + "/scopes/{scope}/subjects/{subject}",
                List.of(METHOD_POST),
                List.of("scope", "subject"),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "LookupSchemaRequest",
                "RegisteredSchemaResponse",
                List.of(200, 400, 403, 404, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPE_SUBJECT_VERSIONS,
                nativePrefix + "/scopes/{scope}/subjects/{subject}/versions",
                List.of(METHOD_GET, METHOD_POST),
                List.of("scope", "subject"),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "RegisterSchemaRequest",
                "SubjectVersionsOrIdResponse",
                List.of(200, 400, 403, 404, 409, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPE_REGISTER_DESCRIPTOR_SET,
                nativePrefix + "/scopes/{scope}/subjects/{subject}/versions/descriptor-set",
                List.of(METHOD_POST),
                List.of("scope", "subject"),
                List.of(),
                RegistryHttpSupport.PROTOBUF_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "google.protobuf.FileDescriptorSet",
                "RegisterDescriptorSetResponse",
                List.of(200, 400, 403, 409, 415, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPE_SUBJECT_VERSION_GET,
                nativePrefix + "/scopes/{scope}/subjects/{subject}/versions/{version}",
                List.of(METHOD_GET),
                List.of("scope", "subject", "version"),
                List.of(),
                "",
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "",
                "RegisteredSchemaResponse",
                List.of(200, 400, 403, 404, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPE_DESCRIPTOR_SET,
                nativePrefix + "/scopes/{scope}/subjects/{subject}/descriptor-set",
                List.of(METHOD_GET),
                List.of("scope", "subject"),
                List.of(),
                "",
                RegistryHttpSupport.PROTOBUF_CONTENT_TYPE,
                "",
                "google.protobuf.FileDescriptorSet",
                List.of(200, 400, 403, 404),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPE_CONFIG_GLOBAL,
                nativePrefix + "/scopes/{scope}/config",
                List.of(METHOD_GET, METHOD_PUT),
                List.of("scope"),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "CompatibilityConfigRequest",
                "CompatibilityConfigResponse",
                List.of(200, 400, 403, 409, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_SCOPE_CONFIG_SUBJECT,
                nativePrefix + "/scopes/{scope}/config/{subject}",
                List.of(METHOD_GET, METHOD_PUT),
                List.of("scope", "subject"),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "CompatibilityConfigRequest",
                "CompatibilityConfigResponse",
                List.of(200, 400, 403, 404, 409, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_MAVEN_PUBLISH,
                nativePrefix + "/maven/publish",
                List.of(METHOD_POST),
                List.of(),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "MavenDescriptorPublishRequest",
                "MavenDescriptorPublishResponse",
                List.of(200, 400, 403, 404, 409, 422),
                authRequired,
                StabilityTier.STABLE));
    }

    private static void addNativeDocumentRoutes(
            List<HttpRouteContract> routes,
            String nativePrefix,
            boolean authRequired,
            boolean includeActionRoutes) {
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_CONFIGS_LIST,
                nativePrefix + "/configs",
                List.of(METHOD_GET),
                List.of(),
                List.of(),
                "",
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "",
                "ConfigNameList",
                List.of(200, 404),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_CONFIGS_ITEM,
                nativePrefix + "/configs/{name}",
                List.of(METHOD_GET, METHOD_PUT),
                List.of("name"),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "ConfigEnvelopeRequest",
                "ConfigEnvelopeResponse",
                List.of(200, 404, 422),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_WORKFLOWS_LIST,
                nativePrefix + "/workflows",
                List.of(METHOD_GET),
                List.of(),
                List.of(),
                "",
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                "",
                "WorkflowNameList",
                List.of(200, 404),
                authRequired,
                StabilityTier.STABLE));
        routes.add(new HttpRouteContract(
                SchemaRegistryServer.ROUTE_NATIVE_WORKFLOWS_ITEM,
                nativePrefix + "/workflows/{name}",
                List.of(METHOD_GET, METHOD_PUT),
                List.of("name"),
                List.of(),
                RegistryHttpSupport.JSON_CONTENT_TYPE,
                RegistryHttpSupport.WORKFLOW_JSON_CONTENT_TYPE,
                "WorkflowDefinitionRequest",
                "WorkflowDefinitionResponse",
                List.of(200, 404, 422),
                authRequired,
                StabilityTier.STABLE));
        if (includeActionRoutes) {
            routes.add(new HttpRouteContract(
                    SchemaRegistryServer.ROUTE_NATIVE_ACTIONS_LIST,
                    nativePrefix + "/actions",
                    List.of(METHOD_GET),
                    List.of(),
                    List.of(),
                    "",
                    RegistryHttpSupport.JSON_CONTENT_TYPE,
                    "",
                    "ActionListResponse",
                    List.of(200),
                    authRequired,
                    StabilityTier.STABLE));
            routes.add(new HttpRouteContract(
                    SchemaRegistryServer.ROUTE_NATIVE_ACTIONS_EXECUTE,
                    nativePrefix + "/actions/{name}",
                    List.of(METHOD_POST),
                    List.of("name"),
                    List.of(),
                    RegistryHttpSupport.JSON_CONTENT_TYPE,
                    RegistryHttpSupport.JSON_CONTENT_TYPE,
                    "ActionExecuteRequest",
                    "ActionExecuteResponse",
                    List.of(200, 400, 403, 404, 413, 422, 429),
                    authRequired,
                    StabilityTier.STABLE));
        }
    }
}
