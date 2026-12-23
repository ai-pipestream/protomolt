package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.ScopeBudgets;
import ai.protomolt.proto.authz.CallerResolver;
import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.HttpRouteContract;
import ai.protomolt.proto.descriptors.StabilityTier;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Confluent-subjects-protocol facade over a {@link SchemaRegistryStore}: JDK
 * {@link HttpServer} on virtual threads, zero extra dependencies, matching the
 * {@code servers/jdk} REST host idiom.
 *
 * <h2>Endpoints (content type {@code application/vnd.schemaregistry.v1+json})</h2>
 * <ul>
 *   <li>{@code GET /subjects}, {@code GET /subjects/{subject}/versions},
 *       {@code GET /subjects/{subject}/versions/{version|latest}}</li>
 *   <li>{@code POST /subjects/{subject}/versions} (register, response {@code {id}}),
 *       {@code POST /subjects/{subject}} (lookup by content)</li>
 *   <li>{@code GET /schemas/ids/{id}}</li>
 *   <li>{@code GET|PUT /config} and {@code GET|PUT /config/{subject}}, including the
 *       Confluent key quirk: PUT bodies/responses use {@code compatibility}, GET responses use
 *       {@code compatibilityLevel}</li>
 *   <li>native extras: {@code GET {nativePrefix}/subjects/{subject}/descriptor-set} (binary
 *       {@code FileDescriptorSet} of the subject's latest schema plus transitive references),
 *       {@code GET {nativePrefix}/subjects/{subject}/parquet-schema?message={fqn}[&version={n}]}
 *       (the Parquet schema of one message of the subject as canonical schema text, derived on
 *       read from the descriptor and never stored) and
 *       {@code GET /health}</li>
 * </ul>
 *
 * <p>Errors are Confluent-style {@code {error_code, message}} JSON: 40401 unknown subject,
 * 40402 unknown version, 40403 schema not found, 42201 invalid schema (also unknown
 * references and non-PROTOBUF schema types), 42202 invalid version, 42203 invalid
 * compatibility level, 409 incompatible registration. Subject path segments are URL-decoded,
 * so import-path subjects containing slashes round-trip.</p>
 *
 * <p>With {@link SchemaRegistryServerConfig#apiToken()} set, every request except the health
 * endpoint must present the shared secret as an {@code api_token} header or bearer
 * credential; the registry carries writes and action execution, so it sits behind the same
 * boundary as the other operational surfaces.</p>
 */
@ApiStability(StabilityTier.STABLE)
public final class SchemaRegistryServer implements AutoCloseable {

    /** Canonical route ID for {@code GET {healthPath}}. */
    public static final String ROUTE_HEALTH = "schema-registry:health";
    /** Canonical route ID for {@code GET /subjects}. */
    public static final String ROUTE_SUBJECTS_LIST = "schema-registry:subjects.list";
    /** Canonical route ID for {@code POST /subjects/{subject}}. */
    public static final String ROUTE_SUBJECT_LOOKUP = "schema-registry:subject.lookup";
    /** Canonical route ID for {@code GET|POST /subjects/{subject}/versions}. */
    public static final String ROUTE_SUBJECT_VERSIONS = "schema-registry:subject.versions";
    /** Canonical route ID for {@code GET /subjects/{subject}/versions/{version}}. */
    public static final String ROUTE_SUBJECT_VERSION_GET = "schema-registry:subject.version.get";
    /** Canonical route ID for {@code GET /schemas/ids/{id}}. */
    public static final String ROUTE_SCHEMAS_BY_ID = "schema-registry:schemas.by-id";
    /** Canonical route ID for {@code GET|PUT /config}. */
    public static final String ROUTE_CONFIG_GLOBAL = "schema-registry:config.global";
    /** Canonical route ID for {@code GET|PUT /config/{subject}}. */
    public static final String ROUTE_CONFIG_SUBJECT = "schema-registry:config.subject";
    /** Canonical route ID for {@code GET {nativePrefix}/subjects/{subject}/descriptor-set}. */
    public static final String ROUTE_NATIVE_DESCRIPTOR_SET = "schema-registry:native.descriptor-set";
    /** Canonical route ID for {@code POST {nativePrefix}/subjects/{subject}/versions/descriptor-set}. */
    public static final String ROUTE_NATIVE_REGISTER_DESCRIPTOR_SET =
            "schema-registry:native.descriptor-set.register";
    /** Canonical route ID for {@code GET {nativePrefix}/subjects/{subject}/parquet-schema}. */
    public static final String ROUTE_NATIVE_PARQUET_SCHEMA = "schema-registry:native.parquet-schema";
    /** Canonical route ID for {@code GET {nativePrefix}/configs}. */
    public static final String ROUTE_NATIVE_CONFIGS_LIST = "schema-registry:native.configs.list";
    /** Canonical route ID for {@code GET|PUT {nativePrefix}/configs/{name}}. */
    public static final String ROUTE_NATIVE_CONFIGS_ITEM = "schema-registry:native.configs.item";
    /** Canonical route ID for {@code GET {nativePrefix}/workflows}. */
    public static final String ROUTE_NATIVE_WORKFLOWS_LIST = "schema-registry:native.workflows.list";
    /** Canonical route ID for {@code GET|PUT {nativePrefix}/workflows/{name}}. */
    public static final String ROUTE_NATIVE_WORKFLOWS_ITEM = "schema-registry:native.workflows.item";
    /** Canonical route ID for {@code GET {nativePrefix}/actions}. */
    public static final String ROUTE_NATIVE_ACTIONS_LIST = "schema-registry:native.actions.list";
    /** Canonical route ID for {@code POST {nativePrefix}/actions/{name}}. */
    public static final String ROUTE_NATIVE_ACTIONS_EXECUTE = "schema-registry:native.actions.execute";
    /** Canonical route ID for {@code GET {nativePrefix}/scopes}. */
    public static final String ROUTE_NATIVE_SCOPES_LIST = "schema-registry:native.scopes.list";
    /** Canonical route ID for {@code GET|POST|DELETE {nativePrefix}/scopes/{scope}}. */
    public static final String ROUTE_NATIVE_SCOPE_ITEM = "schema-registry:native.scopes.item";
    /** Canonical route ID for {@code POST {nativePrefix}/scopes/{scope}/promote}. */
    public static final String ROUTE_NATIVE_SCOPE_PROMOTE = "schema-registry:native.scopes.promote";
    /** Canonical route ID for {@code GET {nativePrefix}/scopes/{scope}/subjects}. */
    public static final String ROUTE_NATIVE_SCOPE_SUBJECTS_LIST =
            "schema-registry:native.scopes.subjects.list";
    /** Canonical route ID for {@code POST {nativePrefix}/scopes/{scope}/subjects/{subject}}. */
    public static final String ROUTE_NATIVE_SCOPE_SUBJECT_LOOKUP =
            "schema-registry:native.scopes.subject.lookup";
    /** Canonical route ID for {@code GET|POST {nativePrefix}/scopes/{scope}/subjects/{subject}/versions}. */
    public static final String ROUTE_NATIVE_SCOPE_SUBJECT_VERSIONS =
            "schema-registry:native.scopes.subject.versions";
    /** Canonical route ID for {@code POST {nativePrefix}/scopes/{scope}/subjects/{subject}/versions/descriptor-set}. */
    public static final String ROUTE_NATIVE_SCOPE_REGISTER_DESCRIPTOR_SET =
            "schema-registry:native.scopes.descriptor-set.register";
    /** Canonical route ID for {@code GET {nativePrefix}/scopes/{scope}/subjects/{subject}/versions/{version}}. */
    public static final String ROUTE_NATIVE_SCOPE_SUBJECT_VERSION_GET =
            "schema-registry:native.scopes.subject.version.get";
    /** Canonical route ID for {@code GET {nativePrefix}/scopes/{scope}/subjects/{subject}/descriptor-set}. */
    public static final String ROUTE_NATIVE_SCOPE_DESCRIPTOR_SET =
            "schema-registry:native.scopes.descriptor-set";
    /** Canonical route ID for {@code GET|PUT {nativePrefix}/scopes/{scope}/config}. */
    public static final String ROUTE_NATIVE_SCOPE_CONFIG_GLOBAL =
            "schema-registry:native.scopes.config.global";
    /** Canonical route ID for {@code GET|PUT {nativePrefix}/scopes/{scope}/config/{subject}}. */
    public static final String ROUTE_NATIVE_SCOPE_CONFIG_SUBJECT =
            "schema-registry:native.scopes.config.subject";
    /** Canonical route ID for {@code POST {nativePrefix}/maven/publish}. */
    public static final String ROUTE_NATIVE_MAVEN_PUBLISH =
            "schema-registry:native.maven.publish";

    private static final String METHOD_GET = "GET";
    private static final String SCOPED_ROUTE_PREFIX = "schema-registry:native.scopes.";

    /**
     * Returns the immutable list of {@link HttpRouteContract}s served by a
     * {@link SchemaRegistryServer} with the given configuration and action-mount setting.
     *
     * @param config              server configuration supplying {@code healthPath}, {@code nativePathPrefix}, and {@code apiToken}
     * @param includeActionRoutes whether an {@link ActionCatalog} is mounted under {@code {nativePathPrefix}/actions}
     * @return immutable ordered route contracts
     */
    public static List<HttpRouteContract> routeContracts(
            SchemaRegistryServerConfig config,
            boolean includeActionRoutes) {
        return RegistryRouteContracts.build(config, includeActionRoutes);
    }

    private final SchemaRegistryServerConfig config;
    private final HttpRouteContract healthRoute;
    private final List<HttpRouteContract> dispatchRoutes;
    private final RegistryHttpSupport http;
    private final RegistryScopeAuthorizer scopeAuthorizer;
    private final ConfluentRegistryHandler confluentHandler;
    private final NativeArtifactHandler artifactHandler;
    private final NativeDocumentHandler documentHandler;
    private final ScopedRegistryHandler scopedHandler;
    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final AtomicReference<HttpServer> httpServer = new AtomicReference<>();
    private volatile ExecutorService executor;

    /**
     * Creates a builder for configuring a {@link SchemaRegistryServer} with optional action
     * catalog, caller resolver, branch-scope authorizer, and outbound Maven publication policy.
     *
     * @param config server configuration
     * @param store  backing schema registry store
     * @return server builder
     */
    public static Builder builder(SchemaRegistryServerConfig config, SchemaRegistryStore store) {
        return new Builder(config, store);
    }

    /**
     * Creates a server with default configuration over {@code store}.
     *
     * @param store backing schema registry store
     */
    public SchemaRegistryServer(SchemaRegistryStore store) {
        this(SchemaRegistryServerConfig.defaults(), store);
    }

    /**
     * Creates a server with the given configuration and backing store.
     *
     * @param config server configuration
     * @param store  backing schema registry store
     */
    public SchemaRegistryServer(SchemaRegistryServerConfig config, SchemaRegistryStore store) {
        this(config, store, null);
    }

    /**
     * A server that additionally mounts the given action catalog under
     * {@code {nativePathPrefix}/actions}: {@code GET .../actions} lists the actions with their
     * input schemas; {@code POST .../actions/{name}} executes one with a JSON body. Action
     * failures map to the action error envelope with {@code unknown-action} as 404,
     * {@code invalid-input} as 400, {@code invalid-response} as 500, and other action errors by code.
     *
     * @param config  server configuration
     * @param store   backing schema registry store
     * @param actions optional action catalog to mount
     */
    public SchemaRegistryServer(
            SchemaRegistryServerConfig config,
            SchemaRegistryStore store,
            ActionCatalog actions) {
        this(config, store, actions, null);
    }

    /**
     * With a resolver, a credential a mounted access policy names authenticates as its
     * principal: reads require {@code schema-read}, writes require {@code schema-write},
     * and the action endpoint dispatches through the scoped catalog so each verb's own
     * declaration applies.
     *
     * @param config   server configuration
     * @param store    backing schema registry store
     * @param actions  optional action catalog to mount
     * @param resolver optional access-policy caller resolver
     */
    public SchemaRegistryServer(
            SchemaRegistryServerConfig config,
            SchemaRegistryStore store,
            ActionCatalog actions,
            CallerResolver resolver) {
        this(builder(config, store).actions(actions).callerResolver(resolver));
    }

    private SchemaRegistryServer(Builder builder) {
        this.config = builder.config;
        SchemaRegistryStore verifiedStore = builder.store;
        if (builder.resolver != null && config.apiToken() == null) {
            throw new IllegalArgumentException(
                    "an access-policy resolver requires the operator api token");
        }
        List<HttpRouteContract> allRoutes = routeContracts(config, builder.actions != null);
        this.healthRoute = allRoutes.get(0);
        this.dispatchRoutes = allRoutes.subList(1, allRoutes.size());
        // The route table and the mounted catalog are one enforcement boundary: they
        // spend on the catalog's ledger so a caller cannot take its per-scope budget
        // once on a schema route and again on an action.
        ScopeBudgets budgets =
                builder.actions == null ? new ScopeBudgets() : builder.actions.budgets();
        this.http = new RegistryHttpSupport(config, new ObjectMapper(), budgets, builder.resolver);
        this.scopeAuthorizer = builder.scopeAuthorizer;
        this.confluentHandler = new ConfluentRegistryHandler(verifiedStore, http);
        this.artifactHandler = new NativeArtifactHandler(verifiedStore, http);
        this.documentHandler = new NativeDocumentHandler(verifiedStore, builder.actions, http);
        this.scopedHandler = new ScopedRegistryHandler(
                verifiedStore, http, builder.scopeAuthorizer, builder.outboundPolicy);
        if (builder.actions != null) {
            // On the catalog, not on this server's action route: the same catalog also answers
            // gRPC, the REST gateway and MCP, and an action reaches main from any of them.
            builder.actions.addGate((caller, action) -> action.writesRegistryMain()
                    ? scopeAuthorizer.refuse(
                            caller, RegistryScopeAuthorizer.AccessKind.WRITE_MAIN, "")
                    : Optional.empty());
        }
    }

    /**
     * Returns the immutable list of {@link HttpRouteContract}s served by this server instance.
     *
     * @return immutable ordered route contracts
     */
    public List<HttpRouteContract> routeContracts() {
        List<HttpRouteContract> all = new ArrayList<>(1 + dispatchRoutes.size());
        all.add(healthRoute);
        all.addAll(dispatchRoutes);
        return List.copyOf(all);
    }

    /**
     * Starts the server and returns the bound port.
     *
     * @return the bound TCP port
     */
    public int start() {
        lifecycleLock.lock();
        try {
            if (httpServer.get() != null) {
                throw new IllegalStateException("Server already started");
            }
            HttpServer server;
            try {
                server = HttpServer.create(new InetSocketAddress(config.host(), config.port()), 0);
            } catch (IOException e) {
                throw new IllegalStateException("Failed to start schema registry server", e);
            }
            ExecutorService workerPool = Executors.newVirtualThreadPerTaskExecutor();
            try {
                server.createContext("/", this::handle);
                server.setExecutor(workerPool);
                server.start();
            } catch (Throwable t) {
                // The socket is bound after create(); release it before rethrowing.
                server.stop(0);
                workerPool.shutdownNow();
                throw new IllegalStateException("Failed to start schema registry server", t);
            }
            this.executor = workerPool;
            httpServer.set(server);
            return server.getAddress().getPort();
        } finally {
            lifecycleLock.unlock();
        }
    }

    /**
     * The bound port (useful with {@code port = 0}).
     *
     * @return the bound TCP port
     */
    public int actualPort() {
        HttpServer server = httpServer.get();
        if (server == null) {
            throw new IllegalStateException("Server not started");
        }
        return server.getAddress().getPort();
    }

    /**
     * Returns the server configuration.
     *
     * @return server configuration
     */
    public SchemaRegistryServerConfig config() {
        return config;
    }

    @Override
    public void close() {
        HttpServer server;
        ExecutorService workerPool;
        lifecycleLock.lock();
        try {
            server = httpServer.getAndSet(null);
            workerPool = executor;
            executor = null;
        } finally {
            lifecycleLock.unlock();
        }
        if (server != null) {
            // Small grace period so in-flight exchanges can finish.
            server.stop(1);
        }
        if (workerPool != null) {
            workerPool.shutdown();
        }
    }

    static FileDescriptorSet topologicallyOrdered(FileDescriptorSet set) {
        return NativeArtifactHandler.topologicallyOrdered(set);
    }

    static List<String> splitOn(String text, char separator) {
        return RegistryHttpSupport.splitOn(text, separator);
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            route(exchange);
        } catch (RegistryHttpSupport.RequestTooLargeException e) {
            http.writeError(exchange, 413, 413, e.getMessage());
        } catch (Exception e) {
            http.internalError(exchange, "request handling failed", e);
        }
    }

    private void route(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod().toUpperCase(Locale.ROOT);
        String rawPath = exchange.getRequestURI().getRawPath();
        if (healthRoute.pathTemplate().equals(rawPath)) {
            if (!healthRoute.allowsMethod(method)) {
                http.methodNotAllowed(exchange, healthRoute.allowHeader());
            } else {
                http.writeJson(exchange, 200, http.json().createObjectNode().put("status", "UP"));
            }
            return;
        }
        Caller caller = http.authenticate(exchange);
        if (caller == null) {
            return;
        }
        List<String> segments = RegistryHttpSupport.decodeSegments(rawPath);
        String nativePrefix = config.nativePathPrefix().substring(1);
        String required = RegistryRouteContracts.requiredScope(segments, method, nativePrefix);
        if (!http.enforceScopeAndBudget(exchange, caller, required, method, rawPath)) {
            return;
        }
        HttpRouteContract matched = RegistryRouteContracts.match(dispatchRoutes, segments);
        if (matched == null) {
            http.writeError(exchange, 404, 404, "HTTP 404 Not Found");
            return;
        }
        if (!matched.allowsMethod(method)) {
            http.methodNotAllowed(exchange, matched.allowHeader());
            return;
        }
        if (!enforceBranchAuthorization(exchange, matched.routeId(), method, segments, caller)) {
            return;
        }
        dispatch(exchange, matched.routeId(), method, segments, caller);
    }

    private boolean enforceBranchAuthorization(
            HttpExchange exchange,
            String routeId,
            String method,
            List<String> segments,
            Caller caller) throws IOException {
        if (caller.unrestricted()) {
            return true;
        }
        RegistryScopeAuthorizer.AccessKind kind = branchAccessKind(routeId, method);
        if (kind == null) {
            return true;
        }
        String targetScope = segments.size() >= 3 && routeId.startsWith(SCOPED_ROUTE_PREFIX)
                ? segments.get(2)
                : "";
        var refusal = scopeAuthorizer.refuse(caller, kind, targetScope);
        if (refusal.isPresent()) {
            http.writeError(exchange, 403, 403, refusal.get());
            return false;
        }
        return true;
    }

    private static RegistryScopeAuthorizer.AccessKind branchAccessKind(
            String routeId,
            String method) {
        return switch (routeId) {
            case ROUTE_SUBJECT_VERSIONS, ROUTE_CONFIG_GLOBAL, ROUTE_CONFIG_SUBJECT,
                    ROUTE_NATIVE_CONFIGS_ITEM, ROUTE_NATIVE_WORKFLOWS_ITEM ->
                    METHOD_GET.equals(method) ? null : RegistryScopeAuthorizer.AccessKind.WRITE_MAIN;
            case ROUTE_NATIVE_REGISTER_DESCRIPTOR_SET ->
                    RegistryScopeAuthorizer.AccessKind.WRITE_MAIN;
            case ROUTE_NATIVE_SCOPE_PROMOTE ->
                    RegistryScopeAuthorizer.AccessKind.PROMOTE_TO_MAIN;
            case ROUTE_NATIVE_SCOPE_ITEM, ROUTE_NATIVE_SCOPE_SUBJECT_VERSIONS,
                    ROUTE_NATIVE_SCOPE_CONFIG_GLOBAL, ROUTE_NATIVE_SCOPE_CONFIG_SUBJECT ->
                    METHOD_GET.equals(method)
                            ? RegistryScopeAuthorizer.AccessKind.READ_SCOPE
                            : RegistryScopeAuthorizer.AccessKind.WRITE_SCOPE;
            case ROUTE_NATIVE_SCOPE_REGISTER_DESCRIPTOR_SET ->
                    RegistryScopeAuthorizer.AccessKind.WRITE_SCOPE;
            case ROUTE_NATIVE_SCOPE_SUBJECTS_LIST, ROUTE_NATIVE_SCOPE_SUBJECT_LOOKUP,
                    ROUTE_NATIVE_SCOPE_SUBJECT_VERSION_GET, ROUTE_NATIVE_SCOPE_DESCRIPTOR_SET ->
                    RegistryScopeAuthorizer.AccessKind.READ_SCOPE;
            // Reads of main need no branch grant. An action does when it writes main, which
            // only the catalog can tell; the gate this server adds to it decides there.
            default -> null;
        };
    }

    private void dispatch(
            HttpExchange exchange,
            String routeId,
            String method,
            List<String> segments,
            Caller caller) throws IOException {
        switch (routeId) {
            case ROUTE_SUBJECTS_LIST -> confluentHandler.listSubjects(exchange);
            case ROUTE_SUBJECT_LOOKUP -> confluentHandler.lookupByContent(exchange, segments.get(1));
            case ROUTE_SUBJECT_VERSIONS -> {
                if (METHOD_GET.equals(method)) {
                    confluentHandler.listVersions(exchange, segments.get(1));
                } else {
                    confluentHandler.register(exchange, segments.get(1));
                }
            }
            case ROUTE_SUBJECT_VERSION_GET ->
                    confluentHandler.getVersion(exchange, segments.get(1), segments.get(3));
            case ROUTE_SCHEMAS_BY_ID -> confluentHandler.getById(exchange, segments.get(2));
            case ROUTE_CONFIG_GLOBAL -> {
                if (METHOD_GET.equals(method)) {
                    confluentHandler.getGlobalConfig(exchange);
                } else {
                    confluentHandler.putGlobalConfig(exchange);
                }
            }
            case ROUTE_CONFIG_SUBJECT -> {
                if (METHOD_GET.equals(method)) {
                    confluentHandler.getSubjectConfig(exchange, segments.get(1));
                } else {
                    confluentHandler.putSubjectConfig(exchange, segments.get(1));
                }
            }
            case ROUTE_NATIVE_DESCRIPTOR_SET ->
                    artifactHandler.descriptorSet(exchange, segments.get(2));
            case ROUTE_NATIVE_REGISTER_DESCRIPTOR_SET ->
                    artifactHandler.registerDescriptorSet(exchange, segments.get(2));
            case ROUTE_NATIVE_PARQUET_SCHEMA ->
                    artifactHandler.parquetSchema(exchange, segments.get(2));
            case ROUTE_NATIVE_CONFIGS_LIST -> documentHandler.listConfigs(exchange);
            case ROUTE_NATIVE_CONFIGS_ITEM -> {
                if (METHOD_GET.equals(method)) {
                    documentHandler.getConfig(exchange, segments.get(2));
                } else {
                    documentHandler.putConfig(exchange, segments.get(2));
                }
            }
            case ROUTE_NATIVE_WORKFLOWS_LIST -> documentHandler.listWorkflows(exchange);
            case ROUTE_NATIVE_WORKFLOWS_ITEM -> {
                if (METHOD_GET.equals(method)) {
                    documentHandler.getWorkflow(exchange, segments.get(2));
                } else {
                    documentHandler.putWorkflow(exchange, segments.get(2));
                }
            }
            case ROUTE_NATIVE_ACTIONS_LIST -> documentHandler.listActions(exchange, caller);
            case ROUTE_NATIVE_ACTIONS_EXECUTE ->
                    documentHandler.executeAction(exchange, segments.get(2), caller);
            case ROUTE_NATIVE_SCOPES_LIST -> scopedHandler.listScopes(exchange, caller);
            case ROUTE_NATIVE_SCOPE_ITEM ->
                    scopedHandler.handleScopeItem(exchange, method, segments.get(2));
            case ROUTE_NATIVE_SCOPE_PROMOTE ->
                    scopedHandler.promoteScope(exchange, segments.get(2));
            case ROUTE_NATIVE_SCOPE_SUBJECTS_LIST ->
                    scopedHandler.listScopedSubjects(exchange, segments.get(2));
            case ROUTE_NATIVE_SCOPE_SUBJECT_LOOKUP ->
                    scopedHandler.lookupScopedSubject(exchange, segments.get(2), segments.get(4));
            case ROUTE_NATIVE_SCOPE_SUBJECT_VERSIONS ->
                    scopedHandler.handleScopedSubjectVersions(
                            exchange, method, segments.get(2), segments.get(4));
            case ROUTE_NATIVE_SCOPE_REGISTER_DESCRIPTOR_SET ->
                    scopedHandler.registerScopedDescriptorSet(
                            exchange, segments.get(2), segments.get(4));
            case ROUTE_NATIVE_SCOPE_SUBJECT_VERSION_GET ->
                    scopedHandler.getScopedSubjectVersion(
                            exchange, segments.get(2), segments.get(4), segments.get(6));
            case ROUTE_NATIVE_SCOPE_DESCRIPTOR_SET ->
                    scopedHandler.getScopedDescriptorSet(
                            exchange, segments.get(2), segments.get(4));
            case ROUTE_NATIVE_SCOPE_CONFIG_GLOBAL ->
                    scopedHandler.handleScopedGlobalConfig(exchange, method, segments.get(2));
            case ROUTE_NATIVE_SCOPE_CONFIG_SUBJECT ->
                    scopedHandler.handleScopedSubjectConfig(
                            exchange, method, segments.get(2), segments.get(4));
            case ROUTE_NATIVE_MAVEN_PUBLISH -> scopedHandler.publishMaven(exchange, caller);
            default -> http.writeError(exchange, 404, 404, "HTTP 404 Not Found");
        }
    }

    /** Fluent builder for {@link SchemaRegistryServer}. */
    @ApiStability(StabilityTier.STABLE)
    public static final class Builder {

        private final SchemaRegistryServerConfig config;
        private final SchemaRegistryStore store;
        private ActionCatalog actions;
        private CallerResolver resolver;
        private RegistryScopeAuthorizer scopeAuthorizer = RegistryScopeAuthorizer.unrestricted();
        private OutboundChannelPolicy outboundPolicy = OutboundChannelPolicy.defaults();

        private Builder(SchemaRegistryServerConfig config, SchemaRegistryStore store) {
            this.config = Objects.requireNonNull(config, "config");
            this.store = Objects.requireNonNull(store, "store");
        }

        /** Mounts an optional {@link ActionCatalog} under {@code {nativePathPrefix}/actions}. */
        public Builder actions(ActionCatalog actions) {
            this.actions = actions;
            return this;
        }

        /** Mounts an optional access-policy {@link CallerResolver}. */
        public Builder callerResolver(CallerResolver resolver) {
            this.resolver = resolver;
            return this;
        }

        /**
         * Configures per-principal branch-scope, promotion, and Maven publication authorization.
         * With {@link #actions(ActionCatalog)} the {@code WRITE_MAIN} decision also applies to
         * every action that writes main, on every surface that serves the same catalog.
         */
        public Builder scopeAuthorizer(RegistryScopeAuthorizer scopeAuthorizer) {
            this.scopeAuthorizer = Objects.requireNonNull(scopeAuthorizer, "scopeAuthorizer");
            return this;
        }

        /** Configures the shared {@link OutboundChannelPolicy} enforced on remote Maven publication. */
        public Builder outboundPolicy(OutboundChannelPolicy outboundPolicy) {
            this.outboundPolicy = Objects.requireNonNull(outboundPolicy, "outboundPolicy");
            return this;
        }

        /** Builds the configured {@link SchemaRegistryServer}. */
        public SchemaRegistryServer build() {
            return new SchemaRegistryServer(this);
        }
    }
}
