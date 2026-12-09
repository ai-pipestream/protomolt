package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.authz.AuthenticatedCaller;
import ai.protomolt.proto.authz.RequestCallerResolver;
import ai.protomolt.proto.authz.RequestHeaders;
import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.HttpRouteContract;
import ai.protomolt.proto.descriptors.StabilityTier;
import ai.protomolt.proto.http.connect.ConnectGateway;
import ai.protomolt.proto.repo.accession.DocumentUploads;
import ai.protomolt.proto.repo.accession.UploadHttpHandler;
import ai.protomolt.proto.repo.archive.DocumentArchive;
import ai.protomolt.proto.repo.spi.RepositoryCaller;

import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The repository host's HTTP port: the parts-based document upload route, the
 * archive rendition route, optional extra context routes, an optional Connect gateway,
 * and the console bundle at {@link RepositoryConsole#PATH}.
 * The document route belongs to {@link UploadHttpHandler}, which owns its receipts,
 * status mapping, and credential check; the archive route delegates to
 * {@link ArchiveUploadHttpHandler}. {@code Content-Length} is required on upload routes.
 * Physical keys are immutable per-attempt keys; the receipt returns the committed
 * reference, including on deduplicated uploads.
 */
@ApiStability(StabilityTier.STABLE)
public final class UploadHttpServer implements AutoCloseable {

    /** The claim-check store's upload route. */
    public static final String UPLOAD_PATH = "/v1/documents:upload";

    /** The archive's upload route (served when the archive surface is wired). */
    public static final String ARCHIVE_UPLOAD_PATH = "/v1/archive:upload";

    /**
     * The challenge every 401 from the archive route carries (RFC 9110 section 15.5.2). It
     * names the server only: not the presented credential, not the route's methods.
     */
    public static final String WWW_AUTHENTICATE = UploadHttpHandler.WWW_AUTHENTICATE;

    /** Canonical route ID for {@link #UPLOAD_PATH}. */
    public static final String ROUTE_DOCUMENTS_UPLOAD = "repo-http:documents.upload";

    /** Canonical route ID for {@link #ARCHIVE_UPLOAD_PATH}. */
    public static final String ROUTE_ARCHIVE_UPLOAD = "repo-http:archive.upload";

    /**
     * The path reserved for the Connect gateway; an extra route can neither be it nor sit
     * under it.
     */
    public static final String CONNECT_PATH = "/connect";

    private static final HttpRouteContract DOCUMENTS_UPLOAD_ROUTE = new HttpRouteContract(
            ROUTE_DOCUMENTS_UPLOAD,
            UPLOAD_PATH,
            List.of("POST"),
            List.of(),
            List.of(),
            "application/octet-stream",
            "application/json; charset=utf-8",
            "bytes",
            "ai.protomolt.proto.repo.v2.UploadDocumentResponse",
            List.of(200, 400, 401, 403, 404, 405, 409, 411, 429, 503),
            true,
            StabilityTier.STABLE);

    private static final HttpRouteContract ARCHIVE_UPLOAD_ROUTE = new HttpRouteContract(
            ROUTE_ARCHIVE_UPLOAD,
            ARCHIVE_UPLOAD_PATH,
            List.of("POST"),
            List.of(),
            List.of(),
            "application/octet-stream",
            "application/protobuf",
            "bytes",
            "ai.protomolt.proto.repo.archive.v1.UploadRenditionResponse",
            List.of(200, 400, 401, 403, 404, 405, 409, 411, 429, 502, 503),
            true,
            StabilityTier.STABLE);

    private static final List<HttpRouteContract> ROUTE_CONTRACTS =
            List.of(DOCUMENTS_UPLOAD_ROUTE, ARCHIVE_UPLOAD_ROUTE);

    /**
     * Returns the immutable list of binary upload {@link HttpRouteContract}s served by
     * {@link UploadHttpServer}.
     *
     * @return immutable ordered route contracts
     */
    public static List<HttpRouteContract> routeContracts() {
        return ROUTE_CONTRACTS;
    }

    private static final Logger LOG = LoggerFactory.getLogger(UploadHttpServer.class);

    private record MountConfig(
            DocumentUploads uploads,
            DocumentArchive archive,
            RepositoryConsole console,
            Map<String, HttpHandler> routes,
            ConnectGateway gateway) {
    }

    private record AuthConfig(
            String apiToken,
            Supplier<RepositoryCaller> callers,
            RequestCallerResolver requestCallers,
            Function<AuthenticatedCaller, RepositoryCaller> bindCaller) {
    }

    private final HttpHandler documentUploads;
    private final HttpHandler archiveUploads;
    private final RepositoryConsole console;
    private final Map<String, HttpHandler> routes;
    private final ConnectGateway gateway;
    private final RequestCallerResolver requestCallers;

    private HttpServer server;
    private ExecutorService executor;

    /**
     * Serves {@link #UPLOAD_PATH} through the parts-based {@link UploadHttpHandler}
     * over {@code uploads}; its receipts, status mapping and credential check are the
     * handler's own. {@link #ARCHIVE_UPLOAD_PATH} routes to {@code archive} when one is
     * wired. Both routes demand the same operator credential. {@link RepositoryConsole#PATH}
     * serves {@code console}'s static bundle without a credential.
     *
     * @param uploads the parts-based streaming upload coordinator, or null to leave
     *        the document route unmounted (archive-only host)
     * @param callers supplies the caller a request acts as once its credential matches
     * @param apiToken the operator credential both routes require
     * @param archive the v2 document archive rendition port, or null to leave
     *        {@link #ARCHIVE_UPLOAD_PATH} unmounted
     * @param console the console bundle served at {@link RepositoryConsole#PATH};
     *        {@link RepositoryConsole#notConfigured()} answers that route with 503
     */
    public UploadHttpServer(DocumentUploads uploads, Supplier<RepositoryCaller> callers,
            String apiToken, DocumentArchive archive, RepositoryConsole console) {
        this(uploads, callers, apiToken, archive, console, Map.of());
    }

    /**
     * Serves the routes of
     * {@link #UploadHttpServer(DocumentUploads, Supplier, String, DocumentArchive, RepositoryConsole)}
     * plus {@code routes}, each mounted as its own context before the server starts. The
     * server matches the longest context path, so a route such as {@code /console/session}
     * takes precedence over the console bundle below it. A route owns its own credential
     * check; none is applied for it here.
     *
     * @param uploads the parts-based streaming upload coordinator, or null to leave
     *        the document route unmounted (archive-only host)
     * @param callers supplies the caller a request acts as once its credential matches
     * @param apiToken the operator credential both upload routes require
     * @param archive the v2 document archive rendition port, or null to leave
     *        {@link #ARCHIVE_UPLOAD_PATH} unmounted
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     * @param routes extra context path to handler; a path must start with {@code /}, must
     *        not be {@code /}, a built-in route, {@link #CONNECT_PATH} or under it
     * @throws IllegalArgumentException when a route path is refused
     */
    public UploadHttpServer(DocumentUploads uploads, Supplier<RepositoryCaller> callers,
            String apiToken, DocumentArchive archive, RepositoryConsole console,
            Map<String, HttpHandler> routes) {
        this(uploads, callers, apiToken, archive, console, routes, null, null, null);
    }

    /**
     * Serves the routes of
     * {@link #UploadHttpServer(DocumentUploads, Supplier, String, DocumentArchive, RepositoryConsole, Map)}
     * plus {@code gateway} at {@link #CONNECT_PATH}, the console's Connect calls on the same
     * origin as the bundle. The server owns the gateway from here on and closes it with
     * itself; {@code requestCallers} is the resolver the gateway was built with, kept so the
     * host hands the same one to every route that resolves a request's caller.
     *
     * @param uploads the parts-based streaming upload coordinator, or null to leave
     *        the document route unmounted (archive-only host)
     * @param callers supplies the caller a request acts as once its credential matches
     * @param apiToken the operator credential both upload routes require
     * @param archive the v2 document archive rendition port, or null to leave
     *        {@link #ARCHIVE_UPLOAD_PATH} unmounted
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     * @param routes extra context path to handler, refused as in the six-argument form
     * @param gateway the Connect gateway mounted at {@link #CONNECT_PATH}
     * @param requestCallers the resolver {@code gateway} resolves callers with; the document
     *        and archive upload routes resolve their callers with it too, so a console session
     *        uploads as the scoped caller it is, and the operator token still uploads with
     *        process authority
     * @param bindCaller maps a resolved caller to the repository caller it saves as, the
     *        host's one binding from principal to accounts; required with a gateway
     */
    public UploadHttpServer(DocumentUploads uploads, Supplier<RepositoryCaller> callers,
            String apiToken, DocumentArchive archive, RepositoryConsole console,
            Map<String, HttpHandler> routes, ConnectGateway gateway,
            RequestCallerResolver requestCallers, Function<AuthenticatedCaller, RepositoryCaller> bindCaller) {
        this(
                new MountConfig(uploads, archive, console, routes, requirePairedGateway(gateway, requestCallers)),
                new AuthConfig(apiToken, callers, requestCallers, bindCaller));
    }

    private static ConnectGateway requirePairedGateway(
            ConnectGateway gateway, RequestCallerResolver requestCallers) {
        if ((gateway == null) != (requestCallers == null)) {
            throw new IllegalArgumentException("a Connect gateway and its request resolver come together");
        }
        return gateway;
    }

    /**
     * Serves {@link #UPLOAD_PATH} over {@code uploads} and {@link #ARCHIVE_UPLOAD_PATH}
     * through the v2 {@link DocumentArchive}, using {@code callers} and {@code apiToken}
     * for operator authentication and {@link RepositoryConsole#notConfigured()} for the
     * console bundle.
     *
     * @param uploads the parts-based streaming upload coordinator, or null to leave
     *        the document route unmounted (archive-only host)
     * @param callers supplies the caller a request acts as once its credential matches
     * @param apiToken the operator credential both routes require
     * @param archive the v2 document archive rendition port, or null to leave
     *        {@link #ARCHIVE_UPLOAD_PATH} unmounted
     */
    public UploadHttpServer(DocumentUploads uploads, Supplier<RepositoryCaller> callers,
            String apiToken, DocumentArchive archive) {
        this(
                new MountConfig(uploads, archive, RepositoryConsole.notConfigured(), Map.of(), null),
                new AuthConfig(apiToken, callers, null, null));
    }

    /**
     * Serves {@link #UPLOAD_PATH} over {@code uploads} and {@link #ARCHIVE_UPLOAD_PATH}
     * through the v2 {@link DocumentArchive}, resolving every request's caller through
     * {@code requestCallers} and {@code bindCaller} when provided.
     *
     * @param uploads the parts-based streaming upload coordinator, or null to leave
     *        the document route unmounted (archive-only host)
     * @param apiToken the operator credential required by {@link RepositoryNetworkAuthentication}
     * @param requestCallers the request caller resolver; every upload resolves its caller
     *        through this resolver and maps it via {@code bindCaller}
     * @param bindCaller maps a resolved caller to the {@link RepositoryCaller} it acts as
     * @param archive the v2 document archive rendition port, or null to leave
     *        {@link #ARCHIVE_UPLOAD_PATH} unmounted
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     */
    public UploadHttpServer(DocumentUploads uploads, String apiToken,
            RequestCallerResolver requestCallers,
            Function<AuthenticatedCaller, RepositoryCaller> bindCaller,
            DocumentArchive archive, RepositoryConsole console) {
        this(
                new MountConfig(uploads, archive, console, Map.of(), null),
                new AuthConfig(
                        apiToken,
                        null,
                        Objects.requireNonNull(requestCallers, "requestCallers"),
                        Objects.requireNonNull(bindCaller, "bindCaller")));
    }

    /**
     * Creates an {@link UploadHttpServer} routing {@link #ARCHIVE_UPLOAD_PATH} through
     * the v2 {@link DocumentArchive}.
     *
     * @param uploads the parts-based streaming upload coordinator, or null to leave
     *        the document route unmounted (archive-only host)
     * @param callers supplies the caller a request acts as once its credential matches
     * @param apiToken the operator credential both routes require
     * @param archive the v2 document archive rendition port, or null to leave
     *        {@link #ARCHIVE_UPLOAD_PATH} unmounted
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     * @return the configured HTTP server
     */
    public static UploadHttpServer withArchive(DocumentUploads uploads,
            Supplier<RepositoryCaller> callers, String apiToken,
            DocumentArchive archive, RepositoryConsole console) {
        return new UploadHttpServer(
                new MountConfig(uploads, archive, console, Map.of(), null),
                new AuthConfig(apiToken, callers, null, null));
    }

    /**
     * Creates an {@link UploadHttpServer} routing {@link #ARCHIVE_UPLOAD_PATH} through
     * the v2 {@link DocumentArchive}, with extra routes, a mounted {@link ConnectGateway},
     * and unified caller resolution via {@code requestCallers} and {@code bindCaller}.
     *
     * @param uploads the parts-based streaming upload coordinator, or null to leave
     *        the document route unmounted (archive-only host)
     * @param callers supplies the caller a request acts as when {@code requestCallers} is null
     * @param apiToken the operator credential both upload routes require
     * @param archive the v2 document archive rendition port, or null to leave
     *        {@link #ARCHIVE_UPLOAD_PATH} unmounted
     * @param console the console bundle served at {@link RepositoryConsole#PATH}
     * @param routes extra context path to handler
     * @param gateway the Connect gateway mounted at {@link #CONNECT_PATH}, or null
     * @param requestCallers the resolver for HTTP requests, or null when no gateway/resolver is wired
     * @param bindCaller maps a resolved caller to the {@link RepositoryCaller} it acts as
     * @return the configured HTTP server
     */
    public static UploadHttpServer withArchive(DocumentUploads uploads,
            Supplier<RepositoryCaller> callers, String apiToken,
            DocumentArchive archive, RepositoryConsole console,
            Map<String, HttpHandler> routes, ConnectGateway gateway,
            RequestCallerResolver requestCallers,
            Function<AuthenticatedCaller, RepositoryCaller> bindCaller) {
        return new UploadHttpServer(
                new MountConfig(uploads, archive, console, routes, gateway),
                new AuthConfig(apiToken, callers, requestCallers, bindCaller));
    }

    private UploadHttpServer(MountConfig mounts, AuthConfig auth) {
        if (mounts.gateway() != null && auth.requestCallers() == null) {
            throw new IllegalArgumentException("a Connect gateway and its request resolver come together");
        }
        if (auth.requestCallers() != null) {
            Objects.requireNonNull(auth.bindCaller(), "bindCaller");
        }
        String token = RepositoryNetworkAuthentication.requireOperatorToken(auth.apiToken());
        this.documentUploads = buildDocumentUploadHandler(mounts.uploads(), token, auth);
        this.archiveUploads = buildArchiveUploadHandler(mounts.archive(), token, auth);
        this.console = Objects.requireNonNull(mounts.console(), "console");
        this.routes = validateExtraRoutes(mounts.routes());
        this.gateway = mounts.gateway();
        this.requestCallers = auth.requestCallers();
    }

    private static HttpHandler buildDocumentUploadHandler(
            DocumentUploads uploads, String validatedToken, AuthConfig auth) {
        if (uploads == null) {
            return null;
        }
        if (auth.requestCallers() == null) {
            return new UploadHttpHandler(
                    uploads,
                    validatedToken,
                    Objects.requireNonNull(auth.callers(), "callers"));
        }
        return new UploadHttpHandler(
                uploads,
                headers -> auth.requestCallers().resolve(RequestHeaders.of(headers)).map(auth.bindCaller()));
    }

    private static HttpHandler buildArchiveUploadHandler(
            DocumentArchive archive, String validatedToken, AuthConfig auth) {
        if (archive == null) {
            return null;
        }
        ArchiveCallerAuthenticator authenticator = auth.requestCallers() != null
                ? ArchiveCallerAuthenticator.requestResolver(auth.requestCallers(), auth.bindCaller())
                : ArchiveCallerAuthenticator.operatorToken(validatedToken, auth.callers());
        return new ArchiveUploadHttpHandler(archive, ARCHIVE_UPLOAD_ROUTE, authenticator);
    }

    /**
     * The request resolver the mounted Connect gateway uses, for routes that resolve a
     * request's caller the same way.
     *
     * @return the resolver
     * @throws IllegalStateException when this server mounts no gateway
     */
    public RequestCallerResolver callers() {
        if (gateway == null) {
            throw new IllegalStateException("this repository HTTP port mounts no Connect gateway");
        }
        return requestCallers;
    }

    private static Map<String, HttpHandler> validateExtraRoutes(Map<String, HttpHandler> routes) {
        Objects.requireNonNull(routes, "routes");
        Map<String, HttpHandler> accepted = new LinkedHashMap<>();
        routes.forEach((path, handler) -> {
            Objects.requireNonNull(path, "route path");
            Objects.requireNonNull(handler, "handler for route " + path);
            if (!path.startsWith("/") || path.equals("/")) {
                throw new IllegalArgumentException("route path must start with / and name a route: "
                        + path);
            }
            if (path.equals(UPLOAD_PATH) || path.equals(ARCHIVE_UPLOAD_PATH)
                    || path.equals(RepositoryConsole.PATH)) {
                throw new IllegalArgumentException("route path " + path + " is a built-in route");
            }
            if (path.equals(CONNECT_PATH) || path.startsWith(CONNECT_PATH + "/")) {
                throw new IllegalArgumentException("route path " + path
                        + " is reserved for the Connect gateway");
            }
            accepted.put(path, handler);
        });
        return Collections.unmodifiableMap(accepted);
    }

    /**
     * Binds and starts the server.
     *
     * @param port the listen port (0 = ephemeral, read it back via {@link #port()})
     * @return the bound port
     */
    public synchronized int start(int port) {
        if (server != null || executor != null) {
            throw new IllegalStateException("HTTP upload server already started");
        }
        HttpServer created;
        try {
            created = HttpServer.create(new InetSocketAddress(port), 0);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to bind HTTP upload server on port " + port, e);
        }
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        this.server = created;
        this.executor = pool;
        try {
            if (documentUploads != null) {
                created.createContext(DOCUMENTS_UPLOAD_ROUTE.pathTemplate(), documentUploads);
            }
            if (archiveUploads != null) {
                created.createContext(ARCHIVE_UPLOAD_ROUTE.pathTemplate(), archiveUploads);
            }
            created.createContext(RepositoryConsole.PATH, console.handler());
            routes.forEach(created::createContext);
            if (gateway != null) {
                created.createContext(CONNECT_PATH, gateway);
            }
            created.setExecutor(pool);
            created.start();
        } catch (RuntimeException | Error e) {
            try {
                close();
            } catch (RuntimeException | Error cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
        int bound = created.getAddress().getPort();
        LOG.info("repository HTTP port {} serving {}{}{}{}{}", bound,
                documentUploads != null ? UPLOAD_PATH + " " : "",
                archiveUploads != null ? ARCHIVE_UPLOAD_PATH + " " : "",
                console.configured() ? RepositoryConsole.PATH : RepositoryConsole.PATH + " (not configured)",
                routes.isEmpty() ? "" : " " + String.join(" ", routes.keySet()),
                gateway != null ? " " + CONNECT_PATH + " (" + gateway.procedures().size() + " procedures)" : "");
        return bound;
    }

    /**
     * The bound port.
     *
     * @return the port the server is listening on
     */
    public synchronized int port() {
        if (server == null) {
            throw new IllegalStateException("HTTP upload server not started");
        }
        return server.getAddress().getPort();
    }

    @Override
    public synchronized void close() {
        close(Duration.ofSeconds(10));
    }

    synchronized void close(Duration timeout) {
        if (server != null) {
            server.stop(1);
            server = null;
        }
        if (gateway != null) {
            gateway.close();
        }
        if (executor != null) {
            try {
                ExecutorShutdown.stop(executor, timeout);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("HTTP shutdown interrupted; resources retained", interrupted);
            }
            executor = null;
        }
    }
}
