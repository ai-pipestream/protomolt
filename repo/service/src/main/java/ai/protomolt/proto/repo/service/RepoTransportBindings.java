package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.authz.CallerResolver;
import ai.protomolt.proto.authz.OidcConsoleSessions;
import ai.protomolt.proto.authz.RequestCallerResolver;
import ai.protomolt.proto.authz.grpc.ApiTokenServerInterceptor;
import ai.protomolt.proto.http.connect.ConnectGateway;
import ai.protomolt.proto.http.connect.ConnectLimits;
import ai.protomolt.proto.repo.accession.DocumentUploads;
import ai.protomolt.proto.repo.archive.DocumentArchive;
import ai.protomolt.proto.repo.archive.DocumentArchiveGrpcService;
import ai.protomolt.proto.repo.archive.DocumentArchiveMutationGrpcService;
import ai.protomolt.proto.repo.engine.ArchivePutAdmission;
import com.sun.net.httpserver.HttpHandler;
import io.grpc.BindableService;
import io.grpc.Channel;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Owns active gRPC ({@link GrpcServerLifetime}) and HTTP ({@link UploadHttpServer}) listeners
 * for a {@link RepoServices} composition, binding in-process, Netty TCP, bounded-archive Netty,
 * and streaming HTTP / Connect gateway endpoints while tearing down the host on bind failures.
 */
final class RepoTransportBindings {

    private static final Logger LOG = LoggerFactory.getLogger(RepoServices.class);

    /** Shared inbound message byte limit across gRPC transports and the Connect gateway. */
    static final int CONNECT_MESSAGE_BYTES = 10 * 1024 * 1024;

    private final List<GrpcServerLifetime> grpcServers = new CopyOnWriteArrayList<>();
    private final List<UploadHttpServer> httpServers = new CopyOnWriteArrayList<>();

    /**
     * Listener and admission parameters for starting a bounded archive-only Netty server.
     *
     * @param port listen port (0 = ephemeral)
     * @param apiToken required nonblank operator credential
     * @param archiveIngress unary byte/concurrency admission gate, or {@code null} when unconfigured
     * @param archiveAdmission archive put payload admission gate
     * @param callerBindings caller account-binding registry
     */
    record BoundedNettySpec(
            int port,
            String apiToken,
            UnaryRequestAdmission archiveIngress,
            ArchivePutAdmission archiveAdmission,
            RepoCallerBindings callerBindings) {
    }

    /**
     * Archive gRPC endpoints mounted on a bounded archive-only Netty server.
     *
     * @param archiveGrpcService archive read/write gRPC service
     * @param archive archive domain handle backing mutation RPCs
     */
    record BoundedArchiveEndpoints(
            DocumentArchiveGrpcService archiveGrpcService,
            DocumentArchive archive) {
    }

    /**
     * Listener parameters for starting a streaming HTTP upload and console server.
     *
     * @param port listen port (0 = ephemeral)
     * @param apiToken required nonblank operator credential
     * @param console console asset bundle served on the HTTP port
     * @param routes additional HTTP context routes
     * @param requestCallers caller resolver for Connect and upload requests, when supplied
     */
    record HttpUploadSpec(
            int port,
            String apiToken,
            RepositoryConsole console,
            Map<String, HttpHandler> routes,
            RequestCallerResolver requestCallers) {
    }

    /**
     * Repository services and handlers exposed over the streaming HTTP and Connect port.
     *
     * @param uploads parts-based streaming document upload handler
     * @param archive archive projection backing rendition uploads
     * @param services full-profile gRPC services exposed through the Connect gateway
     * @param callerBindings shared caller account-binding and intake-writer registry
     */
    record HttpHostTargets(
            DocumentUploads uploads,
            DocumentArchive archive,
            List<BindableService> services,
            RepoCallerBindings callerBindings) {
    }

    /**
     * Opens a zero-copy private in-process server and channel for internal service-to-service
     * calls, retaining the server in this host's transport list and the channel in {@code owned}.
     *
     * @param documents intercepted document service definition to serve privately
     * @param owned host resource registry taking channel shutdown ownership
     * @return the connected in-process {@link Channel}
     */
    Channel openPrivateDocumentChannel(ServerServiceDefinition documents, OwnedResources owned) {
        String internalName = InProcessServerBuilder.generateName();
        var internalBuilder = InProcessServerBuilder.forName(internalName)
                .directExecutor()
                .maxInboundMessageSize(CONNECT_MESSAGE_BYTES)
                .addService(documents);
        try {
            GrpcServerLifetime.start(internalBuilder, grpcServers::add);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        var internalChannel = InProcessChannelBuilder.forName(internalName)
                .directExecutor()
                .maxInboundMessageSize(CONNECT_MESSAGE_BYTES)
                .build();
        owned.add(internalChannel::shutdownNow);
        return internalChannel;
    }

    /**
     * Starts all full-profile gRPC services on a named in-process transport.
     *
     * @param name in-process transport name
     * @param apiToken optional operator credential
     * @param resolver optional policy credential resolver (requires {@code apiToken})
     * @param servicesSource supplier of full-profile services (starts lifecycle when managed)
     * @param closeHost callback closing the host if service resolution or server start fails
     * @return the started gRPC {@link Server}
     */
    Server startInProcess(
            String name,
            String apiToken,
            CallerResolver resolver,
            Supplier<List<BindableService>> servicesSource,
            Runnable closeHost) {
        requireTransportAuthentication(apiToken, resolver);
        try {
            var builder = InProcessServerBuilder.forName(name)
                    .maxInboundMessageSize(CONNECT_MESSAGE_BYTES);
            if (apiToken != null) {
                builder.intercept(new ApiTokenServerInterceptor(apiToken, resolver));
            }
            return registerAndStart(builder, servicesSource, closeHost);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Starts all full-profile gRPC services, health reporting, and server reflection on Netty.
     *
     * @param port listen port (0 = ephemeral)
     * @param apiToken required nonblank operator credential
     * @param resolver optional policy credential resolver
     * @param servicesSource supplier of full-profile services (starts lifecycle when managed)
     * @param closeHost callback closing the host if service resolution or server start fails
     * @return the started Netty {@link Server}
     */
    Server startNetty(
            int port,
            String apiToken,
            CallerResolver resolver,
            Supplier<List<BindableService>> servicesSource,
            Runnable closeHost) {
        RepositoryNetworkAuthentication.requireOperatorToken(apiToken);
        requireTransportAuthentication(apiToken, resolver);
        try {
            HealthStatusManager health = new HealthStatusManager();
            var builder = NettyServerBuilder.forPort(port)
                    .maxInboundMessageSize(CONNECT_MESSAGE_BYTES)
                    .addService(health.getHealthService())
                    .addService(ProtoReflectionServiceV1.newInstance());
            builder.intercept(new ApiTokenServerInterceptor(apiToken, resolver));
            Server server = registerAndStart(builder, servicesSource, closeHost);
            health.setStatus("", HealthCheckResponse.ServingStatus.SERVING);
            LOG.info("repo-service listening on port {}", server.getPort());
            return server;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Starts the bounded archive-only Netty listener enforcing shared request byte budgets
     * after operator-token authentication.
     *
     * @param spec port, token, and admission gates
     * @param endpoints archive and archive-mutation gRPC implementations
     * @param startLifecycle callback starting lifecycle workers before accepting requests
     * @param closeHost callback closing the host if listener startup fails
     * @return the started bounded-archive Netty {@link Server}
     */
    Server startBoundedArchiveNetty(
            BoundedNettySpec spec,
            BoundedArchiveEndpoints endpoints,
            Runnable startLifecycle,
            Runnable closeHost) {
        if (spec.archiveIngress() == null) {
            throw new IllegalStateException("Bounded archive profile is not configured");
        }
        if (spec.apiToken() == null || spec.apiToken().isBlank()) {
            throw new IllegalArgumentException("Bounded archive transport requires an API token");
        }
        try {
            startLifecycle.run();
            var archiveInterceptor = DocumentArchiveRepository.archiveInterceptor(
                    spec.callerBindings(), spec.archiveAdmission(), true);
            var builder = NettyServerBuilder.forPort(spec.port())
                    .addService(ServerInterceptors.intercept(
                            endpoints.archiveGrpcService(), archiveInterceptor))
                    .addService(ServerInterceptors.intercept(
                            new DocumentArchiveMutationGrpcService(endpoints.archive()),
                            archiveInterceptor));
            spec.archiveIngress().configure(builder);
            // Last registered runs first so authentication precedes request admission.
            builder.intercept(new ApiTokenServerInterceptor(spec.apiToken(), null));
            return GrpcServerLifetime.start(builder, grpcServers::add).server();
        } catch (IOException failure) {
            closeSuppressing(closeHost, failure);
            throw new UncheckedIOException(failure);
        } catch (RuntimeException | Error failure) {
            closeSuppressing(closeHost, failure);
            throw failure;
        }
    }

    /**
     * Starts the streaming HTTP upload and console server authenticating only the operator token.
     *
     * @param spec port, operator token, console bundle, and extra routes
     * @param targets upload, archive, and caller-binding targets
     * @param startLifecycleIfManaged callback starting lifecycle workers when storage is managed
     * @param closeHost callback closing the host if listener startup fails
     * @return the started {@link UploadHttpServer}
     */
    UploadHttpServer startHttpOperatorOnly(
            HttpUploadSpec spec,
            HttpHostTargets targets,
            Runnable startLifecycleIfManaged,
            Runnable closeHost) {
        RepositoryNetworkAuthentication.requireOperatorToken(spec.apiToken());
        RequestCallerResolver resolved = boundWriters(
                requestCallers(spec.apiToken(), null, Optional.empty()),
                targets.callerBindings());
        startLifecycleIfManaged.run();
        UploadHttpServer http = UploadHttpServer.withArchive(
                targets.uploads(),
                null,
                spec.apiToken(),
                targets.archive(),
                spec.console(),
                spec.routes(),
                null,
                resolved,
                targets.callerBindings()::bind);
        return startHttpServer(spec.port(), http, closeHost);
    }

    /**
     * Starts the streaming HTTP upload, console, and Connect gateway server with caller resolution.
     *
     * @param spec port, operator token, console bundle, extra routes, and caller resolver
     * @param targets upload, archive, gRPC services, and caller-binding targets
     * @param startLifecycleIfManaged callback starting lifecycle workers when storage is managed
     * @param closeHost callback closing the host if listener startup fails
     * @return the started {@link UploadHttpServer}
     */
    UploadHttpServer startHttpWithConnect(
            HttpUploadSpec spec,
            HttpHostTargets targets,
            Runnable startLifecycleIfManaged,
            Runnable closeHost) {
        RepositoryNetworkAuthentication.requireOperatorToken(spec.apiToken());
        Objects.requireNonNull(spec.requestCallers(), "requestCallers");
        RequestCallerResolver resolved = boundWriters(spec.requestCallers(), targets.callerBindings());
        startLifecycleIfManaged.run();
        List<ServerServiceDefinition> definitions = targets.services().stream()
                .map(BindableService::bindService)
                .toList();
        ConnectGateway gateway = new ConnectGateway(
                definitions,
                ConsoleProcedures.ALL,
                resolved,
                new ConnectLimits(CONNECT_MESSAGE_BYTES, CONNECT_MESSAGE_BYTES));
        UploadHttpServer http;
        try {
            http = UploadHttpServer.withArchive(
                    targets.uploads(),
                    null,
                    spec.apiToken(),
                    targets.archive(),
                    spec.console(),
                    spec.routes(),
                    gateway,
                    resolved,
                    targets.callerBindings()::bind);
        } catch (RuntimeException | Error failure) {
            try {
                gateway.close();
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        return startHttpServer(spec.port(), http, closeHost);
    }

    /**
     * Composes the HTTP request caller resolver checking bearer credentials before OIDC sessions.
     *
     * @param apiToken operator credential
     * @param credentialStores optional policy credential resolver
     * @param sessions optional OIDC console session store
     * @return composed {@link RequestCallerResolver}
     */
    static RequestCallerResolver requestCallers(
            String apiToken,
            CallerResolver credentialStores,
            Optional<OidcConsoleSessions> sessions) {
        Objects.requireNonNull(sessions, "sessions");
        RequestCallerResolver bearer = credentialStores == null
                ? RequestCallerResolver.bearer(apiToken)
                : RequestCallerResolver.bearer(apiToken, credentialStores);
        return sessions.<RequestCallerResolver>map(
                        store -> RequestCallerResolver.firstOf(List.of(bearer, store)))
                .orElse(bearer);
    }

    /**
     * Builds the console sign-in HTTP route map over {@code sessions}, or a 503 handler when absent.
     *
     * @param sessions optional OIDC console session store
     * @param callerBindings caller bindings supplying bound account IDs and intake writers
     * @return single-entry route map mounted at {@link ConsoleSignInHandler#PATH}
     */
    static Map<String, HttpHandler> consoleSignInRoutes(
            Optional<OidcConsoleSessions> sessions,
            RepoCallerBindings callerBindings) {
        ConsoleSignInHandler handler = sessions
                .map(store -> ConsoleSignInHandler.over(
                        store,
                        callerBindings::boundAccountIds,
                        callerBindings::boundIntakeWriters))
                .orElseGet(ConsoleSignInHandler::notConfigured);
        return Map.of(ConsoleSignInHandler.PATH, handler);
    }

    /**
     * Snapshot of active HTTP and gRPC transport lifetimes in shutdown order (HTTP first, gRPC second).
     *
     * @return ordered list of active transport closeables
     */
    List<AutoCloseable> activeTransports() {
        var transports = new ArrayList<AutoCloseable>(httpServers.size() + grpcServers.size());
        transports.addAll(httpServers);
        transports.addAll(grpcServers);
        return transports;
    }

    /**
     * Clears tracked transport lists once every transport has closed cleanly.
     */
    void clear() {
        httpServers.clear();
        grpcServers.clear();
    }

    private static RequestCallerResolver boundWriters(
            RequestCallerResolver requestCallers,
            RepoCallerBindings callerBindings) {
        return headers -> requestCallers.resolve(headers).map(callerBindings::withBindingWriter);
    }

    private static void requireTransportAuthentication(String apiToken, CallerResolver resolver) {
        if (apiToken == null && resolver != null) {
            throw new IllegalArgumentException(
                    "an access-policy resolver requires the operator api token");
        }
    }

    private Server registerAndStart(
            ServerBuilder<?> builder,
            Supplier<List<BindableService>> servicesSource,
            Runnable closeHost) throws IOException {
        try {
            servicesSource.get().forEach(builder::addService);
            return GrpcServerLifetime.start(builder, grpcServers::add).server();
        } catch (IOException | RuntimeException | Error failure) {
            // Service lookup may have started durable recovery before binding; close unseen state.
            closeSuppressing(closeHost, failure);
            throw failure;
        }
    }

    private UploadHttpServer startHttpServer(
            int port,
            UploadHttpServer http,
            Runnable closeHost) {
        httpServers.add(http);
        try {
            http.start(port);
            return http;
        } catch (RuntimeException | Error failure) {
            closeSuppressing(closeHost, failure);
            throw failure;
        }
    }

    private static void closeSuppressing(Runnable closeHost, Throwable failure) {
        try {
            closeHost.run();
        } catch (RuntimeException | Error cleanup) {
            failure.addSuppressed(cleanup);
        }
    }
}
