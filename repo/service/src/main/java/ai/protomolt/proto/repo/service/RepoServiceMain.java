package ai.protomolt.proto.repo.service;

import io.grpc.Server;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * repo-service entry point: the standalone deployment. All wiring lives in
 * {@link RepoServices}. With no arguments this class resolves the environment config,
 * starts the Netty server, installs the shutdown hook, and blocks. Explicit
 * {@code verify-core} and {@code rebuild-entry} arguments instead run bounded local
 * operator maintenance over the catalog and stores alone
 * ({@link RepoMaintenanceComposition}) and exit without opening network listeners. To embed
 * the same services in-JVM, call {@link RepoServices#build} and
 * {@link RepoServices#startInProcess(String)} instead.
 */
public final class RepoServiceMain {

    private static final Logger LOG = LoggerFactory.getLogger(RepoServiceMain.class);

    private RepoServiceMain() {
    }

    /**
     * Boots the service from the environment and blocks until shutdown.
     *
     * @param args empty to serve, or a local {@code verify-core}/{@code rebuild-entry} command
     * @throws Exception on boot failure
     */
    public static void main(String[] args) throws Exception {
        if (args.length != 0) {
            // Local backend credentials authorize this operator path. Only the catalog,
            // the drive ledger and the selected stores open: no network authentication,
            // console routes, seed accounts, lifecycle loops, concept schemes, accession
            // services, in-process server or Kafka publisher.
            RepoCatalogMaintenance.run(args, () -> RepoMaintenanceComposition.open(RepoServiceConfig.fromEnvironment()), System.out);
            return;
        }
        String apiToken = RepositoryNetworkAuthentication.requireOperatorToken(System.getenv("PROTOMOLT_API_TOKEN"));
        RepoServiceConfig config = RepoServiceConfig.fromEnvironment();
        // Read before any service is built so a misconfigured bundle fails the boot,
        // not the first browser request.
        RepositoryConsole console = config.httpPort() > 0
                ? RepositoryConsole.fromEnvironment(System.getenv())
                : null;
        // The sign-in settings are read and the provider discovered before serving too, so
        // a wrong issuer fails the boot and not the first login.
        ConsoleSignIn signIn = config.httpPort() > 0
                ? ConsoleSignIn.fromEnvironment(System.getenv())
                : ConsoleSignIn.none();
        RepoCallerConfiguration callers = RepoCallerConfiguration.fromEnvironment(System.getenv());
        // The standalone host has no service-profile repository to resolve binding
        // endpoints against; external publication belongs to composed deployments.
        if (ExternalPublicationHostConfig.fromEnvironment(System.getenv()).isPresent()) {
            throw new IllegalStateException(
                    "PROTOMOLT_EXTERNAL_* is set, but the standalone repository host cannot "
                            + "serve external publications: compose RepoServiceModule with a "
                            + "ServiceProfileRepository and ProfileCredentialResolver "
                            + "contribution (for example through ProtoMoltServe) instead");
        }
        RepoServices services = RepoServices.build(config)
                .withAccountBindings(callers.bindings())
                .withRenderers(RepoServices.defaultSaveAsRenderers());
        IdentityLinkFile.fromEnvironment(System.getenv()).ifPresent(services::withIdentityExpansion);
        // Types a producing service defines (DOCUMENT_PLATFORM_REFLECTED_SCHEMA_TARGETS),
        // read from it over server reflection at admission. A bad value fails the boot;
        // an unreachable target does not, it fails the saves that need it.
        ReflectedSchemas.fromEnvironment(System.getenv()).ifPresent(reflected -> {
            LOG.info("reflected schema sources: {}", reflected.targets());
            services.withReflectedSchemas(reflected);
        });
        // Seeded default account (DOCUMENT_PLATFORM_SEED_ACCOUNT_ID): ensure
        // the account's intake/pipeline drives exist before serving. No-op
        // when unset; embedded hosts opt in by calling it themselves.
        services.seedAccountDrives();
        Server server = services.startNetty(config.grpcPort(), apiToken, callers.resolver());
        // HTTP port (upload routes and the console): DOCUMENT_PLATFORM_HTTP_PORT,
        // default 8080; 0 or "off" disables all of it (gRPC-only deployments).
        if (config.httpPort() > 0) {
            services.startHttp(config.httpPort(), apiToken, console,
                    services.consoleSignInRoutes(signIn.sessions()),
                    RepoServices.requestCallers(apiToken, callers.resolver(), signIn.sessions()));
        }
        // Archive mutation recovery and reconciliation, plus the v2 outbox
        // relay, run as background loops next to the servers.
        services.startLifecycle();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                services.close();
            } catch (RuntimeException e) {
                LOG.warn("Shutdown failed: {}", e.getMessage());
            }
        }, "repo-service-shutdown"));
        LOG.info("repo-service listening on port {}", server.getPort());
        server.awaitTermination();
    }

}
