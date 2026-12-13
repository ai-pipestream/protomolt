package ai.protomolt.proto.platform;

import ai.protomolt.proto.authz.AccessPolicies;
import ai.protomolt.proto.authz.AccessPolicy;
import ai.protomolt.proto.authz.AccessPolicyCallers;
import ai.protomolt.proto.authz.AccountBindingPolicies;
import ai.protomolt.proto.authz.AccountBindingResolver;
import ai.protomolt.proto.authz.CallerResolver;
import ai.protomolt.proto.authz.OidcCallerResolver;
import ai.protomolt.proto.authz.jdbc.CallerStoreConfig;
import ai.protomolt.proto.authz.jdbc.JdbcCallerResolver;
import ai.protomolt.proto.repo.service.RepoServiceModule;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Operator authentication, caller store composition, and outbound remote-role
 * credential attachment for a {@link DocumentPlatform} node.
 *
 * <p>External caller stores (OIDC introspection and JDBC caller records)
 * compose behind the swappable access-policy resolver with first-match
 * precedence so config-lane access-policy swaps update the live front gate
 * without restarting the node.
 */
final class PlatformSecurity implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(PlatformSecurity.class);
    private static final Metadata.Key<String> API_TOKEN_HEADER =
            Metadata.Key.of("api_token", Metadata.ASCII_STRING_MARSHALLER);

    private final String apiToken;
    private final boolean hasBootAccessPolicy;
    private final SwappableCallers callers;
    private final JdbcCallerResolver jdbcCallers;
    private final CallerResolver callerResolver;
    private final AtomicReference<AccessPolicy> accessPolicy = new AtomicReference<>();

    private PlatformSecurity(
            String apiToken,
            boolean hasBootAccessPolicy,
            SwappableCallers callers,
            JdbcCallerResolver jdbcCallers,
            CallerResolver callerResolver) {
        this.apiToken = apiToken;
        this.hasBootAccessPolicy = hasBootAccessPolicy;
        this.callers = callers;
        this.jdbcCallers = jdbcCallers;
        this.callerResolver = callerResolver;
    }

    /**
     * Resolves the operator token, boot access policy, and external caller
     * stores from the platform configuration, refusing partial security
     * configurations that omit the operator token.
     */
    static PlatformSecurity fromConfig(DocumentPlatformConfig config) {
        String apiToken = PlatformEnvironment.apiTokenFromEnvironment(config.environment());
        Path accessPolicyFile =
                PlatformEnvironment.accessPolicyFromEnvironment(config.environment());
        if (accessPolicyFile != null && apiToken == null) {
            throw new IllegalArgumentException(DocumentPlatformConfig.ENV_ACCESS_POLICY
                    + " is set but the operator token is not: an access policy"
                    + " requires " + DocumentPlatformConfig.ENV_API_TOKEN);
        }
        SwappableCallers callers = apiToken == null ? null : new SwappableCallers();
        AccessPolicy bootPolicy = loadBootPolicy(accessPolicyFile, callers);
        OidcCallerResolver oidcCallers =
                OidcCallerResolver.fromEnvironmentMap(config.environment());
        JdbcCallerResolver jdbcCallers = config.environment()
                .getOrDefault(CallerStoreConfig.ENV_JDBC_URL, "").isBlank()
                ? null
                : new JdbcCallerResolver(
                        CallerStoreConfig.fromEnvironmentMap(config.environment()));
        if ((oidcCallers != null || jdbcCallers != null) && apiToken == null) {
            if (jdbcCallers != null) {
                jdbcCallers.close();
            }
            throw new IllegalArgumentException("an external caller store is configured"
                    + " but the operator token is not: "
                    + OidcCallerResolver.ENV_INTROSPECTION_URL + " and "
                    + CallerStoreConfig.ENV_JDBC_URL + " require "
                    + DocumentPlatformConfig.ENV_API_TOKEN);
        }
        CallerResolver callerResolver =
                composeCallerResolver(config, callers, oidcCallers, jdbcCallers);
        PlatformSecurity security = new PlatformSecurity(
                apiToken, accessPolicyFile != null, callers, jdbcCallers, callerResolver);
        if (bootPolicy != null) {
            security.accessPolicy.set(bootPolicy);
        }
        return security;
    }

    private static AccessPolicy loadBootPolicy(Path accessPolicyFile, SwappableCallers callers) {
        if (accessPolicyFile == null) {
            return null;
        }
        try {
            AccessPolicy bootPolicy = AccessPolicies.load(accessPolicyFile);
            callers.swap(new AccessPolicyCallers(bootPolicy));
            LOG.info("access policy mounted from {}", accessPolicyFile);
            return bootPolicy;
        } catch (IOException e) {
            throw new IllegalStateException("failed to read the access policy at "
                    + accessPolicyFile + ": " + e.getMessage(), e);
        }
    }

    private static CallerResolver composeCallerResolver(
            DocumentPlatformConfig config,
            SwappableCallers callers,
            OidcCallerResolver oidcCallers,
            JdbcCallerResolver jdbcCallers) {
        List<CallerResolver> resolvers = new ArrayList<>();
        if (callers != null) {
            resolvers.add(callers);
        }
        if (oidcCallers != null) {
            resolvers.add(oidcCallers);
            LOG.info("OIDC caller store mounted at {}",
                    config.environment().get(OidcCallerResolver.ENV_INTROSPECTION_URL));
        }
        if (jdbcCallers != null) {
            resolvers.add(jdbcCallers);
            LOG.info("JDBC caller store mounted");
        }
        if (resolvers.isEmpty()) {
            return null;
        }
        return resolvers.size() == 1 ? resolvers.getFirst() : CallerResolver.chain(resolvers);
    }

    /**
     * Channel opener for remote roles: attaches the node's operator token so a
     * guarded node presents its own authority to remote roles while unguarded
     * roles ignore the header.
     */
    Function<String, ManagedChannel> remoteOpener() {
        return target -> {
            NettyChannelBuilder builder = NettyChannelBuilder.forTarget(target).usePlaintext();
            if (apiToken != null) {
                Metadata identity = new Metadata();
                identity.put(API_TOKEN_HEADER, apiToken);
                builder.intercept(MetadataUtils.newAttachHeadersInterceptor(identity));
            }
            return builder.build();
        };
    }

    /**
     * Resolves account bindings for a mounted repo role, refusing bindings
     * when no caller store is configured to authenticate scoped principals.
     */
    Optional<AccountBindingResolver> repoAccountBindings(DocumentPlatformConfig config) {
        if (!config.mounts(RepoServiceModule.ROLE)) {
            return Optional.empty();
        }
        Optional<AccountBindingResolver> accountBindings =
                AccountBindingPolicies.fromEnvironment(config.environment());
        if (accountBindings.isPresent() && callerResolver == null) {
            throw new IllegalArgumentException(AccountBindingPolicies.ENV_ACCOUNT_BINDINGS
                    + " is set but no caller store is: account bindings need "
                    + DocumentPlatformConfig.ENV_ACCESS_POLICY + ", "
                    + OidcCallerResolver.ENV_INTROSPECTION_URL + " or "
                    + CallerStoreConfig.ENV_JDBC_URL);
        }
        return accountBindings;
    }

    /**
     * Applies a verified access policy from the distributed config lane to
     * both credential resolution and downstream policy consumers such as
     * metric access rewrites.
     */
    void applyAccessPolicy(AccessPolicy policy) {
        callers.swap(new AccessPolicyCallers(policy));
        accessPolicy.set(policy);
    }

    String apiToken() {
        return apiToken;
    }

    SwappableCallers callers() {
        return callers;
    }

    CallerResolver callerResolver() {
        return callerResolver;
    }

    /**
     * Live access-policy supplier for services that inspect policy rules
     * beyond credential resolution, or {@code null} on an open node.
     */
    Supplier<AccessPolicy> metricAccessSupplier() {
        return apiToken == null ? null : accessPolicy::get;
    }

    /** Appends the active security posture to the startup surface summary. */
    void appendSurface(List<String> surfaces) {
        if (apiToken != null) {
            surfaces.add(hasBootAccessPolicy ? "operator token + access policy" : "operator token");
        }
    }

    @Override
    public void close() {
        if (jdbcCallers != null) {
            jdbcCallers.close();
        }
    }
}
