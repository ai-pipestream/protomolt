package ai.protomolt.proto.parse.service;

import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.workspace.ProfileTlsConfigs;
import ai.protomolt.proto.grpc.workspace.ProfileTlsResolver;
import io.grpc.ChannelCredentials;
import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * The coordinator's parser fleet: {@code parser_name -> endpoint}, with a
 * lazily opened, cached {@link ParserClient} per parser. The map is service
 * configuration (like the routing rules): parsers register by deployment,
 * not by RPC.
 *
 * <p>Direct targets are {@code host:port} authorities or
 * {@code inprocess:<name>} for same-JVM parsers (tests, all-in-one
 * deployments). Service-profile registrations keep the named endpoint's
 * transport and eagerly resolved {@link ChannelCredentials} (plaintext, TLS
 * with system trust roots, or TLS/mTLS resolved through a configured
 * {@link ProfileTlsResolver}). An unknown parser is NOT an error here:
 * {@link #lookup} answers empty and the coordinator records a FAILED result
 * for it, because a misconfigured plan must be visible in the stored
 * document, not thrown away.
 */
public final class ParserRegistry implements AutoCloseable {

    private record ParserEndpoint(
            String inProcessName,
            String plaintextTarget,
            String host,
            int port,
            ChannelCredentials credentials) {

        static ParserEndpoint fromTarget(String rawTarget) {
            if (rawTarget.startsWith(ParseCoordinatorConfig.INPROCESS_TARGET_PREFIX)) {
                String serverName =
                        rawTarget.substring(ParseCoordinatorConfig.INPROCESS_TARGET_PREFIX.length());
                return new ParserEndpoint(serverName, null, null, 0, null);
            }
            return new ParserEndpoint(null, rawTarget, null, 0, null);
        }

        static ParserEndpoint fromProfileEndpoint(
                ServiceEndpoint endpoint, ChannelCredentials credentials) {
            return new ParserEndpoint(
                    null, null, endpoint.getHost(), endpoint.getPort(), credentials);
        }

        ManagedChannel open() {
            if (inProcessName != null) {
                return InProcessChannelBuilder.forName(inProcessName).build();
            }
            if (plaintextTarget != null) {
                return NettyChannelBuilder.forTarget(plaintextTarget).usePlaintext().build();
            }
            return Grpc.newChannelBuilderForAddress(host, port, credentials).build();
        }
    }

    private final Map<String, ParserEndpoint> endpoints;
    private final ConcurrentHashMap<String, ParserClient> clients = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ManagedChannel> channels = new ConcurrentHashMap<>();

    private ParserRegistry(Map<String, ParserEndpoint> endpoints) {
        this.endpoints = Map.copyOf(endpoints);
    }

    /**
     * Builds the registry from configuration entries.
     *
     * @param targets {@code parser_name -> target} ({@code host:port} or
     *        {@code inprocess:<name>})
     * @return the registry; channels open lazily on first use
     */
    public static ParserRegistry of(Map<String, String> targets) {
        if (targets == null) {
            throw new IllegalArgumentException("targets must not be null");
        }
        Map<String, ParserEndpoint> resolved = new LinkedHashMap<>();
        targets.forEach((name, target) -> {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("parser name must not be blank");
            }
            if (target == null || target.isBlank()) {
                throw new IllegalArgumentException(
                        "parser '" + name + "' has a blank target");
            }
            resolved.put(name, ParserEndpoint.fromTarget(target));
        });
        return new ParserRegistry(resolved);
    }

    /**
     * Builds the registry from a service-profile repository without a custom
     * TLS resolver. Plaintext profiles and TLS profiles using the system trust
     * roots are accepted; any profile naming {@code trust_ref} or
     * {@code client_certificate_ref} is refused with
     * {@code unsupported-transport}.
     *
     * @param profiles the profile store
     * @param endpointName the endpoint each profile must name (for example {@code "local"})
     * @return the registry; channels open lazily on first use
     */
    public static ParserRegistry fromProfiles(
            ServiceProfileRepository profiles,
            String endpointName) {
        return fromProfiles(profiles, endpointName, null);
    }

    /**
     * Builds the registry from a service-profile repository: every stored
     * profile registers a parser under the profile's name (the parser
     * identity), dialing the named endpoint.
     *
     * <p>{@code TRANSPORT_PLAINTEXT} endpoints open plaintext channels;
     * {@code TRANSPORT_TLS} endpoints with no TLS references use the system
     * trust roots; {@code TRANSPORT_TLS} endpoints naming {@code trust_ref} or
     * {@code client_certificate_ref} resolve {@link ChannelCredentials}
     * eagerly through {@code tlsResolver} so missing, unapproved, or malformed
     * PEM material fails startup before any parse request arrives. Error
     * messages name only the profile, endpoint, and opaque reference, never
     * file contents or private key material.
     *
     * @param profiles the profile store (the same store the rest of the toolkit reads)
     * @param endpointName the endpoint each profile must name (for example {@code "local"})
     * @param tlsResolver host TLS material resolver for {@code trust_ref} and
     *        {@code client_certificate_ref}, or {@code null} when no custom TLS config is mounted
     * @return the registry; channels open lazily on first use
     */
    public static ParserRegistry fromProfiles(
            ServiceProfileRepository profiles,
            String endpointName,
            ProfileTlsResolver tlsResolver) {
        if (profiles == null) {
            throw new IllegalArgumentException("profiles must not be null");
        }
        if (endpointName == null || endpointName.isBlank()) {
            throw new IllegalArgumentException("endpointName must not be blank");
        }
        List<ServiceProfile> all;
        try {
            all = profiles.list();
        } catch (IOException e) {
            throw new IllegalStateException("could not list service profiles", e);
        }
        Map<String, ParserEndpoint> resolved = new LinkedHashMap<>();
        for (ServiceProfile profile : all) {
            ServiceEndpoint endpoint = profile.getEndpointsList().stream()
                    .filter(candidate -> endpointName.equals(candidate.getName()))
                    .findFirst()
                    .orElseThrow(() -> new IllegalArgumentException(
                            "service profile '" + profile.getName()
                                    + "' has no endpoint named '" + endpointName + "'"));
            if (!endpoint.getCredentialRef().isBlank()) {
                throw new IllegalArgumentException(
                        "service profile '" + profile.getName() + "' endpoint '" + endpointName
                                + "' declares credential_ref '" + endpoint.getCredentialRef()
                                + "', which parser profiles do not support");
            }
            ChannelCredentials credentials =
                    resolveCredentials(profile, endpoint, endpointName, tlsResolver);
            resolved.put(
                    profile.getName(),
                    ParserEndpoint.fromProfileEndpoint(endpoint, credentials));
        }
        return new ParserRegistry(resolved);
    }

    private static ChannelCredentials resolveCredentials(
            ServiceProfile profile,
            ServiceEndpoint endpoint,
            String endpointName,
            ProfileTlsResolver tlsResolver) {
        try {
            return ProfileTlsConfigs.endpointChannelCredentials(profile, endpoint, tlsResolver);
        } catch (ActionException e) {
            String refs = describeTlsRefs(endpoint);
            String detail = refs.isEmpty() ? "" : " (" + refs + ")";
            throw new IllegalArgumentException(
                    "service profile '" + profile.getName() + "' endpoint '" + endpointName + "'"
                            + detail + ": " + e.code() + ": " + e.getMessage(),
                    e);
        }
    }

    private static String describeTlsRefs(ServiceEndpoint endpoint) {
        List<String> parts = new ArrayList<>(2);
        if (!endpoint.getTrustRef().isBlank()) {
            parts.add("trust_ref '" + endpoint.getTrustRef() + "'");
        }
        if (!endpoint.getClientCertificateRef().isBlank()) {
            parts.add("client_certificate_ref '" + endpoint.getClientCertificateRef() + "'");
        }
        return String.join(", ", parts);
    }

    /**
     * The client for one parser, opening its channel on first use.
     *
     * @param parserName the parser identity from the plan
     * @return the cached client, or empty when the parser is not registered
     */
    public Optional<ParserClient> lookup(String parserName) {
        ParserEndpoint endpoint = endpoints.get(parserName);
        if (endpoint == null) {
            return Optional.empty();
        }
        return Optional.of(clients.computeIfAbsent(parserName,
                name -> new ParserClient(openChannel(name, endpoint))));
    }

    /** The registered parser names. */
    public Set<String> parserNames() {
        return endpoints.keySet();
    }

    @Override
    public void close() {
        channels.values().forEach(ManagedChannel::shutdownNow);
        channels.values().forEach(channel -> {
            try {
                channel.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        channels.clear();
        clients.clear();
    }

    private ManagedChannel openChannel(String name, ParserEndpoint endpoint) {
        ManagedChannel channel = endpoint.open();
        channels.put(name, channel);
        return channel;
    }
}
