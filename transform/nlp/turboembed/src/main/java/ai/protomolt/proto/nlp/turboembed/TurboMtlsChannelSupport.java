package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.workspace.ProfileTlsConfigs;
import ai.protomolt.proto.grpc.workspace.ProfileTlsResolver;
import io.grpc.ChannelCredentials;
import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Resolves {@code trust_ref} and {@code client_certificate_ref} service-profile fields
 * through {@link ProfileTlsConfigs} into live-rotatable mTLS {@link ManagedChannel}s.
 *
 * <p>No raw key material is ever placed in profiles, descriptors, logs, or exceptions.
 * When the underlying {@link ProfileTlsResolver} returns fresh {@link ChannelCredentials}
 * after a certificate rotation on disk, the previous channel is shut down in order (its
 * running calls complete) and replaced by a new channel carrying the rotated client
 * certificate.
 */
public final class TurboMtlsChannelSupport implements AutoCloseable {

    private final ServiceProfile profile;
    private final ServiceEndpoint endpoint;
    private final ProfileTlsResolver tlsResolver;
    private final Object lock = new Object();

    private ChannelCredentials activeCredentials;
    private ManagedChannel activeChannel;

    /** Creates an mTLS channel holder bound to {@code profile}, {@code endpoint}, and {@code tlsResolver}. */
    public TurboMtlsChannelSupport(
            ServiceProfile profile,
            ServiceEndpoint endpoint,
            ProfileTlsResolver tlsResolver) {
        this.profile = Objects.requireNonNull(profile, "profile");
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.tlsResolver = Objects.requireNonNull(tlsResolver, "tlsResolver");
    }

    /**
     * Returns an active mTLS {@link ManagedChannel}, rebuilding it automatically when
     * {@link ProfileTlsConfigs} resolves rotated {@link ChannelCredentials}.
     */
    public ManagedChannel channel() {
        ChannelCredentials resolved = resolveCredentials();
        ManagedChannel previous;
        ManagedChannel current;
        synchronized (lock) {
            if (activeChannel != null && !activeChannel.isShutdown() && activeCredentials == resolved) {
                return activeChannel;
            }
            previous = activeChannel;
            activeCredentials = resolved;
            activeChannel = Grpc.newChannelBuilderForAddress(
                            endpoint.getHost(), endpoint.getPort(), resolved)
                    .build();
            current = activeChannel;
        }
        if (previous != null) {
            // Rotation: an orderly shutdown outside the lock. Calls already running on
            // the old channel (another thread's audit RPC) finish; only new calls are
            // refused, and they now get the rotated channel.
            previous.shutdown();
        }
        return current;
    }

    /**
     * Resolves mTLS {@link ChannelCredentials} fail-closed without leaking file paths or key bytes.
     * The endpoint must name a {@code client_certificate_ref}: {@code trust_ref} alone is
     * server-authenticated TLS, which the audit receiver refuses as unauthenticated.
     */
    public ChannelCredentials resolveCredentials() {
        if (endpoint.getClientCertificateRef().isBlank()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.CREDENTIAL_UNAVAILABLE,
                    "endpoint must configure client_certificate_ref for mTLS;"
                            + " trust_ref alone authenticates only the server");
        }
        try {
            ChannelCredentials creds = ProfileTlsConfigs.customChannelCredentials(
                    profile, endpoint, tlsResolver);
            if (creds == null) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.CREDENTIAL_UNAVAILABLE,
                        "endpoint must configure trust_ref and client_certificate_ref for mTLS");
            }
            return creds;
        } catch (ActionException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.CREDENTIAL_UNAVAILABLE,
                    "mTLS credentials unavailable: " + e.getMessage(),
                    e);
        }
    }

    @Override
    public void close() {
        ManagedChannel toClose;
        synchronized (lock) {
            toClose = activeChannel;
            activeChannel = null;
            activeCredentials = null;
        }
        if (toClose != null) {
            shutdownQuietly(toClose);
        }
    }

    private static void shutdownQuietly(ManagedChannel channel) {
        channel.shutdown();
        try {
            if (!channel.awaitTermination(2, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            channel.shutdownNow();
        }
    }
}
