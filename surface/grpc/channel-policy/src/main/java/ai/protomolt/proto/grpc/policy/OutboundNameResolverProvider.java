package ai.protomolt.proto.grpc.policy;

import io.grpc.NameResolver;
import io.grpc.NameResolverProvider;
import io.grpc.NameResolverRegistry;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The policy-owned resolver path every policy channel goes through.
 *
 * <p>{@link OutboundChannelPolicy#open} hands its opener a {@value #SCHEME} target instead of
 * the bare DNS target. This provider is registered once in gRPC's default
 * {@link NameResolverRegistry}, which the standard channel builders consult, so an opener that
 * builds its channel from that string gets an {@link OutboundNameResolver} without code of its
 * own. The target's authority names a route: the address rule and, in tests only, a substitute
 * DNS resolver. Routes are interned by content and kept for the life of the process, because
 * gRPC creates a fresh resolver from the same target whenever a channel leaves idle; their
 * number is bounded by the distinct rules a process builds. A channel builder that uses its own
 * registry cannot find the scheme and fails to build, rather than resolving unchecked.</p>
 *
 * <p>The provider's priority is the lowest, so it never becomes the registry's default scheme
 * for targets that name none.</p>
 */
final class OutboundNameResolverProvider extends NameResolverProvider {

    /** The URI scheme of policy channel targets. */
    static final String SCHEME = "protomolt-outbound";

    private static final String DNS_SCHEME = "dns";
    private static final String DNS_TARGET_PREFIX = "dns:///";

    private static final OutboundNameResolverProvider REGISTERED = register();

    private final AtomicLong nextRoute = new AtomicLong();
    private final ConcurrentHashMap<Route, String> routeIds = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Route> routes = new ConcurrentHashMap<>();

    /**
     * The checks one policy target resolves under.
     *
     * @param rule the policy's address rule
     * @param dnsResolver a substitute DNS resolver (tests only), or null for the channel
     *        registry's {@code dns} provider
     */
    record Route(OutboundAddressRule rule, NameResolverProvider dnsResolver) {
    }

    private static OutboundNameResolverProvider register() {
        OutboundNameResolverProvider provider = new OutboundNameResolverProvider();
        NameResolverRegistry.getDefaultRegistry().register(provider);
        return provider;
    }

    /**
     * The target an opener receives for a validated {@code dns:///host:port} target: the same
     * host and port under {@value #SCHEME}, routed to the given checks.
     */
    static String channelTarget(Route route, String canonicalDnsTarget) {
        if (!canonicalDnsTarget.startsWith(DNS_TARGET_PREFIX)) {
            throw new IllegalArgumentException("policy targets are canonical dns:/// targets");
        }
        OutboundNameResolverProvider provider = REGISTERED;
        String id = provider.routeIds.computeIfAbsent(route, key -> {
            String fresh = "route" + provider.nextRoute.incrementAndGet();
            provider.routes.put(fresh, key);
            return fresh;
        });
        String hostPort = canonicalDnsTarget.substring(DNS_TARGET_PREFIX.length());
        try {
            return new URI(SCHEME, id, "/" + hostPort, null, null).toString();
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("validated target cannot form a policy target", e);
        }
    }

    @Override
    public NameResolver newNameResolver(URI targetUri, NameResolver.Args args) {
        if (!SCHEME.equals(targetUri.getScheme())) {
            return null;
        }
        Route route = targetUri.getAuthority() == null ? null : routes.get(targetUri.getAuthority());
        String path = targetUri.getPath();
        if (route == null || path == null || path.length() < 2 || path.charAt(0) != '/') {
            throw new IllegalArgumentException("no outbound channel policy issued target "
                    + targetUri);
        }
        URI dnsTarget;
        try {
            dnsTarget = new URI(DNS_SCHEME, "", path, null);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("policy target has no DNS form: " + targetUri, e);
        }
        NameResolverProvider dns = route.dnsResolver() != null ? route.dnsResolver()
                : args.getNameResolverRegistry().getProviderForScheme(DNS_SCHEME);
        if (dns == null) {
            throw new IllegalStateException("no dns name resolver is registered for "
                    + targetUri + "; the outbound policy has nothing to check");
        }
        NameResolver delegate = dns.newNameResolver(dnsTarget, args);
        if (delegate == null) {
            throw new IllegalStateException("the dns name resolver declined " + dnsTarget);
        }
        return new OutboundNameResolver(delegate, route.rule(), DNS_TARGET_PREFIX + path.substring(1),
                args.getChannelLogger());
    }

    @Override
    public String getDefaultScheme() {
        return SCHEME;
    }

    @Override
    protected boolean isAvailable() {
        return true;
    }

    @Override
    protected int priority() {
        return 0;
    }
}
