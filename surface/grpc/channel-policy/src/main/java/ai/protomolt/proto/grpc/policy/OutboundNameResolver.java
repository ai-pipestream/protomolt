package ai.protomolt.proto.grpc.policy;

import io.grpc.ChannelLogger;
import io.grpc.EquivalentAddressGroup;
import io.grpc.NameResolver;
import io.grpc.ProxiedSocketAddress;
import io.grpc.Status;
import io.grpc.StatusOr;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Wraps the DNS resolver of one policy channel and hands gRPC only the addresses the policy's
 * address rule admits, on the first resolution and on every re-resolution after it, so a name
 * that passed target validation cannot later be pointed at a refused address.
 *
 * <p>Refused addresses are dropped from each answer before the load balancer sees it, so the
 * channel never connects to them. When nothing survives, the channel receives
 * {@code UNAVAILABLE} naming the target and the refused address classes, and gRPC retries the
 * resolution with backoff; there is no fallback to another resolver or address. An address the
 * rule cannot judge is refused whatever CIDRs are allowed. That includes every target when the
 * JVM routes gRPC through an HTTP CONNECT proxy ({@code https.proxyHost}), because the proxy
 * resolves the name and the policy never sees the address. A resolution error from DNS passes
 * through unchanged.</p>
 */
final class OutboundNameResolver extends NameResolver {

    private static final String PROXIED = "proxied";
    private static final String NON_IP = "non-IP";
    private static final String UNRESOLVED = "unresolved";

    /** Refusals of addresses the rule cannot judge; no CIDR admits them. */
    private static final Set<String> UNJUDGED = Set.of(PROXIED, NON_IP, UNRESOLVED);

    private static final String NOT_CHECKABLE = "the policy checks only addresses it sees"
            + " resolved, so no CIDR allows these; a proxied target needs a direct route";

    private final NameResolver delegate;
    private final OutboundAddressRule rule;
    private final String target;
    private final ChannelLogger logger;

    /**
     * @param delegate the DNS resolver for the validated target
     * @param rule the policy's address rule
     * @param target the validated DNS target, named in refusals
     * @param logger the channel's logger, which records dropped addresses
     */
    OutboundNameResolver(NameResolver delegate, OutboundAddressRule rule, String target,
                         ChannelLogger logger) {
        this.delegate = delegate;
        this.rule = rule;
        this.target = target;
        this.logger = logger;
    }

    @Override
    public String getServiceAuthority() {
        return delegate.getServiceAuthority();
    }

    @Override
    public void start(Listener2 listener) {
        delegate.start(new Filtering(listener));
    }

    @Override
    public void refresh() {
        delegate.refresh();
    }

    @Override
    public void shutdown() {
        delegate.shutdown();
    }

    /** The result with refused addresses removed, or an UNAVAILABLE result if none remain. */
    ResolutionResult filter(ResolutionResult result) {
        StatusOr<List<EquivalentAddressGroup>> resolved = result.getAddressesOrError();
        if (!resolved.hasValue()) {
            return result;
        }
        List<EquivalentAddressGroup> admitted = new ArrayList<>();
        Set<String> refusedClasses = new TreeSet<>();
        int refused = 0;
        boolean judged = false;
        for (EquivalentAddressGroup group : resolved.getValue()) {
            List<SocketAddress> kept = new ArrayList<>();
            for (SocketAddress address : group.getAddresses()) {
                String refusal = refusal(address);
                if (refusal == null) {
                    kept.add(address);
                } else {
                    refusedClasses.add(refusal);
                    refused++;
                    judged |= !UNJUDGED.contains(refusal);
                }
            }
            if (!kept.isEmpty()) {
                admitted.add(new EquivalentAddressGroup(kept, group.getAttributes()));
            }
        }
        if (refused == 0) {
            return result;
        }
        String classes = String.join(", ", refusedClasses);
        if (admitted.isEmpty()) {
            Status unavailable = Status.UNAVAILABLE.withDescription(
                    OutboundChannelPolicy.ALL_ADDRESSES_REFUSED_PREFIX + target + " (" + classes
                            + "); " + (judged ? rule.uncovered("them") : NOT_CHECKABLE));
            logger.log(ChannelLogger.ChannelLogLevel.WARNING, unavailable.getDescription());
            return result.toBuilder().setAddressesOrError(StatusOr.fromStatus(unavailable)).build();
        }
        logger.log(ChannelLogger.ChannelLogLevel.WARNING,
                "outbound policy dropped {0} address(es) resolved for {1} ({2})",
                refused, target, classes);
        return result.toBuilder().setAddressesOrError(StatusOr.fromValue(List.copyOf(admitted)))
                .build();
    }

    /** The refused class of one resolved address, or null when the rule admits it. */
    private String refusal(SocketAddress address) {
        if (address instanceof ProxiedSocketAddress) {
            return PROXIED;
        }
        if (!(address instanceof InetSocketAddress inet)) {
            return NON_IP;
        }
        if (inet.isUnresolved()) {
            return UNRESOLVED;
        }
        OutboundAddressRule.AddressClass refused = rule.refusedClass(inet.getAddress());
        return refused == null ? null : refused.label();
    }

    /** Filters every answer the delegate delivers, whichever listener method it uses. */
    private final class Filtering extends Listener2 {
        private final Listener2 downstream;

        private Filtering(Listener2 downstream) {
            this.downstream = downstream;
        }

        @Override
        public void onResult(ResolutionResult resolutionResult) {
            downstream.onResult(filter(resolutionResult));
        }

        @Override
        public Status onResult2(ResolutionResult resolutionResult) {
            return downstream.onResult2(filter(resolutionResult));
        }

        @Override
        public void onError(Status error) {
            downstream.onError(error);
        }
    }
}
