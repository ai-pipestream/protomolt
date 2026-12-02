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
 * rule cannot judge, such as one behind an HTTP CONNECT proxy whose destination the proxy
 * resolves, is refused. A resolution error from DNS passes through unchanged.</p>
 */
final class OutboundNameResolver extends NameResolver {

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
        for (EquivalentAddressGroup group : resolved.getValue()) {
            List<SocketAddress> kept = new ArrayList<>();
            for (SocketAddress address : group.getAddresses()) {
                String refusal = refusal(address);
                if (refusal == null) {
                    kept.add(address);
                } else {
                    refusedClasses.add(refusal);
                    refused++;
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
            Status unavailable = Status.UNAVAILABLE.withDescription("outbound policy refused every"
                    + " address resolved for " + target + " (" + classes
                    + "); no allowed outbound CIDR covers them");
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
            return "proxied";
        }
        if (!(address instanceof InetSocketAddress inet)) {
            return "non-IP";
        }
        if (inet.isUnresolved()) {
            return "unresolved";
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
