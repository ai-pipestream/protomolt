package ai.protomolt.proto.grpc.policy;

import io.grpc.EquivalentAddressGroup;
import io.grpc.NameResolver;
import io.grpc.NameResolverProvider;
import io.grpc.StatusOr;
import io.grpc.SynchronizationContext;

import java.net.InetSocketAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A stand-in for gRPC's DNS resolver whose answer a test changes between resolutions. Every
 * resolution, the first one and each refresh, answers with the current address list.
 */
final class FakeDns extends NameResolverProvider {

    private volatile List<InetSocketAddress> answer;
    final AtomicInteger resolutions = new AtomicInteger();
    final List<URI> targets = new CopyOnWriteArrayList<>();

    FakeDns(InetSocketAddress... answer) {
        answer(answer);
    }

    /** Replaces the answer the next resolution returns. */
    void answer(InetSocketAddress... addresses) {
        answer = List.of(addresses);
    }

    @Override
    public NameResolver newNameResolver(URI targetUri, NameResolver.Args args) {
        if (!"dns".equals(targetUri.getScheme())) {
            return null;
        }
        targets.add(targetUri);
        String authority = targetUri.getPath().substring(1);
        SynchronizationContext sync = args.getSynchronizationContext();
        return new NameResolver() {
            private Listener2 listener;

            @Override
            public String getServiceAuthority() {
                return authority;
            }

            @Override
            public void start(Listener2 started) {
                listener = started;
                resolve();
            }

            @Override
            public void refresh() {
                resolve();
            }

            @Override
            public void shutdown() {
            }

            private void resolve() {
                resolutions.incrementAndGet();
                List<EquivalentAddressGroup> groups = new ArrayList<>();
                for (InetSocketAddress address : answer) {
                    groups.add(new EquivalentAddressGroup(address));
                }
                ResolutionResult result = ResolutionResult.newBuilder()
                        .setAddressesOrError(StatusOr.fromValue(groups)).build();
                sync.execute(() -> listener.onResult2(result));
            }
        };
    }

    @Override
    public String getDefaultScheme() {
        return "dns";
    }

    @Override
    protected boolean isAvailable() {
        return true;
    }

    @Override
    protected int priority() {
        return 5;
    }
}
