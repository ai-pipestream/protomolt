package ai.protomolt.proto.graph;

import io.grpc.Context;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * Trusted server-side decision whether a gRPC call may use the {@code RdfDatasetService}
 * control plane: {@code WriteRdf}, {@code ExecuteUpdate}, {@code ApplyPatch},
 * {@code Transaction}, {@code SubscribePatches}, unrestricted {@code StreamRdf}, and the
 * {@code txn_id} of a remote transaction on any read.
 * <p>
 * The projector needs that plane for its graph writes and {@code ControlGraphStore} reads and
 * deltas. Everyone else is a query caller, scoped by {@link SparqlVisibilityResolver}.
 * Implementations MUST decide from server-verified authentication state (an mTLS peer
 * identity, or a principal an authenticating interceptor placed in the {@link Context}) and
 * MUST NEVER trust a request field or an unauthenticated header.
 */
@FunctionalInterface
public interface GraphControlPlaneAuthorizer {

    /** Whether the call bound to {@code callContext} is the trusted projector. */
    boolean isTrusted(Context callContext);

    /** Fail-closed default: no call may use the control plane. */
    static GraphControlPlaneAuthorizer denyAll() {
        return callContext -> false;
    }

    /**
     * Trusts a call whose authenticating interceptor put a principal under {@code principalKey}
     * that {@code trusted} accepts. A call without a principal is not trusted.
     */
    static <P> GraphControlPlaneAuthorizer fromContextKey(
            Context.Key<P> principalKey, Predicate<P> trusted) {
        Objects.requireNonNull(principalKey, "principalKey");
        Objects.requireNonNull(trusted, "trusted");
        return callContext -> {
            P principal = principalKey.get(callContext);
            return principal != null && trusted.test(principal);
        };
    }
}
