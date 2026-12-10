package ai.protomolt.proto.graph;

import ai.protomolt.proto.graph.SparqlDatasetAuthorizer.CallerGraphPolicy;
import ai.protomolt.proto.graph.spi.GraphProviderException;
import io.grpc.Context;
import java.util.Objects;
import java.util.Set;

/**
 * Trusted server-side authorization policy resolving the exact named-graph IRIs currently
 * permitted for an authenticated gRPC call {@link Context}.
 * <p>
 * Implementations MUST derive permitted graphs from server-verified authentication state
 * (such as mTLS peer identity, verified caller principal in {@link Context}, or a live
 * authorization store) and MUST NEVER treat client-supplied {@code default_graph_uri} or
 * {@code named_graph_uri} request fields as an authorization grant.
 */
@FunctionalInterface
public interface SparqlVisibilityResolver {

    /**
     * Resolves the caller's currently permitted named-graph IRIs for {@code callContext}.
     * Returning an empty set exposes no graphs; throwing {@link GraphProviderException}
     * with {@code PERMISSION_DENIED} (or returning {@code null}) rejects the call immediately.
     */
    Set<String> visibleNamedGraphs(Context callContext);

    /**
     * Fail-closed default policy exposing no graphs: omitted graph lists see an empty dataset
     * and any explicit client graph URI fails with {@code PERMISSION_DENIED}.
     */
    static SparqlVisibilityResolver failClosed() {
        return callContext -> Set.of();
    }

    /**
     * Resolves caller visibility from a trusted {@link Context.Key} and live
     * {@link CallerGraphPolicy}. Unauthenticated calls (missing key value) fail closed with
     * {@code PERMISSION_DENIED}.
     */
    static <C> SparqlVisibilityResolver fromContextKey(
            Context.Key<C> callerKey, CallerGraphPolicy<C> policy) {
        Objects.requireNonNull(callerKey, "callerKey");
        Objects.requireNonNull(policy, "policy");
        return callContext -> {
            C caller = callerKey.get(callContext);
            if (caller == null) {
                throw GraphProviderException.permissionDenied(
                        "Authenticated caller identity is required for SPARQL queries");
            }
            Set<String> visible = policy.visibleNamedGraphs(caller);
            return visible == null ? Set.of() : visible;
        };
    }
}
