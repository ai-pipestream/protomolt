package ai.protomolt.proto.graph;

import io.grpc.ClientInterceptor;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.stub.MetadataUtils;

/**
 * Test stand-in for the authenticating interceptor (an mTLS peer check in a deployment) that
 * marks the projector's calls as trusted for {@link GraphControlPlaneAuthorizer}.
 */
final class TrustedProjectorHarness {
    static final Context.Key<String> PRINCIPAL = Context.key("test-control-plane-principal");
    private static final Metadata.Key<String> HEADER =
            Metadata.Key.of("x-test-control-plane", Metadata.ASCII_STRING_MARSHALLER);
    private static final String PROJECTOR = "projector-1";

    private TrustedProjectorHarness() {}

    /** Puts {@link #PRINCIPAL} in the call context of a call that presents the projector header. */
    static ServerInterceptor authenticating() {
        return new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                String principal = headers.get(HEADER);
                Context ctx = principal == null
                        ? Context.current()
                        : Context.current().withValue(PRINCIPAL, principal);
                return Contexts.interceptCall(ctx, call, headers, next);
            }
        };
    }

    /** Trusts only the projector principal. */
    static GraphControlPlaneAuthorizer authorizer() {
        return GraphControlPlaneAuthorizer.fromContextKey(PRINCIPAL, PROJECTOR::equals);
    }

    /** Client interceptor presenting the projector header. */
    static ClientInterceptor asProjector() {
        Metadata headers = new Metadata();
        headers.put(HEADER, PROJECTOR);
        return MetadataUtils.newAttachHeadersInterceptor(headers);
    }
}
