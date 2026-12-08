package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.repo.accession.external.ExternalPublicationCoordinates;
import ai.protomolt.proto.repo.v1.NodeAddress;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;

/** Admits reserved graph mutations only on the publication coordinator's private transport. */
public final class ExternalRecordAuthority implements ServerInterceptor {
    private static final Context.Key<Boolean> WRITER = Context.key("external-record-writer");

    /** Whether the current gRPC call arrived over the publication coordinator's private transport. */
    public static boolean hasAuthority() {
        return Boolean.TRUE.equals(WRITER.get());
    }

    static void requireMutation(NodeAddress address) {
        if (ExternalPublicationCoordinates.isInternalExternalAddress(address)
                && !hasAuthority()) {
            throw WriterAuthority.denied("Reserved external records require the external publication service");
        }
    }

    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(
            ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
        return Contexts.interceptCall(Context.current().withValue(WRITER, true), call, headers, next);
    }
}
