package ai.protomolt.proto.grpc.policy;

import io.grpc.ClientCall;
import io.grpc.ForwardingClientCall;
import io.grpc.ForwardingClientCallListener;
import io.grpc.KnownLength;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;

/**
 * Measures requests whose marshaller reports a known length, as the protobuf marshaller
 * does, before they reach the transport. gRPC's own outbound check reports an oversized
 * request as {@code CANCELLED}; this one reports {@code RESOURCE_EXHAUSTED} naming both
 * sizes, and never frames the message.
 */
final class SizedCall<RequestT, ResponseT>
        extends ForwardingClientCall.SimpleForwardingClientCall<RequestT, ResponseT> {
    private final MethodDescriptor<RequestT, ResponseT> method;
    private final int limit;
    private volatile Status refusal;

    SizedCall(ClientCall<RequestT, ResponseT> delegate,
              MethodDescriptor<RequestT, ResponseT> method, int limit) {
        super(delegate);
        this.method = method;
        this.limit = limit;
    }

    @Override
    public void start(Listener<ResponseT> listener, Metadata headers) {
        super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<>(
                listener) {
            @Override
            public void onClose(Status status, Metadata trailers) {
                Status refused = refusal;
                super.onClose(refused == null ? status : refused, trailers);
            }
        }, headers);
    }

    @Override
    public void sendMessage(RequestT message) {
        if (refusal != null) {
            return;
        }
        int size = measure(message);
        if (size > limit) {
            refusal = Status.RESOURCE_EXHAUSTED.withDescription("request message of "
                    + size + " bytes exceeds the outbound limit of " + limit + " bytes");
            cancel(refusal.getDescription(), null);
            return;
        }
        super.sendMessage(message);
    }

    /**
     * The request's length from a stream opened only for measuring, closed on every path;
     * -1 when the marshaller does not report a known length.
     */
    private int measure(RequestT message) {
        try (InputStream probe = method.streamRequest(message)) {
            return probe instanceof KnownLength sized ? sized.available() : -1;
        } catch (IOException e) {
            throw new UncheckedIOException("request size could not be read", e);
        }
    }

    @Override
    public void halfClose() {
        if (refusal == null) {
            super.halfClose();
        }
    }
}
