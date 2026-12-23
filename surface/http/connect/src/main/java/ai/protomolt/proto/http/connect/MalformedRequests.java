package ai.protomolt.proto.http.connect;

import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Attributes;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.SecurityLevel;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import io.grpc.ServiceDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Answers {@code invalid_argument} for a request body that is not a valid message of its type.
 *
 * <p>gRPC parses a request inside the call's own machinery, before any interceptor sees it,
 * and closes the call with {@code UNKNOWN} when that parse fails. Connect requires
 * {@code invalid_argument}. The service definition returned here parses with the method's own
 * marshaller, once, and carries a parse failure to the call, which closes with the right code
 * without reaching the service.
 */
final class MalformedRequests {

    private MalformedRequests() {
    }

    static ServerServiceDefinition refusing(ServerServiceDefinition service) {
        ServiceDescriptor.Builder descriptor = ServiceDescriptor.newBuilder(service.getServiceDescriptor().getName())
                .setSchemaDescriptor(service.getServiceDescriptor().getSchemaDescriptor());
        List<ServerMethodDefinition<?, ?>> methods = new ArrayList<>();
        for (ServerMethodDefinition<?, ?> method : service.getMethods()) {
            ServerMethodDefinition<?, ?> refusing = refusing(method);
            methods.add(refusing);
            descriptor.addMethod(refusing.getMethodDescriptor());
        }
        ServerServiceDefinition.Builder builder = ServerServiceDefinition.builder(descriptor.build());
        methods.forEach(builder::addMethod);
        return builder.build();
    }

    private static <Q, R> ServerMethodDefinition<Parsed<Q>, R> refusing(ServerMethodDefinition<Q, R> method) {
        MethodDescriptor<Q, R> descriptor = method.getMethodDescriptor();
        ServerCallHandler<Q, R> handler = method.getServerCallHandler();
        return ServerMethodDefinition.create(
                descriptor.toBuilder(new ParsedMarshaller<>(descriptor.getRequestMarshaller()),
                        descriptor.getResponseMarshaller()).build(),
                (call, headers) -> {
                    AtomicReference<Ending> ending = new AtomicReference<>(Ending.OPEN);
                    return new Listener<>(call,
                            handler.startCall(new TypedCall<>(call, descriptor, ending), headers), ending);
                });
    }

    /**
     * Who ended a call: the service side, which may close it before a malformed message arrives,
     * or the refusal of that message. gRPC throws when a call is closed twice.
     */
    private enum Ending {
        OPEN, SERVICE_CLOSED, REFUSED
    }

    /** A request message, or why its bytes are not one. */
    private record Parsed<Q>(Q message, StatusRuntimeException malformed) {
    }

    private record ParsedMarshaller<Q>(MethodDescriptor.Marshaller<Q> marshaller)
            implements MethodDescriptor.Marshaller<Parsed<Q>> {
        @Override
        public InputStream stream(Parsed<Q> value) {
            return marshaller.stream(value.message());
        }

        @Override
        public Parsed<Q> parse(InputStream stream) {
            try {
                return new Parsed<>(marshaller.parse(stream), null);
            } catch (StatusRuntimeException e) {
                // How gRPC's protobuf marshaller reports bytes that are not a message. Any other
                // failure is not the caller's.
                if (e.getCause() instanceof InvalidProtocolBufferException) {
                    return new Parsed<>(null, e);
                }
                throw e;
            }
        }
    }

    /** Passes messages on until one is malformed, then closes the call and passes nothing more. */
    private static final class Listener<Q, R> extends ServerCall.Listener<Parsed<Q>> {
        private final ServerCall<Parsed<Q>, R> call;
        private final ServerCall.Listener<Q> service;
        private final AtomicReference<Ending> ending;
        private boolean stopped;

        private Listener(ServerCall<Parsed<Q>, R> call, ServerCall.Listener<Q> service,
                AtomicReference<Ending> ending) {
            this.call = call;
            this.service = service;
            this.ending = ending;
        }

        @Override
        public void onMessage(Parsed<Q> parsed) {
            if (stopped) {
                return;
            }
            if (parsed.malformed() == null) {
                service.onMessage(parsed.message());
                return;
            }
            stopped = true;
            if (!ending.compareAndSet(Ending.OPEN, Ending.REFUSED)) {
                return; // The service side ended the call; its status stands.
            }
            call.close(Status.INVALID_ARGUMENT
                    .withDescription("the request body is not a valid message for "
                            + call.getMethodDescriptor().getFullMethodName())
                    .withCause(parsed.malformed()), new Metadata());
        }

        @Override
        public void onHalfClose() {
            if (!stopped) {
                service.onHalfClose();
            }
        }

        @Override
        public void onReady() {
            if (!stopped) {
                service.onReady();
            }
        }

        @Override
        public void onEvent(Object event) {
            if (!stopped) {
                service.onEvent(event);
            }
        }

        @Override
        public void onCancel() {
            service.onCancel();
        }

        @Override
        public void onComplete() {
            service.onComplete();
        }
    }

    /** The call as the service knows it: its own request type and method descriptor. */
    private static final class TypedCall<Q, R> extends ServerCall<Q, R> {
        private final ServerCall<Parsed<Q>, R> call;
        private final MethodDescriptor<Q, R> descriptor;

        private final AtomicReference<Ending> ending;

        private TypedCall(ServerCall<Parsed<Q>, R> call, MethodDescriptor<Q, R> descriptor,
                AtomicReference<Ending> ending) {
            this.call = call;
            this.descriptor = descriptor;
            this.ending = ending;
        }

        @Override
        public MethodDescriptor<Q, R> getMethodDescriptor() {
            return descriptor;
        }

        @Override
        public void request(int messages) {
            call.request(messages);
        }

        @Override
        public void sendHeaders(Metadata headers) {
            call.sendHeaders(headers);
        }

        @Override
        public void sendMessage(R message) {
            call.sendMessage(message);
        }

        @Override
        public void close(Status status, Metadata trailers) {
            // After a refusal the service side has nothing left to end. Its own second close
            // still reaches gRPC, which reports it.
            if (ending.compareAndExchange(Ending.OPEN, Ending.SERVICE_CLOSED) != Ending.REFUSED) {
                call.close(status, trailers);
            }
        }

        @Override
        public boolean isReady() {
            return call.isReady();
        }

        @Override
        public boolean isCancelled() {
            return call.isCancelled();
        }

        @Override
        public void setMessageCompression(boolean enabled) {
            call.setMessageCompression(enabled);
        }

        @Override
        public void setCompression(String compressor) {
            call.setCompression(compressor);
        }

        @Override
        public void setOnReadyThreshold(int bytes) {
            call.setOnReadyThreshold(bytes);
        }

        @Override
        public SecurityLevel getSecurityLevel() {
            return call.getSecurityLevel();
        }

        @Override
        public Attributes getAttributes() {
            return call.getAttributes();
        }

        @Override
        public String getAuthority() {
            return call.getAuthority();
        }

        @Override
        public void triggerEvent(Object event) {
            call.triggerEvent(event);
        }
    }
}
