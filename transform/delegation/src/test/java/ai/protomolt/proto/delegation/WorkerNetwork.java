package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.AgentDelegationServiceGrpc;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.SynchronizationContext;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

/**
 * Connects worker clients to a coordinator in the same process. A connection can break for its
 * client, and what the client handed over before it knew of that still arrives.
 */
final class WorkerNetwork implements AutoCloseable {

    /** How a frame gets to the other side. */
    enum Transport {
        /** On the thread that sends it, which may hold locks of its own. */
        DIRECT,
        /** On a thread of the network, some time later. */
        ASYNCHRONOUS
    }

    /** Opens the coordinator's side of a stream. */
    @FunctionalInterface
    interface Coordinator {
        StreamObserver<DelegateRequest> delegate(StreamObserver<DelegateResponse> responses);
    }

    /** Every connection so far, the newest one last. */
    final List<Connection> connections = new CopyOnWriteArrayList<>();
    /** What the clients did, in order: the kind of each frame, END and ERROR. */
    final List<String> trace = new CopyOnWriteArrayList<>();
    /** Whether a new connection fails at once, before the call that opens it returns. */
    volatile boolean unreachable;
    /** Whether the coordinator is one that says nothing about a frame it refused, or about the next numbers. */
    volatile boolean olderCoordinator;
    /** Whether something on the way replaces the name of the refused frame with another one. */
    volatile boolean renamesRefusedFrames;
    /** Which frames the client's own side of the connection fails to send. */
    volatile Predicate<DelegateRequest> unsendable = frame -> false;
    /** Which frames the server cannot take. It ends the connection without a word to the coordinator. */
    volatile Predicate<DelegateRequest> tooLarge = frame -> false;
    private final ManagedChannel channel;
    private final Server server;

    WorkerNetwork(Transport transport, Coordinator coordinator) throws IOException {
        String name = InProcessServerBuilder.generateName();
        InProcessServerBuilder serverBuilder = InProcessServerBuilder.forName(name);
        InProcessChannelBuilder channelBuilder = InProcessChannelBuilder.forName(name);
        if (transport == Transport.DIRECT) {
            serverBuilder.directExecutor();
            channelBuilder.directExecutor();
        }
        server = serverBuilder.addService(new AgentDelegationServiceGrpc.AgentDelegationServiceImplBase() {
            @Override
            public StreamObserver<DelegateRequest> delegate(StreamObserver<DelegateResponse> responses) {
                return coordinator.delegate(responses);
            }
        }).build().start();
        channel = channelBuilder.build();
    }

    AgentDelegationServiceGrpc.AgentDelegationServiceStub stub() {
        return AgentDelegationServiceGrpc.newStub(ClientInterceptors.intercept(channel, new ClientInterceptor() {
            @Override
            @SuppressWarnings("unchecked")
            public <Q, A> ClientCall<Q, A> interceptCall(MethodDescriptor<Q, A> method, CallOptions options, Channel next) {
                return (ClientCall<Q, A>) new Connection(
                        (ClientCall<DelegateRequest, DelegateResponse>) next.newCall(method, options));
            }
        }));
    }

    @Override
    public void close() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    /** The client's end of one connection. */
    final class Connection extends SimpleForwardingClientCall<DelegateRequest, DelegateResponse> {
        /** Everything the client handed over. */
        final List<DelegateRequest> handedOver = new CopyOnWriteArrayList<>();
        /** Does one thing at a time in each direction, without a lock that anybody could wait for. */
        private final SynchronizationContext up = direction();
        private final SynchronizationContext down = direction();
        private Listener<DelegateResponse> client;
        private boolean upEnded;
        /** Whether what the client hands over gets lost on the way. */
        volatile boolean losesFrames;
        /** Whether the client knows that the connection has ended. */
        volatile boolean downEnded;
        /** Number of frames that the client has taken from the coordinator. */
        final AtomicInteger taken = new AtomicInteger();

        private Connection(ClientCall<DelegateRequest, DelegateResponse> call) {
            super(call);
        }

        private SynchronizationContext direction() {
            return new SynchronizationContext((thread, failure) -> {
                throw new AssertionError("the network failed", failure);
            });
        }

        /**
         * Breaks the connection for the client first, and then for the coordinator. The coordinator
         * may know of the next connection before it has read everything from this one.
         */
        void drop(Status status) {
            down.execute(() -> end(status, new Metadata()));
            up.execute(this::endUp);
        }

        /** Ends the connection for the coordinator first, which then ends it for the client. */
        void finish() {
            up.execute(this::endUp);
        }

        private static DelegateResponse asFromAnOlderOne(DelegateResponse frame) {
            DelegateResponse.Builder older = frame.toBuilder().clearOpenTask();
            if (frame.hasAdmission()) {
                older.getAdmissionBuilder().clearResumption();
            }
            return older.build();
        }

        private void end(Status status, Metadata trailers) {
            if (!downEnded) {
                client.onClose(status, trailers);
                downEnded = true;
            }
        }

        private void endUp() {
            if (!upEnded) {
                upEnded = true;
                delegate().halfClose();
            }
        }

        @Override
        public void start(Listener<DelegateResponse> listener, Metadata headers) {
            client = listener;
            if (unreachable) {
                upEnded = true;
                end(Status.UNAVAILABLE, new Metadata());
                connections.add(this);
                return;
            }
            up.execute(() -> super.start(new SimpleForwardingClientCallListener<>(listener) {
                @Override
                public void onHeaders(Metadata received) {
                    down.execute(() -> {
                        if (!downEnded) {
                            super.onHeaders(received);
                        }
                    });
                }

                @Override
                public void onMessage(DelegateResponse frame) {
                    down.execute(() -> {
                        if (!downEnded) {
                            super.onMessage(olderCoordinator ? asFromAnOlderOne(frame) : frame);
                            taken.incrementAndGet();
                        }
                    });
                }

                @Override
                public void onReady() {
                    down.execute(() -> {
                        if (!downEnded) {
                            super.onReady();
                        }
                    });
                }

                @Override
                public void onClose(Status status, Metadata trailers) {
                    Metadata renamed = renamesRefusedFrames && !trailers.keys().isEmpty()
                            ? new RefusedFrameException("another", "", null).trailers() : trailers;
                    down.execute(() -> end(status, olderCoordinator ? new Metadata() : renamed));
                }
            }, headers));
            connections.add(this);
        }

        @Override
        public void request(int frames) {
            if (!downEnded) {
                super.request(frames);
            }
        }

        @Override
        public void sendMessage(DelegateRequest frame) {
            if (unsendable.test(frame)) {
                throw new IllegalStateException("this frame cannot be sent");
            }
            up.execute(() -> {
                handedOver.add(frame);
                trace.add(frame.getPayloadCase().name());
                if (!upEnded && tooLarge.test(frame)) {
                    down.execute(() -> end(Status.RESOURCE_EXHAUSTED, new Metadata()));
                    endUp();
                }
                if (!upEnded && !losesFrames) {
                    super.sendMessage(frame);
                }
            });
        }

        @Override
        public void halfClose() {
            up.execute(() -> {
                trace.add("END");
                endUp();
            });
        }

        @Override
        public void cancel(String message, Throwable cause) {
            up.execute(() -> {
                trace.add("ERROR");
                upEnded = true;
                super.cancel(message, cause);
            });
        }
    }
}
