package ai.protomolt.proto.http.connect;

import com.google.protobuf.StringValue;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.ProtoUtils;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Who ends a call whose request is not a message, and which parse failures count as one. */
class MalformedRequestsTest {

    /** A string field that declares five bytes and carries one. */
    private static final byte[] TRUNCATED = {0x0a, 0x05, 'x'};

    private final List<String> served = new ArrayList<>();

    @Test
    void aMalformedMessageClosesAnOpenCallOnceAndNothingMoreReachesTheService() {
        Probe<?> probe = start(protobuf(), (call, headers) -> recording());

        probe.receive(TRUNCATED);
        probe.receive(StringValue.of("late").toByteArray());
        probe.halfClose();

        assertThat(probe.closes()).containsExactly(Status.Code.INVALID_ARGUMENT);
        assertThat(served).isEmpty();
    }

    /** As an interceptor does that revokes a call between its start and its first message. */
    @Test
    void aCallTheServiceSideAlreadyClosedKeepsItsStatus() {
        Probe<?> probe = start(protobuf(), (call, headers) -> {
            call.close(Status.PERMISSION_DENIED, new Metadata());
            return recording();
        });

        probe.receive(TRUNCATED);
        probe.halfClose();

        assertThat(probe.closes()).containsExactly(Status.Code.PERMISSION_DENIED);
        assertThat(served).isEmpty();
    }

    @Test
    void aServiceSideCloseAfterARefusalIsNotASecondClose() {
        List<ServerCall<StringValue, StringValue>> calls = new ArrayList<>();
        Probe<?> probe = start(protobuf(), (call, headers) -> {
            calls.add(call);
            return recording();
        });
        probe.receive(TRUNCATED);

        calls.getFirst().close(Status.UNAVAILABLE, new Metadata());

        assertThat(probe.closes()).containsExactly(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aServiceThatClosesTwiceIsStillReported() {
        List<ServerCall<StringValue, StringValue>> calls = new ArrayList<>();
        Probe<?> probe = start(protobuf(), (call, headers) -> {
            calls.add(call);
            return recording();
        });
        calls.getFirst().close(Status.OK, new Metadata());

        assertThatThrownBy(() -> calls.getFirst().close(Status.OK, new Metadata()))
                .isInstanceOf(IllegalStateException.class).hasMessage("call already closed");
        probe.receive(TRUNCATED);
        assertThatThrownBy(() -> calls.getFirst().close(Status.OK, new Metadata()))
                .isInstanceOf(IllegalStateException.class).hasMessage("call already closed");
    }

    @Test
    void aRefusalAndAServiceSideCloseAtTheSameMomentCloseTheCallOnce() throws Exception {
        try (ExecutorService threads = Executors.newFixedThreadPool(2)) {
            for (int round = 0; round < 20_000; round++) {
                List<ServerCall<StringValue, StringValue>> calls = new ArrayList<>();
                Probe<?> probe = start(protobuf(), (call, headers) -> {
                    calls.add(call);
                    return recording();
                });
                AtomicInteger waiting = new AtomicInteger(2);
                Future<?> refusal = threads.submit(() -> {
                    meet(waiting);
                    probe.receive(TRUNCATED);
                });
                Future<?> close = threads.submit(() -> {
                    meet(waiting);
                    calls.getFirst().close(Status.PERMISSION_DENIED, new Metadata());
                });
                refusal.get();
                close.get();
                assertThat(probe.closes()).as("round %s", round).hasSize(1);
            }
        }
    }

    /** Lets both threads go on together. */
    private static void meet(AtomicInteger waiting) {
        waiting.decrementAndGet();
        while (waiting.get() > 0) {
            Thread.onSpinWait();
        }
    }

    @Test
    void aParseFailureThatIsNotAboutTheBytesIsNotTheCallersFault() {
        StatusRuntimeException exhausted = Status.RESOURCE_EXHAUSTED.asRuntimeException();
        Probe<?> probe = start(new MethodDescriptor.Marshaller<>() {
            @Override
            public InputStream stream(StringValue value) {
                return value.toByteString().newInput();
            }

            @Override
            public StringValue parse(InputStream stream) {
                throw exhausted;
            }
        }, (call, headers) -> recording());

        assertThatThrownBy(() -> probe.receive(TRUNCATED)).isSameAs(exhausted);
        assertThat(probe.closes()).isEmpty();
    }

    private static MethodDescriptor.Marshaller<StringValue> protobuf() {
        return ProtoUtils.marshaller(StringValue.getDefaultInstance());
    }

    private ServerCall.Listener<StringValue> recording() {
        return new ServerCall.Listener<>() {
            @Override
            public void onMessage(StringValue message) {
                served.add(message.getValue());
            }

            @Override
            public void onHalfClose() {
                served.add("half close");
            }
        };
    }

    private static Probe<?> start(MethodDescriptor.Marshaller<StringValue> marshaller,
                                  ServerCallHandler<StringValue, StringValue> handler) {
        MethodDescriptor<StringValue, StringValue> method =
                MethodDescriptor.<StringValue, StringValue>newBuilder()
                        .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName("test.Echo/Say")
                        .setRequestMarshaller(marshaller).setResponseMarshaller(protobuf()).build();
        ServerServiceDefinition refusing = MalformedRequests.refusing(
                ServerServiceDefinition.builder("test.Echo").addMethod(method, handler).build());
        return new Probe<>(refusing.getMethods().iterator().next());
    }

    /** Delivers raw request bodies to a method and records how its call was closed. */
    private static final class Probe<Q> {
        private final MethodDescriptor<Q, ?> method;
        private final ServerCall.Listener<Q> listener;
        private final List<Status.Code> closes = new CopyOnWriteArrayList<>();

        private <R> Probe(ServerMethodDefinition<Q, R> definition) {
            this.method = definition.getMethodDescriptor();
            this.listener = definition.getServerCallHandler().startCall(new ServerCall<Q, R>() {
                @Override
                public void request(int messages) {
                }

                @Override
                public void sendHeaders(Metadata headers) {
                }

                @Override
                public void sendMessage(R message) {
                }

                /** Refuses a second close, as gRPC's own call does. */
                @Override
                public synchronized void close(Status status, Metadata trailers) {
                    if (!closes.isEmpty()) {
                        throw new IllegalStateException("call already closed");
                    }
                    closes.add(status.getCode());
                }

                @Override
                public boolean isCancelled() {
                    return false;
                }

                @Override
                public MethodDescriptor<Q, R> getMethodDescriptor() {
                    return definition.getMethodDescriptor();
                }
            }, new Metadata());
        }

        private void receive(byte[] body) {
            listener.onMessage(method.parseRequest(new ByteArrayInputStream(body)));
        }

        private void halfClose() {
            listener.onHalfClose();
        }

        private List<Status.Code> closes() {
            return closes;
        }
    }
}
