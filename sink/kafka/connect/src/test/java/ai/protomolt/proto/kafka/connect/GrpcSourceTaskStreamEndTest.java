package ai.protomolt.proto.kafka.connect;

import ai.protomolt.proto.grpc.invoke.DynamicGrpcCalls;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;
import com.google.protobuf.DynamicMessage;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.ProtoFileDescriptorSupplier;
import io.grpc.stub.ServerCalls;
import org.apache.kafka.common.metrics.PluginMetrics;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Records that reach the task at the end of a stream are emitted, never discarded by the
 * resubscribe. The feed here is live, not resumable: each subscribe continues from a shared
 * counter whatever token it carries, so a tick the task drops is gone and shows up as a gap
 * in the emitted sequence rather than being replayed.
 */
class GrpcSourceTaskStreamEndTest {

    private static final String PROTO = """
            syntax = "proto3";
            package end.test;
            message Subscribe { string resume_token = 1; }
            message Tick { int64 seq = 1; }
            service Feed { rpc Watch(Subscribe) returns (stream Tick); }
            """;

    private static FileDescriptor file;
    private static Server server;
    private static String serverName;
    /** The live feed's position: the next tick any subscribe will receive. */
    private static final AtomicLong next = new AtomicLong();
    private static final List<DynamicMessage> subscribes = new CopyOnWriteArrayList<>();

    private GrpcSourceTask task;

    @BeforeAll
    static void start() throws Exception {
        CompiledProtos compiled = new ProtoSourceCompiler().compile(ProtoSourceSet.builder()
                .add("end/test/end.proto", PROTO, "test").build());
        file = compiled.descriptorFor("end/test/end.proto").orElseThrow();
        ServiceDescriptor service = file.findServiceByName("Feed");

        var watch = DynamicGrpcCalls.methodDescriptor(service.findMethodByName("Watch"));
        io.grpc.ServiceDescriptor grpcService = io.grpc.ServiceDescriptor
                .newBuilder(service.getFullName())
                .setSchemaDescriptor((ProtoFileDescriptorSupplier) () -> file)
                .addMethod(watch)
                .build();
        ServerServiceDefinition definition = ServerServiceDefinition.builder(grpcService)
                .addMethod(watch, ServerCalls.asyncServerStreamingCall((request, out) -> {
                    // One tick per subscribe, then completion: every poll ends a stream.
                    subscribes.add(request);
                    out.onNext(tick(next.getAndIncrement()));
                    out.onCompleted();
                }))
                .build();
        serverName = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(serverName)
                .addService(definition)
                .build()
                .start();
    }

    @AfterAll
    static void stop() {
        server.shutdownNow();
    }

    @BeforeEach
    void resetFeed() {
        next.set(0);
        subscribes.clear();
    }

    @AfterEach
    void stopTask() {
        if (task != null) {
            task.stop();
            task = null;
        }
    }

    /**
     * A stream that delivers a whole burst and its completion at once, before the task's
     * first take returns. That is the state an over-request leaves behind: more messages
     * buffered than one batch holds, behind a completed stream. With one record per poll,
     * the task must emit every buffered tick before it resubscribes, and the token it
     * resubscribes with is the last tick of the burst.
     */
    @Test
    void ticksBufferedBehindACompletedStreamAreEmittedBeforeTheResubscribe() throws Exception {
        Map<String, String> props = config();
        props.put(GrpcSourceConfig.POLL_MAX_RECORDS, "1");
        GrpcSourceTask source = startTask(props, config -> new BurstChannel(3));

        List<SourceRecord> emitted = new ArrayList<>();
        for (int poll = 0; poll < 9; poll++) {
            emitted.addAll(source.poll());
        }

        assertThat(seqsOf(emitted)).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);
        assertThat(tokensOf(emitted))
                .containsExactly("0", "1", "2", "3", "4", "5", "6", "7", "8");
        assertThat(subscribes).extracting(GrpcSourceTaskStreamEndTest::resumeTokenOf)
                .containsExactly("", "2", "5");
    }

    /**
     * Thousands of one-tick streams against a live in-process server: every poll subscribes,
     * receives one tick and the completion, and must emit that tick. A poll that ends a
     * stream while its tick is still in flight leaves a gap in the sequence.
     */
    @Test
    void everyTickOfThousandsOfOneTickStreamsIsEmitted() throws Exception {
        int polls = 3000;
        GrpcSourceTask source = startTask(config(),
                config -> InProcessChannelBuilder.forName(serverName).build());

        for (int poll = 0; poll < polls; poll++) {
            List<SourceRecord> records = source.poll();
            assertThat(seqsOf(records)).as("poll %d", poll).containsExactly((long) poll);
            assertThat(tokensOf(records)).as("poll %d", poll)
                    .containsExactly(Long.toString(poll));
        }

        assertThat(subscribes).hasSize(polls);
        for (int poll = 1; poll < polls; poll++) {
            assertThat(resumeTokenOf(subscribes.get(poll))).as("subscribe %d", poll)
                    .isEqualTo(Long.toString(poll - 1));
        }
    }

    private static Map<String, String> config() throws Exception {
        CompiledProtos compiled = new ProtoSourceCompiler().compile(ProtoSourceSet.builder()
                .add("end/test/end.proto", PROTO, "test").build());
        Map<String, String> props = new HashMap<>();
        props.put(GrpcSourceConfig.TARGET, "in-process");
        props.put(GrpcSourceConfig.METHOD, "end.test.Feed/Watch");
        props.put(GrpcSourceConfig.DESCRIPTOR_SET,
                Base64.getEncoder().encodeToString(compiled.descriptorSet().toByteArray()));
        props.put(GrpcSourceConfig.TOPIC, "ticks");
        props.put(GrpcSourceConfig.RESUME_TOKEN_CEL, "input.seq");
        props.put(GrpcSourceConfig.RESUME_TOKEN_FIELD, "resume_token");
        // Every stream here completes, which ends a take at once; the window only bounds a
        // runner too slow to deliver the tick, so it is long.
        props.put(GrpcSourceConfig.POLL_TIMEOUT_MS, "30000");
        props.put(GrpcSourceConfig.RECONNECT_BACKOFF_MS, "0");
        return props;
    }

    private GrpcSourceTask startTask(Map<String, String> props,
                                     Function<GrpcSourceConfig, ManagedChannel> channels) {
        GrpcSourceTask started = new GrpcSourceTask();
        started.channelFactory = channels;
        started.initialize(context());
        started.start(props);
        task = started;
        return started;
    }

    private static DynamicMessage tick(long seq) {
        DynamicMessage.Builder builder = DynamicMessage.newBuilder(
                file.findMessageTypeByName("Tick"));
        builder.setField(builder.getDescriptorForType().findFieldByName("seq"), seq);
        return builder.build();
    }

    private static List<Long> seqsOf(List<SourceRecord> records) throws Exception {
        List<Long> seqs = new ArrayList<>();
        for (SourceRecord record : records) {
            DynamicMessage tick = DynamicMessage.parseFrom(
                    file.findMessageTypeByName("Tick"), (byte[]) record.value());
            seqs.add((Long) tick.getField(tick.getDescriptorForType().findFieldByName("seq")));
        }
        return seqs;
    }

    private static List<Object> tokensOf(List<SourceRecord> records) {
        return records.stream()
                .<Object>map(record -> record.sourceOffset().get(GrpcSourceTask.OFFSET_TOKEN))
                .toList();
    }

    private static String resumeTokenOf(DynamicMessage subscribe) {
        return (String) subscribe.getField(
                subscribe.getDescriptorForType().findFieldByName("resume_token"));
    }

    private static SourceTaskContext context() {
        OffsetStorageReader reader = new OffsetStorageReader() {
            @Override
            public <T> Map<String, Object> offset(Map<String, T> partition) {
                return null;
            }

            @Override
            public <T> Map<Map<String, T>, Map<String, Object>> offsets(
                    Collection<Map<String, T>> partitions) {
                return Map.of();
            }
        };
        return new SourceTaskContext() {
            @Override
            public Map<String, String> configs() {
                return Map.of();
            }

            @Override
            public OffsetStorageReader offsetStorageReader() {
                return reader;
            }

            @Override
            public PluginMetrics pluginMetrics() {
                return null;
            }
        };
    }

    /** A channel whose calls each deliver one burst of the live feed. */
    private static final class BurstChannel extends ManagedChannel {
        private final int burst;
        private boolean shutdown;

        BurstChannel(int burst) {
            this.burst = burst;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <Q, S> ClientCall<Q, S> newCall(MethodDescriptor<Q, S> method, CallOptions options) {
            return (ClientCall<Q, S>) new BurstCall(burst);
        }

        @Override public String authority() { return "burst"; }
        @Override public ManagedChannel shutdown() { shutdown = true; return this; }
        @Override public boolean isShutdown() { return shutdown; }
        @Override public boolean isTerminated() { return shutdown; }
        @Override public ManagedChannel shutdownNow() { return shutdown(); }
        @Override public boolean awaitTermination(long timeout, TimeUnit unit) { return true; }
    }

    /**
     * On the first demand, delivers the whole burst and the completion on the caller's
     * thread, so they are all buffered before the take that asked for them returns.
     */
    private static final class BurstCall extends ClientCall<DynamicMessage, DynamicMessage> {
        private final int burst;
        private Listener<DynamicMessage> listener;
        private boolean closed;

        BurstCall(int burst) {
            this.burst = burst;
        }

        @Override
        public void start(Listener<DynamicMessage> listener, Metadata headers) {
            this.listener = listener;
        }

        @Override
        public void sendMessage(DynamicMessage request) {
            subscribes.add(request);
        }

        @Override
        public void request(int count) {
            if (closed) {
                return;
            }
            closed = true;
            for (int i = 0; i < burst; i++) {
                listener.onMessage(tick(next.getAndIncrement()));
            }
            listener.onClose(Status.OK, new Metadata());
        }

        @Override
        public void halfClose() {
        }

        @Override
        public void cancel(String message, Throwable cause) {
            if (!closed) {
                closed = true;
                listener.onClose(Status.CANCELLED.withDescription(message), new Metadata());
            }
        }
    }
}
