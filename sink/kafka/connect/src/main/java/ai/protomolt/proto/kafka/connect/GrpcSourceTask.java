package ai.protomolt.proto.kafka.connect;

import ai.protomolt.proto.cel.CelEnvironmentFactory;
import ai.protomolt.proto.cel.CelEvaluationException;
import ai.protomolt.proto.cel.CelEvaluator;
import ai.protomolt.proto.grpc.invoke.DynamicGrpcCalls;
import ai.protomolt.proto.grpc.invoke.DynamicGrpcStream;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.NullValue;
import com.google.protobuf.util.JsonFormat;
import dev.cel.common.values.CelByteString;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Kafka Connect source task that consumes one server-streaming gRPC method in flow-controlled
 * batches and publishes each streamed message as a {@link SourceRecord}.
 *
 * <p>Offset-commit vs. poll lifecycle invariant:
 * <ul>
 *   <li>Within a running task instance, {@link #poll()} tracks the latest emitted resume token
 *       in memory ({@code lastToken}) and advances it only after an entire polled batch is
 *       converted into records without failure. Transient stream errors
 *       ({@code UNAVAILABLE}, {@code DEADLINE_EXCEEDED}, {@code RESOURCE_EXHAUSTED},
 *       {@code ABORTED}) and graceful stream completions resubscribe from {@code lastToken}
 *       after {@code reconnect.backoff.ms}. Delivery is at-least-once: after a mid-stream
 *       failure the task resubscribes from the latest emitted token, which may replay
 *       messages Kafka already has.</li>
 *   <li>Across task restarts, Kafka Connect persists only offsets that the worker has
 *       committed. Records returned by {@link #poll()} whose offsets were not committed before
 *       {@link #stop()} are not present in {@link OffsetStorageReader}, so {@link #start(Map)}
 *       resets {@code lastToken} exclusively from the committed offset (or {@code null} when no
 *       offset has been committed yet) and replays from that boundary.</li>
 * </ul>
 *
 * <p>All configuration, expression, and committed-offset errors fail fast with explicit
 * {@link ConnectException} or {@link DataException} instances rather than falling back to
 * defaults or dropping keys/offsets.</p>
 */
public final class GrpcSourceTask extends SourceTask {

    private static final Logger LOG = LoggerFactory.getLogger(GrpcSourceTask.class);

    /** Key of the resume token inside the Connect source offset map. */
    static final String OFFSET_TOKEN = "resume.token";

    private static final EnumSet<Status.Code> RECONNECT = EnumSet.of(
            Status.Code.UNAVAILABLE,
            Status.Code.DEADLINE_EXCEEDED,
            Status.Code.RESOURCE_EXHAUSTED,
            Status.Code.ABORTED);

    /** Test hook: replaces the channel construction. */
    Function<GrpcSourceConfig, ManagedChannel> channelFactory =
            config -> GrpcConnectorSupport.channel(config.target(), config.plaintext());

    private GrpcSourceConfig config;
    private Prepared prepared;
    private Map<String, String> sourcePartition;
    private Metadata headers;
    private volatile ManagedChannel channel;
    // poll() opens and drops the stream on the task thread while stop() reads it from the
    // worker's lifecycle thread, so volatile publication ensures stop() sees active streams.
    private volatile DynamicGrpcStream stream;
    private String lastToken;
    private long reopenNotBeforeNanos;
    private volatile boolean stopped;
    // Released by stop() so a poll waiting out the reconnect backoff returns at once.
    private volatile CountDownLatch stopSignal = new CountDownLatch(0);

    /**
     * Pre-validated descriptors, request template, token field path, and compiled CEL evaluator
     * built from {@link GrpcSourceConfig} before any task polls.
     */
    record Prepared(MethodDescriptor method,
                    DynamicMessage requestTemplate,
                    List<FieldDescriptor> tokenPath,
                    CelEvaluator evaluator) {
    }

    private record BuiltRecord(SourceRecord record, String token) {
    }

    /**
     * Resolves and validates the configured target, topic, descriptor set, server-streaming
     * method, subscribe request template, resume-token field path, and CEL expressions so
     * invalid settings fail at connector/task start rather than during {@link #poll()}.
     *
     * @param config parsed source connector configuration
     * @return pre-validated runtime state for subscribing and transforming streamed messages
     * @throws ConnectException if any required value is blank, the method is not
     *         server-streaming, the request JSON does not parse, the token path is invalid, or
     *         either CEL expression is blank or fails compilation
     */
    static Prepared prepare(GrpcSourceConfig config) {
        Objects.requireNonNull(config, "config");
        requireNonBlank(GrpcSourceConfig.TARGET, config.target());
        requireNonBlank(GrpcSourceConfig.TOPIC, config.topic());
        requireNonBlank(GrpcSourceConfig.DESCRIPTOR_SET, config.descriptorSetBase64());
        requireNonBlank(GrpcSourceConfig.REQUEST_JSON, config.requestJson());

        MethodDescriptor method = GrpcConnectorSupport.resolveMethod(
                config.descriptorSetBase64(), config.method());
        if (!method.isServerStreaming() || method.isClientStreaming()) {
            throw new ConnectException("Method " + method.getFullName()
                    + " is not server-streaming; the source subscribes to one server stream");
        }
        DynamicMessage requestTemplate;
        try {
            DynamicMessage.Builder builder = DynamicMessage.newBuilder(method.getInputType());
            JsonFormat.parser().merge(config.requestJson(), builder);
            requestTemplate = builder.build();
        } catch (Exception e) {
            throw new ConnectException("'" + GrpcSourceConfig.REQUEST_JSON
                    + "' does not parse as " + method.getInputType().getFullName()
                    + ": " + e.getMessage(), e);
        }
        List<FieldDescriptor> tokenPath = config.resumeTokenField() == null
                ? null
                : resolveTokenPath(method.getInputType(), config.resumeTokenField());
        CelEvaluator evaluator = null;
        if (config.resumeTokenCel() != null || config.keyCel() != null) {
            evaluator = new CelEvaluator(CelEnvironmentFactory.builder()
                    .addMessageVar("input", method.getOutputType())
                    .build());
            precompile(evaluator, GrpcSourceConfig.RESUME_TOKEN_CEL, config.resumeTokenCel());
            precompile(evaluator, GrpcSourceConfig.KEY_CEL, config.keyCel());
        }
        return new Prepared(method, requestTemplate, tokenPath, evaluator);
    }

    /**
     * Validates configuration, initializes the partition and call metadata, and opens the gRPC
     * channel. With a configured token expression, restores the committed token from Connect.
     *
     * @param props raw task configuration properties from Kafka Connect
     * @throws ConnectException if configuration is invalid, the committed offset map is
     *         malformed or carries a blank/non-string token, or channel creation returns null
     */
    @Override
    public void start(Map<String, String> props) {
        if (props == null) {
            throw new ConnectException("Task configuration properties must not be null");
        }
        config = new GrpcSourceConfig(props);
        prepared = prepare(config);
        sourcePartition = Map.of("target", config.target(), "method", config.method());
        headers = new Metadata();
        if (config.apiToken() != null) {
            headers.put(Metadata.Key.of("api_token", Metadata.ASCII_STRING_MARSHALLER),
                    config.apiToken());
        }
        lastToken = null;
        reopenNotBeforeNanos = 0L;
        if (config.resumeTokenCel() != null && context != null) {
            lastToken = readCommittedToken(context.offsetStorageReader(), sourcePartition);
        }
        shutdownChannel();
        stream = null;
        stopSignal = new CountDownLatch(1);
        stopped = false;
        channel = channelFactory.apply(config);
        if (channel == null) {
            throw new ConnectException("channelFactory returned null channel for target '"
                    + config.target() + "'");
        }
        LOG.info("gRPC source started: {} {} -> topic {}", config.target(), config.method(),
                config.topic());
    }

    /**
     * Reads and validates the committed resume token for {@code partition}. A {@code null} or
     * empty offset map means no offset has been committed yet (start from the configured
     * request template); any non-empty map must contain a non-blank string under
     * {@link #OFFSET_TOKEN}.
     *
     * @param reader Connect offset storage reader from {@link SourceTask#context}
     * @param partition source partition map identifying this gRPC stream
     * @return the committed resume token, or {@code null} if no offset has been committed
     * @throws ConnectException if {@code reader} is null or a non-empty offset map lacks
     *         {@link #OFFSET_TOKEN} or holds a null, non-string, or blank token
     */
    static String readCommittedToken(OffsetStorageReader reader, Map<String, String> partition) {
        if (reader == null) {
            throw new ConnectException("SourceTaskContext.offsetStorageReader() must not be null");
        }
        Map<String, Object> offset = reader.offset(partition);
        if (offset == null || offset.isEmpty()) {
            return null;
        }
        if (!offset.containsKey(OFFSET_TOKEN)) {
            throw new ConnectException("Committed offset map for partition " + partition
                    + " is missing required key '" + OFFSET_TOKEN + "'");
        }
        Object rawToken = offset.get(OFFSET_TOKEN);
        if (rawToken == null) {
            throw new ConnectException("Committed offset '" + OFFSET_TOKEN
                    + "' must be a non-blank string; got null");
        }
        if (!(rawToken instanceof String token)) {
            throw new ConnectException("Committed offset '" + OFFSET_TOKEN
                    + "' must be a string; got " + rawToken.getClass().getName());
        }
        if (token.isBlank()) {
            throw new ConnectException("Committed offset '" + OFFSET_TOKEN
                    + "' must not be blank");
        }
        return token;
    }

    /**
     * Opens or drains the active server stream up to {@code poll.max.records} within
     * {@code poll.timeout.ms}. Transient stream failures and graceful completions close the
     * stream and schedule reconnect from {@code lastToken}; permanent gRPC failures fail the
     * task with {@link ConnectException}; record conversion/CEL failures drop the stream without
     * advancing {@code lastToken} and propagate {@link DataException}.
     *
     * @return batch of source records, or an empty list while stopped, backing off, or idle
     * @throws InterruptedException if interrupted while awaiting reconnect backoff or polling
     * @throws ConnectException if the task has not been started or the stream fails permanently
     * @throws DataException if CEL evaluation, key/token formatting, or JSON encoding fails
     */
    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        ManagedChannel activeChannel = channel;
        if (stopped) {
            return List.of();
        }
        if (activeChannel == null) {
            throw new ConnectException("GrpcSourceTask has not been started");
        }
        if (stream == null) {
            if (!awaitReconnectWindow() || stopped) {
                return List.of();
            }
            stream = DynamicGrpcCalls.openServerStream(activeChannel, prepared.method(),
                    subscribeRequest(), CallOptions.DEFAULT, cloneHeaders());
            if (stopped) {
                dropStream();
                return List.of();
            }
        }
        List<DynamicMessage> messages;
        try {
            messages = stream.take(config.pollMaxRecords(),
                    Duration.ofMillis(config.pollTimeoutMs()));
        } catch (StatusRuntimeException e) {
            dropStream();
            if (stopped) {
                return List.of();
            }
            if (RECONNECT.contains(e.getStatus().getCode())) {
                LOG.warn("stream failed with {} ({}); resubscribing",
                        e.getStatus().getCode(), e.getStatus().getDescription());
                return List.of();
            }
            throw new ConnectException("gRPC " + e.getStatus().getCode() + " from "
                    + config.target() + ": " + e.getStatus().getDescription(), e);
        }
        if (stopped) {
            dropStream();
            return List.of();
        }
        List<SourceRecord> records = new ArrayList<>(messages.size());
        String batchToken = lastToken;
        try {
            for (DynamicMessage message : messages) {
                BuiltRecord built = buildRecord(message, batchToken);
                records.add(built.record());
                batchToken = built.token();
            }
        } catch (RuntimeException e) {
            // Messages were already drained from stream.buffer; drop the stream so any
            // subsequent poll resubscribes from the last committed/returned batch token.
            dropStream();
            throw e;
        }
        // Resubscribe only once the stream has ended and been drained. A take that filled its
        // batch can leave messages buffered behind a completed stream; dropping the stream
        // then would discard records that already arrived. A failed stream stays until the
        // next take throws its status into the reconnect handling above.
        if (stream.isClosed() && stream.terminalStatus().isOk()) {
            LOG.debug("stream completed; resubscribing");
            dropStream();
        }
        lastToken = batchToken;
        return List.copyOf(records);
    }

    /**
     * Converts a single streamed protobuf message into a {@link SourceRecord} and computes the
     * next candidate resume token without mutating {@code lastToken}.
     */
    private BuiltRecord buildRecord(DynamicMessage message, String currentToken) {
        String nextToken = currentToken;
        if (config.resumeTokenCel() != null) {
            if (prepared.evaluator() == null) {
                throw new ConnectException("Cannot evaluate '" + GrpcSourceConfig.RESUME_TOKEN_CEL
                        + "' without an initialized CEL evaluator");
            }
            nextToken = evaluateNonBlank(
                    GrpcSourceConfig.RESUME_TOKEN_CEL, config.resumeTokenCel(), message);
        }
        Map<String, ?> offset = nextToken == null ? null : Map.of(OFFSET_TOKEN, nextToken);
        String key = null;
        if (config.keyCel() != null) {
            if (prepared.evaluator() == null) {
                throw new ConnectException("Cannot evaluate '" + GrpcSourceConfig.KEY_CEL
                        + "' without an initialized CEL evaluator");
            }
            key = evaluateNonBlank(GrpcSourceConfig.KEY_CEL, config.keyCel(), message);
        }
        Object value;
        Schema valueSchema;
        if (config.valueFormat() == GrpcSourceConfig.ValueFormat.PROTOBUF) {
            value = message.toByteArray();
            valueSchema = Schema.BYTES_SCHEMA;
        } else {
            try {
                value = JsonFormat.printer().print(message);
            } catch (Exception e) {
                throw new DataException("Streamed message does not print as proto3 JSON: "
                        + e.getMessage(), e);
            }
            valueSchema = Schema.STRING_SCHEMA;
        }
        SourceRecord record = new SourceRecord(sourcePartition, offset, config.topic(), null,
                key == null ? null : Schema.OPTIONAL_STRING_SCHEMA, key, valueSchema, value);
        return new BuiltRecord(record, nextToken);
    }

    /**
     * Evaluates {@code expression} for {@code configKey} and requires a non-null, non-blank
     * scalar string representation. Failures are never swallowed or substituted with defaults.
     */
    private String evaluateNonBlank(String configKey, String expression, DynamicMessage message) {
        Object evaluated;
        try {
            evaluated = prepared.evaluator().evaluateValue(expression, Map.of("input", message));
        } catch (CelEvaluationException e) {
            throw new DataException("'" + configKey + "' (" + expression
                    + ") failed over a streamed message: " + e.getMessage(), e);
        }
        String formatted = formatScalar(configKey, expression, evaluated);
        if (formatted.isBlank()) {
            throw new DataException("'" + configKey + "' (" + expression
                    + ") evaluated to a blank value");
        }
        return formatted;
    }

    private static String formatScalar(String configKey, String expression, Object value) {
        return switch (value) {
            case null -> throw new DataException("'" + configKey + "' (" + expression
                    + ") evaluated to null; expected a non-blank scalar value");
            case NullValue ignored -> throw new DataException("'" + configKey + "' (" + expression
                    + ") evaluated to null; expected a non-blank scalar value");
            case dev.cel.common.values.NullValue ignored -> throw new DataException("'"
                    + configKey + "' (" + expression
                    + ") evaluated to null; expected a non-blank scalar value");
            case String text -> text;
            case ByteString bytes -> Base64.getEncoder().encodeToString(bytes.toByteArray());
            case CelByteString bytes -> Base64.getEncoder().encodeToString(bytes.toByteArray());
            case byte[] bytes -> Base64.getEncoder().encodeToString(bytes);
            case Number number -> String.valueOf(number);
            case Boolean bool -> String.valueOf(bool);
            default -> throw new DataException("'" + configKey + "' (" + expression
                    + ") returned unsupported value type " + value.getClass().getName()
                    + "; expected a string, bytes, number, or boolean");
        };
    }

    private DynamicMessage subscribeRequest() {
        if (prepared.tokenPath() == null || lastToken == null) {
            return prepared.requestTemplate();
        }
        return inject(prepared.requestTemplate(), prepared.tokenPath(), 0, lastToken);
    }

    private static DynamicMessage inject(DynamicMessage message, List<FieldDescriptor> path,
                                         int index, String token) {
        DynamicMessage.Builder builder = message.toBuilder();
        FieldDescriptor field = path.get(index);
        if (index == path.size() - 1) {
            builder.setField(field, token);
        } else {
            builder.setField(field,
                    inject((DynamicMessage) message.getField(field), path, index + 1, token));
        }
        return builder.build();
    }

    /**
     * Resolves a dotted request field path against {@code root}, verifying every segment is
     * present and singular, intermediate segments are messages, and the leaf field is a string.
     *
     * @param root descriptor of the gRPC subscribe request message
     * @param dotted dotted field path configured via {@link GrpcSourceConfig#RESUME_TOKEN_FIELD}
     * @return immutable list of field descriptors from {@code root} to the leaf string field
     * @throws ConnectException if {@code dotted} is blank, malformed, or resolves to missing,
     *         repeated, or wrongly typed fields
     */
    static List<FieldDescriptor> resolveTokenPath(Descriptor root, String dotted) {
        if (dotted.isBlank()) {
            throw new ConnectException("'" + GrpcSourceConfig.RESUME_TOKEN_FIELD
                    + "' must not be blank");
        }
        if (dotted.startsWith(".") || dotted.endsWith(".") || dotted.contains("..")) {
            throw new ConnectException("'" + GrpcSourceConfig.RESUME_TOKEN_FIELD
                    + "' must be a valid dotted field path; got '" + dotted + "'");
        }
        List<FieldDescriptor> path = new ArrayList<>();
        Descriptor current = root;
        String[] segments = GrpcConnectorSupport.splitOnDot(dotted);
        for (int i = 0; i < segments.length; i++) {
            FieldDescriptor field = current.findFieldByName(segments[i]);
            if (field == null || field.isRepeated()) {
                throw new ConnectException("'" + GrpcSourceConfig.RESUME_TOKEN_FIELD
                        + "': no singular field '" + segments[i] + "' on "
                        + current.getFullName());
            }
            path.add(field);
            if (i == segments.length - 1) {
                if (field.getType() != FieldDescriptor.Type.STRING) {
                    throw new ConnectException("'" + GrpcSourceConfig.RESUME_TOKEN_FIELD
                            + "': field '" + dotted + "' must be a string; it is "
                            + field.getType().name().toLowerCase(java.util.Locale.ROOT));
                }
            } else {
                if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                    throw new ConnectException("'" + GrpcSourceConfig.RESUME_TOKEN_FIELD
                            + "': field '" + segments[i] + "' on " + current.getFullName()
                            + " is not a message; cannot descend into '" + dotted + "'");
                }
                current = field.getMessageType();
            }
        }
        return List.copyOf(path);
    }

    private static void requireNonBlank(String key, String value) {
        if (value == null || value.isBlank()) {
            throw new ConnectException("'" + key + "' must not be blank");
        }
    }

    /**
     * Precompiles a configured CEL expression so syntax or type errors fail at connector/task
     * start rather than mid-stream.
     */
    private static void precompile(CelEvaluator evaluator, String key, String expression) {
        if (expression == null) {
            return;
        }
        if (expression.isBlank()) {
            throw new ConnectException("'" + key + "' must not be blank");
        }
        try {
            evaluator.precompile(expression);
        } catch (CelEvaluationException e) {
            throw new ConnectException("'" + key + "' does not compile: " + e.getMessage(), e);
        }
    }

    /**
     * Waits out the remainder of the reconnect backoff, bounded by {@code poll.timeout.ms}.
     * {@link #stop()} ends the wait at once. Returns whether the backoff window has fully
     * elapsed; a stopped task reports that it has not.
     */
    private boolean awaitReconnectWindow() throws InterruptedException {
        long remainingNanos = reopenNotBeforeNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            return true;
        }
        long sleepMs = Math.min(TimeUnit.NANOSECONDS.toMillis(remainingNanos) + 1,
                config.pollTimeoutMs());
        if (stopSignal.await(sleepMs, TimeUnit.MILLISECONDS) || stopped) {
            return false;
        }
        return System.nanoTime() >= reopenNotBeforeNanos;
    }

    private void dropStream() {
        if (stream != null) {
            stream.close();
            stream = null;
        }
        reopenNotBeforeNanos = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(config.reconnectBackoffMs());
    }

    /**
     * Marks the task stopped, cancels any in-flight stream, and shuts down the gRPC channel.
     */
    @Override
    public void stop() {
        stopped = true;
        stopSignal.countDown();
        DynamicGrpcStream active = stream;
        if (active != null) {
            active.cancel();
        }
        shutdownChannel();
    }

    private void shutdownChannel() {
        if (channel != null) {
            channel.shutdown();
            try {
                if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                channel.shutdownNow();
            }
            channel = null;
        }
    }

    @Override
    public String version() {
        return GrpcConnectorSupport.pluginVersion();
    }

    private Metadata cloneHeaders() {
        Metadata copy = new Metadata();
        copy.merge(headers);
        return copy;
    }
}
