package ai.protomolt.proto.serve;

import ai.protomolt.proto.delegation.receipt.WorkRecordLogSink;
import ai.protomolt.proto.receipt.WorkRecordLog;
import ai.protomolt.proto.registry.ConfigDocumentStore;
import ai.protomolt.proto.registry.ConfigSupport;
import ai.protomolt.proto.registry.InvalidConfigException;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;

/**
 * Stores the append-only {@link WorkRecordLog} transparency document under subject
 * {@code work-records} on a mounted {@link ConfigDocumentStore}.
 */
final class RegistryWorkRecordLogSink implements WorkRecordLogSink {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ProtoValidator VALIDATOR = ProtoValidator.create();
    private static final String MESSAGE_TYPE = WorkRecordLog.getDescriptor().getFullName();

    private final ConfigDocumentStore store;

    RegistryWorkRecordLogSink(ConfigDocumentStore store) {
        this.store = Objects.requireNonNull(store, "store");
    }

    @Override
    public Optional<WorkRecordLog> load() {
        Optional<String> raw = store.config(WORK_RECORDS_SUBJECT);
        if (raw.isEmpty()) {
            return Optional.empty();
        }
        JsonNode envelope;
        try {
            envelope = JSON.readTree(raw.get());
        } catch (IOException e) {
            throw new IllegalStateException(
                    "stored work-records transparency log is not valid JSON", e);
        }
        if (envelope == null || !envelope.isObject()) {
            throw new IllegalStateException(
                    "stored work-records transparency log must be a JSON object");
        }
        String declaredType = envelope.path(ConfigSupport.MESSAGE_TYPE).asText("");
        if (!MESSAGE_TYPE.equals(declaredType)) {
            throw new IllegalStateException(
                    "stored work-records config has unexpected messageType '" + declaredType + "'");
        }
        JsonNode config = envelope.path(ConfigSupport.CONFIG);
        if (!config.isObject()) {
            throw new IllegalStateException(
                    "stored work-records envelope is missing config object");
        }
        WorkRecordLog.Builder builder = WorkRecordLog.newBuilder();
        try {
            JsonFormat.parser().merge(config.toString(), builder);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException(
                    "stored work-records config does not parse as WorkRecordLog", e);
        }
        WorkRecordLog log = builder.build();
        requireValid(log);
        return Optional.of(log);
    }

    @Override
    public void save(WorkRecordLog log) {
        Objects.requireNonNull(log, "log");
        requireValid(log);
        ObjectNode envelope = JSON.createObjectNode();
        envelope.put(ConfigSupport.MESSAGE_TYPE, MESSAGE_TYPE);
        try {
            String printed = JsonFormat.printer()
                    .omittingInsignificantWhitespace()
                    .print(log);
            envelope.set(ConfigSupport.CONFIG, JSON.readTree(printed.isBlank() ? "{}" : printed));
        } catch (IOException e) {
            throw new IllegalStateException("failed to serialize WorkRecordLog config", e);
        }
        String json = envelope.toString();
        if (ConfigSupport.resolveType(store, MESSAGE_TYPE).isPresent()) {
            try {
                ConfigSupport.gate(store, json);
            } catch (InvalidConfigException e) {
                throw new IllegalArgumentException(
                        "work-records config failed registry gate: " + e.getMessage(), e);
            }
        }
        store.putConfig(WORK_RECORDS_SUBJECT, json);
    }

    private static void requireValid(WorkRecordLog log) {
        ValidationResult result = VALIDATOR.validate(log);
        if (!result.valid()) {
            throw new IllegalArgumentException(
                    "work-records transparency log violates declared rules: "
                            + result.violations());
        }
    }
}
