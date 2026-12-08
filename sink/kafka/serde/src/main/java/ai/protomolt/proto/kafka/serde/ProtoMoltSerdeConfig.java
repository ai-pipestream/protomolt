package ai.protomolt.proto.kafka.serde;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

/**
 * What the serdes need to know. Producers package a descriptor set: this serde reads the
 * schema from something the deployment already has rather than from a registry, so a
 * registry outage cannot stop a producer that has not changed its schema. A consumer may
 * instead name only a registry and resolve every type from it.
 */
public final class ProtoMoltSerdeConfig extends AbstractConfig {

    /**
     * A serialized FileDescriptorSet on the classpath: what a build that compiled protos emits.
     * A deserializer with {@link #SCHEMA_REGISTRY_URL} configured may leave it unset and resolve
     * every type from the registry.
     */
    public static final String DESCRIPTOR_SET_RESOURCE = "protomolt.descriptor.set.resource";
    /**
     * A serialized FileDescriptorSet inline, for deployments that configure rather than package.
     * Optional for a deserializer with {@link #SCHEMA_REGISTRY_URL} configured, as for
     * {@link #DESCRIPTOR_SET_RESOURCE}.
     */
    public static final String DESCRIPTOR_SET_BASE64 = "protomolt.descriptor.set.base64";
    /** The fully qualified message type this serde reads or writes; unset accepts any packaged type. */
    public static final String MESSAGE_TYPE = "protomolt.message.type";
    /** How subjects are named: {@code topic} (default), {@code record}, or {@code topic-record}. */
    public static final String SUBJECT_NAME_STRATEGY = "subject.name.strategy";
    /** Whether the deserializer returns generated Java classes when they are on the classpath. */
    public static final String GENERATED_CLASSES = "protomolt.generated.classes";
    /** The schema id to stamp into the frame. */
    public static final String USE_SCHEMA_ID = "use.schema.id";
    /** A Confluent-compatible registry, if there is one. Without it the descriptor set stands alone. */
    public static final String SCHEMA_REGISTRY_URL = "schema.registry.url";
    /** Comma-separated special-use CIDRs admitted for outbound registry HTTP connections. */
    public static final String OUTBOUND_ALLOWED_CIDRS = "protomolt.outbound.allowed.cidrs";
    /** Overrides the default {@code <topic>-value} / {@code <topic>-key} subject. */
    public static final String SUBJECT = "protomolt.subject";
    /** How long a failed registry lookup stands before the registry is asked again. */
    public static final String REGISTRY_RETRY_BACKOFF_MS = "protomolt.registry.retry.backoff.ms";
    /** Refuse writes whose packaged schema the registry's latest cannot read. */
    public static final String LATEST_COMPATIBILITY_STRICT = "latest.compatibility.strict";
    /** Validate before writing, so invalid data never reaches the topic. */
    public static final String VALIDATE_ON_WRITE = "protomolt.validate.on.write";
    /** Validate after reading, which catches producers that never went through this serde. */
    public static final String VALIDATE_ON_READ = "protomolt.validate.on.read";
    /** Score quality dimensions the schema declares, before writing. */
    public static final String QUALITY_ON_WRITE = "protomolt.quality.on.write";
    /** Score quality dimensions after reading. */
    public static final String QUALITY_ON_READ = "protomolt.quality.on.read";
    /** Reject writes whose composite quality score falls below this. Unset means measure only. */
    public static final String QUALITY_MIN = "protomolt.quality.min";
    /** Mapping rules applied to every message before validating and writing. */
    public static final String MAP_ON_WRITE = "protomolt.map.on.write";
    /** Mapping rules applied to every message right after parsing. */
    public static final String MAP_ON_READ = "protomolt.map.on.read";

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(DESCRIPTOR_SET_RESOURCE, ConfigDef.Type.STRING, null,
                    ConfigDef.Importance.HIGH,
                    "Classpath resource holding a serialized FileDescriptorSet. Exactly one of "
                            + "this or " + DESCRIPTOR_SET_BASE64 + " is required — except on a "
                            + "deserializer with " + SCHEMA_REGISTRY_URL + " set, which resolves "
                            + "every schema from the registry instead.")
            .define(DESCRIPTOR_SET_BASE64, ConfigDef.Type.PASSWORD, null,
                    ConfigDef.Importance.MEDIUM,
                    "A serialized FileDescriptorSet, base64 encoded.")
            .define(MESSAGE_TYPE, ConfigDef.Type.STRING, null,
                    ConfigDef.Importance.HIGH,
                    "Fully qualified message type, e.g. acme.orders.v1.Order. When set, the "
                            + "serde is pinned: it writes and reads exactly this type. When "
                            + "unset, the serializer accepts any type in the descriptor set "
                            + "(several event types can share a topic), and the deserializer "
                            + "resolves each frame's type through the registry — which is then "
                            + "required.")
            .define(SUBJECT_NAME_STRATEGY, ConfigDef.Type.STRING, Subjects.TOPIC,
                    ConfigDef.ValidString.in(Subjects.TOPIC, Subjects.RECORD,
                            Subjects.TOPIC_RECORD),
                    ConfigDef.Importance.MEDIUM,
                    "How the subject is named for registry lookups: 'topic' (<topic>-value, the "
                            + "Confluent default), 'record' (the message's full name), or "
                            + "'topic-record' (<topic>-<full name>). The record strategies give "
                            + "each type its own subject, which is what multi-type topics need.")
            .define(GENERATED_CLASSES, ConfigDef.Type.BOOLEAN, true, ConfigDef.Importance.MEDIUM,
                    "Return instances of the generated Java classes when they are on the "
                            + "classpath, derived from the descriptor set's java options. Types "
                            + "with no generated class come back as DynamicMessage either way.")
            .define(USE_SCHEMA_ID, ConfigDef.Type.INT, 0, ConfigDef.Importance.MEDIUM,
                    "Schema id written into the frame. Readers that resolve the type from "
                            + "configuration ignore it; a Confluent registry would assign it.")
            .define(SCHEMA_REGISTRY_URL, ConfigDef.Type.STRING, null, ConfigDef.Importance.MEDIUM,
                    "Base URL of a Confluent-compatible registry, e.g. http://localhost:8081. "
                            + "When set, the id is looked up by subject on write and the schema "
                            + "is resolved by id on read; when the registry cannot answer, the "
                            + "packaged descriptor set is used instead of failing.")
            .define(OUTBOUND_ALLOWED_CIDRS, ConfigDef.Type.STRING, null, ConfigDef.Importance.LOW,
                    "Comma-separated CIDR ranges admitted for special-use registry addresses "
                            + "(for example 127.0.0.0/8,::1/128). When unset, falls back to "
                            + "PROTOMOLT_GRPC_ALLOWED_CIDRS, with no special-use allowance by "
                            + "default.")
            .define(SUBJECT, ConfigDef.Type.STRING, null, ConfigDef.Importance.LOW,
                    "Subject to look the id up under. Defaults to <topic>-value, or <topic>-key "
                            + "for a key serde.")
            .define(REGISTRY_RETRY_BACKOFF_MS, ConfigDef.Type.LONG, 30_000L,
                    ConfigDef.Range.atLeast(0), ConfigDef.Importance.LOW,
                    "How long a failed registry lookup stands before the registry is asked "
                            + "again. Successful lookups are cached for the life of the serde; "
                            + "this only paces retries during an outage, so a registry that "
                            + "recovers is noticed without costing every record an attempt.")
            .define(LATEST_COMPATIBILITY_STRICT, ConfigDef.Type.BOOLEAN, true,
                    ConfigDef.Importance.MEDIUM,
                    "Registry mode stamps the id of the subject's latest registered version — "
                            + "the schema a consumer following that id will read with. Before "
                            + "stamping it, verify that schema can read what the packaged schema "
                            + "writes (binary wire rules); an incompatible write is refused "
                            + "rather than framed with an id that would misread it. Set false "
                            + "to stamp the id without the check — the same switch, under the "
                            + "same name, as Confluent's.")
            .define(VALIDATE_ON_WRITE, ConfigDef.Type.BOOLEAN, true, ConfigDef.Importance.HIGH,
                    "Validate against the schema's declared rules before serializing. Invalid "
                            + "messages are rejected rather than written.")
            .define(VALIDATE_ON_READ, ConfigDef.Type.BOOLEAN, false, ConfigDef.Importance.MEDIUM,
                    "Validate after deserializing. Off by default: a consumer usually cannot "
                            + "fix what a producer already wrote, so this is for topics whose "
                            + "producers do not all go through this serde.")
            .define(QUALITY_ON_WRITE, ConfigDef.Type.BOOLEAN, true, ConfigDef.Importance.MEDIUM,
                    "Score messages against the quality dimensions their schema declares "
                            + "(ai.protomolt.proto.quality.v1) before writing, reporting the "
                            + "scores to the metrics listeners. Types declaring no dimensions "
                            + "cost nothing.")
            .define(QUALITY_ON_READ, ConfigDef.Type.BOOLEAN, false, ConfigDef.Importance.LOW,
                    "Score after deserializing. Measurement only; reads are never rejected on "
                            + "quality.")
            .define(QUALITY_MIN, ConfigDef.Type.DOUBLE, null, ConfigDef.Importance.MEDIUM,
                    "Reject writes whose composite quality score falls below this threshold "
                            + "(0..1). Unset, quality is measured and reported but never "
                            + "gates.")
            .define(MAP_ON_WRITE, ConfigDef.Type.LIST, java.util.List.of(),
                    ConfigDef.Importance.LOW,
                    "Mapping rules applied in order to every message before it is validated "
                            + "and written: text rules ('target = source', 'target += source', "
                            + "'-field') or CEL rules ('target := <cel>' optionally followed "
                            + "by ' if <cel>', with the message bound as 'input').")
            .define(MAP_ON_READ, ConfigDef.Type.LIST, java.util.List.of(),
                    ConfigDef.Importance.LOW,
                    "The same rule forms, applied right after parsing - how a consumer "
                            + "reshapes records written before a schema moved, without waiting "
                            + "for producers to upgrade.");

    public ProtoMoltSerdeConfig(Map<?, ?> originals) {
        super(CONFIG_DEF, originals);
    }
}
