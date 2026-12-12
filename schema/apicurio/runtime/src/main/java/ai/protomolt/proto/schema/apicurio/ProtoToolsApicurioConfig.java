package ai.protomolt.proto.schema.apicurio;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.util.Optional;

/**
 * Runtime configuration for the proto-tools Apicurio descriptor extension.
 *
 * <pre>
 * protomolt.apicurio.enabled=true
 * protomolt.apicurio.registry-url=http://localhost:8080/apis/registry/v3
 * protomolt.apicurio.group-id=default
 * protomolt.apicurio.auto-load-on-startup=false
 * protomolt.apicurio.allowed-cidrs=127.0.0.0/8,::1/128
 * </pre>
 *
 * <p>{@code protomolt.apicurio.allowed-cidrs} is read directly by
 * {@link ApicurioDescriptorLoaderProducer}, not through this mapping: comma-separated CIDR ranges
 * admitted for special-use registry addresses. When unset, the producer falls back to
 * {@code PROTOMOLT_GRPC_ALLOWED_CIDRS}, with no special-use allowance by default.</p>
 */
@ConfigMapping(prefix = "protomolt.apicurio")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface ProtoToolsApicurioConfig {

    /** Whether to enable the Apicurio descriptor loader. */
    @WithDefault("true")
    boolean enabled();

    /**
     * Apicurio Registry URL. When unset, falls back to
     * {@code apicurio.registry.url} / Kafka connector properties.
     */
    Optional<String> registryUrl();

    /** Group ID used when searching for PROTOBUF artifacts. */
    @WithDefault("default")
    String groupId();

    /**
     * When true, bulk-load all PROTOBUF artifacts from the group at startup.
     * When false, resolve on demand.
     */
    @WithDefault("false")
    boolean autoLoadOnStartup();
}
