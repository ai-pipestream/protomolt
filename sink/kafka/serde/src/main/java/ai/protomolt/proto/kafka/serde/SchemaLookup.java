package ai.protomolt.proto.kafka.serde;

import ai.protomolt.proto.descriptors.DescriptorLoader.DescriptorLoadException;
import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.schema.confluent.ConfluentSchemaRegistryLoader;
import com.google.protobuf.Descriptors.FileDescriptor;
import org.apache.kafka.common.config.ConfigException;

import java.net.URI;
import java.util.OptionalInt;

/**
 * The two questions {@link SchemaIds} asks a registry, and nothing else.
 *
 * <p>It exists so the caching and backoff around those questions can be tested without a
 * registry to point at. Those are the parts that decide whether an outage costs one lookup
 * or one per record, and they are invisible from the outside: a serde with broken backoff
 * still produces correct bytes, just slowly enough to take a cluster down with it.
 *
 * <p>Declared here rather than on the loader so the dependency runs the way the modules do:
 * the serde knows about the registry client, not the other way round.
 */
interface SchemaLookup extends AutoCloseable {

    /** The id registered for a subject, or empty when the registry has none. */
    OptionalInt idForSubject(String subject) throws DescriptorLoadException;

    /** The schema an id names. */
    FileDescriptor schemaById(int schemaId) throws DescriptorLoadException;

    @Override
    void close();

    /**
     * The production lookup: a Confluent-compatible registry over HTTP enforcing the shared
     * outbound policy. The loader keeps its own untimed id cache, so a schema resolved once is
     * never fetched again.
     */
    static SchemaLookup over(String registryUrl, OutboundChannelPolicy policy) {
        ConfluentSchemaRegistryLoader loader = new ConfluentSchemaRegistryLoader(
                URI.create(registryUrl.trim()),
                policy == null ? OutboundAllowedCidrs.policyFromEnvironment() : policy);
        return new SchemaLookup() {
            @Override
            public OptionalInt idForSubject(String subject) throws DescriptorLoadException {
                return loader.idForSubject(subject);
            }

            @Override
            public FileDescriptor schemaById(int schemaId) throws DescriptorLoadException {
                return loader.schemaById(schemaId);
            }

            @Override
            public void close() {
                loader.close();
            }
        };
    }

    /**
     * The policy for the configured registry. When a registry is configured its URL is checked
     * against the policy here (scheme, host, port, TLS and a literal address), so a URL the
     * policy can never admit is a {@link ConfigException} at configure time rather than a
     * failure on the first record. A host name is resolved and checked on each lookup.
     */
    static OutboundChannelPolicy policyFor(ProtoMoltSerdeConfig config, boolean registryConfigured) {
        String configuredCidrs = config.getString(ProtoMoltSerdeConfig.OUTBOUND_ALLOWED_CIDRS);
        OutboundChannelPolicy policy;
        try {
            if (configuredCidrs != null) {
                policy = OutboundAllowedCidrs.policy(
                        configuredCidrs, ProtoMoltSerdeConfig.OUTBOUND_ALLOWED_CIDRS);
            } else {
                policy = registryConfigured ? OutboundAllowedCidrs.policyFromEnvironment() : null;
            }
        } catch (IllegalArgumentException e) {
            throw new ConfigException(e.getMessage());
        }
        if (registryConfigured) {
            checkRegistryUrl(config.getString(ProtoMoltSerdeConfig.SCHEMA_REGISTRY_URL), policy);
        }
        return policy;
    }

    private static void checkRegistryUrl(String registryUrl, OutboundChannelPolicy policy) {
        URI uri;
        try {
            uri = URI.create(registryUrl.trim());
        } catch (IllegalArgumentException e) {
            throw new ConfigException(ProtoMoltSerdeConfig.SCHEMA_REGISTRY_URL + " is not a valid URI: "
                    + OutboundHttpClient.sanitizeUriText(registryUrl));
        }
        try {
            new OutboundHttpClient(policy).validateHttpUri(uri);
        } catch (OutboundChannelPolicyException e) {
            throw new ConfigException("The outbound policy refuses "
                    + ProtoMoltSerdeConfig.SCHEMA_REGISTRY_URL + " "
                    + OutboundHttpClient.sanitizeUriText(registryUrl) + ": " + e.getMessage()
                    + ". Allow the registry's address with "
                    + ProtoMoltSerdeConfig.OUTBOUND_ALLOWED_CIDRS + " or "
                    + OutboundAllowedCidrs.ENVIRONMENT_VARIABLE);
        }
    }
}
