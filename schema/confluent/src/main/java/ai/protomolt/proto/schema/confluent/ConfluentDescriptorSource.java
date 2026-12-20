package ai.protomolt.proto.schema.confluent;

import ai.protomolt.proto.descriptors.DescriptorLoader;
import ai.protomolt.proto.descriptors.GoogleDescriptorLoader;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FileDescriptor;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Loads a pre-compiled binary protobuf FileDescriptorSet served over plain HTTP or from the
 * classpath (it does <em>not</em> speak the Schema Registry subjects REST API).
 *
 * <p>Confluent Schema Registry's native protobuf APIs return schema text and
 * references; to load those directly from a registry, use
 * {@link ConfluentSchemaRegistryLoader}. This source remains the right choice for
 * endpoints that supply a compiled FileDescriptorSet, or for a classpath
 * descriptor-set export produced from the registered schema.</p>
 *
 * <p>HTTP requests use configurable timeouts (defaults: 10s connect, 30s per request), so an
 * unresponsive endpoint cannot hang startup forever. Each request opens its own connection
 * through {@link OutboundHttpClient} under the outbound policy, so the source holds no
 * connection between requests and {@link #close()} releases nothing.</p>
 */
public final class ConfluentDescriptorSource implements DescriptorLoader, AutoCloseable {

    /** Default connect timeout for the HTTP client. */
    public static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);

    /** Default per-request timeout. */
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(30);

    private final URI endpoint;
    private final String classpathResource;
    private final ConfluentHttpTransport transport;

    public ConfluentDescriptorSource(URI endpoint) {
        this(endpoint, OutboundChannelPolicy.defaults());
    }

    /** Creates an HTTP-backed source enforcing {@code outboundPolicy}. */
    public ConfluentDescriptorSource(URI endpoint, OutboundChannelPolicy outboundPolicy) {
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.classpathResource = null;
        this.transport = ConfluentHttpTransport.create(
                endpoint, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, false, outboundPolicy);
    }

    /**
     * Creates an HTTP-backed source with explicit timeouts and {@link OutboundChannelPolicy#defaults()}.
     */
    public ConfluentDescriptorSource(URI endpoint, Duration connectTimeout, Duration requestTimeout) {
        this(endpoint, connectTimeout, requestTimeout, OutboundChannelPolicy.defaults());
    }

    /** Creates an HTTP-backed source with explicit timeouts and {@code outboundPolicy}. */
    public ConfluentDescriptorSource(URI endpoint, Duration connectTimeout,
                                     Duration requestTimeout, OutboundChannelPolicy outboundPolicy) {
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.classpathResource = null;
        this.transport = ConfluentHttpTransport.create(
                endpoint, connectTimeout, requestTimeout, true, outboundPolicy);
    }

    public ConfluentDescriptorSource(String classpathResource) {
        this.endpoint = null;
        this.classpathResource = Objects.requireNonNull(classpathResource, "classpathResource");
        this.transport = null;
    }

    ConfluentDescriptorSource(URI endpoint, ai.protomolt.proto.grpc.policy.OutboundHttpClient httpClient) {
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.classpathResource = null;
        this.transport = new ConfluentHttpTransport(
                endpoint, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, false, httpClient);
    }

    @Override
    public List<FileDescriptor> loadDescriptors() throws DescriptorLoadException {
        try {
            return GoogleDescriptorLoader.fromDescriptorSet(FileDescriptorSet.parseFrom(readBytes()));
        } catch (DescriptorLoadException e) {
            throw e;
        } catch (OutboundChannelPolicyException e) {
            throw new DescriptorLoadException(
                    "Outbound policy refused Confluent descriptor set endpoint: " + e.getMessage(), e);
        } catch (IOException e) {
            throw new DescriptorLoadException("Failed to load Confluent descriptor set", e);
        } catch (Exception e) {
            throw new DescriptorLoadException("Invalid Confluent descriptor set", e);
        }
    }

    @Override
    public FileDescriptor loadDescriptor(String fileName) throws DescriptorLoadException {
        return loadDescriptors().stream().filter(descriptor -> descriptor.getName().equals(fileName)).findFirst().orElse(null);
    }

    @Override
    public boolean isAvailable() {
        return endpoint != null || Thread.currentThread().getContextClassLoader().getResource(classpathResource) != null;
    }

    @Override
    public String getLoaderType() {
        return "Confluent Schema Registry descriptor set";
    }

    /** Closes resources held by this source (no-op for policy-socket and classpath sources). */
    @Override
    public void close() {
    }

    private byte[] readBytes() throws IOException, DescriptorLoadException {
        if (endpoint != null) {
            OutboundHttpClient.Response response = transport.sendAbsoluteGet();
            if (response.statusCode() / 100 != 2) {
                throw new DescriptorLoadException(
                        "Confluent endpoint returned HTTP " + response.statusCode());
            }
            return response.body();
        }
        try (InputStream input = Thread.currentThread().getContextClassLoader()
                .getResourceAsStream(classpathResource)) {
            if (input == null) {
                throw new DescriptorLoadException(
                        "Classpath descriptor set not found: " + classpathResource);
            }
            return input.readAllBytes();
        }
    }
}
