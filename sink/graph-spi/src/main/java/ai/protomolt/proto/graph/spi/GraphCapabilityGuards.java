package ai.protomolt.proto.graph.spi;

import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfQuad;
import ai.protomolt.proto.graph.spi.RdfDatasetModels.RdfTriple;
import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.graph.v1.GraphPublicationReceipt;
import ai.protomolt.proto.graph.v1.RdfVersion;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import com.google.protobuf.Message;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/**
 * Fail-closed capability, RDF version, dual-dialect validation, and resource-limit guards
 * shared by local and remote {@link GraphProvider} implementations.
 */
public final class GraphCapabilityGuards {
    private static final ProtoValidator PROTOMOLT_VALIDATOR =
            ProtoValidator.create(List.of(new ProtomoltRuleSource()));
    private static final ProtoValidator PROTOVALIDATE_VALIDATOR =
            ProtoValidator.create(List.of(new ProtovalidateRuleSource()));

    private GraphCapabilityGuards() {}

    /**
     * Validates a {@link GraphProviderCapabilities} declaration under both {@code validate.v1}
     * and {@code buf.validate} rule sources and rejects unknown fields.
     */
    public static GraphProviderCapabilities validateCapabilities(GraphProviderCapabilities capabilities) {
        Objects.requireNonNull(capabilities, "capabilities");
        requireNoUnknownFields(capabilities);
        ValidationResult house = PROTOMOLT_VALIDATOR.validate(capabilities);
        if (!house.valid()) {
            throw new IllegalArgumentException("Invalid GraphProviderCapabilities (validate.v1): " + house);
        }
        ValidationResult buf = PROTOVALIDATE_VALIDATOR.validate(capabilities);
        if (!buf.valid()) {
            throw new IllegalArgumentException("Invalid GraphProviderCapabilities (buf.validate): " + buf);
        }
        return capabilities;
    }

    /**
     * Validates a {@link GraphPublicationReceipt} under both {@code validate.v1}
     * and {@code buf.validate} rule sources and rejects unknown fields.
     */
    public static GraphPublicationReceipt validateReceipt(GraphPublicationReceipt receipt) {
        Objects.requireNonNull(receipt, "receipt");
        requireNoUnknownFields(receipt);
        ValidationResult house = PROTOMOLT_VALIDATOR.validate(receipt);
        if (!house.valid()) {
            throw new IllegalArgumentException("Invalid GraphPublicationReceipt (validate.v1): " + house);
        }
        ValidationResult buf = PROTOVALIDATE_VALIDATOR.validate(receipt);
        if (!buf.valid()) {
            throw new IllegalArgumentException("Invalid GraphPublicationReceipt (buf.validate): " + buf);
        }
        return receipt;
    }

    /** Fails closed with {@code UNIMPLEMENTED} naming {@code required} when undeclared. */
    public static void requireCapability(GraphProviderCapabilities capabilities, GraphCapability required) {
        Objects.requireNonNull(capabilities, "capabilities");
        Objects.requireNonNull(required, "required");
        if (!capabilities.getCapabilitiesList().contains(required)) {
            throw GraphProviderException.unimplemented(required, capabilities.getProviderName());
        }
    }

    /** Fails closed with {@code FAILED_PRECONDITION} when an RDF 1.2 term targets an RDF 1.1 provider. */
    public static void requireTermSupported(GraphProviderCapabilities capabilities, RdfTerm term) {
        Objects.requireNonNull(capabilities, "capabilities");
        if (term != null
                && capabilities.getRdfVersion() == RdfVersion.RDF_VERSION_1_1
                && term.requiresRdf12()) {
            throw GraphProviderException.failedPrecondition(
                    "Provider '" + capabilities.getProviderName()
                            + "' declares RDF_VERSION_1_1 and refuses RDF 1.2 term: " + term);
        }
    }

    /** Fails closed when any triple or quad contains an unsupported RDF 1.2 term. */
    public static void requireStatementsSupported(
            GraphProviderCapabilities capabilities,
            Iterable<RdfTriple> triples,
            Iterable<RdfQuad> quads) {
        Objects.requireNonNull(capabilities, "capabilities");
        if (capabilities.getRdfVersion() != RdfVersion.RDF_VERSION_1_1) {
            return;
        }
        if (triples != null) {
            for (RdfTriple triple : triples) {
                if (triple.requiresRdf12()) {
                    throw GraphProviderException.failedPrecondition(
                            "Provider '" + capabilities.getProviderName()
                                    + "' declares RDF_VERSION_1_1 and refuses RDF 1.2 triple: " + triple);
                }
            }
        }
        if (quads != null) {
            for (RdfQuad quad : quads) {
                if (quad.requiresRdf12()) {
                    throw GraphProviderException.failedPrecondition(
                            "Provider '" + capabilities.getProviderName()
                                    + "' declares RDF_VERSION_1_1 and refuses RDF 1.2 quad: " + quad);
                }
            }
        }
    }

    /** Counts UTF-8 content for both query and update requests, including protocol dataset overrides. */
    public static void requireSparqlRequestBudget(
            GraphProviderCapabilities capabilities, String text, String baseUri,
            Iterable<String> defaultGraphs, Iterable<String> namedGraphs) {
        long bytes = text.getBytes(StandardCharsets.UTF_8).length;
        if (baseUri != null) {
            bytes += baseUri.getBytes(StandardCharsets.UTF_8).length;
        }
        for (String iri : defaultGraphs) {
            bytes += iri.getBytes(StandardCharsets.UTF_8).length;
        }
        for (String iri : namedGraphs) {
            bytes += iri.getBytes(StandardCharsets.UTF_8).length;
        }
        requireRequestBudget(capabilities, bytes);
    }

    /** Fails closed with {@code RESOURCE_EXHAUSTED} when a request exceeds {@code max_request_bytes}. */
    public static void requireRequestBudget(GraphProviderCapabilities capabilities, long requestBytes) {
        Objects.requireNonNull(capabilities, "capabilities");
        if (requestBytes > capabilities.getMaxRequestBytes()) {
            throw GraphProviderException.resourceExhausted(
                    "Request size " + requestBytes + " bytes exceeds provider '"
                            + capabilities.getProviderName() + "' max_request_bytes "
                            + capabilities.getMaxRequestBytes());
        }
    }

    /** Fails closed with {@code RESOURCE_EXHAUSTED} when a response exceeds {@code max_response_bytes}. */
    public static void requireResponseBudget(GraphProviderCapabilities capabilities, long responseBytes) {
        Objects.requireNonNull(capabilities, "capabilities");
        if (responseBytes > capabilities.getMaxResponseBytes()) {
            throw GraphProviderException.resourceExhausted(
                    "Response size " + responseBytes + " bytes exceeds provider '"
                            + capabilities.getProviderName() + "' max_response_bytes "
                            + capabilities.getMaxResponseBytes());
        }
    }

    /** Fails closed with {@code RESOURCE_EXHAUSTED} when a single batch frame exceeds {@code max_rows_per_batch}. */
    public static void requireBatchRowBudget(GraphProviderCapabilities capabilities, int batchRowCount) {
        Objects.requireNonNull(capabilities, "capabilities");
        if (batchRowCount > capabilities.getMaxRowsPerBatch()) {
            throw GraphProviderException.resourceExhausted(
                    "Batch row count " + batchRowCount + " exceeds provider '"
                            + capabilities.getProviderName() + "' max_rows_per_batch "
                            + capabilities.getMaxRowsPerBatch());
        }
    }

    private static void requireNoUnknownFields(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException(
                    "Unknown fields in " + message.getDescriptorForType().getFullName());
        }
        for (var entry : message.getAllFields().entrySet()) {
            if (entry.getKey().getJavaType() != com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            if (entry.getKey().isRepeated()) {
                for (Object item : (List<?>) entry.getValue()) {
                    requireNoUnknownFields((Message) item);
                }
            } else {
                requireNoUnknownFields((Message) entry.getValue());
            }
        }
    }
}
