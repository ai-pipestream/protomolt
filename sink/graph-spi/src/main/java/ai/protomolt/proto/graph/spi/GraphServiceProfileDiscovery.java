package ai.protomolt.proto.graph.spi;

import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.ServiceProfileValidation;
import ai.protomolt.proto.grpc.profile.v1.DescriptorArtifact;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.InvalidProtocolBufferException;
import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Discovers and validates remote RDF graph providers through {@link ServiceProfile} and
 * {@link DescriptorArtifact} records, ensuring every declared {@link GraphCapability}
 * is backed by the reflected {@code org.apache.jena.grpc.v1.RdfDatasetService} RPC descriptor.
 */
public final class GraphServiceProfileDiscovery {
    /** Canonical gRPC service full name for the Jena PB_RDF dataset protocol. */
    public static final String JENA_RDF_DATASET_SERVICE = "org.apache.jena.grpc.v1.RdfDatasetService";

    private static final Map<GraphCapability, List<String>> REQUIRED_RPCS = Map.of(
            GraphCapability.GRAPH_CAPABILITY_GRAPH_READ, List.of("StreamRdf"),
            GraphCapability.GRAPH_CAPABILITY_GRAPH_STORE_WRITE, List.of("WriteRdf"),
            GraphCapability.GRAPH_CAPABILITY_SPARQL_QUERY, List.of("ExecuteQuery"),
            GraphCapability.GRAPH_CAPABILITY_SPARQL_UPDATE, List.of("ExecuteUpdate"),
            GraphCapability.GRAPH_CAPABILITY_TRANSACTIONS, List.of("Transaction"),
            GraphCapability.GRAPH_CAPABILITY_PATCH_FEED, List.of("ApplyPatch", "SubscribePatches"),
            GraphCapability.GRAPH_CAPABILITY_REPOSITORY_PUBLICATION, List.of("Transaction", "StreamRdf", "WriteRdf"),
            GraphCapability.GRAPH_CAPABILITY_SPARQL_FEDERATION, List.of("ExecuteQuery"),
            GraphCapability.GRAPH_CAPABILITY_SPARQL_LOAD, List.of("ExecuteUpdate"));

    private GraphServiceProfileDiscovery() {}

    /** Verified binding between a {@link ServiceProfile}, its reflected methods, and a capability declaration. */
    public record VerifiedGraphProfile(
            ServiceProfile profile,
            ServiceEndpoint selectedEndpoint,
            GraphProviderCapabilities capabilities,
            Set<String> reflectedMethods) {
        public VerifiedGraphProfile {
            Objects.requireNonNull(profile, "profile");
            Objects.requireNonNull(selectedEndpoint, "selectedEndpoint");
            Objects.requireNonNull(capabilities, "capabilities");
            reflectedMethods = Set.copyOf(Objects.requireNonNull(reflectedMethods, "reflectedMethods"));
        }
    }

    /**
     * Resolves a named {@link ServiceProfile} and its companion {@link DescriptorArtifact}
     * from {@code repository}, selects {@code endpointName}, and verifies all declared capabilities.
     */
    public static VerifiedGraphProfile discover(
            ServiceProfileRepository repository,
            String profileName,
            String endpointName,
            GraphProviderCapabilities capabilities) throws IOException {
        Objects.requireNonNull(repository, "repository");
        ServiceProfileValidation.validateName(profileName, "profileName");
        ServiceProfile profile = repository.find(profileName)
                .orElseThrow(() -> GraphProviderException.notFound("ServiceProfile not found: " + profileName));
        String fingerprint = profile.getSchemaSource().getDescriptorFingerprint();
        DescriptorArtifact artifact = repository.findDescriptorArtifact(fingerprint)
                .orElseThrow(() -> GraphProviderException.failedPrecondition(
                        "DescriptorArtifact missing for profile '" + profileName + "': " + fingerprint));
        return verify(profile, artifact, endpointName, capabilities);
    }

    /**
     * Verifies a {@link ServiceProfile} and {@link DescriptorArtifact} against
     * {@code capabilities} and selects the requested endpoint fail-closed.
     */
    public static VerifiedGraphProfile verify(
            ServiceProfile profile,
            DescriptorArtifact artifact,
            String endpointName,
            GraphProviderCapabilities capabilities) {
        ServiceProfileValidation.validate(profile);
        ServiceProfileValidation.validate(artifact);
        GraphCapabilityGuards.validateCapabilities(capabilities);
        if (!profile.getSchemaSource().getDescriptorFingerprint().equals(artifact.getFingerprint())) {
            throw GraphProviderException.failedPrecondition(
                    "ServiceProfile descriptor_fingerprint does not match DescriptorArtifact");
        }
        if (!capabilities.getServiceProfileName().isEmpty()
                && !capabilities.getServiceProfileName().equals(profile.getName())) {
            throw GraphProviderException.failedPrecondition(
                    "Capabilities service_profile_name '" + capabilities.getServiceProfileName()
                            + "' does not match ServiceProfile '" + profile.getName() + "'");
        }
        ServiceEndpoint endpoint = selectEndpoint(profile, endpointName);
        Set<String> methods = extractServiceMethods(artifact, JENA_RDF_DATASET_SERVICE);
        if (methods.isEmpty()) {
            throw GraphProviderException.unimplemented(
                    capabilities.getCapabilities(0),
                    capabilities.getProviderName() + " (missing " + JENA_RDF_DATASET_SERVICE + " in profile)");
        }
        for (GraphCapability capability : capabilities.getCapabilitiesList()) {
            List<String> required = REQUIRED_RPCS.getOrDefault(capability, List.of());
            for (String rpc : required) {
                if (!methods.contains(rpc)) {
                    throw new GraphProviderException(
                            io.grpc.Status.Code.UNIMPLEMENTED,
                            "Reflected descriptor for profile '" + profile.getName()
                                    + "' lacks RPC '" + JENA_RDF_DATASET_SERVICE + "/" + rpc
                                    + "' required by capability " + capability.name());
                }
            }
        }
        return new VerifiedGraphProfile(profile, endpoint, capabilities, methods);
    }

    /** Builds a validated {@link DescriptorArtifact} from the packaged {@code RdfDatasetService} descriptor closure. */
    public static DescriptorArtifact packagedJenaDescriptorArtifact() {
        var files = new java.util.LinkedHashMap<String, FileDescriptorProto>();
        collectFile(ai.protomolt.proto.graph.spi.jena.v1.PbRdfService.getDescriptor(), files);
        byte[] bytes = FileDescriptorSet.newBuilder().addAllFile(files.values()).build().toByteArray();
        return DescriptorArtifact.newBuilder()
                .setFingerprint(ServiceProfileValidation.sha256(bytes))
                .setDescriptorSet(com.google.protobuf.ByteString.copyFrom(bytes))
                .build();
    }

    private static void collectFile(
            com.google.protobuf.Descriptors.FileDescriptor fd,
            Map<String, FileDescriptorProto> out) {
        if (out.putIfAbsent(fd.getName(), fd.toProto()) != null) {
            return;
        }
        for (var dep : fd.getDependencies()) {
            collectFile(dep, out);
        }
    }

    private static ServiceEndpoint selectEndpoint(ServiceProfile profile, String endpointName) {
        Objects.requireNonNull(endpointName, "endpointName");
        for (ServiceEndpoint endpoint : profile.getEndpointsList()) {
            if (endpoint.getName().equals(endpointName)) {
                return endpoint;
            }
        }
        throw GraphProviderException.notFound(
                "Endpoint '" + endpointName + "' not found on ServiceProfile '" + profile.getName() + "'");
    }

    private static Set<String> extractServiceMethods(DescriptorArtifact artifact, String fullServiceName) {
        FileDescriptorSet set;
        try {
            set = FileDescriptorSet.parseFrom(artifact.getDescriptorSet());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Malformed FileDescriptorSet in DescriptorArtifact", e);
        }
        var methods = new LinkedHashSet<String>();
        for (FileDescriptorProto file : set.getFileList()) {
            String pkg = file.getPackage();
            for (ServiceDescriptorProto service : file.getServiceList()) {
                String fqn = pkg.isEmpty() ? service.getName() : pkg + "." + service.getName();
                if (fullServiceName.equals(fqn)) {
                    for (MethodDescriptorProto method : service.getMethodList()) {
                        methods.add(method.getName());
                    }
                }
            }
        }
        return methods;
    }
}
