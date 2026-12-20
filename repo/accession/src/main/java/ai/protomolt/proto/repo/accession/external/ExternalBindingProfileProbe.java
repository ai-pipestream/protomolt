package ai.protomolt.proto.repo.accession.external;

import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.ServiceProfileValidation;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver;
import ai.protomolt.proto.repo.external.v1.ExternalBindingLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalEndpointSummary;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.Principal;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Metadata;
import io.grpc.Status;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Validates {@link ExternalSystemBinding} contracts, binding writer ACLs, rotation invariants,
 * and referenced {@link ServiceProfile} / {@link ServiceEndpoint} credentials without persisting
 * secret material.
 */
final class ExternalBindingProfileProbe {

    private static final ProtoValidator VALIDATOR = ProtoValidator.create(
            List.of(new ProtomoltRuleSource(), new ProtovalidateRuleSource()));

    private static final int MAX_DATASET_NAMESPACE_LEN = 256;
    private static final int MAX_CONTRACT_VERSION_LEN = 128;

    private final ServiceProfileRepository profiles;
    private final ProfileCredentialResolver credentials;

    ExternalBindingProfileProbe(
            ServiceProfileRepository profiles,
            ProfileCredentialResolver credentials) {
        this.profiles = Objects.requireNonNull(profiles, "profiles");
        this.credentials = Objects.requireNonNull(credentials, "credentials");
    }

    record ResolvedEndpoint(
            ServiceProfile profile,
            ServiceEndpoint endpoint,
            Metadata headers,
            String credentialBindingSha256) {

        ExternalEndpointSummary toSummary() {
            return ExternalEndpointSummary.newBuilder()
                    .setHost(endpoint.getHost())
                    .setPort(endpoint.getPort())
                    .setTlsEnabled(endpoint.getTransport() == Transport.TRANSPORT_TLS)
                    .build();
        }
    }

    /**
     * The ACL written on every binding revision: READ for account members, WRITE only for
     * the named writers. A {@code public} writer would hand routing control to every account
     * member and is refused, as is an empty writer set.
     */
    static DocumentSecurity bindingSecurity(Set<Principal> bindingWriters) {
        Objects.requireNonNull(bindingWriters, "bindingWriters");
        if (bindingWriters.isEmpty()) {
            throw new IllegalArgumentException("bindingWriters must name at least one identity");
        }
        DocumentSecurity.Builder security = DocumentSecurity.newBuilder()
                .addPermissions(AccessRule.newBuilder()
                        .setIdentityType("public")
                        .setIdentity("public")
                        .setAccess(Access.ACCESS_READ));
        List<Principal> ordered = new ArrayList<>(bindingWriters);
        ordered.sort((a, b) -> {
            int byType = a.getIdentityType().compareTo(b.getIdentityType());
            return byType != 0 ? byType : a.getIdentity().compareTo(b.getIdentity());
        });
        for (Principal writer : ordered) {
            if (writer.getIdentityType().isBlank() || writer.getIdentity().isBlank()) {
                throw new IllegalArgumentException("binding writer identity must not be blank");
            }
            if (writer.getIdentityType().equalsIgnoreCase("public")) {
                throw new IllegalArgumentException(
                        "binding writers cannot be public: every account member would control routing");
            }
            security.addPermissions(AccessRule.newBuilder()
                    .setIdentityType(writer.getIdentityType())
                    .setIdentity(writer.getIdentity())
                    .setAccess(Access.ACCESS_WRITE));
        }
        return security.build();
    }

    static void validateSpecInputs(ExternalBindingStore.BindingSpec spec) {
        Objects.requireNonNull(spec, "spec");
        ExternalPublicationCoordinates.requireBindingId(spec.bindingId());
        ExternalPublicationCoordinates.requireNonBlankCoordinate(spec.accountId(), "accountId");
        ExternalPublicationCoordinates.requireNonBlankCoordinate(
                spec.operationId(), "operationId");
        ExternalPublicationCoordinates.requireNonSecretText(
                spec.dataset(), "dataset", MAX_DATASET_NAMESPACE_LEN);
        ExternalPublicationCoordinates.requireNonSecretText(
                spec.namespace(), "namespace", MAX_DATASET_NAMESPACE_LEN);
        ExternalPublicationCoordinates.requireNonSecretText(
                spec.contractVersion(), "contractVersion", MAX_CONTRACT_VERSION_LEN);
        ExternalPublicationCoordinates.validateNonSecretLabels(spec.labels());
    }

    static void validateRotationAllowed(
            ExternalSystemBinding current, ExternalBindingStore.BindingSpec spec) {
        if (current.getLifecycle() == ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_RETIRED) {
            throw Status.FAILED_PRECONDITION
                    .withDescription(
                            "Retired binding '" + spec.bindingId()
                                    + "' cannot be reactivated; create a new binding_id")
                    .asRuntimeException();
        }
        if (!current.getProvider().equals(spec.provider())) {
            throw Status.FAILED_PRECONDITION
                    .withDescription(
                            "Binding '" + spec.bindingId()
                                    + "' cannot change provider from '" + current.getProvider()
                                    + "' to '" + spec.provider() + "'")
                    .asRuntimeException();
        }
        if (current.getRetentionPolicy() != spec.retentionPolicy()) {
            // Every ledger under this binding was recorded under the policy it has now. A
            // later revision with another policy would leave a ledger's fate at purge to
            // whichever deletion settled last.
            throw Status.FAILED_PRECONDITION
                    .withDescription(
                            "Binding '" + spec.bindingId()
                                    + "' cannot change retention policy from "
                                    + current.getRetentionPolicy() + " to "
                                    + spec.retentionPolicy() + "; create a new binding_id")
                    .asRuntimeException();
        }
    }

    static ExternalSystemBinding unpackBinding(Document document) {
        if (!document.hasStructuredData()) {
            throw Status.DATA_LOSS
                    .withDescription("Stored binding document is missing structured_data")
                    .asRuntimeException();
        }
        try {
            ExternalSystemBinding unpacked = document.getStructuredData()
                    .unpack(ExternalSystemBinding.class);
            validateBindingContract(unpacked);
            return unpacked;
        } catch (InvalidProtocolBufferException corrupt) {
            throw Status.DATA_LOSS
                    .withDescription("Stored binding payload failed to unpack")
                    .withCause(corrupt)
                    .asRuntimeException();
        }
    }

    static void validateBindingContract(ExternalSystemBinding binding) {
        // A binding is readable by every account member and copied into source-readable
        // snapshots, so no field of it may carry text that reads as a credential.
        ExternalCredentialTextScan.firstCredentialField(binding, "binding").ifPresent(path -> {
            throw Status.INVALID_ARGUMENT
                    .withDescription("Invalid ExternalSystemBinding: " + path
                            + " carries text that reads as a credential")
                    .asRuntimeException();
        });
        ValidationResult result = VALIDATOR.validate(binding);
        if (!result.valid()) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("Invalid ExternalSystemBinding: " + result.violations())
                    .asRuntimeException();
        }
        ExternalPublicationCoordinates.validateNonSecretLabels(binding.getLabelsMap());
        ExternalPublicationCoordinates.requireNonSecretText(
                binding.getDataset(), "dataset", MAX_DATASET_NAMESPACE_LEN);
        ExternalPublicationCoordinates.requireNonSecretText(
                binding.getNamespace(), "namespace", MAX_DATASET_NAMESPACE_LEN);
    }

    ExternalProviderGateway.OutboundAuthContext resolveOutboundAuth(ExternalSystemBinding binding) {
        Objects.requireNonNull(binding, "binding");
        ResolvedEndpoint resolved = validateAndProbeProfile(
                binding.getServiceProfileId(), binding.getServiceEndpointId());
        return new ExternalProviderGateway.OutboundAuthContext(
                binding,
                resolved.profile(),
                resolved.endpoint(),
                resolved.headers(),
                resolved.credentialBindingSha256());
    }

    ResolvedEndpoint validateAndProbeProfile(String serviceProfileId, String serviceEndpointId) {
        ServiceProfile profile = loadValidatedProfile(serviceProfileId);
        ServiceEndpoint selected = selectEndpoint(profile, serviceProfileId, serviceEndpointId);
        Metadata resolvedHeaders = probeCredentials(profile, selected, serviceProfileId);
        String nonSecretRefMaterial = "v1\0"
                + profile.getName() + "\0"
                + selected.getName() + "\0"
                + selected.getCredentialRef() + "\0"
                + selected.getTrustRef() + "\0"
                + selected.getClientCertificateRef();
        String credentialBindingSha256 = ExternalOperationKeys.sha256Hex(
                nonSecretRefMaterial.getBytes(StandardCharsets.UTF_8));
        return new ResolvedEndpoint(profile, selected, resolvedHeaders, credentialBindingSha256);
    }

    private ServiceProfile loadValidatedProfile(String serviceProfileId) {
        ServiceProfile profile;
        try {
            profile = profiles.find(serviceProfileId)
                    .orElseThrow(() -> Status.FAILED_PRECONDITION
                            .withDescription(
                                    "Referenced ServiceProfile not found: " + serviceProfileId)
                            .asRuntimeException());
        } catch (IOException ioError) {
            throw Status.UNAVAILABLE
                    .withDescription("ServiceProfileRepository unavailable")
                    .withCause(ioError)
                    .asRuntimeException();
        }
        try {
            ServiceProfileValidation.validateConnectionProfile(profile);
        } catch (IllegalArgumentException invalid) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("Invalid ServiceProfile '" + serviceProfileId
                            + "': " + invalid.getMessage())
                    .withCause(invalid)
                    .asRuntimeException();
        }
        return profile;
    }

    private static ServiceEndpoint selectEndpoint(
            ServiceProfile profile, String serviceProfileId, String serviceEndpointId) {
        for (ServiceEndpoint candidate : profile.getEndpointsList()) {
            if (candidate.getName().equals(serviceEndpointId)) {
                return candidate;
            }
        }
        throw Status.FAILED_PRECONDITION
                .withDescription("ServiceEndpoint '" + serviceEndpointId
                        + "' not found in profile '" + serviceProfileId + "'")
                .asRuntimeException();
    }

    private Metadata probeCredentials(
            ServiceProfile profile, ServiceEndpoint selected, String serviceProfileId) {
        Metadata resolvedHeaders = new Metadata();
        try {
            if (!selected.getCredentialRef().isEmpty()) {
                Metadata headers = credentials.headers(profile, selected);
                if (headers == null) {
                    throw Status.FAILED_PRECONDITION
                            .withDescription("ProfileCredentialResolver returned null headers")
                            .asRuntimeException();
                }
                resolvedHeaders = headers;
            }
            if (!selected.getTrustRef().isEmpty()
                    || !selected.getClientCertificateRef().isEmpty()) {
                credentials.channelCredentials(profile, selected);
            }
            return resolvedHeaders;
        } catch (ActionException credFailure) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("Failed to resolve credentials for profile '"
                            + serviceProfileId + "': " + credFailure.getMessage())
                    .withCause(credFailure)
                    .asRuntimeException();
        }
    }
}
