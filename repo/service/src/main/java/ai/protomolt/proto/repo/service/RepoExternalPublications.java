package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.composer.NodeContext;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.validate.ValidatingServerInterceptor;
import ai.protomolt.proto.grpc.workspace.EnvProfileCredentialResolver;
import ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver;
import ai.protomolt.proto.grpc.workspace.ProfileTlsConfigs;
import ai.protomolt.proto.inference.spi.EnvCredentialResolver;
import ai.protomolt.proto.registry.ConfigDocumentStore;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.repo.accession.external.ExternalBindingStore;
import ai.protomolt.proto.repo.accession.external.ExternalProviderGateway;
import ai.protomolt.proto.repo.accession.external.ExternalProviderVerifier;
import ai.protomolt.proto.repo.accession.external.ExternalPublicationCoordinator;
import ai.protomolt.proto.repo.accession.external.ExternalPublicationProtoSources;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import io.grpc.BindableService;
import io.grpc.Channel;
import io.grpc.ServerInterceptors;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/**
 * Wires the external-system binding store, outbound gRPC provider gateway, receipt
 * verifier, publication coordinator, and validated {@link ExternalPublicationGrpcService}
 * over the repository's caller-preserving {@code DocumentService} channel.
 */
final class RepoExternalPublications {

    static final String ENV_PROFILE_TLS_CONFIG = "PROTOMOLT_PROFILE_TLS_CONFIG";

    record Spec(
            ExternalPublicationHostConfig config,
            ServiceProfileRepository profiles,
            ProfileCredentialResolver credentials,
            ConfigDocumentStore configStore) {

        Spec {
            Objects.requireNonNull(config, "config");
            Objects.requireNonNull(profiles, "profiles");
            Objects.requireNonNull(credentials, "credentials");
        }
    }

    private RepoExternalPublications() {
    }

    /** Freezes the operator-provisioned endpoint, bearer, and TLS pairs at startup. */
    static void mountProfiles(NodeContext context, Path directory) {
        try {
            var profiles = new FileSystemServiceProfileRepository(directory);
            var allowed = new HashSet<EnvProfileCredentialResolver.Binding>();
            for (var profile : profiles.list()) {
                for (var endpoint : profile.getEndpointsList()) {
                    if (!endpoint.getCredentialRef().isEmpty()) {
                        allowed.add(new EnvProfileCredentialResolver.Binding(
                                profile.getName(), endpoint.getName(), endpoint.getHost(),
                                endpoint.getPort(), endpoint.getTransport(), endpoint.getCredentialRef()));
                    }
                }
            }
            ProfileCredentialResolver bearer = new EnvProfileCredentialResolver(
                    allowed, new EnvCredentialResolver(context.environment()::get));
            ProfileCredentialResolver credentials = composeOptionalTls(context, bearer);
            context.contributions().contribute(ServiceProfileRepository.class, profiles);
            context.contributions().contribute(ProfileCredentialResolver.class, credentials);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot load external publication profiles", failure);
        }
    }

    private static ProfileCredentialResolver composeOptionalTls(
            NodeContext context, ProfileCredentialResolver bearer) throws IOException {
        if (!context.environment().containsKey(ENV_PROFILE_TLS_CONFIG)) {
            return bearer;
        }
        String rawTlsPath = context.environment().get(ENV_PROFILE_TLS_CONFIG);
        if (rawTlsPath == null || rawTlsPath.isBlank()) {
            throw new IllegalArgumentException(ENV_PROFILE_TLS_CONFIG + " must not be blank");
        }
        return ProfileCredentialResolver.withTls(
                bearer, ProfileTlsConfigs.loadResolver(Path.of(rawTlsPath.strip())));
    }

    /**
     * Builds {@link RepoServices} for {@link RepoServiceModule}, registering external
     * publication proto sources in the co-mounted schema registry and wiring config-lane
     * mirroring when {@code PROTOMOLT_EXTERNAL_*} is configured.
     */
    static RepoServices buildForModule(RepoServiceConfig repoConfig, NodeContext context) {
        var external = ExternalPublicationHostConfig.fromEnvironment(context.environment());
        if (external.isEmpty()) {
            return RepoServices.build(repoConfig);
        }
        List<ServiceProfileRepository> profiles =
                context.contributions().all(ServiceProfileRepository.class);
        if (profiles.isEmpty()) {
            throw new IllegalStateException("external publication is configured but no "
                    + "ServiceProfileRepository contribution is mounted");
        }
        List<ProfileCredentialResolver> credentials =
                context.contributions().all(ProfileCredentialResolver.class);
        if (credentials.isEmpty()) {
            throw new IllegalStateException("external publication is configured but no "
                    + "ProfileCredentialResolver contribution is mounted");
        }
        SchemaRegistryStore registryStore = resolveSchemaRegistryStore(context);
        ConfigDocumentStore configStore = resolveConfigDocumentStore(context, registryStore);
        ExternalPublicationProtoSources.registerInConfigStore(registryStore);
        return RepoServices.buildWithExternalPublications(
                repoConfig,
                external.get(),
                profiles.getFirst(),
                credentials.getFirst(),
                configStore);
    }

    static BindableService bindableService(
            Spec spec, Channel callerPreservingDocuments, RepoCallerBindings callerBindings) {
        Objects.requireNonNull(spec, "spec");
        Objects.requireNonNull(callerPreservingDocuments, "callerPreservingDocuments");
        Objects.requireNonNull(callerBindings, "callerBindings");
        ExternalPublicationHostConfig externalConfig = spec.config();
        SaveOwner bindingsSaveOwner = SaveOwner.newBuilder()
                .setIntake(IntakeOrigin.newBuilder()
                        .setDatasourceId(externalConfig.bindingsDatasourceId()))
                .build();
        SaveOwner publicationsSaveOwner = SaveOwner.newBuilder()
                .setIntake(IntakeOrigin.newBuilder()
                        .setDatasourceId(externalConfig.publicationsDatasourceId()))
                .build();
        ExternalBindingStore bindingStore = new ExternalBindingStore(
                callerPreservingDocuments,
                spec.profiles(),
                spec.credentials(),
                spec.configStore(),
                externalConfig.drive(),
                bindingsSaveOwner,
                externalConfig.bindingWriters(),
                Clock.systemUTC())
                .withCursorKey(externalConfig.cursorKey());
        ExternalProviderVerifier verifier = externalConfig.createVerifier();
        ExternalProviderGateway gateway = new GrpcExternalProviderGateway(
                externalConfig.outboundPolicy(), spec.credentials());
        ExternalPublicationCoordinator coordinator = new ExternalPublicationCoordinator(
                callerPreservingDocuments,
                bindingStore,
                gateway,
                verifier,
                externalConfig.drive(),
                callerBindings::current,
                publicationsSaveOwner,
                Clock.systemUTC());
        ExternalPublicationGrpcService service = new ExternalPublicationGrpcService(
                bindingStore, coordinator, callerBindings, externalConfig.bindingWriters());
        return () -> ServerInterceptors.intercept(
                service,
                ValidatingServerInterceptor.create(),
                ArchiveCallerHandoff.serverInterceptor());
    }

    private static SchemaRegistryStore resolveSchemaRegistryStore(NodeContext context) {
        List<SchemaRegistryStore> stores =
                context.contributions().all(SchemaRegistryStore.class);
        if (!stores.isEmpty()) {
            return stores.getFirst();
        }
        List<GitSchemaRegistryStore> gitStores =
                context.contributions().all(GitSchemaRegistryStore.class);
        if (!gitStores.isEmpty()) {
            return gitStores.getFirst();
        }
        throw new IllegalStateException(
                "external publication is configured but no SchemaRegistryStore "
                        + "contribution is mounted to register its proto sources in");
    }

    private static ConfigDocumentStore resolveConfigDocumentStore(
            NodeContext context, SchemaRegistryStore registryStore) {
        List<ConfigDocumentStore> configStores =
                context.contributions().all(ConfigDocumentStore.class);
        if (!configStores.isEmpty()) {
            return configStores.getFirst();
        }
        if (registryStore instanceof ConfigDocumentStore configStore) {
            return configStore;
        }
        throw new IllegalStateException(
                "external publication is configured but no ConfigDocumentStore "
                        + "contribution is mounted to mirror bindings into");
    }
}
