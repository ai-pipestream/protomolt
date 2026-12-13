package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.profile.v1.HealthProbe;
import ai.protomolt.proto.grpc.profile.v1.MethodPolicy;
import ai.protomolt.proto.grpc.profile.v1.Operation;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workspace.EnvProfileCredentialResolver;
import ai.protomolt.proto.grpc.workspace.ProfileCredentialResolver;
import ai.protomolt.proto.grpc.workspace.ProfileTlsConfigs;
import ai.protomolt.proto.grpc.workspace.v1.ApprovedTlsEndpoint;
import ai.protomolt.proto.grpc.workspace.v1.ClientCertificateMount;
import ai.protomolt.proto.grpc.workspace.v1.ProfileTlsConfig;
import ai.protomolt.proto.grpc.workspace.v1.TrustBundleMount;
import ai.protomolt.proto.inference.spi.EnvCredentialResolver;
import ai.protomolt.proto.repo.accession.external.ExternalOperationKeys;
import ai.protomolt.proto.repo.accession.external.ExternalProviderGateway;
import ai.protomolt.proto.repo.external.v1.ExecuteExternalOperationResponse;
import ai.protomolt.proto.repo.external.v1.ExternalBindingLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalEndpointSummary;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalProviderRefusal;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationIntent;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationProviderServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.v1.NodeAddress;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsServerCredentials;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit tests for {@link GrpcExternalProviderGateway}: CIDR policy enforcement, dynamic bearer
 * rotation, mutual TLS via {@link ProfileTlsConfigs}, method-policy approval refusal, and
 * {@code UpstreamStatus} credential-echo scrubbing.
 */
class GrpcExternalProviderGatewayTest {

    private static final String FP = "ab".repeat(32);
    private static final String SECRET_V1 = "SUPER_SECRET_PROVIDER_BEARER_V1";
    private static final String SECRET_V2 = "SUPER_SECRET_PROVIDER_BEARER_V2";
    private static final Timestamp TIME = Timestamp.newBuilder().setSeconds(1_770_000_000L).build();

    @Test
    void enforcesLoopbackCidrPolicyRotatesBearerCredentialsAndScrubsEchoedSecrets()
            throws Exception {
        try (LiveExternalProviderServer server =
                LiveExternalProviderServer.startPlaintext(SECRET_V1)) {
            AtomicReference<String> envToken = new AtomicReference<>(SECRET_V1);
            ServiceProfile profile = buildProfile(
                    new EndpointSpec(server.port(), Transport.TRANSPORT_PLAINTEXT, "env:EXT_TOKEN", "", ""),
                    false);
            ServiceEndpoint endpoint = profile.getEndpoints(0);
            var allowedBinding = new EnvProfileCredentialResolver.Binding(
                    profile.getName(),
                    endpoint.getName(),
                    endpoint.getHost(),
                    endpoint.getPort(),
                    endpoint.getTransport(),
                    endpoint.getCredentialRef());
            ProfileCredentialResolver resolver = new EnvProfileCredentialResolver(
                    Set.of(allowedBinding),
                    new EnvCredentialResolver(name -> "EXT_TOKEN".equals(name) ? envToken.get() : null));
            ExternalProviderGateway.OutboundAuthContext auth = outboundAuth(profile, endpoint);
            ExternalPublicationIntent intent = sampleIntent(auth.binding());
            String intentSha = ExternalOperationKeys.intentSha256(intent);

            // 1. Default OutboundChannelPolicy without loopback CIDR refuses before dialing.
            GrpcExternalProviderGateway lockedGateway =
                    new GrpcExternalProviderGateway(OutboundChannelPolicy.defaults(), resolver);
            ExternalProviderGateway.ProviderCallResult blocked = lockedGateway.execute(
                    new ExternalProviderGateway.ProviderCallRequest("op-1", intentSha, intent, auth));
            assertThat(blocked).isInstanceOf(ExternalProviderGateway.ProviderCallResult.Refused.class);
            assertThat(((ExternalProviderGateway.ProviderCallResult.Refused) blocked).diagnosticCode())
                    .isEqualTo("OUTBOUND_POLICY_REFUSED");
            assertThat(server.executeCalls.get()).isZero();

            assertThatThrownBy(() -> lockedGateway.queryStatus(
                            new ExternalProviderGateway.ProviderStatusQuery(
                                    "op-1", intentSha, intent, auth, false)))
                    .isInstanceOf(StatusRuntimeException.class)
                    .satisfies(err -> assertThat(Status.fromThrowable(err).getCode())
                            .isEqualTo(Status.Code.FAILED_PRECONDITION));
            assertThat(server.statusCalls.get()).isZero();

            // 2. Allowing 127.0.0.0/8 reaches the provider with Bearer SECRET_V1.
            OutboundChannelPolicy loopbackAllowed = OutboundAllowedCidrs.policy(
                    "127.0.0.0/8,::1/128", OutboundAllowedCidrs.ENVIRONMENT_VARIABLE);
            GrpcExternalProviderGateway gateway =
                    new GrpcExternalProviderGateway(loopbackAllowed, resolver);

            var ok = gateway.execute(
                    new ExternalProviderGateway.ProviderCallRequest("op-1", intentSha, intent, auth));
            assertThat(ok).isInstanceOf(ExternalProviderGateway.ProviderCallResult.Receipt.class);
            assertThat(server.lastAuthorizationHeader.get()).isEqualTo("Bearer " + SECRET_V1);

            // 3. Rotating the underlying env secret is picked up dynamically on the next call.
            server.expectedBearerToken.set(SECRET_V2);
            envToken.set(SECRET_V2);
            var statusOk = gateway.queryStatus(new ExternalProviderGateway.ProviderStatusQuery(
                    "op-1", intentSha, intent, auth, false));
            assertThat(statusOk)
                    .isInstanceOf(ExternalProviderGateway.ProviderStatusResult.Receipt.class);
            assertThat(server.lastAuthorizationHeader.get()).isEqualTo("Bearer " + SECRET_V2);

            // 4. When the provider rejects and echoes the presented bearer token in status text
            //    and trailers, UpstreamStatus strips the message so zero secret bytes leak.
            server.expectedBearerToken.set("ROTATED_SERVER_ONLY");
            var authRefused = gateway.execute(
                    new ExternalProviderGateway.ProviderCallRequest("op-2", intentSha, intent, auth));
            assertThat(authRefused)
                    .isInstanceOf(ExternalProviderGateway.ProviderCallResult.Refused.class);
            var refused = (ExternalProviderGateway.ProviderCallResult.Refused) authRefused;
            assertThat(refused.diagnosticCode()).isEqualTo("ENDPOINT_UNAUTHENTICATED");
            assertThat(refused.diagnosticMessage()).doesNotContain(SECRET_V2);

            assertThatThrownBy(() -> gateway.queryStatus(
                            new ExternalProviderGateway.ProviderStatusQuery(
                                    "op-2", intentSha, intent, auth, false)))
                    .isInstanceOf(StatusRuntimeException.class)
                    .satisfies(err -> {
                        assertThat(Status.fromThrowable(err).getCode())
                                .isEqualTo(Status.Code.UNAUTHENTICATED);
                        assertThat(err.getMessage()).doesNotContain(SECRET_V2);
                    });
        }
    }

    @Test
    void executesAndQueriesOverMutualTlsAndHonorsMethodApprovalAndStructuredRefusals(
            @TempDir Path pkiDir) throws Exception {
        MiniPki pki = new MiniPki(pkiDir);
        MiniPki.Pem ca = pki.authority("test-ca");
        MiniPki.Pem serverCert = pki.leaf("provider-server", "test-ca", "san=ip:127.0.0.1");
        MiniPki.Pem clientCert = pki.leaf("repo-client", "test-ca", null);

        var serverTls = TlsServerCredentials.newBuilder()
                .keyManager(serverCert.cert().toFile(), serverCert.key().toFile())
                .trustManager(ca.cert().toFile())
                .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
                .build();

        try (LiveExternalProviderServer server =
                LiveExternalProviderServer.startTls(SECRET_V1, serverTls)) {
            ServiceProfile mtlsProfile = buildProfile(
                    new EndpointSpec(
                            server.port(),
                            Transport.TRANSPORT_TLS,
                            "env:MTLS_TOKEN",
                            "provider-ca",
                            "repo-mtls-client"),
                    false);
            ServiceEndpoint endpoint = mtlsProfile.getEndpoints(0);

            ProfileTlsConfig tlsConfig = ProfileTlsConfig.newBuilder()
                    .setRootDirectory(pkiDir.toString())
                    .addTrustBundles(TrustBundleMount.newBuilder()
                            .setRef("provider-ca")
                            .setBundlePath(ca.cert().getFileName().toString()))
                    .addClientCertificates(ClientCertificateMount.newBuilder()
                            .setRef("repo-mtls-client")
                            .setCertificateChainPath(clientCert.cert().getFileName().toString())
                            .setPrivateKeyPath(clientCert.key().getFileName().toString()))
                    .addBindings(ApprovedTlsEndpoint.newBuilder()
                            .setProfile(mtlsProfile.getName())
                            .setEndpoint(endpoint.getName())
                            .setHost(endpoint.getHost())
                            .setPort(endpoint.getPort())
                            .setTrustRef("provider-ca")
                            .setClientCertificateRef("repo-mtls-client"))
                    .build();
            var bearer = new EnvProfileCredentialResolver(
                    Set.of(new EnvProfileCredentialResolver.Binding(
                            mtlsProfile.getName(),
                            endpoint.getName(),
                            endpoint.getHost(),
                            endpoint.getPort(),
                            endpoint.getTransport(),
                            endpoint.getCredentialRef())),
                    new EnvCredentialResolver(name -> "MTLS_TOKEN".equals(name) ? SECRET_V1 : null));
            ProfileCredentialResolver combined = ProfileCredentialResolver.withTls(
                    bearer, ProfileTlsConfigs.toResolver(tlsConfig, pkiDir));

            OutboundChannelPolicy loopback = OutboundAllowedCidrs.policy(
                    "127.0.0.0/8,::1/128", OutboundAllowedCidrs.ENVIRONMENT_VARIABLE);
            GrpcExternalProviderGateway gateway =
                    new GrpcExternalProviderGateway(loopback, combined);

            ExternalProviderGateway.OutboundAuthContext auth = outboundAuth(mtlsProfile, endpoint);
            ExternalPublicationIntent intent = sampleIntent(auth.binding());
            String intentSha = ExternalOperationKeys.intentSha256(intent);

            var receipt = gateway.execute(new ExternalProviderGateway.ProviderCallRequest(
                    "op-mtls-1", intentSha, intent, auth));
            assertThat(receipt).isInstanceOf(ExternalProviderGateway.ProviderCallResult.Receipt.class);

            var noOutcome = gateway.queryStatus(new ExternalProviderGateway.ProviderStatusQuery(
                    "op-unknown", intentSha, intent, auth, false));
            assertThat(noOutcome)
                    .isInstanceOf(
                            ExternalProviderGateway.ProviderStatusResult.NoRecordedOutcome.class);

            server.nextExecuteBehavior = req -> ExecuteExternalOperationResponse.newBuilder()
                    .setRefused(ExternalProviderRefusal.newBuilder()
                            .setDiagnosticCode("READ_ONLY_NAMESPACE")
                            .setDiagnosticMessage("Namespace is frozen"))
                    .build();
            var structuredRefusal = gateway.execute(new ExternalProviderGateway.ProviderCallRequest(
                    "op-mtls-2", intentSha, intent, auth));
            assertThat(structuredRefusal)
                    .isEqualTo(new ExternalProviderGateway.ProviderCallResult.Refused(
                            "READ_ONLY_NAMESPACE", "Namespace is frozen"));

            // MethodPolicy requiring interactive approval refuses locally without dialing.
            int callsBefore = server.executeCalls.get();
            ServiceProfile approvalProfile = buildProfile(
                    new EndpointSpec(
                            server.port(),
                            Transport.TRANSPORT_TLS,
                            "env:MTLS_TOKEN",
                            "provider-ca",
                            "repo-mtls-client"),
                    true);
            var approvalAuth = outboundAuth(approvalProfile, approvalProfile.getEndpoints(0));
            var approvalRefused = gateway.execute(new ExternalProviderGateway.ProviderCallRequest(
                    "op-approval", intentSha, intent, approvalAuth));
            assertThat(approvalRefused)
                    .isInstanceOf(ExternalProviderGateway.ProviderCallResult.Refused.class);
            assertThat(((ExternalProviderGateway.ProviderCallResult.Refused) approvalRefused)
                            .diagnosticCode())
                    .isEqualTo("METHOD_APPROVAL_REQUIRED");
            assertThat(server.executeCalls.get()).isEqualTo(callsBefore);
        }
    }

    private record EndpointSpec(
            int port,
            Transport transport,
            String credRef,
            String trustRef,
            String clientCertRef) {
    }

    private static ServiceProfile buildProfile(EndpointSpec spec, boolean approvalRequired) {
        ServiceEndpoint.Builder ep = ServiceEndpoint.newBuilder()
                .setName("ingest")
                .setHost("127.0.0.1")
                .setPort(spec.port())
                .setTransport(spec.transport())
                .setCredentialRef(spec.credRef())
                .setTrustRef(spec.trustRef())
                .setClientCertificateRef(spec.clientCertRef());
        MethodPolicy.Builder policy = MethodPolicy.newBuilder()
                .setMethod(ExternalPublicationProviderServiceGrpc.SERVICE_NAME
                        + "/ExecuteExternalOperation")
                .addOperation(Operation.OPERATION_MUTATING)
                .setDeadline(Duration.newBuilder().setSeconds(5))
                .setApprovalRequired(approvalRequired);
        return ServiceProfile.newBuilder()
                .setName("search-profile-v1")
                .addEndpoints(ep)
                .setSchemaSource(SchemaSource.newBuilder()
                        .setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                        .setSourceRef("registry://descriptors/search-profile-v1")
                        .setDescriptorFingerprint(FP)
                        .setDescriptorArtifactRef(FP))
                .setHealthProbe(HealthProbe.newBuilder()
                        .setMethod("grpc.health.v1.Health/Check")
                        .setService(ExternalPublicationProviderServiceGrpc.SERVICE_NAME)
                        .setTimeout(Duration.newBuilder().setSeconds(2))
                        .setEnabled(true))
                .addMethodPolicies(policy)
                .setDescription("Test external provider profile")
                .build();
    }

    private static ExternalProviderGateway.OutboundAuthContext outboundAuth(
            ServiceProfile profile, ServiceEndpoint endpoint) {
        ExternalSystemBinding binding = ExternalSystemBinding.newBuilder()
                .setBindingId("rust-search")
                .setAccountId("acct-gw")
                .setBindingRevision(1L)
                .setProvider("managed-search")
                .setServiceProfileId(profile.getName())
                .setServiceEndpointId(endpoint.getName())
                .setDataset("corpus-main")
                .setNamespace("ns-alpha")
                .setContractVersion("managed-search/v1")
                .setEndpointSummary(ExternalEndpointSummary.newBuilder()
                        .setHost(endpoint.getHost())
                        .setPort(endpoint.getPort())
                        .setTlsEnabled(endpoint.getTransport() == Transport.TRANSPORT_TLS))
                .setLifecycle(ExternalBindingLifecycle.EXTERNAL_BINDING_LIFECYCLE_ACTIVE)
                .setRetentionPolicy(ExternalRetentionPolicy.EXTERNAL_RETENTION_POLICY_RETAIN_HISTORY)
                .setRequiredIdentityProof(ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_RECEIPT)
                .setCreatedAt(TIME)
                .build();
        return new ExternalProviderGateway.OutboundAuthContext(
                binding, profile, endpoint, new Metadata(), "cc".repeat(32));
    }

    private static ExternalPublicationIntent sampleIntent(ExternalSystemBinding binding) {
        NodeAddress source = NodeAddress.newBuilder()
                .setAccountId(binding.getAccountId())
                .setGraphId("intake:" + binding.getAccountId())
                .setGraphAddressId("ds-sources")
                .setDocId("doc-1")
                .build();
        return ExternalPublicationIntent.newBuilder()
                .setEncodingVersion(1)
                .setAccountId(binding.getAccountId())
                .setSourceAddress(source)
                .setSourceRevision(1L)
                .setBindingId(binding.getBindingId())
                .setBindingRevision(binding.getBindingRevision())
                .setAction(ExternalPublicationAction.EXTERNAL_PUBLICATION_ACTION_PUBLISH)
                .setExternalObjectId("ext:doc-1")
                .build();
    }

    private static final class MiniPki {
        private static final String PASS = "test-only-pass";
        private final Path dir;

        record Pem(Path cert, Path key) {}

        MiniPki(Path dir) {
            this.dir = dir;
        }

        Pem authority(String name) throws Exception {
            Path store = dir.resolve(name + ".p12");
            run("-genkeypair", "-alias", name, "-keyalg", "EC", "-groupname", "secp256r1",
                    "-dname", "CN=" + name, "-ext", "bc:c", "-validity", "2",
                    "-keystore", store.toString(), "-storetype", "PKCS12", "-storepass", PASS);
            Path cert = dir.resolve(name + ".pem");
            run("-exportcert", "-rfc", "-alias", name, "-file", cert.toString(),
                    "-keystore", store.toString(), "-storepass", PASS);
            return new Pem(cert, exportKey(store, name));
        }

        Pem leaf(String name, String issuer, String san) throws Exception {
            Path store = dir.resolve(name + ".p12");
            run("-genkeypair", "-alias", name, "-keyalg", "EC", "-groupname", "secp256r1",
                    "-dname", "CN=" + name, "-validity", "2",
                    "-keystore", store.toString(), "-storetype", "PKCS12", "-storepass", PASS);
            Path csr = dir.resolve(name + ".csr");
            run("-certreq", "-alias", name, "-file", csr.toString(),
                    "-keystore", store.toString(), "-storepass", PASS);
            Path cert = dir.resolve(name + ".pem");
            List<String> args = new ArrayList<>(List.of(
                    "-gencert", "-rfc", "-alias", issuer, "-infile", csr.toString(),
                    "-outfile", cert.toString(), "-validity", "2",
                    "-keystore", dir.resolve(issuer + ".p12").toString(), "-storepass", PASS));
            if (san != null) {
                args.add("-ext");
                args.add(san);
            }
            run(args.toArray(String[]::new));
            return new Pem(cert, exportKey(store, name));
        }

        private Path exportKey(Path store, String alias) throws Exception {
            KeyStore ks = KeyStore.getInstance("PKCS12");
            try (var in = Files.newInputStream(store)) {
                ks.load(in, PASS.toCharArray());
            }
            PrivateKey key = (PrivateKey) ks.getKey(alias, PASS.toCharArray());
            Path file = dir.resolve(alias + ".key");
            Files.writeString(
                    file,
                    "-----BEGIN PRIVATE KEY-----\n"
                            + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII))
                                    .encodeToString(key.getEncoded())
                            + "\n-----END PRIVATE KEY-----\n",
                    StandardCharsets.US_ASCII);
            return file;
        }

        private static void run(String... args) throws Exception {
            List<String> cmd = new ArrayList<>();
            cmd.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
            cmd.add("-noprompt");
            cmd.addAll(List.of(args));
            Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            String out = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            if (!proc.waitFor(60, TimeUnit.SECONDS) || proc.exitValue() != 0) {
                throw new IllegalStateException("keytool failed: " + out);
            }
        }
    }
}
