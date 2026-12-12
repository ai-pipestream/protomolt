package ai.protomolt.proto.parse.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workspace.FileProfileTlsResolver;
import ai.protomolt.proto.grpc.workspace.ProfileTlsConfigs;
import ai.protomolt.proto.grpc.workspace.v1.ApprovedTlsEndpoint;
import ai.protomolt.proto.grpc.workspace.v1.ClientCertificateMount;
import ai.protomolt.proto.grpc.workspace.v1.ProfileTlsConfig;
import ai.protomolt.proto.grpc.workspace.v1.TrustBundleMount;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsServerCredentials;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies parser registration from service profiles across plaintext, system-trust TLS,
 * and host-resolved mTLS endpoints, plus eager startup refusals for invalid TLS reference
 * bindings without leaking PEM or private-key bytes.
 */
class ParserProfileDiscoveryTest {

    @TempDir
    static Path profileRoot;

    static ParserTlsTestPki pki;
    static Server parserServer;
    static int parserPort;
    static Server tlsServer;
    static int tlsPort;
    static Server mtlsServer;
    static int mtlsPort;
    static final AtomicBoolean tlsHandshakeSeen = new AtomicBoolean();
    static final AtomicReference<String> mtlsPeerSubject = new AtomicReference<>();

    @BeforeAll
    static void boot() throws Exception {
        pki = ParserTlsTestPki.issue(profileRoot.resolve("pki"));
        parserServer = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new FakeParserPlugin("profiled", "2.0"))
                .build()
                .start();
        parserPort = parserServer.getPort();

        tlsServer = Grpc.newServerBuilderForPort(0, TlsServerCredentials.newBuilder()
                        .keyManager(pki.serverCertPem().toFile(), pki.serverKeyPem().toFile())
                        .build())
                .addService(ServerInterceptors.intercept(
                        new FakeParserPlugin("system-tls", "2.1"),
                        new ServerInterceptor() {
                            @Override
                            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                                    ServerCall<ReqT, RespT> call,
                                    Metadata headers,
                                    ServerCallHandler<ReqT, RespT> next) {
                                tlsHandshakeSeen.set(
                                        call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION) != null);
                                return next.startCall(call, headers);
                            }
                        }))
                .build()
                .start();
        tlsPort = tlsServer.getPort();

        mtlsServer = Grpc.newServerBuilderForPort(0, TlsServerCredentials.newBuilder()
                        .keyManager(pki.serverCertPem().toFile(), pki.serverKeyPem().toFile())
                        .trustManager(pki.caCertPem().toFile())
                        .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
                        .build())
                .addService(ServerInterceptors.intercept(
                        new FakeParserPlugin("mtls-parser", "3.0"),
                        new ServerInterceptor() {
                            @Override
                            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                                    ServerCall<ReqT, RespT> call,
                                    Metadata headers,
                                    ServerCallHandler<ReqT, RespT> next) {
                                SSLSession session =
                                        call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
                                try {
                                    X509Certificate peer =
                                            (X509Certificate) session.getPeerCertificates()[0];
                                    mtlsPeerSubject.set(peer.getSubjectX500Principal().getName());
                                } catch (SSLPeerUnverifiedException e) {
                                    mtlsPeerSubject.set(null);
                                }
                                return next.startCall(call, headers);
                            }
                        }))
                .build()
                .start();
        mtlsPort = mtlsServer.getPort();
    }

    @AfterAll
    static void shutdown() {
        if (parserServer != null) {
            parserServer.shutdownNow();
        }
        if (tlsServer != null) {
            tlsServer.shutdownNow();
        }
        if (mtlsServer != null) {
            mtlsServer.shutdownNow();
        }
    }

    static SchemaSource reflectionSource() {
        return SchemaSource.newBuilder()
                .setKind(SourceKind.SOURCE_KIND_REFLECTION)
                .setSourceRef("127.0.0.1:" + parserPort)
                .setDescriptorFingerprint("a".repeat(64))
                .setDescriptorArtifactRef("descriptors/parser-plugin-v1")
                .build();
    }

    @Test
    void aSavedProfileRegistersItsParserAndTheRegistryDialsIt() throws Exception {
        FileSystemServiceProfileRepository profiles =
                new FileSystemServiceProfileRepository(profileRoot.resolve("ok"));
        profiles.save(ServiceProfile.newBuilder()
                .setName("profiled")
                .setDescription("the fleet parser this profile registers")
                .setSchemaSource(reflectionSource())
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("local")
                        .setHost("127.0.0.1")
                        .setPort(parserPort)
                        .setTransport(Transport.TRANSPORT_PLAINTEXT))
                .build());

        try (ParserRegistry registry = ParserRegistry.fromProfiles(profiles, "local")) {
            assertThat(registry.parserNames()).containsExactly("profiled");
            ParserClient client = registry.lookup("profiled").orElseThrow();
            assertThat(client.info().getParserName()).isEqualTo("profiled");
            assertThat(client.info().getParserVersion()).isEqualTo("2.0");
        }
    }

    @Test
    void aProfileWithoutTheNamedEndpointIsRejectedByName() throws Exception {
        FileSystemServiceProfileRepository profiles =
                new FileSystemServiceProfileRepository(profileRoot.resolve("missing-endpoint"));
        profiles.save(ServiceProfile.newBuilder()
                .setName("lonely")
                .setSchemaSource(reflectionSource())
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("production")
                        .setHost("parser.internal")
                        .setPort(9090)
                        .setTransport(Transport.TRANSPORT_PLAINTEXT))
                .build());
        assertThatThrownBy(() -> ParserRegistry.fromProfiles(profiles, "local"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("lonely")
                .hasMessageContaining("local");
    }

    @Test
    void aTlsProfileWithNoRefsBuildsASystemTrustTlsChannel() throws Exception {
        FileSystemServiceProfileRepository profiles =
                new FileSystemServiceProfileRepository(profileRoot.resolve("tls-no-refs"));
        profiles.save(ServiceProfile.newBuilder()
                .setName("system-tls")
                .setSchemaSource(reflectionSource())
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("local")
                        .setHost("127.0.0.1")
                        .setPort(tlsPort)
                        .setTransport(Transport.TRANSPORT_TLS))
                .build());

        try (ParserRegistry registry = ParserRegistry.fromProfiles(profiles, "local")) {
            assertThat(registry.parserNames()).containsExactly("system-tls");
            ParserClient client = registry.lookup("system-tls").orElseThrow();
            // The private test CA is not in the JVM system trust store, so a TLS handshake
            // rejects the untrusted server certificate instead of downgrading to plaintext.
            assertThatThrownBy(client::info)
                    .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
                        assertThat(allMessages(failure)).anyMatch(msg ->
                                msg.contains("SSL")
                                        || msg.contains("CertPath")
                                        || msg.contains("certificate"));
                    });
        }
    }

    @Test
    void aTlsProfileWithTrustAndClientCertificateRefsDialsMtlsThroughFileProfileTlsResolver()
            throws Exception {
        mtlsPeerSubject.set(null);
        Path dir = profileRoot.resolve("mtls-ok");
        FileSystemServiceProfileRepository profiles =
                new FileSystemServiceProfileRepository(dir.resolve("profiles"));
        profiles.save(ServiceProfile.newBuilder()
                .setName("mtls-parser")
                .setSchemaSource(reflectionSource())
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("mtls")
                        .setHost("127.0.0.1")
                        .setPort(mtlsPort)
                        .setTransport(Transport.TRANSPORT_TLS)
                        .setTrustRef(ParserTlsTestPki.TRUST_REF)
                        .setClientCertificateRef(ParserTlsTestPki.CLIENT_CERT_REF))
                .build());

        Path tlsConfigFile = pki.writeMtlsConfig(
                dir.resolve("profile-tls.json"), "mtls-parser", "mtls", mtlsPort);
        FileProfileTlsResolver resolver = ProfileTlsConfigs.loadResolver(tlsConfigFile);

        try (ParserRegistry registry = ParserRegistry.fromProfiles(profiles, "mtls", resolver)) {
            assertThat(registry.parserNames()).containsExactly("mtls-parser");
            ParserClient client = registry.lookup("mtls-parser").orElseThrow();
            assertThat(client.info().getParserName()).isEqualTo("mtls-parser");
            assertThat(client.info().getParserVersion()).isEqualTo("3.0");
            assertThat(mtlsPeerSubject.get()).isEqualTo(ParserTlsTestPki.CLIENT_CN);
        }
    }

    @Test
    void refsOnAPlaintextProfileAreRefusedAtConstruction() throws Exception {
        Path dir = profileRoot.resolve("plaintext-with-refs");
        Path tlsConfigFile = pki.writeMtlsConfig(
                dir.resolve("profile-tls.json"), "bad-plaintext", "local", mtlsPort);
        FileProfileTlsResolver resolver = ProfileTlsConfigs.loadResolver(tlsConfigFile);

        FileSystemServiceProfileRepository trustOnPlaintext =
                new FileSystemServiceProfileRepository(dir.resolve("trust-profiles"));
        trustOnPlaintext.save(ServiceProfile.newBuilder()
                .setName("bad-plaintext")
                .setSchemaSource(reflectionSource())
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("local")
                        .setHost("127.0.0.1")
                        .setPort(parserPort)
                        .setTransport(Transport.TRANSPORT_PLAINTEXT)
                        .setTrustRef(ParserTlsTestPki.TRUST_REF))
                .build());

        assertThatThrownBy(() -> ParserRegistry.fromProfiles(trustOnPlaintext, "local", resolver))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bad-plaintext")
                .hasMessageContaining(ParserTlsTestPki.TRUST_REF)
                .hasMessageContaining("unsupported-transport")
                .hasMessageContaining("trust and client-certificate references need TLS transport");

        FileSystemServiceProfileRepository clientCertOnPlaintext =
                new FileSystemServiceProfileRepository(dir.resolve("client-profiles"));
        clientCertOnPlaintext.save(ServiceProfile.newBuilder()
                .setName("bad-plaintext-client")
                .setSchemaSource(reflectionSource())
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("local")
                        .setHost("127.0.0.1")
                        .setPort(parserPort)
                        .setTransport(Transport.TRANSPORT_PLAINTEXT)
                        .setClientCertificateRef(ParserTlsTestPki.CLIENT_CERT_REF))
                .build());

        assertThatThrownBy(() ->
                        ParserRegistry.fromProfiles(clientCertOnPlaintext, "local", resolver))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bad-plaintext-client")
                .hasMessageContaining(ParserTlsTestPki.CLIENT_CERT_REF)
                .hasMessageContaining("unsupported-transport")
                .hasMessageContaining("trust and client-certificate references need TLS transport");
    }

    @Test
    void refsWithNoResolverAreRefusedAtConstruction() throws Exception {
        FileSystemServiceProfileRepository profiles =
                new FileSystemServiceProfileRepository(profileRoot.resolve("refs-no-resolver"));
        profiles.save(ServiceProfile.newBuilder()
                .setName("needs-resolver")
                .setSchemaSource(reflectionSource())
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("mtls")
                        .setHost("127.0.0.1")
                        .setPort(mtlsPort)
                        .setTransport(Transport.TRANSPORT_TLS)
                        .setTrustRef(ParserTlsTestPki.TRUST_REF)
                        .setClientCertificateRef(ParserTlsTestPki.CLIENT_CERT_REF))
                .build());

        assertThatThrownBy(() -> ParserRegistry.fromProfiles(profiles, "mtls"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("needs-resolver")
                .hasMessageContaining(ParserTlsTestPki.TRUST_REF)
                .hasMessageContaining(ParserTlsTestPki.CLIENT_CERT_REF)
                .hasMessageContaining("unsupported-transport")
                .hasMessageContaining(
                        "custom trust and client-certificate references need a configured TLS resolver");
    }

    @Test
    void unreadableAndMalformedRefsFailAtConstructionWithoutLeakingPemOrKeyBytes()
            throws Exception {
        Path dir = profileRoot.resolve("broken-pems");
        Files.createDirectories(dir);
        FileSystemServiceProfileRepository profiles =
                new FileSystemServiceProfileRepository(dir.resolve("profiles"));
        profiles.save(ServiceProfile.newBuilder()
                .setName("broken-tls-parser")
                .setSchemaSource(reflectionSource())
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName("mtls")
                        .setHost("127.0.0.1")
                        .setPort(mtlsPort)
                        .setTransport(Transport.TRANSPORT_TLS)
                        .setTrustRef(ParserTlsTestPki.TRUST_REF)
                        .setClientCertificateRef(ParserTlsTestPki.CLIENT_CERT_REF))
                .build());

        // 1. Unreadable / missing PEM file fails eagerly at ParserRegistry.fromProfiles
        FileProfileTlsResolver missingFileResolver = ProfileTlsConfigs.toResolver(
                ProfileTlsConfig.newBuilder()
                        .setRootDirectory(dir.toString())
                        .addTrustBundles(TrustBundleMount.newBuilder()
                                .setRef(ParserTlsTestPki.TRUST_REF)
                                .setBundlePath("nonexistent-ca.pem"))
                        .addClientCertificates(ClientCertificateMount.newBuilder()
                                .setRef(ParserTlsTestPki.CLIENT_CERT_REF)
                                .setCertificateChainPath(pki.clientCertPem().toString())
                                .setPrivateKeyPath(pki.clientKeyPem().toString()))
                        .addBindings(ApprovedTlsEndpoint.newBuilder()
                                .setProfile("broken-tls-parser")
                                .setEndpoint("mtls")
                                .setHost("127.0.0.1")
                                .setPort(mtlsPort)
                                .setTrustRef(ParserTlsTestPki.TRUST_REF)
                                .setClientCertificateRef(ParserTlsTestPki.CLIENT_CERT_REF))
                        .build(),
                dir);

        assertThatThrownBy(() ->
                        ParserRegistry.fromProfiles(profiles, "mtls", missingFileResolver))
                .isInstanceOfSatisfying(IllegalArgumentException.class, failure -> {
                    assertThat(failure.getMessage())
                            .contains("broken-tls-parser")
                            .contains(ParserTlsTestPki.TRUST_REF)
                            .contains(ParserTlsTestPki.CLIENT_CERT_REF)
                            .contains("credential-unavailable")
                            .doesNotContain("nonexistent-ca.pem")
                            .doesNotContain("BEGIN")
                            .doesNotContain(pki.clientKeyBodyLine());
                });

        // 2. Malformed private key PEM fails eagerly without leaking PEM or key bytes anywhere
        String canaryKeyBytes = "SENSITIVE_PRIVATE_KEY_PAYLOAD_DO_NOT_LOG";
        Path malformedKey = Files.writeString(
                dir.resolve("malformed.key"),
                "-----BEGIN PRIVATE KEY-----\n" + canaryKeyBytes + "\n-----END PRIVATE KEY-----\n",
                StandardCharsets.US_ASCII);
        FileProfileTlsResolver malformedKeyResolver = ProfileTlsConfigs.toResolver(
                ProfileTlsConfig.newBuilder()
                        .setRootDirectory(dir.toString())
                        .addTrustBundles(TrustBundleMount.newBuilder()
                                .setRef(ParserTlsTestPki.TRUST_REF)
                                .setBundlePath(pki.caCertPem().toString()))
                        .addClientCertificates(ClientCertificateMount.newBuilder()
                                .setRef(ParserTlsTestPki.CLIENT_CERT_REF)
                                .setCertificateChainPath(pki.clientCertPem().toString())
                                .setPrivateKeyPath(malformedKey.toString()))
                        .addBindings(ApprovedTlsEndpoint.newBuilder()
                                .setProfile("broken-tls-parser")
                                .setEndpoint("mtls")
                                .setHost("127.0.0.1")
                                .setPort(mtlsPort)
                                .setTrustRef(ParserTlsTestPki.TRUST_REF)
                                .setClientCertificateRef(ParserTlsTestPki.CLIENT_CERT_REF))
                        .build(),
                dir);

        assertThatThrownBy(() ->
                        ParserRegistry.fromProfiles(profiles, "mtls", malformedKeyResolver))
                .isInstanceOfSatisfying(IllegalArgumentException.class, failure -> {
                    assertThat(failure.getMessage())
                            .contains("broken-tls-parser")
                            .contains(ParserTlsTestPki.CLIENT_CERT_REF)
                            .contains("credential-unavailable")
                            .doesNotContain("malformed.key");
                    for (String msg : allMessages(failure)) {
                        assertThat(msg)
                                .doesNotContain(canaryKeyBytes)
                                .doesNotContain("BEGIN PRIVATE KEY")
                                .doesNotContain(pki.clientKeyBodyLine());
                    }
                });
    }

    private static List<String> allMessages(Throwable root) {
        List<String> messages = new ArrayList<>();
        Set<Throwable> visited =
                java.util.Collections.newSetFromMap(new IdentityHashMap<>());
        collectMessages(root, visited, messages);
        return messages;
    }

    private static void collectMessages(
            Throwable current, Set<Throwable> visited, List<String> out) {
        if (current == null || !visited.add(current)) {
            return;
        }
        if (current.getMessage() != null) {
            out.add(current.getMessage());
        }
        collectMessages(current.getCause(), visited, out);
        for (Throwable suppressed : current.getSuppressed()) {
            collectMessages(suppressed, visited, out);
        }
    }
}
