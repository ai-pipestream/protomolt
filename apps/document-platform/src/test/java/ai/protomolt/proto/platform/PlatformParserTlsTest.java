package ai.protomolt.proto.platform;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.composer.ComposerException;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workspace.v1.ApprovedTlsEndpoint;
import ai.protomolt.proto.grpc.workspace.v1.ClientCertificateMount;
import ai.protomolt.proto.grpc.workspace.v1.ProfileTlsConfig;
import ai.protomolt.proto.grpc.workspace.v1.TrustBundleMount;
import ai.protomolt.proto.parse.plugin.v1.DocumentClaims;
import ai.protomolt.proto.parse.plugin.v1.GetParserInfoRequest;
import ai.protomolt.proto.parse.plugin.v1.GetParserInfoResponse;
import ai.protomolt.proto.parse.plugin.v1.ParseOptions;
import ai.protomolt.proto.parse.plugin.v1.ParseRequest;
import ai.protomolt.proto.parse.plugin.v1.ParseResponse;
import ai.protomolt.proto.parse.plugin.v1.ParsedPage;
import ai.protomolt.proto.parse.plugin.v1.ParserOutput;
import ai.protomolt.proto.parse.plugin.v1.ParserPluginServiceGrpc;
import ai.protomolt.proto.parse.v1.ParseCoordinatorServiceGrpc;
import ai.protomolt.proto.parse.v1.ParseDocumentRequest;
import ai.protomolt.proto.parse.v1.ParseDocumentResponse;
import ai.protomolt.proto.repo.v1.Blob;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.ParseStatus;
import ai.protomolt.proto.repo.v1.ParserDocument;
import ai.protomolt.proto.repo.v2.Accession;
import ai.protomolt.proto.repo.v2.DocumentManifest;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentRequest;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentResponse;
import com.google.protobuf.ByteString;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import com.google.protobuf.util.JsonFormat;
import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.TlsServerCredentials;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies {@code PROTOMOLT_PROFILE_TLS_CONFIG} wiring in {@link DocumentPlatformConfig}
 * and {@link DocumentPlatform}: a mounted {@code parse} role dials an mTLS parser service
 * profile end to end, and refuses startup when the profile TLS configuration is missing or
 * unreadable.
 */
class PlatformParserTlsTest {

    private static final String PARSER_NAME = "platform-mtls-parser";
    private static final String ENDPOINT_NAME = "mtls";
    private static final String TRUST_REF = "tls:platform-ca";
    private static final String CLIENT_REF = "tls:platform-client";
    private static final String CLIENT_CN = "CN=document-platform-parse-client";
    private static final String RULES_JSON = """
            [{"ruleId": "r-txt", "when": "mime_type == 'text/plain'", "parserName": "platform-mtls-parser", "priority": 1}]
            """;
    private static final NodeAddress ADDRESS = NodeAddress.newBuilder()
            .setDocId("doc-platform-tls")
            .setGraphAddressId("ds-1")
            .setAccountId("acct-platform")
            .setGraphId("intake:acct-platform")
            .build();

    @TempDir
    static Path tempRoot;

    static Path caCert;
    static Path serverCert;
    static Path serverKey;
    static Path clientCert;
    static Path clientKey;
    static Server repoServer;
    static int repoPort;
    static Server mtlsParserServer;
    static int mtlsParserPort;
    static final AtomicReference<String> observedClientSubject = new AtomicReference<>();
    static final AtomicReference<SaveDocumentRequest> lastSave = new AtomicReference<>();

    @BeforeAll
    static void startFixtures() throws Exception {
        issuePki(tempRoot.resolve("pki"));

        byte[] payload = "hello from document platform over mTLS".getBytes(StandardCharsets.UTF_8);
        Document seeded = Document.newBuilder()
                .setDocId(ADDRESS.getDocId())
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(ADDRESS.getAccountId())
                        .setDatasourceId(ADDRESS.getGraphAddressId()))
                .setBlobBag(BlobBag.newBuilder()
                        .setBlob(Blob.newBuilder()
                                .setBlobId("b1")
                                .setData(ByteString.copyFrom(payload))
                                .setMimeType("text/plain")
                                .setFilename("note.txt")
                                .setSizeBytes(payload.length)))
                .build();

        repoServer = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new DocumentServiceGrpc.DocumentServiceImplBase() {
                    @Override
                    public void getDocument(
                            GetDocumentRequest request,
                            StreamObserver<GetDocumentResponse> observer) {
                        observer.onNext(GetDocumentResponse.newBuilder()
                                .setDocument(seeded)
                                .setManifest(DocumentManifest.newBuilder()
                                        .setAddress(request.getAddress())
                                        .setRevision(1))
                                .build());
                        observer.onCompleted();
                    }

                    @Override
                    public void saveDocument(
                            SaveDocumentRequest request,
                            StreamObserver<SaveDocumentResponse> observer) {
                        lastSave.set(request);
                        observer.onNext(SaveDocumentResponse.newBuilder()
                                .setAccession(Accession.newBuilder()
                                        .setAddress(request.getTarget().getAddress())
                                        .setRevision(2))
                                .build());
                        observer.onCompleted();
                    }
                })
                .build()
                .start();
        repoPort = repoServer.getPort();

        mtlsParserServer = Grpc.newServerBuilderForPort(0, TlsServerCredentials.newBuilder()
                        .keyManager(serverCert.toFile(), serverKey.toFile())
                        .trustManager(caCert.toFile())
                        .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
                        .build())
                .addService(ServerInterceptors.intercept(new StubParserPlugin(),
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
                                    observedClientSubject.set(
                                            peer.getSubjectX500Principal().getName());
                                } catch (SSLPeerUnverifiedException e) {
                                    observedClientSubject.set(null);
                                }
                                return next.startCall(call, headers);
                            }
                        }))
                .build()
                .start();
        mtlsParserPort = mtlsParserServer.getPort();
    }

    @AfterAll
    static void stopFixtures() {
        if (mtlsParserServer != null) {
            mtlsParserServer.shutdownNow();
        }
        if (repoServer != null) {
            repoServer.shutdownNow();
        }
    }

    @Test
    void documentPlatformLoadsProfileTlsConfigAndDialsMtlsParserProfile() throws Exception {
        observedClientSubject.set(null);
        lastSave.set(null);
        Path dir = tempRoot.resolve("platform-ok");
        Path profilesDir = writeMtlsProfile(dir.resolve("profiles"));
        Path tlsConfigFile = writeTlsConfig(dir.resolve("profile-tls.json"));

        DocumentPlatformConfig config = parseNodeConfig(
                profilesDir,
                Map.of(
                        "PROTOMOLT_REPO_TARGET", "127.0.0.1:" + repoPort,
                        "PROTOMOLT_GRPC_ALLOWED_CIDRS", "127.0.0.0/8,::1/128",
                        DocumentPlatformConfig.ENV_PROFILE_TLS_CONFIG,
                        " " + tlsConfigFile + " "));
        assertThat(config.profileTlsConfig()).isEqualTo(tlsConfigFile);

        try (DocumentPlatform platform = DocumentPlatform.start(config, null)) {
            ManagedChannel channel = NettyChannelBuilder
                    .forAddress("127.0.0.1", platform.parsePort())
                    .usePlaintext()
                    .build();
            try {
                ParseDocumentResponse response = ParseCoordinatorServiceGrpc
                        .newBlockingStub(channel)
                        .parseDocument(ParseDocumentRequest.newBuilder()
                                .setAddress(ADDRESS)
                                .build());
                assertThat(response.getParserResultsMap()).containsKey(PARSER_NAME);
                assertThat(response.getParserResultsMap().get(PARSER_NAME).getStatus())
                        .isEqualTo(ParseStatus.PARSE_STATUS_OK);
                assertThat(response.getSearchMetadataFold().getWinnersMap())
                        .containsEntry("title", PARSER_NAME);
                assertThat(lastSave.get()).isNotNull();
                assertThat(lastSave.get().getDocument().getSearchMetadata().getTitle())
                        .isEqualTo("Platform mTLS Title");
                assertThat(observedClientSubject.get()).isEqualTo(CLIENT_CN);
            } finally {
                channel.shutdownNow();
            }
        }
    }

    @Test
    void documentPlatformRefusesStartupWhenProfileTlsConfigIsMissingOrOmittedForRefProfile()
            throws Exception {
        Path dir = tempRoot.resolve("platform-refusals");
        Path profilesDir = writeMtlsProfile(dir.resolve("profiles"));

        // 1. Omitting PROTOMOLT_PROFILE_TLS_CONFIG refuses startup with unsupported-transport
        DocumentPlatformConfig withoutTlsConfig = parseNodeConfig(
                profilesDir,
                Map.of(
                        "PROTOMOLT_REPO_TARGET", "127.0.0.1:" + repoPort,
                        "PROTOMOLT_GRPC_ALLOWED_CIDRS", "127.0.0.0/8,::1/128"));
        assertThat(withoutTlsConfig.profileTlsConfig()).isNull();
        assertThatThrownBy(() -> DocumentPlatform.start(withoutTlsConfig, null))
                .isInstanceOf(ComposerException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(PARSER_NAME)
                .hasMessageContaining("unsupported-transport");

        // 2. Nonexistent PROTOMOLT_PROFILE_TLS_CONFIG path fails fast naming the variable
        Path missingFile = dir.resolve("missing-profile-tls.json");
        DocumentPlatformConfig withMissingFile = parseNodeConfig(
                profilesDir,
                Map.of(
                        "PROTOMOLT_REPO_TARGET", "127.0.0.1:" + repoPort,
                        "PROTOMOLT_GRPC_ALLOWED_CIDRS", "127.0.0.0/8,::1/128",
                        DocumentPlatformConfig.ENV_PROFILE_TLS_CONFIG, missingFile.toString()));
        assertThatThrownBy(() -> DocumentPlatform.start(withMissingFile, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(DocumentPlatformConfig.ENV_PROFILE_TLS_CONFIG)
                .hasMessageContaining(missingFile.toString());
    }

    private static DocumentPlatformConfig parseNodeConfig(
            Path profilesDir, Map<String, String> environment) {
        return new DocumentPlatformConfig(
                null,
                null,
                null,
                0,
                0,
                0,
                0,
                RULES_JSON,
                profilesDir.toString(),
                ENDPOINT_NAME,
                30L,
                1,
                0,
                null,
                0,
                0,
                List.of("parse"),
                environment);
    }

    private static Path writeMtlsProfile(Path profilesDir) throws Exception {
        FileSystemServiceProfileRepository repository =
                new FileSystemServiceProfileRepository(profilesDir);
        repository.save(ServiceProfile.newBuilder()
                .setName(PARSER_NAME)
                .setSchemaSource(SchemaSource.newBuilder()
                        .setKind(SourceKind.SOURCE_KIND_REFLECTION)
                        .setSourceRef("127.0.0.1:" + mtlsParserPort)
                        .setDescriptorFingerprint("c".repeat(64))
                        .setDescriptorArtifactRef("descriptors/parser-plugin-v1"))
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName(ENDPOINT_NAME)
                        .setHost("127.0.0.1")
                        .setPort(mtlsParserPort)
                        .setTransport(Transport.TRANSPORT_TLS)
                        .setTrustRef(TRUST_REF)
                        .setClientCertificateRef(CLIENT_REF))
                .build());
        return profilesDir;
    }

    private static Path writeTlsConfig(Path target) throws Exception {
        Files.createDirectories(target.getParent());
        ProfileTlsConfig config = ProfileTlsConfig.newBuilder()
                .addTrustBundles(TrustBundleMount.newBuilder()
                        .setRef(TRUST_REF)
                        .setBundlePath(caCert.toString()))
                .addClientCertificates(ClientCertificateMount.newBuilder()
                        .setRef(CLIENT_REF)
                        .setCertificateChainPath(clientCert.toString())
                        .setPrivateKeyPath(clientKey.toString()))
                .addBindings(ApprovedTlsEndpoint.newBuilder()
                        .setProfile(PARSER_NAME)
                        .setEndpoint(ENDPOINT_NAME)
                        .setHost("127.0.0.1")
                        .setPort(mtlsParserPort)
                        .setTrustRef(TRUST_REF)
                        .setClientCertificateRef(CLIENT_REF))
                .build();
        Files.writeString(target, JsonFormat.printer().print(config), StandardCharsets.UTF_8);
        return target;
    }

    private static final class StubParserPlugin
            extends ParserPluginServiceGrpc.ParserPluginServiceImplBase {

        @Override
        public void getParserInfo(
                GetParserInfoRequest request,
                StreamObserver<GetParserInfoResponse> observer) {
            observer.onNext(GetParserInfoResponse.newBuilder()
                    .setParserName(PARSER_NAME)
                    .setParserVersion("1.0.0")
                    .setApiVersion("v1")
                    .setEmitsClaims(true)
                    .build());
            observer.onCompleted();
        }

        @Override
        public StreamObserver<ParseRequest> parse(StreamObserver<ParseResponse> observer) {
            ParseOptions[] options = new ParseOptions[1];
            return new StreamObserver<>() {
                @Override
                public void onNext(ParseRequest frame) {
                    if (frame.hasOptions()) {
                        options[0] = frame.getOptions();
                    }
                }

                @Override
                public void onError(Throwable t) {
                }

                @Override
                public void onCompleted() {
                    String docId = options[0] == null ? "" : options[0].getDocumentId();
                    observer.onNext(ParseResponse.newBuilder()
                            .setDocumentId(docId)
                            .setSequenceNumber(1)
                            .setPage(ParsedPage.newBuilder()
                                    .setPageNumber(1)
                                    .setTotalPages(1)
                                    .setText("parsed body"))
                            .build());
                    observer.onNext(ParseResponse.newBuilder()
                            .setDocumentId(docId)
                            .setSequenceNumber(2)
                            .setClaims(DocumentClaims.newBuilder()
                                    .setClaims(Struct.newBuilder()
                                            .putFields("title", Value.newBuilder()
                                                    .setStringValue("Platform mTLS Title")
                                                    .build())))
                            .build());
                    observer.onNext(ParseResponse.newBuilder()
                            .setDocumentId(docId)
                            .setSequenceNumber(3)
                            .setDocument(ParserOutput.newBuilder()
                                    .setDocument(ParserDocument.getDefaultInstance()))
                            .build());
                    observer.onCompleted();
                }
            };
        }
    }

    private static void issuePki(Path pkiDir) throws Exception {
        Files.createDirectories(pkiDir);
        String password = "test-only-password";
        Path caStore = pkiDir.resolve("ca.p12");
        keytool("-genkeypair", "-alias", "ca", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=platform-test-ca", "-ext", "bc:c", "-validity", "2",
                "-keystore", caStore.toString(), "-storetype", "PKCS12", "-storepass", password);
        caCert = pkiDir.resolve("ca.pem");
        keytool("-exportcert", "-rfc", "-alias", "ca", "-file", caCert.toString(),
                "-keystore", caStore.toString(), "-storepass", password);

        Path serverStore = pkiDir.resolve("server.p12");
        keytool("-genkeypair", "-alias", "server", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=127.0.0.1", "-validity", "2",
                "-keystore", serverStore.toString(), "-storetype", "PKCS12",
                "-storepass", password);
        Path serverCsr = pkiDir.resolve("server.csr");
        keytool("-certreq", "-alias", "server", "-file", serverCsr.toString(),
                "-keystore", serverStore.toString(), "-storepass", password);
        serverCert = pkiDir.resolve("server.pem");
        keytool("-gencert", "-rfc", "-alias", "ca", "-infile", serverCsr.toString(),
                "-outfile", serverCert.toString(), "-ext", "SAN=dns:localhost,ip:127.0.0.1",
                "-validity", "2", "-keystore", caStore.toString(), "-storepass", password);
        serverKey = exportKey(serverStore, "server", password, pkiDir.resolve("server.key"));

        Path clientStore = pkiDir.resolve("client.p12");
        keytool("-genkeypair", "-alias", "client", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", CLIENT_CN, "-validity", "2",
                "-keystore", clientStore.toString(), "-storetype", "PKCS12",
                "-storepass", password);
        Path clientCsr = pkiDir.resolve("client.csr");
        keytool("-certreq", "-alias", "client", "-file", clientCsr.toString(),
                "-keystore", clientStore.toString(), "-storepass", password);
        clientCert = pkiDir.resolve("client.pem");
        keytool("-gencert", "-rfc", "-alias", "ca", "-infile", clientCsr.toString(),
                "-outfile", clientCert.toString(), "-validity", "2",
                "-keystore", caStore.toString(), "-storepass", password);
        clientKey = exportKey(clientStore, "client", password, pkiDir.resolve("client.key"));
    }

    private static Path exportKey(Path store, String alias, String password, Path outFile)
            throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(store)) {
            ks.load(in, password.toCharArray());
        }
        PrivateKey key = (PrivateKey) ks.getKey(alias, password.toCharArray());
        Files.writeString(outFile, "-----BEGIN PRIVATE KEY-----\n"
                + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII))
                        .encodeToString(key.getEncoded())
                + "\n-----END PRIVATE KEY-----\n", StandardCharsets.US_ASCII);
        return outFile;
    }

    private static void keytool(String... args) throws Exception {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        command.add("-noprompt");
        command.addAll(List.of(args));
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!process.waitFor(60, TimeUnit.SECONDS) || process.exitValue() != 0) {
            throw new IllegalStateException("keytool failed: " + output);
        }
    }
}
