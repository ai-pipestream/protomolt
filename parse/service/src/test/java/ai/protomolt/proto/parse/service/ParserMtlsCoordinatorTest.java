package ai.protomolt.proto.parse.service;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.parse.v1.ParseCoordinatorServiceGrpc;
import ai.protomolt.proto.parse.v1.ParseDocumentRequest;
import ai.protomolt.proto.parse.v1.ParseDocumentResponse;
import ai.protomolt.proto.repo.v1.Blob;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.ParseStatus;
import ai.protomolt.proto.repo.v1.ParserResult;
import com.google.protobuf.ByteString;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.TlsServerCredentials;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End-to-end verification that the parse coordinator parses a repository document
 * through a live gRPC parser server requiring client-certificate mTLS, and records
 * a failed parse when the client certificate is omitted.
 */
class ParserMtlsCoordinatorTest {

    private static final String ACCOUNT = "acct-mtls";
    private static final String PARSER_NAME = "mtls-pdf-parser";
    private static final String ENDPOINT_NAME = "mtls";
    private static final String RULES_JSON = """
            [{"ruleId": "r-pdf", "when": "mime_type == 'application/pdf'", "parserName": "mtls-pdf-parser", "priority": 10}]
            """;
    private static final NodeAddress ADDRESS = NodeAddress.newBuilder()
            .setDocId("doc-mtls-1")
            .setGraphAddressId("ds-mtls")
            .setAccountId(ACCOUNT)
            .setGraphId("intake:" + ACCOUNT)
            .build();
    private static final byte[] PDF_BYTES =
            "%PDF-1.7 confidential quarterly filing".getBytes(StandardCharsets.UTF_8);

    @TempDir
    static Path tempRoot;

    static ParserTlsTestPki pki;
    static FakeDocumentService repo;
    static String repoInProcessName;
    static Server repoServer;
    static FakeParserPlugin mtlsParser;
    static Server mtlsParserServer;
    static int mtlsParserPort;
    static final AtomicReference<String> presentedClientSubject = new AtomicReference<>();

    @BeforeAll
    static void bootServers() throws Exception {
        pki = ParserTlsTestPki.issue(tempRoot.resolve("pki"));

        repo = new FakeDocumentService();
        repoInProcessName = InProcessServerBuilder.generateName();
        repoServer = InProcessServerBuilder.forName(repoInProcessName)
                .directExecutor()
                .addService(repo)
                .build()
                .start();

        mtlsParser = new FakeParserPlugin(PARSER_NAME, "4.2.0");
        mtlsParserServer = Grpc.newServerBuilderForPort(0, TlsServerCredentials.newBuilder()
                        .keyManager(pki.serverCertPem().toFile(), pki.serverKeyPem().toFile())
                        .trustManager(pki.caCertPem().toFile())
                        .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
                        .build())
                .addService(ServerInterceptors.intercept(mtlsParser, new ServerInterceptor() {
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
                            presentedClientSubject.set(peer.getSubjectX500Principal().getName());
                        } catch (SSLPeerUnverifiedException e) {
                            presentedClientSubject.set(null);
                        }
                        return next.startCall(call, headers);
                    }
                }))
                .build()
                .start();
        mtlsParserPort = mtlsParserServer.getPort();
    }

    @AfterAll
    static void shutdownServers() {
        if (mtlsParserServer != null) {
            mtlsParserServer.shutdownNow();
        }
        if (repoServer != null) {
            repoServer.shutdownNow();
        }
    }

    @BeforeEach
    void resetState() {
        repo.saves.clear();
        repo.seeded.clear();
        mtlsParser.reset();
        presentedClientSubject.set(null);

        mtlsParser.pagesToEmit = List.of("Parsed over mutual TLS.");
        mtlsParser.claimsToEmit = List.of(Struct.newBuilder()
                .putFields("title", Value.newBuilder().setStringValue("mTLS Report").build())
                .build());
        repo.seed(ADDRESS, Document.newBuilder()
                .setDocId(ADDRESS.getDocId())
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(ACCOUNT)
                        .setDatasourceId(ADDRESS.getGraphAddressId()))
                .setBlobBag(BlobBag.newBuilder()
                        .setBlob(Blob.newBuilder()
                                .setBlobId("blob-1")
                                .setData(ByteString.copyFrom(PDF_BYTES))
                                .setMimeType("application/pdf")
                                .setFilename("report.pdf")
                                .setSizeBytes(PDF_BYTES.length)))
                .build());
    }

    @Test
    void coordinatorParsesDocumentOverMtlsAndFailsWhenClientCertificateIsOmitted()
            throws Exception {
        // 1. With both trust_ref and client_certificate_ref configured via PROTOMOLT_PROFILE_TLS_CONFIG
        Path mtlsDir = tempRoot.resolve("with-client-cert");
        Path mtlsProfilesDir = mtlsDir.resolve("profiles");
        FileSystemServiceProfileRepository mtlsProfiles =
                new FileSystemServiceProfileRepository(mtlsProfilesDir);
        mtlsProfiles.save(profile(true));
        Path mtlsTlsConfig = pki.writeMtlsConfig(
                mtlsDir.resolve("profile-tls.json"), PARSER_NAME, ENDPOINT_NAME, mtlsParserPort);

        ParseDocumentResponse okResponse = runParseOnce(mtlsProfilesDir, mtlsTlsConfig);
        assertThat(okResponse.getParserResultsMap()).containsKey(PARSER_NAME);
        ParserResult okResult = okResponse.getParserResultsMap().get(PARSER_NAME);
        assertThat(okResult.getStatus()).isEqualTo(ParseStatus.PARSE_STATUS_OK);
        assertThat(okResponse.getSearchMetadataFold().getWinnersMap())
                .containsEntry("title", PARSER_NAME)
                .containsEntry("body", PARSER_NAME);
        assertThat(presentedClientSubject.get()).isEqualTo(ParserTlsTestPki.CLIENT_CN);
        assertThat(repo.saves).hasSize(1);
        Document persisted = repo.saves.getFirst().getDocument();
        assertThat(persisted.getSearchMetadata().getTitle()).isEqualTo("mTLS Report");
        assertThat(persisted.getSearchMetadata().getBody()).isEqualTo("Parsed over mutual TLS.");

        // 2. With only trust_ref configured (client certificate omitted against ClientAuth.REQUIRE)
        repo.saves.clear();
        presentedClientSubject.set(null);
        Path noClientCertDir = tempRoot.resolve("without-client-cert");
        Path noClientProfilesDir = noClientCertDir.resolve("profiles");
        FileSystemServiceProfileRepository noClientProfiles =
                new FileSystemServiceProfileRepository(noClientProfilesDir);
        noClientProfiles.save(profile(false));
        Path trustOnlyTlsConfig = pki.writeTrustOnlyConfig(
                noClientCertDir.resolve("profile-tls.json"),
                PARSER_NAME,
                ENDPOINT_NAME,
                mtlsParserPort);

        ParseDocumentResponse failedResponse =
                runParseOnce(noClientProfilesDir, trustOnlyTlsConfig);
        assertThat(failedResponse.getParserResultsMap()).containsKey(PARSER_NAME);
        ParserResult failedResult = failedResponse.getParserResultsMap().get(PARSER_NAME);
        assertThat(failedResult.getStatus()).isEqualTo(ParseStatus.PARSE_STATUS_FAILED);
        assertThat(failedResult.getError()).isNotBlank();
        assertThat(presentedClientSubject.get()).isNull();
    }

    private static ParseDocumentResponse runParseOnce(Path profilesDir, Path tlsConfigFile)
            throws Exception {
        RoutingRules rules = ParseCoordinatorMain.rulesFromEnvironment(RULES_JSON, null);
        ParserRegistry parsers = ParseCoordinatorMain.registryFromEnvironment(
                profilesDir.toString(),
                ENDPOINT_NAME,
                null,
                tlsConfigFile.toString());
        ParseCoordinatorServices services = ParseCoordinatorServices.build(
                new ParseCoordinatorConfig(
                        0,
                        ParseCoordinatorConfig.INPROCESS_TARGET_PREFIX + repoInProcessName,
                        "intake",
                        30),
                rules,
                parsers);
        String coordinatorName = InProcessServerBuilder.generateName();
        Server server = services.startInProcess(coordinatorName);
        ManagedChannel channel = InProcessChannelBuilder.forName(coordinatorName).build();
        try {
            return ParseCoordinatorServiceGrpc.newBlockingStub(channel)
                    .parseDocument(ParseDocumentRequest.newBuilder()
                            .setAddress(ADDRESS)
                            .build());
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
            services.close();
        }
    }

    private static ServiceProfile profile(boolean includeClientCertificate) {
        ServiceEndpoint.Builder endpoint = ServiceEndpoint.newBuilder()
                .setName(ENDPOINT_NAME)
                .setHost("127.0.0.1")
                .setPort(mtlsParserPort)
                .setTransport(Transport.TRANSPORT_TLS)
                .setTrustRef(ParserTlsTestPki.TRUST_REF);
        if (includeClientCertificate) {
            endpoint.setClientCertificateRef(ParserTlsTestPki.CLIENT_CERT_REF);
        }
        return ServiceProfile.newBuilder()
                .setName(PARSER_NAME)
                .setSchemaSource(SchemaSource.newBuilder()
                        .setKind(SourceKind.SOURCE_KIND_REFLECTION)
                        .setSourceRef("127.0.0.1:" + mtlsParserPort)
                        .setDescriptorFingerprint("b".repeat(64))
                        .setDescriptorArtifactRef("descriptors/parser-plugin-v1"))
                .addEndpoints(endpoint)
                .build();
    }
}
