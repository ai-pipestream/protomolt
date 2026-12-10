package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workspace.v1.ApprovedTlsEndpoint;
import ai.protomolt.proto.grpc.workspace.v1.ClientCertificateMount;
import ai.protomolt.proto.grpc.workspace.v1.ProfileTlsConfig;
import ai.protomolt.proto.grpc.workspace.v1.TrustBundleMount;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Ephemeral X.509 PKI helper for live Netty mTLS audit integration tests with
 * distinct CA, server, audit-producer, and release-recipient certificates.
 */
final class TurboTestPki {

    static final String TRUST_REF = "tls:turbo-audit-ca";
    static final String CLIENT_CERT_REF = "tls:turbo-audit-client";
    private static final String PASSWORD = "test-only-password";

    record KeyPairPem(Path certPem, Path keyPem, byte[] sha256Fingerprint, String keyBodyLine) {
    }

    final Path pkiDir;
    final Path caCertPem;
    final Path serverCertPem;
    final Path serverKeyPem;
    final KeyPairPem auditProducer;
    final KeyPairPem rotatedAuditProducer;
    final KeyPairPem unallowedProducer;
    final KeyPairPem grantedRecipient;
    final KeyPairPem ungrantedRecipient;

    private TurboTestPki(
            Path pkiDir,
            Path caCertPem,
            Path serverCertPem,
            Path serverKeyPem,
            KeyPairPem auditProducer,
            KeyPairPem rotatedAuditProducer,
            KeyPairPem unallowedProducer,
            KeyPairPem grantedRecipient,
            KeyPairPem ungrantedRecipient) {
        this.pkiDir = pkiDir;
        this.caCertPem = caCertPem;
        this.serverCertPem = serverCertPem;
        this.serverKeyPem = serverKeyPem;
        this.auditProducer = auditProducer;
        this.rotatedAuditProducer = rotatedAuditProducer;
        this.unallowedProducer = unallowedProducer;
        this.grantedRecipient = grantedRecipient;
        this.ungrantedRecipient = ungrantedRecipient;
    }

    static TurboTestPki issue(Path pkiDir) throws Exception {
        Files.createDirectories(pkiDir);
        Path caStore = pkiDir.resolve("ca.p12");
        keytool("-genkeypair", "-alias", "ca", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=turbo-audit-test-ca", "-ext", "bc:c", "-validity", "2",
                "-keystore", caStore.toString(), "-storetype", "PKCS12", "-storepass", PASSWORD);
        Path caCertPem = pkiDir.resolve("ca.pem");
        keytool("-exportcert", "-rfc", "-alias", "ca", "-file", caCertPem.toString(),
                "-keystore", caStore.toString(), "-storepass", PASSWORD);

        Path serverStore = pkiDir.resolve("server.p12");
        keytool("-genkeypair", "-alias", "server", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=127.0.0.1", "-validity", "2",
                "-keystore", serverStore.toString(), "-storetype", "PKCS12", "-storepass", PASSWORD);
        Path serverCsr = pkiDir.resolve("server.csr");
        keytool("-certreq", "-alias", "server", "-file", serverCsr.toString(),
                "-keystore", serverStore.toString(), "-storepass", PASSWORD);
        Path serverCertPem = pkiDir.resolve("server.pem");
        keytool("-gencert", "-rfc", "-alias", "ca", "-infile", serverCsr.toString(),
                "-outfile", serverCertPem.toString(), "-ext", "SAN=dns:localhost,ip:127.0.0.1",
                "-validity", "2", "-keystore", caStore.toString(), "-storepass", PASSWORD);
        Path serverKeyPem = exportKey(serverStore, "server", pkiDir.resolve("server.key"));

        KeyPairPem producer = issueClient(pkiDir, caStore, "producer", "CN=turboembed-audit-producer");
        KeyPairPem rotatedProducer = issueClient(
                pkiDir, caStore, "producer-v2", "CN=turboembed-audit-producer-v2");
        KeyPairPem unallowedProducer = issueClient(
                pkiDir, caStore, "unallowed-producer", "CN=unallowed-audit-producer");
        KeyPairPem grantedRecipient = issueClient(
                pkiDir, caStore, "granted-recipient", "CN=release-recipient-granted");
        KeyPairPem ungrantedRecipient = issueClient(
                pkiDir, caStore, "ungranted-recipient", "CN=release-recipient-ungranted");
        return new TurboTestPki(
                pkiDir,
                caCertPem,
                serverCertPem,
                serverKeyPem,
                producer,
                rotatedProducer,
                unallowedProducer,
                grantedRecipient,
                ungrantedRecipient);
    }

    ProfileTlsConfig tlsConfig(String profileName, String endpointName, int port,
                               Path clientCertFile, Path clientKeyFile) {
        return ProfileTlsConfig.newBuilder()
                .setRootDirectory(pkiDir.toString())
                .addTrustBundles(TrustBundleMount.newBuilder()
                        .setRef(TRUST_REF)
                        .setBundlePath(caCertPem.toAbsolutePath().toString()))
                .addClientCertificates(ClientCertificateMount.newBuilder()
                        .setRef(CLIENT_CERT_REF)
                        .setCertificateChainPath(clientCertFile.toAbsolutePath().toString())
                        .setPrivateKeyPath(clientKeyFile.toAbsolutePath().toString()))
                .addBindings(ApprovedTlsEndpoint.newBuilder()
                        .setProfile(profileName)
                        .setEndpoint(endpointName)
                        .setHost("127.0.0.1")
                        .setPort(port)
                        .setTrustRef(TRUST_REF)
                        .setClientCertificateRef(CLIENT_CERT_REF))
                .build();
    }

    static ServiceProfile serviceProfile(String profileName, String endpointName, int port) {
        return ServiceProfile.newBuilder()
                .setName(profileName)
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName(endpointName)
                        .setHost("127.0.0.1")
                        .setPort(port)
                        .setTransport(Transport.TRANSPORT_TLS)
                        .setTrustRef(TRUST_REF)
                        .setClientCertificateRef(CLIENT_CERT_REF))
                .build();
    }

    private static KeyPairPem issueClient(Path pkiDir, Path caStore, String alias, String dname)
            throws Exception {
        Path store = pkiDir.resolve(alias + ".p12");
        keytool("-genkeypair", "-alias", alias, "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", dname, "-validity", "2",
                "-keystore", store.toString(), "-storetype", "PKCS12", "-storepass", PASSWORD);
        Path csr = pkiDir.resolve(alias + ".csr");
        keytool("-certreq", "-alias", alias, "-file", csr.toString(),
                "-keystore", store.toString(), "-storepass", PASSWORD);
        Path certPem = pkiDir.resolve(alias + ".pem");
        keytool("-gencert", "-rfc", "-alias", "ca", "-infile", csr.toString(),
                "-outfile", certPem.toString(), "-validity", "2",
                "-keystore", caStore.toString(), "-storepass", PASSWORD);
        Path keyPem = exportKey(store, alias, pkiDir.resolve(alias + ".key"));

        X509Certificate cert;
        try (InputStream in = Files.newInputStream(certPem)) {
            cert = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in);
        }
        byte[] fp = HexAndDigestSupport.certificateFingerprint(cert);
        String keyLine = Files.readString(keyPem, StandardCharsets.US_ASCII)
                .lines()
                .filter(line -> !line.startsWith("-----"))
                .findFirst()
                .orElseThrow();
        return new KeyPairPem(certPem, keyPem, fp, keyLine);
    }

    private static Path exportKey(Path keystoreFile, String alias, Path target) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(keystoreFile)) {
            ks.load(in, PASSWORD.toCharArray());
        }
        PrivateKey key = (PrivateKey) ks.getKey(alias, PASSWORD.toCharArray());
        String encoded = Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(key.getEncoded());
        String pem = "-----BEGIN PRIVATE KEY-----\n" + encoded + "\n-----END PRIVATE KEY-----\n";
        Files.writeString(target, pem, StandardCharsets.US_ASCII);
        return target;
    }

    private static void keytool(String... args) throws Exception {
        String keytoolBin = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
        List<String> cmd = new ArrayList<>();
        cmd.add(keytoolBin);
        cmd.addAll(List.of(args));
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String output = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        boolean finished = p.waitFor(30, TimeUnit.SECONDS);
        if (!finished || p.exitValue() != 0) {
            throw new IllegalStateException("keytool failed (" + p.exitValue() + "): " + output);
        }
    }
}
