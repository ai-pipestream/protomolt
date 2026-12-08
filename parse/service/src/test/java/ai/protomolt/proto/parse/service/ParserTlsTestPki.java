package ai.protomolt.proto.parse.service;

import ai.protomolt.proto.grpc.workspace.v1.ApprovedTlsEndpoint;
import ai.protomolt.proto.grpc.workspace.v1.ClientCertificateMount;
import ai.protomolt.proto.grpc.workspace.v1.ProfileTlsConfig;
import ai.protomolt.proto.grpc.workspace.v1.TrustBundleMount;
import com.google.protobuf.util.JsonFormat;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Ephemeral X.509 CA, server, and client certificate generator for live TLS
 * and mTLS parser discovery and coordinator tests.
 */
record ParserTlsTestPki(
        Path pkiDir,
        Path caCertPem,
        Path serverCertPem,
        Path serverKeyPem,
        Path clientCertPem,
        Path clientKeyPem,
        String clientKeyBodyLine) {

    static final String TRUST_REF = "tls:parser-ca";
    static final String CLIENT_CERT_REF = "tls:parser-client";
    static final String CLIENT_CN = "CN=parse-coordinator-mtls-client";

    static ParserTlsTestPki issue(Path pkiDir) throws Exception {
        Files.createDirectories(pkiDir);
        String password = "test-only-password";
        Path caStore = pkiDir.resolve("ca.p12");
        keytool("-genkeypair", "-alias", "ca", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=parse-test-ca", "-ext", "bc:c", "-validity", "2",
                "-keystore", caStore.toString(), "-storetype", "PKCS12", "-storepass", password);
        Path caCertPem = pkiDir.resolve("ca.pem");
        keytool("-exportcert", "-rfc", "-alias", "ca", "-file", caCertPem.toString(),
                "-keystore", caStore.toString(), "-storepass", password);

        Path serverStore = pkiDir.resolve("server.p12");
        keytool("-genkeypair", "-alias", "server", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=127.0.0.1", "-validity", "2",
                "-keystore", serverStore.toString(), "-storetype", "PKCS12",
                "-storepass", password);
        Path serverCsr = pkiDir.resolve("server.csr");
        keytool("-certreq", "-alias", "server", "-file", serverCsr.toString(),
                "-keystore", serverStore.toString(), "-storepass", password);
        Path serverCertPem = pkiDir.resolve("server.pem");
        keytool("-gencert", "-rfc", "-alias", "ca", "-infile", serverCsr.toString(),
                "-outfile", serverCertPem.toString(), "-ext", "SAN=dns:localhost,ip:127.0.0.1",
                "-validity", "2", "-keystore", caStore.toString(), "-storepass", password);
        Path serverKeyPem = exportKey(
                serverStore, "server", password, pkiDir.resolve("server.key"));

        Path clientStore = pkiDir.resolve("client.p12");
        keytool("-genkeypair", "-alias", "client", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", CLIENT_CN, "-validity", "2",
                "-keystore", clientStore.toString(), "-storetype", "PKCS12",
                "-storepass", password);
        Path clientCsr = pkiDir.resolve("client.csr");
        keytool("-certreq", "-alias", "client", "-file", clientCsr.toString(),
                "-keystore", clientStore.toString(), "-storepass", password);
        Path clientCertPem = pkiDir.resolve("client.pem");
        keytool("-gencert", "-rfc", "-alias", "ca", "-infile", clientCsr.toString(),
                "-outfile", clientCertPem.toString(), "-validity", "2",
                "-keystore", caStore.toString(), "-storepass", password);
        Path clientKeyPem = exportKey(
                clientStore, "client", password, pkiDir.resolve("client.key"));
        String keyLine = Files.readString(clientKeyPem, StandardCharsets.US_ASCII)
                .lines()
                .filter(line -> !line.startsWith("-----"))
                .findFirst()
                .orElseThrow();
        return new ParserTlsTestPki(
                pkiDir, caCertPem, serverCertPem, serverKeyPem, clientCertPem, clientKeyPem, keyLine);
    }

    Path writeMtlsConfig(Path target, String profileName, String endpointName, int port)
            throws Exception {
        Files.createDirectories(target.getParent());
        ProfileTlsConfig config = ProfileTlsConfig.newBuilder()
                .setRootDirectory(pkiDir.toString())
                .addTrustBundles(TrustBundleMount.newBuilder()
                        .setRef(TRUST_REF)
                        .setBundlePath("ca.pem"))
                .addClientCertificates(ClientCertificateMount.newBuilder()
                        .setRef(CLIENT_CERT_REF)
                        .setCertificateChainPath("client.pem")
                        .setPrivateKeyPath("client.key"))
                .addBindings(ApprovedTlsEndpoint.newBuilder()
                        .setProfile(profileName)
                        .setEndpoint(endpointName)
                        .setHost("127.0.0.1")
                        .setPort(port)
                        .setTrustRef(TRUST_REF)
                        .setClientCertificateRef(CLIENT_CERT_REF))
                .build();
        Files.writeString(target, JsonFormat.printer().print(config), StandardCharsets.UTF_8);
        return target;
    }

    Path writeTrustOnlyConfig(Path target, String profileName, String endpointName, int port)
            throws Exception {
        Files.createDirectories(target.getParent());
        ProfileTlsConfig config = ProfileTlsConfig.newBuilder()
                .setRootDirectory(pkiDir.toString())
                .addTrustBundles(TrustBundleMount.newBuilder()
                        .setRef(TRUST_REF)
                        .setBundlePath("ca.pem"))
                .addBindings(ApprovedTlsEndpoint.newBuilder()
                        .setProfile(profileName)
                        .setEndpoint(endpointName)
                        .setHost("127.0.0.1")
                        .setPort(port)
                        .setTrustRef(TRUST_REF))
                .build();
        Files.writeString(target, JsonFormat.printer().print(config), StandardCharsets.UTF_8);
        return target;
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
