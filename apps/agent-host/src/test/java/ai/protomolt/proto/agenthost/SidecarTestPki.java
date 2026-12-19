package ai.protomolt.proto.agenthost;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Key;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Set;

/** A throwaway test PKI for the worker sidecar's mutual TLS, issued with the JDK's keytool. */
record SidecarTestPki(Path dir, Path caCert, Path serverCert, Path serverKey,
                      Path clientCert, Path clientKey, Path rogueCert, Path rogueKey) {

    /** The server's TLS material. */
    SidecarWorkloadIdentity.TlsMaterial serverTls() {
        return new SidecarWorkloadIdentity.TlsMaterial(serverCert, serverKey, caCert);
    }

    /** The authorized client's TLS material. */
    SidecarWorkloadIdentity.TlsMaterial clientTls() {
        return new SidecarWorkloadIdentity.TlsMaterial(clientCert, clientKey, caCert);
    }

    /** A policy admitting exactly the server identity. */
    SidecarWorkloadIdentity.Policy allowServer() throws Exception {
        SidecarWorkloadIdentity.PeerIdentity id = SidecarWorkloadIdentity.fromPemFile(serverCert);
        return new SidecarWorkloadIdentity.Policy(Set.of(id.subjectDn()), Set.of(id.sha256Fingerprint()));
    }

    /** A policy admitting exactly the authorized client identity. */
    SidecarWorkloadIdentity.Policy allowClient() throws Exception {
        SidecarWorkloadIdentity.PeerIdentity id = SidecarWorkloadIdentity.fromPemFile(clientCert);
        return new SidecarWorkloadIdentity.Policy(Set.of(id.subjectDn()), Set.of(id.sha256Fingerprint()));
    }

    /** Issues a CA plus server, client and rogue identities under {@code pkiDir}. */
    static SidecarTestPki issue(Path pkiDir) throws Exception {
        Files.createDirectories(pkiDir);
        char[] password = "changeit".toCharArray();
        String pass = new String(password);

        Path caStore = pkiDir.resolve("ca.p12");
        keytool("-genkeypair", "-alias", "ca", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=protomolt-sidecar-ca", "-ext", "bc:c=ca:true", "-validity", "2",
                "-keystore", caStore.toString(), "-storepass", pass, "-storetype", "PKCS12");
        Path caCert = pkiDir.resolve("ca.pem");
        keytool("-exportcert", "-rfc", "-alias", "ca", "-file", caCert.toString(),
                "-keystore", caStore.toString(), "-storepass", pass);

        Path[] server = issueSigned(pkiDir, caStore, pass, password, "server",
                "CN=worker-sidecar,O=ProtoMolt", "SAN=dns:localhost,ip:127.0.0.1");
        Path[] client = issueSigned(pkiDir, caStore, pass, password, "client",
                "CN=protomolt-host,O=ProtoMolt", null);
        Path[] rogue = issueSigned(pkiDir, caStore, pass, password, "rogue",
                "CN=rogue-worker,O=Untrusted", null);

        return new SidecarTestPki(pkiDir, caCert, server[0], server[1], client[0], client[1],
                rogue[0], rogue[1]);
    }

    private static Path[] issueSigned(Path pkiDir, Path caStore, String pass, char[] password,
                                      String alias, String dname, String ext) throws Exception {
        Path ks = pkiDir.resolve(alias + ".p12");
        keytool("-genkeypair", "-alias", alias, "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", dname, "-validity", "2",
                "-keystore", ks.toString(), "-storepass", pass, "-storetype", "PKCS12");
        Path csr = pkiDir.resolve(alias + ".csr");
        keytool("-certreq", "-alias", alias, "-file", csr.toString(),
                "-keystore", ks.toString(), "-storepass", pass);
        Path certPem = pkiDir.resolve(alias + ".pem");
        List<String> gencert = new ArrayList<>(List.of(
                "-gencert", "-rfc", "-alias", "ca", "-infile", csr.toString(),
                "-outfile", certPem.toString(), "-validity", "2",
                "-keystore", caStore.toString(), "-storepass", pass));
        if (ext != null) {
            gencert.add("-ext");
            gencert.add(ext);
        }
        keytool(gencert.toArray(String[]::new));
        Path keyPem = exportPrivateKeyPem(ks, alias, password, pkiDir.resolve(alias + ".key"));
        return new Path[] {certPem, keyPem};
    }

    private static Path exportPrivateKeyPem(Path ksPath, String alias, char[] password,
                                            Path outPem) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(ksPath)) {
            ks.load(in, password);
        }
        Key key = ks.getKey(alias, password);
        String b64 = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII))
                .encodeToString(key.getEncoded());
        Files.writeString(outPem,
                "-----BEGIN PRIVATE KEY-----\n" + b64 + "\n-----END PRIVATE KEY-----\n",
                StandardCharsets.US_ASCII);
        return outPem;
    }

    private static void keytool(String... args) throws Exception {
        List<String> cmd = new ArrayList<>();
        cmd.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        cmd.addAll(List.of(args));
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String output = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int exit = p.waitFor();
        if (exit != 0) {
            throw new IllegalStateException("keytool failed (" + exit + "): " + output);
        }
    }
}
