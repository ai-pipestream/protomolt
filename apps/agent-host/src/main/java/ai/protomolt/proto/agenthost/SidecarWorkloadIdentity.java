package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.ChannelCredentials;
import io.grpc.ServerCredentials;
import io.grpc.TlsChannelCredentials;
import io.grpc.TlsServerCredentials;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.security.auth.x500.X500Principal;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Workload identity, mTLS credential loading, and private local endpoint validation for the
 * typed worker gRPC sidecar boundary.
 */
public final class SidecarWorkloadIdentity {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int SAN_URI_TYPE = 6;

    private SidecarWorkloadIdentity() {
    }

    /** Verified X.509 peer identity extracted from an mTLS session. */
    public record PeerIdentity(String subjectDn, String sha256Fingerprint, List<String> sanUris) {
        public PeerIdentity {
            Objects.requireNonNull(subjectDn, "subjectDn");
            Objects.requireNonNull(sha256Fingerprint, "sha256Fingerprint");
            sanUris = List.copyOf(Objects.requireNonNull(sanUris, "sanUris"));
        }
    }

    /** Allowlist policy checked against the peer's verified X.509 subject DN and/or SHA-256. */
    public record Policy(Set<String> allowedSubjects, Set<String> allowedFingerprints) {
        public Policy {
            allowedSubjects = Set.copyOf(Objects.requireNonNull(allowedSubjects, "allowedSubjects"));
            Set<String> normalized = new LinkedHashSet<>();
            for (String fp : Objects.requireNonNull(allowedFingerprints, "allowedFingerprints")) {
                normalized.add(fp.toLowerCase(Locale.ROOT).trim());
            }
            allowedFingerprints = Set.copyOf(normalized);
            if (allowedSubjects.isEmpty() && allowedFingerprints.isEmpty()) {
                throw new IllegalArgumentException(
                        "workload identity policy must require at least one subject or fingerprint");
            }
        }

        /** Creates a policy allowing specific lowercase SHA-256 certificate fingerprints. */
        public static Policy fingerprints(String... sha256Fingerprints) {
            return new Policy(Set.of(), Set.of(sha256Fingerprints));
        }

        /** Creates a policy allowing specific RFC 2253 X.509 subject DNs. */
        public static Policy subjects(String... subjectDns) {
            return new Policy(Set.of(subjectDns), Set.of());
        }

        /** Returns {@code true} only when {@code peer} satisfies every non-empty allowlist. */
        public boolean permits(PeerIdentity peer) {
            if (peer == null) {
                return false;
            }
            boolean subjectOk = allowedSubjects.isEmpty()
                    || allowedSubjects.contains(peer.subjectDn());
            boolean fpOk = allowedFingerprints.isEmpty()
                    || allowedFingerprints.contains(peer.sha256Fingerprint());
            return subjectOk && fpOk;
        }
    }

    /** Mounted PEM certificate chain, private key, and CA trust bundle for sidecar mTLS. */
    public record TlsMaterial(Path certificateChain, Path privateKey, Path trustBundle) {
        public TlsMaterial {
            certificateChain = requireReadableFile(certificateChain, "certificateChain");
            privateKey = requireReadableFile(privateKey, "privateKey");
            trustBundle = requireReadableFile(trustBundle, "trustBundle");
        }

        /**
         * Loads sidecar mTLS material from a {@code ProfileTlsConfig}-shaped JSON document by
         * resolving {@code trustRef} and {@code clientCertRef} against {@code root_directory}
         * (or the config file's parent directory).
         */
        public static TlsMaterial fromProfileTlsConfigJson(Path configFile,
                                                           String trustRef,
                                                           String clientCertRef)
                throws IOException {
            Path normalized = requireReadableFile(configFile, "configFile");
            JsonNode root = MAPPER.readTree(Files.readString(normalized));
            String configuredRoot = root.path("root_directory").asText("");
            Path base = configuredRoot.isBlank()
                    ? normalized.getParent()
                    : resolveBase(normalized.getParent(), configuredRoot);
            Path trustPath = findRefPath(root.path("trust_bundles"), trustRef, "bundle_path", base);
            Path certPath = findRefPath(root.path("client_certificates"), clientCertRef,
                    "certificate_chain_path", base);
            Path keyPath = findRefPath(root.path("client_certificates"), clientCertRef,
                    "private_key_path", base);
            return new TlsMaterial(certPath, keyPath, trustPath);
        }

        /** Builds mutual-TLS gRPC server credentials requiring a verified client certificate. */
        public ServerCredentials toServerCredentials() throws IOException {
            return TlsServerCredentials.newBuilder()
                    .keyManager(certificateChain.toFile(), privateKey.toFile())
                    .trustManager(trustBundle.toFile())
                    .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
                    .build();
        }

        /**
         * Builds mutual-TLS gRPC channel credentials that also enforce {@code serverPolicy} on the
         * peer server's verified X.509 certificate during the TLS handshake.
         */
        public ChannelCredentials toChannelCredentials(Policy serverPolicy) throws IOException {
            Objects.requireNonNull(serverPolicy, "serverPolicy");
            X509ExtendedTrustManager delegate = loadTrustManager(trustBundle);
            X509ExtendedTrustManager identityChecking = new IdentityPinningTrustManager(
                    delegate, serverPolicy);
            return TlsChannelCredentials.newBuilder()
                    .keyManager(certificateChain.toFile(), privateKey.toFile())
                    .trustManager(identityChecking)
                    .build();
        }
    }

    /** Private local sidecar endpoint restricted strictly to loopback TCP or Unix domain sockets. */
    public record Endpoint(String scheme, String host, int port, Path unixSocketPath) {
        /** Parses and validates a private loopback ({@code https://127.0.0.1:port}) or UDS URI. */
        public static Endpoint parse(URI uri) {
            Objects.requireNonNull(uri, "uri");
            String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
            if ("unix".equals(scheme)) {
                String path = uri.getPath();
                if (path == null || path.isBlank()) {
                    throw new IllegalArgumentException("unix sidecar endpoint requires a socket path");
                }
                return new Endpoint("unix", "", 0, Path.of(path).toAbsolutePath().normalize());
            }
            if (!"https".equals(scheme) && !"grpcs".equals(scheme)) {
                throw new IllegalArgumentException(
                        "sidecar endpoint must use https, grpcs, or unix scheme");
            }
            String host = uri.getHost();
            if (host == null || !isPrivateLoopback(host)) {
                throw new IllegalArgumentException(
                        "sidecar endpoint must be a private loopback address (127.0.0.1, ::1, or localhost)");
            }
            int port = uri.getPort();
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("sidecar endpoint requires an explicit port");
            }
            return new Endpoint(scheme, host, port, null);
        }

        /** Creates a private IPv4 loopback endpoint on {@code 127.0.0.1:port}. */
        public static Endpoint loopback(int port) {
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("port must be in 1..65535");
            }
            return new Endpoint("grpcs", "127.0.0.1", port, null);
        }

        /** Returns {@code true} when this endpoint uses a Unix domain socket. */
        public boolean isUnixSocket() {
            return "unix".equals(scheme);
        }

        private static boolean isPrivateLoopback(String host) {
            String lower = host.toLowerCase(Locale.ROOT);
            if ("localhost".equals(lower) || "127.0.0.1".equals(lower)
                    || "::1".equals(lower) || "[::1]".equals(lower)) {
                return true;
            }
            try {
                return InetAddress.getByName(host).isLoopbackAddress();
            } catch (IOException e) {
                return false;
            }
        }
    }

    /** Extracts the verified peer {@link PeerIdentity} from an active mTLS {@link SSLSession}. */
    public static PeerIdentity fromSslSession(SSLSession session) {
        if (session == null) {
            return null;
        }
        try {
            Certificate[] certs = session.getPeerCertificates();
            if (certs == null || certs.length == 0 || !(certs[0] instanceof X509Certificate x509)) {
                return null;
            }
            return fromCertificate(x509);
        } catch (SSLPeerUnverifiedException e) {
            return null;
        }
    }

    /** Extracts the RFC 2253 subject DN, lowercase SHA-256 fingerprint, and URI SANs from a cert. */
    public static PeerIdentity fromCertificate(X509Certificate cert) {
        Objects.requireNonNull(cert, "cert");
        try {
            String subject = cert.getSubjectX500Principal().getName(X500Principal.RFC2253);
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            String fingerprint = HexFormat.of().formatHex(sha256.digest(cert.getEncoded()));
            List<String> uris = new ArrayList<>();
            Collection<List<?>> sans = cert.getSubjectAlternativeNames();
            if (sans != null) {
                for (List<?> entry : sans) {
                    if (entry.size() >= 2 && Integer.valueOf(SAN_URI_TYPE).equals(entry.get(0))
                            && entry.get(1) instanceof String uri) {
                        uris.add(uri);
                    }
                }
            }
            return new PeerIdentity(subject, fingerprint, uris);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("failed to inspect peer X.509 certificate", e);
        }
    }

    /** Computes the {@link PeerIdentity} of the leaf certificate in a PEM file. */
    public static PeerIdentity fromPemFile(Path certificateFile) throws IOException {
        Path normalized = requireReadableFile(certificateFile, "certificateFile");
        try (InputStream in = Files.newInputStream(normalized)) {
            CertificateFactory factory = CertificateFactory.getInstance("X.509");
            X509Certificate cert = (X509Certificate) factory.generateCertificate(in);
            return fromCertificate(cert);
        } catch (GeneralSecurityException e) {
            throw new IllegalArgumentException("failed to parse X.509 PEM certificate", e);
        }
    }

    private static X509ExtendedTrustManager loadTrustManager(Path trustBundle) throws IOException {
        try (InputStream in = Files.newInputStream(trustBundle)) {
            CertificateFactory factory = CertificateFactory.getInstance("X.509");
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            ks.load(null, null);
            int index = 0;
            for (Certificate cert : factory.generateCertificates(in)) {
                ks.setCertificateEntry("ca-" + index++, cert);
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(
                    TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);
            for (TrustManager tm : tmf.getTrustManagers()) {
                if (tm instanceof X509ExtendedTrustManager x509) {
                    return x509;
                }
            }
            throw new IllegalStateException("no X509ExtendedTrustManager available for trust bundle");
        } catch (GeneralSecurityException e) {
            throw new IllegalArgumentException("failed to load trust bundle", e);
        }
    }

    private static Path resolveBase(Path parent, String configuredRoot) {
        Path root = Path.of(configuredRoot);
        if (root.isAbsolute()) {
            return root.normalize();
        }
        return parent == null ? root.toAbsolutePath().normalize()
                : parent.resolve(root).normalize();
    }

    private static Path findRefPath(JsonNode array, String ref, String field, Path base) {
        if (array != null && array.isArray()) {
            for (JsonNode entry : array) {
                if (ref.equals(entry.path("ref").asText(""))) {
                    String raw = entry.path(field).asText("");
                    if (!raw.isBlank()) {
                        Path p = Path.of(raw);
                        return p.isAbsolute() ? p.normalize()
                                : (base == null ? p.toAbsolutePath().normalize()
                                        : base.resolve(p).normalize());
                    }
                }
            }
        }
        throw new IllegalArgumentException("profile TLS config missing ref '" + ref
                + "' field '" + field + "'");
    }

    private static Path requireReadableFile(Path path, String name) {
        Objects.requireNonNull(path, name);
        Path normalized = path.toAbsolutePath().normalize();
        if (!Files.isRegularFile(normalized) || !Files.isReadable(normalized)) {
            throw new IllegalArgumentException(name + " must be a readable regular file");
        }
        return normalized;
    }

    private static final class IdentityPinningTrustManager extends X509ExtendedTrustManager {
        private final X509ExtendedTrustManager delegate;
        private final Policy policy;

        IdentityPinningTrustManager(X509ExtendedTrustManager delegate, Policy policy) {
            this.delegate = delegate;
            this.policy = policy;
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType)
                throws CertificateException {
            delegate.checkClientTrusted(chain, authType);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
                throws CertificateException {
            delegate.checkClientTrusted(chain, authType, socket);
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
                throws CertificateException {
            delegate.checkClientTrusted(chain, authType, engine);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType)
                throws CertificateException {
            delegate.checkServerTrusted(chain, authType);
            verifyServerIdentity(chain);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
                throws CertificateException {
            delegate.checkServerTrusted(chain, authType, socket);
            verifyServerIdentity(chain);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
                throws CertificateException {
            delegate.checkServerTrusted(chain, authType, engine);
            verifyServerIdentity(chain);
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return delegate.getAcceptedIssuers();
        }

        private void verifyServerIdentity(X509Certificate[] chain) throws CertificateException {
            if (chain == null || chain.length == 0) {
                throw new CertificateException("server presented no certificate");
            }
            PeerIdentity peer = fromCertificate(chain[0]);
            if (!policy.permits(peer)) {
                throw new CertificateException(
                        "server workload identity denied: subject=" + peer.subjectDn());
            }
        }
    }
}
