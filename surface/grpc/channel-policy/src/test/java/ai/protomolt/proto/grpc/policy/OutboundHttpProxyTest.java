package ai.protomolt.proto.grpc.policy;

import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.eclipse.jgit.api.LsRemoteCommand;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.Ref;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies {@link OutboundHttpClient}, {@link OutboundHttpUrlConnection}, and
 * {@link OutboundJGitTransport} HTTP {@code CONNECT} proxy tunneling and CIDR admission rules.
 */
class OutboundHttpProxyTest {

    private static final String EXTERNAL_HOST = "origin.external.example";
    private static final String KEYSTORE_PASSWORD = "changeit";

    private HttpServer originHttp;
    private HttpsServer originHttps;
    private ServerSocket proxyServer;
    private ExecutorService executor;
    private final List<String> observedConnectTargets = new CopyOnWriteArrayList<>();
    private final AtomicInteger proxyResponseStatus = new AtomicInteger(200);

    @BeforeEach
    void setUp() throws IOException {
        executor = Executors.newCachedThreadPool();
        originHttp = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        originHttp.setExecutor(executor);
    }

    @AfterEach
    void tearDown() throws IOException {
        if (originHttp != null) {
            originHttp.stop(0);
        }
        if (originHttps != null) {
            originHttps.stop(0);
        }
        if (proxyServer != null && !proxyServer.isClosed()) {
            proxyServer.close();
        }
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    @Test
    void refusesPublicLoopbackAndSocksProxiesUnlessExplicitlyCoveredByAllowedCidr() {
        OutboundHttpClient defaultClient = new OutboundHttpClient(
                OutboundChannelPolicy.defaults(),
                host -> {
                    if ("proxy.public.example".equals(host)) {
                        return new InetAddress[]{InetAddress.ofLiteral("93.184.216.34")};
                    }
                    throw new AssertionError("target DNS must not resolve before proxy check: " + host);
                });

        Proxy unresolvedPublicProxy = new Proxy(
                Proxy.Type.HTTP, InetSocketAddress.createUnresolved("proxy.public.example", 3128));
        assertThatThrownBy(() -> defaultClient.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("https://" + EXTERNAL_HOST + "/v1"))
                        .proxy(unresolvedPublicProxy)
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("proxy address not in allowed outbound CIDRs");

        Proxy loopbackProxy = new Proxy(
                Proxy.Type.HTTP, new InetSocketAddress(InetAddress.ofLiteral("127.0.0.1"), 3128));
        assertThatThrownBy(() -> defaultClient.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("https://" + EXTERNAL_HOST + "/v1"))
                        .proxy(loopbackProxy)
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("proxy loopback");

        OutboundChannelPolicy allowLoopback = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();
        OutboundHttpClient cidrClient = new OutboundHttpClient(allowLoopback);
        Proxy socksProxy = new Proxy(
                Proxy.Type.SOCKS, new InetSocketAddress(InetAddress.ofLiteral("127.0.0.1"), 1080));
        assertThatThrownBy(() -> cidrClient.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("https://" + EXTERNAL_HOST + "/v1"))
                        .proxy(socksProxy)
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("(proxied)");

        Proxy hexHostProxy = new Proxy(
                Proxy.Type.HTTP, InetSocketAddress.createUnresolved("0x7f000001", 3128));
        assertThatThrownBy(() -> cidrClient.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("https://" + EXTERNAL_HOST + "/v1"))
                        .proxy(hexHostProxy)
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("(proxied)");
    }

    @Test
    void refusesSpecialUseIpLiteralLocalhostAndHexProxiedTargetsEvenWhenProxyIsAdmitted() {
        OutboundChannelPolicy allowProxyOnly = OutboundChannelPolicy.builder()
                .allowCidr("198.51.100.10/32")
                .build();
        OutboundHttpClient client = new OutboundHttpClient(allowProxyOnly, host -> {
            throw new AssertionError("proxied target check must not resolve DNS locally: " + host);
        });
        Proxy admittedProxy = new Proxy(
                Proxy.Type.HTTP, new InetSocketAddress(InetAddress.ofLiteral("198.51.100.10"), 3128));

        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("http://169.254.169.254/latest/meta-data"))
                        .proxy(admittedProxy)
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("link-local");

        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("http://10.0.0.5:8080/internal"))
                        .proxy(admittedProxy)
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("private");

        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("https://localhost/admin"))
                        .proxy(admittedProxy)
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("proxied target loopback");

        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("https://api.LOCALHOST/admin"))
                        .proxy(admittedProxy)
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("proxied target loopback");

        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("https://api.LOCALHOST./admin"))
                        .proxy(admittedProxy)
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class);

        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder("GET", URI.create("https://0x7f000001/admin"))
                        .proxy(admittedProxy)
                        .build()))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("(unresolved)");
    }

    @Test
    void tunnelsHttpAndTlsHttpsViaConnectWhenProxyCidrIsAdmitted(@TempDir Path tempDir)
            throws Exception {
        originHttp.createContext("/plain", exchange -> {
            byte[] body = ("plain-host=" + exchange.getRequestHeaders().getFirst("Host"))
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        originHttp.start();
        int httpOriginPort = originHttp.getAddress().getPort();

        SSLContext serverAndClientSsl = buildSelfSignedSslContext(tempDir, EXTERNAL_HOST);
        originHttps = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        originHttps.setHttpsConfigurator(new HttpsConfigurator(serverAndClientSsl));
        originHttps.setExecutor(executor);
        originHttps.createContext("/tls", exchange -> {
            byte[] body = ("tls-host=" + exchange.getRequestHeaders().getFirst("Host"))
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        originHttps.start();
        int httpsOriginPort = originHttps.getAddress().getPort();

        int proxyPort = startConnectProxy(Map.of(
                EXTERNAL_HOST + ":" + httpOriginPort, new InetSocketAddress("127.0.0.1", httpOriginPort),
                EXTERNAL_HOST + ":" + httpsOriginPort, new InetSocketAddress("127.0.0.1", httpsOriginPort)));

        ProxySelector selector = fixedHttpProxySelector("proxy.egress.example", proxyPort);
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32")
                .build();
        OutboundHttpClient client = new OutboundHttpClient(
                policy,
                host -> {
                    if ("proxy.egress.example".equals(host)) {
                        return new InetAddress[]{InetAddress.ofLiteral("127.0.0.1")};
                    }
                    throw new AssertionError("target DNS must be delegated to CONNECT proxy: " + host);
                },
                serverAndClientSsl.getSocketFactory(),
                null)
                .withProxySelector(selector);

        OutboundHttpClient.Response plainRes = client.execute(
                OutboundHttpClient.Request.builder(
                        "GET", URI.create("http://" + EXTERNAL_HOST + ":" + httpOriginPort + "/plain"))
                        .build());
        assertThat(plainRes.statusCode()).isEqualTo(200);
        assertThat(plainRes.proxied()).isTrue();
        assertThat(plainRes.bodyUtf8()).isEqualTo("plain-host=" + EXTERNAL_HOST + ":" + httpOriginPort);

        OutboundHttpClient.Response tlsRes = client.execute(
                OutboundHttpClient.Request.builder(
                        "GET", URI.create("https://" + EXTERNAL_HOST + ":" + httpsOriginPort + "/tls"))
                        .build());
        assertThat(tlsRes.statusCode()).isEqualTo(200);
        assertThat(tlsRes.proxied()).isTrue();
        assertThat(tlsRes.bodyUtf8()).isEqualTo("tls-host=" + EXTERNAL_HOST + ":" + httpsOriginPort);
        assertThat(observedConnectTargets).containsExactly(
                EXTERNAL_HOST + ":" + httpOriginPort,
                EXTERNAL_HOST + ":" + httpsOriginPort);

        proxyResponseStatus.set(403);
        assertThatThrownBy(() -> client.execute(
                OutboundHttpClient.Request.builder(
                        "GET", URI.create("https://" + EXTERNAL_HOST + ":" + httpsOriginPort + "/tls"))
                        .build()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("403");
    }

    @Test
    void jgitTransportHonorsSelectedConnectProxyAndFailsClosedWhenUnadmitted() throws Exception {
        String pkt = "001e# service=git-upload-pack\n0000"
                + "003d0123456789abcdef0123456789abcdef01234567 refs/heads/main\n0000";
        originHttp.createContext("/repo.git/info/refs", exchange -> {
            byte[] payload = pkt.getBytes(StandardCharsets.US_ASCII);
            exchange.getResponseHeaders().set(
                    "Content-Type", "application/x-git-upload-pack-advertisement");
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        });
        originHttp.start();
        int gitOriginPort = originHttp.getAddress().getPort();

        int proxyPort = startConnectProxy(Map.of(
                EXTERNAL_HOST + ":" + gitOriginPort,
                new InetSocketAddress("127.0.0.1", gitOriginPort)));
        ProxySelector selector = fixedHttpProxySelector("127.0.0.1", proxyPort);
        String remoteUrl = "http://" + EXTERNAL_HOST + ":" + gitOriginPort + "/repo.git";

        ProxySelector previous = ProxySelector.getDefault();
        ProxySelector.setDefault(selector);
        try {
            OutboundHttpClient deniedClient = new OutboundHttpClient(OutboundChannelPolicy.defaults());
            OutboundJGitTransport deniedTransport = new OutboundJGitTransport(deniedClient);
            LsRemoteCommand deniedCmd = Git.lsRemoteRepository().setRemote(remoteUrl);
            deniedTransport.configure(deniedCmd);
            assertThatThrownBy(deniedCmd::call)
                    .satisfies(err -> assertThat(OutboundJGitTransport.findPolicyCause(err))
                            .isNotNull()
                            .hasMessageContaining("proxy loopback"));

            OutboundChannelPolicy admittedPolicy = OutboundChannelPolicy.builder()
                    .allowCidr("127.0.0.1/32")
                    .build();
            OutboundHttpClient admittedClient = new OutboundHttpClient(admittedPolicy, host -> {
                throw new AssertionError("JGit target DNS must be delegated to CONNECT proxy: " + host);
            });
            OutboundJGitTransport admittedTransport = new OutboundJGitTransport(admittedClient);
            LsRemoteCommand admittedCmd = Git.lsRemoteRepository().setRemote(remoteUrl);
            admittedTransport.configure(admittedCmd);
            Collection<Ref> refs = admittedCmd.call();
            assertThat(refs).extracting(Ref::getName).containsExactly("refs/heads/main");
            assertThat(observedConnectTargets).contains(EXTERNAL_HOST + ":" + gitOriginPort);
        } finally {
            ProxySelector.setDefault(previous);
        }
    }

    private int startConnectProxy(Map<String, InetSocketAddress> routes) throws IOException {
        proxyServer = new ServerSocket(0, 16, InetAddress.ofLiteral("127.0.0.1"));
        int port = proxyServer.getLocalPort();
        executor.submit(() -> {
            while (!proxyServer.isClosed()) {
                try {
                    Socket clientSocket = proxyServer.accept();
                    executor.submit(() -> handleConnectClient(clientSocket, routes));
                } catch (IOException ignored) {
                    return;
                }
            }
        });
        return port;
    }

    private void handleConnectClient(Socket clientSocket, Map<String, InetSocketAddress> routes) {
        try (Socket client = clientSocket) {
            InputStream in = client.getInputStream();
            OutputStream out = client.getOutputStream();
            String requestLine = readAsciiLine(in);
            if (requestLine == null || !requestLine.startsWith("CONNECT ")) {
                out.write("HTTP/1.1 400 Bad Request\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                out.flush();
                return;
            }
            while (true) {
                String hdr = readAsciiLine(in);
                if (hdr == null || hdr.isEmpty()) {
                    break;
                }
            }
            int secondSpace = requestLine.indexOf(' ', 8);
            String authority = requestLine.substring(8, secondSpace);
            observedConnectTargets.add(authority);
            int status = proxyResponseStatus.get();
            if (status != 200) {
                out.write(("HTTP/1.1 " + status + " Denied\r\n\r\n")
                        .getBytes(StandardCharsets.US_ASCII));
                out.flush();
                return;
            }
            InetSocketAddress upstreamAddr = routes.get(authority);
            if (upstreamAddr == null) {
                out.write("HTTP/1.1 502 Unknown Route\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                out.flush();
                return;
            }
            try (Socket upstream = new Socket(Proxy.NO_PROXY)) {
                upstream.connect(upstreamAddr, 5_000);
                InputStream upstreamIn = upstream.getInputStream();
                OutputStream upstreamOut = upstream.getOutputStream();
                out.write("HTTP/1.1 200 Connection Established\r\n\r\n"
                        .getBytes(StandardCharsets.US_ASCII));
                out.flush();
                var f1 = executor.submit(() -> pipeHalf(in, upstreamOut, upstream));
                var f2 = executor.submit(() -> pipeHalf(upstreamIn, out, client));
                f1.get();
                f2.get();
            }
        } catch (Exception ignored) {
        }
    }

    private static void pipeHalf(InputStream src, OutputStream dst, Socket dstSocket) {
        byte[] buf = new byte[4096];
        try {
            int n;
            while ((n = src.read(buf)) >= 0) {
                dst.write(buf, 0, n);
                dst.flush();
            }
            dstSocket.shutdownOutput();
        } catch (IOException ignored) {
        }
    }

    private static String readAsciiLine(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(64);
        while (true) {
            int b = in.read();
            if (b < 0) {
                return buf.size() == 0 ? null : buf.toString(StandardCharsets.ISO_8859_1);
            }
            if (b == '\n') {
                byte[] bytes = buf.toByteArray();
                int len = bytes.length > 0 && bytes[bytes.length - 1] == '\r'
                        ? bytes.length - 1 : bytes.length;
                return new String(bytes, 0, len, StandardCharsets.ISO_8859_1);
            }
            buf.write(b);
        }
    }

    private static ProxySelector fixedHttpProxySelector(String proxyHost, int proxyPort) {
        Proxy proxy = new Proxy(
                Proxy.Type.HTTP, InetSocketAddress.createUnresolved(proxyHost, proxyPort));
        return new ProxySelector() {
            @Override
            public List<Proxy> select(URI uri) {
                return List.of(proxy);
            }

            @Override
            public void connectFailed(URI uri, SocketAddress sa, IOException ioe) {
            }
        };
    }

    private static SSLContext buildSelfSignedSslContext(Path tempDir, String dnsName)
            throws Exception {
        Path ksPath = tempDir.resolve("test-tls.p12");
        Process keytool = new ProcessBuilder(
                "keytool", "-genkeypair",
                "-alias", "server",
                "-keyalg", "RSA",
                "-keysize", "2048",
                "-storetype", "PKCS12",
                "-keystore", ksPath.toString(),
                "-storepass", KEYSTORE_PASSWORD,
                "-keypass", KEYSTORE_PASSWORD,
                "-dname", "CN=" + dnsName,
                "-ext", "SAN=dns:" + dnsName,
                "-validity", "1")
                .redirectErrorStream(true)
                .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (keytool.waitFor() != 0) {
            throw new IllegalStateException("keytool failed: " + output);
        }
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(ksPath)) {
            ks.load(in, KEYSTORE_PASSWORD.toCharArray());
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, KEYSTORE_PASSWORD.toCharArray());
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ks);
        SSLContext ssl = SSLContext.getInstance("TLS");
        ssl.init(kmf.getKeyManagers(), tmf.getTrustManagers(), null);
        return ssl;
    }
}
