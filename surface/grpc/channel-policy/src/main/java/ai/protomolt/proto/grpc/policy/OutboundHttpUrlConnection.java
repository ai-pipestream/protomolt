package ai.protomolt.proto.grpc.policy;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLSocketFactory;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ProtocolException;
import java.net.Proxy;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.security.cert.Certificate;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * {@link HttpsURLConnection} adapter backed directly by {@link OutboundHttpClient}.
 *
 * <p>Allows callers whose SPI requires {@code HttpURLConnection}-shaped methods (such as JGit's
 * {@code HttpConnection}) to share one single policy-guarded request buffer, TLS customization,
 * and response stream implementation without duplicating HTTP connection state.</p>
 */
public final class OutboundHttpUrlConnection extends HttpsURLConnection {

    private OutboundHttpClient client;
    private final Proxy explicitProxy;
    private SSLSocketFactory customSslFactory;
    private HostnameVerifier customVerifier;
    private final Map<String, List<String>> requestHeaders = new LinkedHashMap<>();
    private Duration connectTimeoutDuration = Duration.ofSeconds(10);
    private Duration readTimeoutDuration;
    private BoundedRequestBuffer outputBuffer;
    private OutboundHttpClient.Response response;

    public OutboundHttpUrlConnection(OutboundHttpClient client, URL url) {
        this(client, url, null);
    }

    public OutboundHttpUrlConnection(OutboundHttpClient client, URL url, Proxy proxy) {
        super(Objects.requireNonNull(url, "url"));
        this.client = Objects.requireNonNull(client, "client");
        this.explicitProxy = proxy;
    }

    @Override
    public void connect() throws IOException {
        if (!doOutput) {
            executeIfNeeded();
        }
    }

    @Override
    public void disconnect() {
        connected = false;
    }

    @Override
    public boolean usingProxy() {
        if (response != null) {
            return response.proxied();
        }
        if (explicitProxy != null) {
            return explicitProxy.type() != Proxy.Type.DIRECT;
        }
        try {
            return client.selectsProxy(url.toURI());
        } catch (URISyntaxException e) {
            return false;
        }
    }

    @Override
    public void setRequestMethod(String method) throws ProtocolException {
        if (connected) {
            throw new ProtocolException("Cannot reset method after connection");
        }
        this.method = Objects.requireNonNull(method, "method");
    }

    @Override
    public void setRequestProperty(String key, String value) {
        if (key != null && value != null) {
            requestHeaders.put(key, List.of(value));
        }
    }

    @Override
    public void addRequestProperty(String key, String value) {
        if (key != null && value != null) {
            List<String> existing = requestHeaders.get(key);
            if (existing == null) {
                requestHeaders.put(key, List.of(value));
            } else {
                java.util.ArrayList<String> merged = new java.util.ArrayList<>(existing);
                merged.add(value);
                requestHeaders.put(key, Collections.unmodifiableList(merged));
            }
        }
    }

    @Override
    public void setConnectTimeout(int timeoutMillis) {
        super.setConnectTimeout(timeoutMillis);
        if (timeoutMillis > 0) {
            this.connectTimeoutDuration = Duration.ofMillis(timeoutMillis);
        }
    }

    @Override
    public void setReadTimeout(int timeoutMillis) {
        super.setReadTimeout(timeoutMillis);
        if (timeoutMillis > 0) {
            this.readTimeoutDuration = Duration.ofMillis(timeoutMillis);
        }
    }

    @Override
    public void setFixedLengthStreamingMode(int contentLength) {
        int max = client.policy().maxOutboundMessageBytes();
        if (contentLength > max) {
            throw new OutboundChannelPolicyException("outbound HTTP payload of "
                    + contentLength + " bytes exceeds outbound policy maximum of "
                    + max + " bytes");
        }
        super.setFixedLengthStreamingMode(contentLength);
    }

    @Override
    public OutputStream getOutputStream() {
        this.doOutput = true;
        if (outputBuffer == null) {
            outputBuffer = new BoundedRequestBuffer(client.policy().maxOutboundMessageBytes());
        }
        return outputBuffer;
    }

    @Override
    public int getResponseCode() throws IOException {
        return executeIfNeeded().statusCode();
    }

    @Override
    public String getResponseMessage() throws IOException {
        return executeIfNeeded().reasonPhrase();
    }

    @Override
    public InputStream getInputStream() throws IOException {
        OutboundHttpClient.Response res = executeIfNeeded();
        int status = res.statusCode();
        if (status == 404 || status == 410) {
            throw new FileNotFoundException(OutboundHttpClient.sanitizeUriText(url.toString()));
        }
        if (status >= 400) {
            throw new IOException("HTTP " + status + " from "
                    + OutboundHttpClient.sanitizeUriText(url.toString()));
        }
        return new ByteArrayInputStream(res.body());
    }

    @Override
    public InputStream getErrorStream() {
        if (response == null || response.statusCode() < 400) {
            return null;
        }
        return new ByteArrayInputStream(response.body());
    }

    @Override
    public String getHeaderField(String name) {
        try {
            return executeIfNeeded().firstHeader(name);
        } catch (IOException e) {
            return null;
        }
    }

    @Override
    public Map<String, List<String>> getHeaderFields() {
        try {
            return executeIfNeeded().headers();
        } catch (IOException e) {
            return Map.of();
        }
    }

    @Override
    public int getContentLength() {
        try {
            return executeIfNeeded().body().length;
        } catch (IOException e) {
            return -1;
        }
    }

    @Override
    public void setSSLSocketFactory(SSLSocketFactory sf) {
        this.customSslFactory = Objects.requireNonNull(sf, "sf");
        this.client = client.withTls(customSslFactory, customVerifier);
    }

    @Override
    public SSLSocketFactory getSSLSocketFactory() {
        return customSslFactory != null ? customSslFactory : HttpsURLConnection.getDefaultSSLSocketFactory();
    }

    @Override
    public void setHostnameVerifier(HostnameVerifier v) {
        this.customVerifier = Objects.requireNonNull(v, "v");
        this.client = client.withTls(customSslFactory, customVerifier);
    }

    @Override
    public HostnameVerifier getHostnameVerifier() {
        return customVerifier != null ? customVerifier : HttpsURLConnection.getDefaultHostnameVerifier();
    }

    @Override
    public String getCipherSuite() {
        return "";
    }

    @Override
    public Certificate[] getLocalCertificates() {
        return new Certificate[0];
    }

    @Override
    public Certificate[] getServerCertificates() {
        return new Certificate[0];
    }

    private OutboundHttpClient.Response executeIfNeeded() throws IOException {
        if (response != null) {
            return response;
        }
        URI targetUri;
        try {
            targetUri = url.toURI();
        } catch (URISyntaxException e) {
            throw new IOException("Malformed HTTP URL", e);
        }
        OutboundHttpClient.Request.Builder req = OutboundHttpClient.Request
                .builder(method, targetUri)
                .headers(requestHeaders)
                .connectTimeout(connectTimeoutDuration)
                .followRedirects(getInstanceFollowRedirects())
                .proxy(explicitProxy);
        if (readTimeoutDuration != null) {
            req.defaultTimeout(readTimeoutDuration);
        }
        if (outputBuffer != null) {
            req.body(outputBuffer.toByteArray());
        }
        connected = true;
        response = client.execute(req.build());
        this.url = response.uri().toURL();
        this.responseCode = response.statusCode();
        this.responseMessage = response.reasonPhrase();
        return response;
    }

    private static final class BoundedRequestBuffer extends OutputStream {
        private final int maxBytes;
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();

        private BoundedRequestBuffer(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        @Override
        public void write(int b) {
            checkAdditional(1);
            buffer.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) {
            Objects.checkFromIndexSize(off, len, b.length);
            checkAdditional(len);
            buffer.write(b, off, len);
        }

        private void checkAdditional(int len) {
            long next = (long) buffer.size() + len;
            if (next > maxBytes) {
                throw new OutboundChannelPolicyException("outbound HTTP payload of " + next
                        + " bytes exceeds outbound policy maximum of " + maxBytes + " bytes");
            }
        }

        byte[] toByteArray() {
            return buffer.toByteArray();
        }
    }
}
