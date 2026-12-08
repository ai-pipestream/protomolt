package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.grpc.policy.OutboundHttpUrlConnection;
import org.eclipse.jgit.api.TransportCommand;
import org.eclipse.jgit.transport.Transport;
import org.eclipse.jgit.transport.TransportHttp;
import org.eclipse.jgit.transport.URIish;
import org.eclipse.jgit.transport.http.HttpConnection;
import org.eclipse.jgit.transport.http.HttpConnectionFactory;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ProtocolException;
import java.net.Proxy;
import java.net.URL;
import java.security.KeyManagementException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Package-private JGit federation transport guard routing HTTP(S) remotes through
 * {@link OutboundHttpUrlConnection} and refusing non-HTTP transports unless {@code file} is
 * explicitly permitted by policy.
 */
final class RegistryGitTransport {

    private final OutboundHttpClient httpClient;

    RegistryGitTransport(OutboundHttpClient httpClient) {
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
    }

    void validateRemote(String remoteUrl) {
        httpClient.validateRepositoryUri(remoteUrl, false);
    }

    void configure(TransportCommand<?, ?> command) {
        long deadlineMillis = httpClient.maxDeadlineMillis();
        int timeoutSeconds = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, (deadlineMillis + 999L) / 1000L));
        command.setTimeout(timeoutSeconds);
        HttpConnectionFactory factory = new Factory(httpClient);
        command.setTransportConfigCallback(transport -> {
            if (transport instanceof TransportHttp httpTransport) {
                httpTransport.setHttpConnectionFactory(factory);
                return;
            }
            if (isLocalFileTransport(transport)) {
                if (!httpClient.allowsScheme("file")) {
                    throw new OutboundChannelPolicyException(
                            "outbound target scheme is not allowed: file");
                }
                return;
            }
            throw new OutboundChannelPolicyException(
                    "outbound Git transport is not allowed: " + transport.getClass().getSimpleName());
        });
    }

    private static boolean isLocalFileTransport(Transport transport) {
        if (!"TransportLocal".equals(transport.getClass().getSimpleName())) {
            return false;
        }
        URIish uri = transport.getURI();
        return uri != null
                && "file".equalsIgnoreCase(uri.getScheme())
                && uri.getHost() == null
                && uri.getUser() == null;
    }

    static OutboundChannelPolicyException findPolicyCause(Throwable error) {
        for (Throwable cur = error; cur != null; cur = cur.getCause()) {
            if (cur instanceof OutboundChannelPolicyException policyEx) {
                return policyEx;
            }
            for (Throwable sup : cur.getSuppressed()) {
                if (sup instanceof OutboundChannelPolicyException supPolicy) {
                    return supPolicy;
                }
            }
        }
        return null;
    }

    private record Factory(OutboundHttpClient client) implements HttpConnectionFactory {
        @Override
        public HttpConnection create(URL url) {
            return new JGitConnection(new OutboundHttpUrlConnection(client, url));
        }

        @Override
        public HttpConnection create(URL url, Proxy proxy) {
            return new JGitConnection(new OutboundHttpUrlConnection(client, url));
        }
    }

    private record JGitConnection(OutboundHttpUrlConnection delegate) implements HttpConnection {
        @Override public int getResponseCode() throws IOException { return delegate.getResponseCode(); }
        @Override public URL getURL() { return delegate.getURL(); }
        @Override public String getResponseMessage() throws IOException { return delegate.getResponseMessage(); }
        @Override public Map<String, List<String>> getHeaderFields() { return delegate.getHeaderFields(); }
        @Override public void setRequestProperty(String n, String v) { delegate.setRequestProperty(n, v); }
        @Override public void setRequestMethod(String m) throws ProtocolException { delegate.setRequestMethod(m); }
        @Override public void setUseCaches(boolean u) { delegate.setUseCaches(u); }
        @Override public void setConnectTimeout(int t) { delegate.setConnectTimeout(t); }
        @Override public void setReadTimeout(int t) { delegate.setReadTimeout(t); }
        @Override public String getContentType() { return delegate.getContentType(); }
        @Override public InputStream getInputStream() throws IOException { return delegate.getInputStream(); }
        @Override public String getHeaderField(String n) { return delegate.getHeaderField(n); }
        @Override public List<String> getHeaderFields(String n) {
            List<String> v = delegate.getHeaderFields().get(n);
            return v == null ? List.of() : v;
        }
        @Override public int getContentLength() { return delegate.getContentLength(); }
        @Override public void setInstanceFollowRedirects(boolean f) { delegate.setInstanceFollowRedirects(f); }
        @Override public void setDoOutput(boolean d) { delegate.setDoOutput(d); }
        @Override public void setFixedLengthStreamingMode(int l) { delegate.setFixedLengthStreamingMode(l); }
        @Override public OutputStream getOutputStream() { return delegate.getOutputStream(); }
        @Override public void setChunkedStreamingMode(int l) { delegate.setChunkedStreamingMode(l); }
        @Override public String getRequestMethod() { return delegate.getRequestMethod(); }
        @Override public boolean usingProxy() { return false; }
        @Override public void connect() throws IOException { delegate.connect(); }
        @Override
        public void configure(KeyManager[] km, TrustManager[] tm, SecureRandom random)
                throws NoSuchAlgorithmException, KeyManagementException {
            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(km, tm, random);
            delegate.setSSLSocketFactory(ctx.getSocketFactory());
        }
        @Override public void setHostnameVerifier(HostnameVerifier v) { delegate.setHostnameVerifier(v); }
    }
}
