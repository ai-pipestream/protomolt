package ai.protomolt.proto.grpc.policy;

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
 * Shared JGit {@link TransportCommand} guard that routes HTTP(S) remotes through
 * {@link OutboundHttpUrlConnection} (including CIDR-gated HTTP {@code CONNECT} proxy tunneling
 * when a proxy is selected) and refuses non-HTTP transports unless {@code file} is explicitly
 * permitted by {@link OutboundChannelPolicy}.
 *
 * <p>Packs, loose objects and ref advertisements are transfers: they stream under
 * {@link OutboundTransferLimits} (byte ceiling, idle timeout, overall deadline), not under the
 * gRPC message cap and deadline, so a repository larger than one gRPC message clones.</p>
 */
public final class OutboundJGitTransport {

    private static final String FILE_SCHEME = "file";
    private static final String LOCAL_TRANSPORT_CLASS = "TransportLocal";

    private final OutboundHttpClient httpClient;
    private final OutboundTransferLimits transferLimits;

    /**
     * Creates a JGit transport guard backed by {@code httpClient}, with the operator's transfer
     * budget from {@link OutboundTransferLimits#fromEnvironment()}.
     */
    public OutboundJGitTransport(OutboundHttpClient httpClient) {
        this(httpClient, OutboundTransferLimits.fromEnvironment());
    }

    /** Creates a JGit transport guard backed by {@code httpClient} with {@code transferLimits}. */
    public OutboundJGitTransport(OutboundHttpClient httpClient, OutboundTransferLimits transferLimits) {
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
        this.transferLimits = Objects.requireNonNull(transferLimits, "transferLimits");
    }

    /** The transfer budget every pack and object download streams under. */
    public OutboundTransferLimits transferLimits() {
        return transferLimits;
    }

    /** Validates a Git remote URI against the client's outbound repository policy. */
    public void validateRemote(String remoteUri) {
        httpClient.validateRepositoryUri(remoteUri, false);
    }

    /**
     * Attaches the policy-enforcing HTTP connection factory to {@code command}, with JGit's
     * timeout set to the transfer idle timeout (JGit applies it to connecting and to each read).
     */
    public void configure(TransportCommand<?, ?> command) {
        Objects.requireNonNull(command, "command");
        long idleMillis = transferLimits.idleTimeout().toMillis();
        int timeoutSeconds = (int) Math.max(
                1L, Math.min(Integer.MAX_VALUE, (idleMillis + 999L) / 1000L));
        command.setTimeout(timeoutSeconds);
        HttpConnectionFactory factory = new Factory(httpClient, transferLimits);
        command.setTransportConfigCallback(transport -> {
            if (transport instanceof TransportHttp httpTransport) {
                httpTransport.setHttpConnectionFactory(factory);
                return;
            }
            if (isLocalFileTransport(transport)) {
                if (!httpClient.allowsScheme(FILE_SCHEME)) {
                    throw new OutboundChannelPolicyException(
                            "outbound target scheme is not allowed: file");
                }
                return;
            }
            throw new OutboundChannelPolicyException(
                    "outbound Git transport is not allowed: "
                            + transport.getClass().getSimpleName());
        });
    }

    /** Unwraps an {@link OutboundChannelPolicyException} from a JGit transport exception chain. */
    public static OutboundChannelPolicyException findPolicyCause(Throwable error) {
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

    private static boolean isLocalFileTransport(Transport transport) {
        if (!LOCAL_TRANSPORT_CLASS.equals(transport.getClass().getSimpleName())) {
            return false;
        }
        URIish uri = transport.getURI();
        return uri != null
                && FILE_SCHEME.equalsIgnoreCase(uri.getScheme())
                && uri.getHost() == null
                && uri.getUser() == null;
    }

    private record Factory(OutboundHttpClient client, OutboundTransferLimits limits)
            implements HttpConnectionFactory {
        @Override
        public HttpConnection create(URL url) {
            return new JGitConnection(new OutboundHttpUrlConnection(client, url, null, limits));
        }

        @Override
        public HttpConnection create(URL url, Proxy proxy) {
            return new JGitConnection(new OutboundHttpUrlConnection(client, url, proxy, limits));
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
        @Override public boolean usingProxy() { return delegate.usingProxy(); }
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
