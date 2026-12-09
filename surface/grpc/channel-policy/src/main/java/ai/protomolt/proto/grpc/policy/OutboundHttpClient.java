package ai.protomolt.proto.grpc.policy;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Policy-enforcing outbound HTTP/1.1 and repository-URI guard backed by an
 * {@link OutboundChannelPolicy}.
 *
 * <p>Every request validates scheme, host and port allowlists, plaintext and TLS toggles,
 * request and response byte caps, per-request deadlines, and bounded concurrency slots before
 * resolving the target host, filtering every resolved IP through {@link OutboundAddressRule},
 * and opening a direct {@link Socket} pinned to the admitted {@link InetAddress}. Redirects
 * re-run the full target and resolved-IP gate on every hop, refuse HTTPS-to-HTTP downgrades,
 * and strip authentication headers whenever the origin changes.</p>
 */
public final class OutboundHttpClient {

    /** Maximum number of policy-validated HTTP redirect hops per request. */
    public static final int MAX_REDIRECTS = 5;

    private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);

    /** Resolves DNS hostnames to IP addresses before pre-connect address-rule filtering. */
    @FunctionalInterface
    public interface AddressResolver {
        InetAddress[] resolve(String host) throws IOException;
    }

    private final OutboundChannelPolicy policy;
    private final AddressResolver addressResolver;
    private final SSLSocketFactory sslSocketFactory;
    private final HostnameVerifier hostnameVerifier;
    private final Supplier<ProxySelector> proxySelector;

    /** Creates an HTTP transport enforcing {@code policy} with system DNS and TLS defaults. */
    public OutboundHttpClient(OutboundChannelPolicy policy) {
        this(policy, InetAddress::getAllByName, defaultSslSocketFactory(), null);
    }

    /** Creates an HTTP transport with a custom DNS resolver seam for deterministic testing. */
    public OutboundHttpClient(OutboundChannelPolicy policy, AddressResolver addressResolver) {
        this(policy, addressResolver, defaultSslSocketFactory(), null);
    }

    /** Creates an HTTP transport with explicit TLS socket factory and optional hostname verifier. */
    public OutboundHttpClient(OutboundChannelPolicy policy, AddressResolver addressResolver,
                              SSLSocketFactory sslSocketFactory, HostnameVerifier hostnameVerifier) {
        this(policy, addressResolver, sslSocketFactory, hostnameVerifier, ProxySelector::getDefault);
    }

    private OutboundHttpClient(OutboundChannelPolicy policy, AddressResolver addressResolver,
                               SSLSocketFactory sslSocketFactory, HostnameVerifier hostnameVerifier,
                               Supplier<ProxySelector> proxySelector) {
        this.policy = Objects.requireNonNull(policy, "policy");
        this.addressResolver = Objects.requireNonNull(addressResolver, "addressResolver");
        this.sslSocketFactory = Objects.requireNonNull(sslSocketFactory, "sslSocketFactory");
        this.hostnameVerifier = hostnameVerifier;
        this.proxySelector = Objects.requireNonNull(proxySelector, "proxySelector");
    }

    public OutboundChannelPolicy policy() {
        return policy;
    }

    public boolean allowsScheme(String scheme) {
        return policy.allowsScheme(scheme);
    }

    public long maxDeadlineMillis() {
        return policy.maxDeadlineMillis();
    }

    /** Returns a copy sharing this policy, DNS resolver, and proxy selector with custom TLS settings. */
    public OutboundHttpClient withTls(SSLSocketFactory customSslFactory,
                                      HostnameVerifier customVerifier) {
        return new OutboundHttpClient(
                policy, addressResolver,
                customSslFactory != null ? customSslFactory : sslSocketFactory,
                customVerifier != null ? customVerifier : hostnameVerifier,
                proxySelector);
    }

    /** Returns a copy using {@code customSelector} (or direct-only when {@code null}) instead of {@link ProxySelector#getDefault()}. */
    public OutboundHttpClient withProxySelector(ProxySelector customSelector) {
        return new OutboundHttpClient(
                policy, addressResolver, sslSocketFactory, hostnameVerifier, () -> customSelector);
    }

    boolean selectsProxy(URI uri) {
        return OutboundHttpProxy.selectProxy(uri, null, proxySelector).type() != Proxy.Type.DIRECT;
    }

    /**
     * Validates an {@code http} or {@code https} URI against the policy's scheme, host, port,
     * TLS/plaintext, and literal-IP rules without resolving DNS.
     */
    public OutboundChannelPolicy.ValidatedTarget validateHttpUri(URI uri) {
        if (uri == null) {
            throw new OutboundChannelPolicyException("outbound HTTP URI must not be null");
        }
        if (uri.getRawUserInfo() != null) {
            throw new OutboundChannelPolicyException(
                    "outbound HTTP URI must not carry embedded userinfo credentials");
        }
        String scheme = uri.getScheme();
        if (scheme == null || scheme.isBlank()) {
            throw new OutboundChannelPolicyException("outbound HTTP URI must declare http or https");
        }
        String normalizedScheme = scheme.toLowerCase(Locale.ROOT);
        boolean tls;
        if (normalizedScheme.equals("https")) {
            tls = true;
        } else if (normalizedScheme.equals("http")) {
            tls = false;
        } else {
            throw new OutboundChannelPolicyException(
                    "outbound target scheme is not allowed: " + normalizedScheme);
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw new OutboundChannelPolicyException(
                    "outbound HTTP URI has no valid host: " + sanitizeUriText(uri.toString()));
        }
        int port = uri.getPort();
        if (port == -1) {
            port = tls ? 443 : 80;
        } else if (port < 1 || port > 65535) {
            throw new OutboundChannelPolicyException(
                    "outbound HTTP target port must be between 1 and 65535");
        }
        return policy.validateTarget(formatHostPort(host, port), tls);
    }

    /**
     * Validates a Git or Maven repository URI: {@code http}/{@code https} targets are validated
     * against {@link #validateHttpUri(URI)}, local {@code file:} URIs without a remote host are
     * admitted only when {@code allowLocalFile} is true (or {@code policy} explicitly allows the
     * {@code file} scheme), and every other scheme or SCP/bare-path syntax fails closed.
     *
     * @return the local {@link Path} when the URI is an admitted {@code file:} repository, or
     *         {@link Optional#empty()} when it is an admitted {@code http}/{@code https} URI
     */
    public Optional<Path> validateRepositoryUri(String rawUri, boolean allowLocalFile) {
        if (rawUri == null || rawUri.isBlank() || !rawUri.equals(rawUri.trim())) {
            throw new OutboundChannelPolicyException(
                    "outbound repository URI must be a non-blank value without surrounding whitespace");
        }
        if (!hasExplicitUriScheme(rawUri)) {
            throw new OutboundChannelPolicyException(
                    "outbound target scheme is not allowed: local path or SCP syntax");
        }
        URI uri;
        try {
            uri = new URI(rawUri);
        } catch (URISyntaxException e) {
            throw new OutboundChannelPolicyException(
                    "outbound repository URI is malformed: " + sanitizeUriText(rawUri));
        }
        String scheme = uri.getScheme();
        if (scheme == null || scheme.isBlank()) {
            throw new OutboundChannelPolicyException(
                    "outbound target scheme is not allowed: local path or SCP syntax");
        }
        String normalized = scheme.toLowerCase(Locale.ROOT);
        if (normalized.equals("http") || normalized.equals("https")) {
            validateHttpUri(uri);
            return Optional.empty();
        }
        if (normalized.equals("file")) {
            if (uri.getRawUserInfo() != null) {
                throw new OutboundChannelPolicyException(
                        "outbound file URI must not carry userinfo");
            }
            String authority = uri.getRawAuthority();
            if (authority != null && !authority.isEmpty()) {
                throw new OutboundChannelPolicyException(
                        "outbound file URI must not name a remote authority");
            }
            if (!allowLocalFile && !policy.allowsScheme("file")) {
                throw new OutboundChannelPolicyException(
                        "outbound target scheme is not allowed: file");
            }
            try {
                return Optional.of(Path.of(uri).toAbsolutePath().normalize());
            } catch (IllegalArgumentException e) {
                throw new OutboundChannelPolicyException(
                        "outbound file URI does not name a valid local path");
            }
        }
        throw new OutboundChannelPolicyException(
                "outbound target scheme is not allowed: " + normalized);
    }

    /** Redacts embedded userinfo, query parameters, and fragments before logging or exceptions. */
    public static String sanitizeUriText(String rawUri) {
        if (rawUri == null || rawUri.isBlank()) {
            return "<empty>";
        }
        String trimmed = rawUri.trim();
        int query = trimmed.indexOf('?');
        if (query >= 0) {
            trimmed = trimmed.substring(0, query);
        }
        int fragment = trimmed.indexOf('#');
        if (fragment >= 0) {
            trimmed = trimmed.substring(0, fragment);
        }
        int schemeSep = trimmed.indexOf("://");
        int authStart = schemeSep >= 0 ? schemeSep + 3 : 0;
        int slash = trimmed.indexOf('/', authStart);
        int authEnd = slash >= 0 ? slash : trimmed.length();
        int at = trimmed.substring(authStart, authEnd).lastIndexOf('@');
        if (at >= 0) {
            return trimmed.substring(0, authStart) + trimmed.substring(authStart + at + 1);
        }
        return trimmed;
    }

    /** Executes one policy-guarded HTTP/1.1 request, re-validating every redirect hop. */
    public Response execute(Request request) throws IOException {
        Objects.requireNonNull(request, "request");
        byte[] initialBody = request.body();
        if (initialBody.length > policy.maxOutboundMessageBytes()) {
            throw new OutboundChannelPolicyException("outbound HTTP payload of "
                    + initialBody.length + " bytes exceeds outbound policy maximum of "
                    + policy.maxOutboundMessageBytes() + " bytes");
        }
        long deadlineMs = effectiveDeadlineMillis(request);
        URI currentUri = request.uri();
        validateHttpUri(currentUri);

        if (!policy.channelSlots().tryAcquire()) {
            throw new OutboundChannelPolicyException(
                    "outbound channel concurrency limit is exhausted", true);
        }
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(deadlineMs);
        try {
            String currentMethod = request.method();
            byte[] currentBody = initialBody;
            Map<String, List<String>> currentHeaders = request.headers();
            boolean usedProxy = false;

            for (int hop = 0; ; hop++) {
                OutboundChannelPolicy.ValidatedTarget target = validateHttpUri(currentUri);
                Proxy selectedProxy = OutboundHttpProxy.selectProxy(
                        currentUri, request.proxy(), proxySelector);
                OutboundHttpProxy.Route route = OutboundHttpProxy.resolveRoute(
                        target, selectedProxy, policy, addressResolver);
                usedProxy |= route.proxied();
                OutboundHttpWire.WireRequest wireRequest = new OutboundHttpWire.WireRequest(
                        currentMethod,
                        OutboundHttpWire.requestTarget(currentUri),
                        OutboundHttpWire.hostHeaderValue(target),
                        currentHeaders,
                        currentBody);
                OutboundHttpWire.RawResponse raw = route.proxied()
                        ? sendOverProxyTunnel(target, route, wireRequest,
                                request.connectTimeout(), deadlineNanos)
                        : sendOverPinnedSocket(target, resolveAdmittedAddresses(target),
                                wireRequest, request.connectTimeout(), deadlineNanos);

                if (!isRedirectStatus(raw.statusCode())) {
                    return new Response(raw.statusCode(), raw.reasonPhrase(),
                            currentUri, raw.headers(), raw.body(), usedProxy);
                }
                String location = firstHeader(raw.headers(), "Location");
                if (location == null || location.isBlank()) {
                    return new Response(raw.statusCode(), raw.reasonPhrase(),
                            currentUri, raw.headers(), raw.body(), usedProxy);
                }
                URI nextUri = resolveRedirectTarget(currentUri, target.tls(), location);
                if (!request.followRedirects()) {
                    return new Response(raw.statusCode(), raw.reasonPhrase(),
                            currentUri, raw.headers(), raw.body(), usedProxy);
                }
                if (hop >= MAX_REDIRECTS) {
                    throw new OutboundChannelPolicyException(
                            "outbound HTTP redirect limit (" + MAX_REDIRECTS + ") exceeded");
                }
                if (!OutboundHttpWire.sameOrigin(currentUri, nextUri)) {
                    currentHeaders = OutboundHttpWire.stripSensitiveHeaders(currentHeaders);
                }
                if (rewritesRedirectToGet(raw.statusCode(), currentMethod)) {
                    currentMethod = "GET";
                    currentBody = new byte[0];
                    currentHeaders = OutboundHttpWire.stripHeader(currentHeaders, "content-type");
                }
                currentUri = nextUri;
            }
        } finally {
            policy.channelSlots().release();
        }
    }

    private long effectiveDeadlineMillis(Request request) {
        if (request.explicitTimeout()) {
            long requested = toPositiveMillis(request.requestTimeout(), "HTTP request timeout");
            policy.validateDeadline(requested);
            return requested;
        }
        long fallback = toPositiveMillis(request.requestTimeout(), "HTTP request timeout");
        return Math.min(fallback, policy.maxDeadlineMillis());
    }

    private static long toPositiveMillis(Duration duration, String what) {
        if (duration == null || duration.isZero() || duration.isNegative()) {
            throw new OutboundChannelPolicyException(what + " must be positive");
        }
        try {
            return Math.max(1L, duration.toMillis());
        } catch (ArithmeticException e) {
            throw new OutboundChannelPolicyException(what + " is too large");
        }
    }

    private List<InetAddress> resolveAdmittedAddresses(OutboundChannelPolicy.ValidatedTarget target)
            throws IOException {
        if (!target.scheme().equals("dns")) {
            return List.of(InetAddress.ofLiteral(target.host()));
        }
        InetAddress[] resolved = addressResolver.resolve(target.host());
        if (resolved == null || resolved.length == 0) {
            throw new IOException("DNS returned no addresses for " + target.host());
        }
        List<InetAddress> admitted = new ArrayList<>(resolved.length);
        Set<String> refusedClasses = new TreeSet<>();
        for (InetAddress candidate : resolved) {
            if (candidate == null) {
                continue;
            }
            OutboundAddressRule.AddressClass refused = policy.addressRule().refusedClass(candidate);
            if (refused == null) {
                admitted.add(candidate);
            } else {
                refusedClasses.add(refused.label());
            }
        }
        if (admitted.isEmpty()) {
            String classes = refusedClasses.isEmpty()
                    ? "unresolved" : String.join(", ", refusedClasses);
            throw new OutboundChannelPolicyException("outbound policy refused every address"
                    + " resolved for " + formatHostPort(target.host(), target.port())
                    + " (" + classes + "); " + policy.addressRule().uncovered("them"));
        }
        return admitted;
    }

    private OutboundHttpWire.RawResponse sendOverProxyTunnel(
            OutboundChannelPolicy.ValidatedTarget target, OutboundHttpProxy.Route route,
            OutboundHttpWire.WireRequest wireRequest, Duration connectTimeout, long deadlineNanos)
            throws IOException {
        int connectMs = (int) Math.min(
                toPositiveMillis(connectTimeout, "HTTP connect timeout"),
                OutboundHttpWire.remainingMillis(deadlineNanos));
        try (Socket raw = OutboundHttpProxy.openTunnel(
                route, formatHostPort(target.host(), target.port()), connectMs, deadlineNanos);
             Socket active = target.tls() ? upgradeToTls(raw, target, deadlineNanos) : raw) {
            return OutboundHttpWire.exchange(
                    active, wireRequest, deadlineNanos, policy.maxInboundMessageBytes());
        }
    }

    private OutboundHttpWire.RawResponse sendOverPinnedSocket(
            OutboundChannelPolicy.ValidatedTarget target, List<InetAddress> admitted,
            OutboundHttpWire.WireRequest wireRequest, Duration connectTimeout, long deadlineNanos)
            throws IOException {
        IOException lastConnectError = null;
        long timeoutMillis = toPositiveMillis(connectTimeout, "HTTP connect timeout");
        for (InetAddress address : admitted) {
            int connectMs = (int) Math.min(timeoutMillis, OutboundHttpWire.remainingMillis(deadlineNanos));
            try (Socket raw = new Socket(Proxy.NO_PROXY)) {
                try {
                    raw.connect(new InetSocketAddress(address, target.port()), connectMs);
                } catch (IOException e) {
                    if (lastConnectError != null) {
                        e.addSuppressed(lastConnectError);
                    }
                    lastConnectError = e;
                    continue;
                }
                // Once the exchange starts the server may commit a mutation even if its reply is lost.
                try (Socket active = target.tls()
                        ? upgradeToTls(raw, target, deadlineNanos) : raw) {
                    return OutboundHttpWire.exchange(
                            active, wireRequest, deadlineNanos, policy.maxInboundMessageBytes());
                }
            }
        }
        throw Objects.requireNonNull(lastConnectError, "no admitted address attempted");
    }

    private Socket upgradeToTls(Socket raw, OutboundChannelPolicy.ValidatedTarget target,
                                long deadlineNanos) throws IOException {
        SSLSocket ssl = (SSLSocket) sslSocketFactory.createSocket(
                raw, target.host(), target.port(), true);
        ssl.setSoTimeout(OutboundHttpWire.remainingMillis(deadlineNanos));
        SSLParameters params = ssl.getSSLParameters();
        if (hostnameVerifier == null) {
            params.setEndpointIdentificationAlgorithm("HTTPS");
        }
        if (target.scheme().equals("dns")) {
            params.setServerNames(List.of(new SNIHostName(target.host())));
        }
        ssl.setSSLParameters(params);
        ssl.startHandshake();
        if (hostnameVerifier != null && !hostnameVerifier.verify(target.host(), ssl.getSession())) {
            ssl.close();
            throw new SSLHandshakeException(
                    "TLS peer certificate did not match host " + target.host());
        }
        return ssl;
    }

    private URI resolveRedirectTarget(URI currentUri, boolean currentTls, String location) {
        URI next;
        try {
            next = currentUri.resolve(location.trim());
        } catch (IllegalArgumentException e) {
            throw new OutboundChannelPolicyException("outbound HTTP redirect Location is malformed");
        }
        OutboundChannelPolicy.ValidatedTarget validatedNext = validateHttpUri(next);
        if (currentTls && !validatedNext.tls()) {
            throw new OutboundChannelPolicyException(
                    "outbound policy refused HTTPS to HTTP redirect downgrade");
        }
        return next;
    }

    private static boolean isRedirectStatus(int status) {
        return status == 301 || status == 302 || status == 303 || status == 307 || status == 308;
    }

    private static boolean rewritesRedirectToGet(int status, String method) {
        if (status == 303) {
            return !method.equalsIgnoreCase("HEAD");
        }
        return (status == 301 || status == 302) && method.equalsIgnoreCase("POST");
    }

    static String formatHostPort(String host, int port) {
        String trimmed = host.startsWith("[") && host.endsWith("]")
                ? host.substring(1, host.length() - 1) : host;
        return (trimmed.indexOf(':') >= 0 ? "[" + trimmed + "]" : trimmed) + ":" + port;
    }

    private static String firstHeader(Map<String, List<String>> headers, String name) {
        List<String> values = headers.get(name);
        return values == null || values.isEmpty() ? null : values.getFirst();
    }

    static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    private static boolean hasExplicitUriScheme(String raw) {
        int colon = raw.indexOf(':');
        if (colon <= 0) {
            return false;
        }
        char first = raw.charAt(0);
        if (!((first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z'))) {
            return false;
        }
        for (int i = 1; i < colon; i++) {
            char c = raw.charAt(i);
            boolean valid = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9') || c == '+' || c == '-' || c == '.';
            if (!valid) {
                return false;
            }
        }
        return true;
    }

    private static SSLSocketFactory defaultSslSocketFactory() {
        try {
            return SSLContext.getDefault().getSocketFactory();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Default SSLContext unavailable", e);
        }
    }

    /** Immutable HTTP request specification. */
    public static final class Request {
        private final String method;
        private final URI uri;
        private final Map<String, List<String>> headers;
        private final byte[] body;
        private final Duration connectTimeout;
        private final Duration requestTimeout;
        private final boolean explicitTimeout;
        private final boolean followRedirects;
        private final Proxy proxy;

        private Request(Builder builder) {
            this.method = builder.method;
            this.uri = builder.uri;
            this.headers = OutboundHttpWire.copyHeaders(builder.headers);
            this.body = builder.body.clone();
            this.connectTimeout = builder.connectTimeout;
            this.requestTimeout = builder.requestTimeout;
            this.explicitTimeout = builder.explicitTimeout;
            this.followRedirects = builder.followRedirects;
            this.proxy = builder.proxy;
        }

        public static Builder builder(String method, URI uri) {
            return new Builder(method, uri);
        }

        public String method() { return method; }
        public URI uri() { return uri; }
        public Map<String, List<String>> headers() { return headers; }
        public byte[] body() { return body.clone(); }
        public Duration connectTimeout() { return connectTimeout; }
        public Duration requestTimeout() { return requestTimeout; }
        boolean explicitTimeout() { return explicitTimeout; }
        public boolean followRedirects() { return followRedirects; }
        public Proxy proxy() { return proxy; }

        /** Builder for {@link Request}. */
        public static final class Builder {
            private final String method;
            private final URI uri;
            private final Map<String, List<String>> headers = new LinkedHashMap<>();
            private byte[] body = new byte[0];
            private Duration connectTimeout = DEFAULT_CONNECT_TIMEOUT;
            private Duration requestTimeout = Duration.ofSeconds(30);
            private boolean explicitTimeout;
            private boolean followRedirects = true;
            private Proxy proxy;

            private Builder(String method, URI uri) {
                this.method = Objects.requireNonNull(method, "method");
                this.uri = Objects.requireNonNull(uri, "uri");
            }

            public Builder header(String name, String value) {
                Objects.requireNonNull(name, "name");
                Objects.requireNonNull(value, "value");
                headers.computeIfAbsent(name, ignored -> new ArrayList<>()).add(value);
                return this;
            }

            public Builder headers(Map<String, List<String>> allHeaders) {
                if (allHeaders != null) {
                    for (Map.Entry<String, List<String>> entry : allHeaders.entrySet()) {
                        for (String val : entry.getValue()) {
                            header(entry.getKey(), val);
                        }
                    }
                }
                return this;
            }

            public Builder body(byte[] bytes) {
                this.body = bytes == null ? new byte[0] : bytes.clone();
                return this;
            }

            public Builder bodyUtf8(String text) {
                return body(text == null ? new byte[0] : text.getBytes(StandardCharsets.UTF_8));
            }

            public Builder connectTimeout(Duration timeout) {
                this.connectTimeout = Objects.requireNonNull(timeout, "connectTimeout");
                return this;
            }

            /** Sets an explicit caller deadline; values above {@code policy.maxDeadline} fail. */
            public Builder timeout(Duration timeout) {
                this.requestTimeout = Objects.requireNonNull(timeout, "timeout");
                this.explicitTimeout = true;
                return this;
            }

            /** Sets a client default timeout, clamped to {@code policy.maxDeadline}. */
            public Builder defaultTimeout(Duration timeout) {
                this.requestTimeout = Objects.requireNonNull(timeout, "timeout");
                this.explicitTimeout = false;
                return this;
            }

            public Builder followRedirects(boolean follow) {
                this.followRedirects = follow;
                return this;
            }

            /** Pins an explicit {@link Proxy} (or {@link Proxy#NO_PROXY}) instead of {@link ProxySelector}. */
            public Builder proxy(Proxy proxy) {
                this.proxy = proxy;
                return this;
            }

            public Request build() {
                return new Request(this);
            }
        }
    }

    /** Immutable HTTP response returned by {@link #execute(Request)}. */
    public static final class Response {
        private final int statusCode;
        private final String reasonPhrase;
        private final URI uri;
        private final Map<String, List<String>> headers;
        private final byte[] body;
        private final boolean proxied;

        Response(int statusCode, String reasonPhrase, URI uri,
                 Map<String, List<String>> headers, byte[] body, boolean proxied) {
            this.statusCode = statusCode;
            this.reasonPhrase = Objects.requireNonNull(reasonPhrase, "reasonPhrase");
            this.uri = Objects.requireNonNull(uri, "uri");
            this.headers = headers;
            this.body = body.clone();
            this.proxied = proxied;
        }

        public int statusCode() { return statusCode; }
        public String reasonPhrase() { return reasonPhrase; }
        public URI uri() { return uri; }
        public Map<String, List<String>> headers() { return headers; }
        public byte[] body() { return body.clone(); }
        public boolean proxied() { return proxied; }

        public String firstHeader(String name) {
            List<String> values = headers.get(name);
            return values == null || values.isEmpty() ? null : values.getFirst();
        }

        public String bodyUtf8() {
            return new String(body, StandardCharsets.UTF_8);
        }
    }
}
