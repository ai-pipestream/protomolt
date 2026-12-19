package ai.protomolt.proto.grpc.policy;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Package-private HTTP/1.1 wire framing over a policy-validated, IP-pinned {@link Socket}.
 *
 * <p>Sends a single {@code Connection: close} HTTP/1.1 request and reads the bounded response
 * under the policy's remaining deadline and {@code maxInboundMessageBytes} ceiling. Header
 * names and values are checked for CR/LF characters before transmission, header blocks are
 * capped at {@value #MAX_HEADER_BLOCK_BYTES} bytes, and both {@code Content-Length} and
 * {@code Transfer-Encoding: chunked} bodies fail closed with
 * {@link OutboundChannelPolicyException} as soon as the inbound byte ceiling would be exceeded.
 */
final class OutboundHttpWire {

    static final int MAX_HEADER_BLOCK_BYTES = 64 * 1024;
    private static final int READ_BUFFER_BYTES = 8 * 1024;
    private static final String DEFAULT_USER_AGENT = "ProtoMolt-OutboundHttp/1.0";
    private static final Set<String> SENSITIVE_REDIRECT_HEADERS = Set.of(
            "authorization", "proxy-authorization", "cookie", "api_token", "x-api-key");

    private OutboundHttpWire() {
    }

    record WireRequest(String method, String requestTarget, String hostHeader,
                       Map<String, List<String>> headers, byte[] body) {
    }

    record RawResponse(int statusCode, String reasonPhrase,
                       Map<String, List<String>> headers, byte[] body) {
    }

    private record BodyReadLimits(long deadlineNanos, int maxInboundBytes) {
    }

    static RawResponse exchange(Socket socket, WireRequest request,
                                long deadlineNanos, int maxInboundBytes) throws IOException {
        InputStream in = socket.getInputStream();
        Head head = sendAndReadHead(socket, in, request, ReadClock.request(deadlineNanos));
        BodyReadLimits limits = new BodyReadLimits(deadlineNanos, maxInboundBytes);
        byte[] responseBody = readResponseBody(socket, in, request.method(),
                new ResponseMeta(head.statusCode(), head.headers(), limits));
        return new RawResponse(head.statusCode(), head.reasonPhrase(), head.headers(), responseBody);
    }

    /**
     * Writes {@code request} and reads the final status line and headers (interim 1xx responses
     * are skipped), leaving {@code in} at the first body byte. {@code clock} arms the socket
     * timeout before every read; a timeout surfaces as the clock names it.
     */
    static Head sendAndReadHead(Socket socket, InputStream in, WireRequest request, ReadClock clock)
            throws IOException {
        try {
            clock.arm(socket);
            OutputStream out = socket.getOutputStream();
            writeHeaders(out, request);
            if (request.body().length > 0) {
                out.write(request.body());
            }
            out.flush();

            HeaderCounter headerBudget = new HeaderCounter(MAX_HEADER_BLOCK_BYTES);
            while (true) {
                clock.arm(socket);
                String statusLineText = readLine(in, headerBudget);
                if (statusLineText == null) {
                    throw new EOFException("HTTP server closed connection before sending status line");
                }
                StatusLine status = parseStatusLine(statusLineText);
                Map<String, List<String>> responseHeaders = readHeaders(in, headerBudget);
                if (status.code() >= 100 && status.code() < 200 && status.code() != 101) {
                    continue;
                }
                return new Head(status.code(), status.reason(), responseHeaders);
            }
        } catch (SocketTimeoutException e) {
            throw clock.timedOut(e);
        }
    }

    /** The final status line and headers of a response whose body has not been read yet. */
    record Head(int statusCode, String reasonPhrase, Map<String, List<String>> headers) {
    }

    /**
     * Socket timeouts for the reads of one exchange. A buffered request arms each read with what
     * remains of its deadline. A transfer arms each read with its idle allowance, never past its
     * overall deadline, and names which of the two fired.
     */
    static final class ReadClock {
        private final long deadlineNanos;
        private final long idleMillis;
        private final String idleText;
        private final String deadlineText;
        private boolean idleArmed;

        private ReadClock(long deadlineNanos, long idleMillis, String idleText, String deadlineText) {
            this.deadlineNanos = deadlineNanos;
            this.idleMillis = idleMillis;
            this.idleText = idleText;
            this.deadlineText = deadlineText;
        }

        static ReadClock request(long deadlineNanos) {
            return new ReadClock(deadlineNanos, Long.MAX_VALUE, null,
                    "outbound HTTP request deadline exceeded");
        }

        static ReadClock transfer(long deadlineNanos, OutboundTransferLimits limits) {
            return new ReadClock(deadlineNanos, limits.idleMillis(),
                    "outbound transfer received nothing for " + limits.idleMillis()
                            + " ms (idle timeout, " + OutboundTransferLimits.IDLE_TIMEOUT_VARIABLE + ")",
                    "outbound transfer deadline of " + limits.deadline().toMillis()
                            + " ms exceeded (" + OutboundTransferLimits.DEADLINE_VARIABLE + ")");
        }

        /** Sets the socket timeout for the next read, or fails once the deadline has passed. */
        void arm(Socket socket) throws IOException {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                throw new SocketTimeoutException(deadlineText);
            }
            long remainingMillis = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
            idleArmed = idleMillis < remainingMillis;
            long timeout = Math.min(Math.min(idleMillis, remainingMillis), Integer.MAX_VALUE);
            socket.setSoTimeout((int) timeout);
        }

        /** The timeout as this clock names it: the original for a request, idle or deadline for a transfer. */
        SocketTimeoutException timedOut(SocketTimeoutException cause) {
            if (idleText == null) {
                return cause;
            }
            SocketTimeoutException named = new SocketTimeoutException(idleArmed ? idleText : deadlineText);
            named.initCause(cause);
            return named;
        }
    }

    /**
     * Performs an HTTP/1.1 {@code CONNECT} handshake over {@code socket} and verifies a 2xx
     * response without over-reading beyond the terminating header CRLF.
     */
    static void establishConnectTunnel(Socket socket, String authority, long deadlineNanos)
            throws IOException {
        requireNoCrLf(authority, "HTTP CONNECT authority");
        socket.setSoTimeout(remainingMillis(deadlineNanos));
        String request = "CONNECT " + authority + " HTTP/1.1\r\n"
                + "Host: " + authority + "\r\n"
                + "User-Agent: " + DEFAULT_USER_AGENT + "\r\n\r\n";
        OutputStream out = socket.getOutputStream();
        out.write(request.getBytes(StandardCharsets.US_ASCII));
        out.flush();

        InputStream in = socket.getInputStream();
        HeaderCounter headerBudget = new HeaderCounter(MAX_HEADER_BLOCK_BYTES);
        while (true) {
            socket.setSoTimeout(remainingMillis(deadlineNanos));
            String statusLineText = readLine(in, headerBudget);
            if (statusLineText == null) {
                throw new EOFException("HTTP proxy closed connection before CONNECT status line");
            }
            StatusLine status = parseStatusLine(statusLineText);
            readHeaders(in, headerBudget);
            if (status.code() >= 100 && status.code() < 200 && status.code() != 101) {
                continue;
            }
            if (status.code() < 200 || status.code() >= 300) {
                throw new IOException(
                        "HTTP CONNECT tunnel refused by proxy with status " + status.code());
            }
            return;
        }
    }

    private static void writeHeaders(OutputStream out, WireRequest request) throws IOException {
        String method = request.method();
        requireCleanToken(method, "HTTP method");
        requireNoCrLf(request.requestTarget(), "HTTP request target");
        requireNoCrLf(request.hostHeader(), "HTTP Host header");

        StringBuilder head = new StringBuilder(256);
        head.append(method).append(' ').append(request.requestTarget()).append(" HTTP/1.1\r\n");
        head.append("Host: ").append(request.hostHeader()).append("\r\n");
        head.append("Connection: close\r\n");

        boolean sawUserAgent = false;
        for (Map.Entry<String, List<String>> entry : request.headers().entrySet()) {
            String name = entry.getKey();
            requireCleanToken(name, "HTTP header name");
            if (isManagedHeader(name)) {
                continue;
            }
            if (name.equalsIgnoreCase("User-Agent")) {
                sawUserAgent = true;
            }
            for (String value : entry.getValue()) {
                if (value != null) {
                    requireNoCrLf(value, "HTTP header value");
                    head.append(name).append(": ").append(value).append("\r\n");
                }
            }
        }
        if (!sawUserAgent) {
            head.append("User-Agent: ").append(DEFAULT_USER_AGENT).append("\r\n");
        }
        int contentLength = request.body().length;
        if (contentLength > 0 || sendsBodyByConvention(method)) {
            head.append("Content-Length: ").append(contentLength).append("\r\n");
        }
        head.append("\r\n");
        out.write(head.toString().getBytes(StandardCharsets.US_ASCII));
    }

    private static boolean isManagedHeader(String name) {
        return name.equalsIgnoreCase("Host")
                || name.equalsIgnoreCase("Connection")
                || name.equalsIgnoreCase("Content-Length")
                || name.equalsIgnoreCase("Transfer-Encoding");
    }

    private static boolean sendsBodyByConvention(String method) {
        return method.equalsIgnoreCase("POST")
                || method.equalsIgnoreCase("PUT")
                || method.equalsIgnoreCase("PATCH");
    }

    private record ResponseMeta(int statusCode, Map<String, List<String>> headers,
                                BodyReadLimits limits) {
    }

    private static byte[] readResponseBody(Socket socket, InputStream in,
                                           String method, ResponseMeta meta) throws IOException {
        if (method.equalsIgnoreCase("HEAD") || meta.statusCode() == 204 || meta.statusCode() == 304) {
            return new byte[0];
        }
        BodyReadLimits limits = meta.limits();
        if (isChunked(meta.headers())) {
            return readChunkedBody(socket, in, limits.deadlineNanos(), limits.maxInboundBytes());
        }
        Long contentLength = parseContentLength(meta.headers());
        if (contentLength != null) {
            if (contentLength > limits.maxInboundBytes()) {
                throw inboundLimitExceeded(contentLength, limits.maxInboundBytes());
            }
            return readExactBytes(socket, in, contentLength.intValue(), limits.deadlineNanos());
        }
        return readUntilEofBounded(socket, in, limits.deadlineNanos(), limits.maxInboundBytes());
    }

    static boolean isChunked(Map<String, List<String>> headers) {
        List<String> values = headers.get("Transfer-Encoding");
        if (values == null) {
            return false;
        }
        for (String value : values) {
            for (String token : OutboundChannelPolicy.splitKeepEmpty(value, ',')) {
                if (token.trim().equalsIgnoreCase("chunked")) {
                    return true;
                }
            }
        }
        return false;
    }

    static Long parseContentLength(Map<String, List<String>> headers) throws IOException {
        List<String> values = headers.get("Content-Length");
        if (values == null || values.isEmpty()) {
            return null;
        }
        Long parsed = null;
        for (String raw : values) {
            for (String item : OutboundChannelPolicy.splitKeepEmpty(raw, ',')) {
                String trimmed = item.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                long candidate;
                try {
                    candidate = Long.parseLong(trimmed);
                } catch (NumberFormatException e) {
                    throw new IOException("Invalid HTTP Content-Length header", e);
                }
                if (candidate < 0) {
                    throw new IOException("Negative HTTP Content-Length header");
                }
                if (parsed != null && parsed != candidate) {
                    throw new IOException("Conflicting HTTP Content-Length headers");
                }
                parsed = candidate;
            }
        }
        return parsed;
    }

    private static byte[] readExactBytes(Socket socket, InputStream in, int length,
                                         long deadlineNanos) throws IOException {
        byte[] data = new byte[length];
        int offset = 0;
        while (offset < length) {
            socket.setSoTimeout(remainingMillis(deadlineNanos));
            int read = in.read(data, offset, length - offset);
            if (read < 0) {
                throw new EOFException("HTTP response ended after " + offset
                        + " of " + length + " Content-Length bytes");
            }
            offset += read;
        }
        return data;
    }

    private static byte[] readUntilEofBounded(Socket socket, InputStream in,
                                              long deadlineNanos, int maxInboundBytes)
            throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[READ_BUFFER_BYTES];
        long total = 0;
        while (true) {
            socket.setSoTimeout(remainingMillis(deadlineNanos));
            int read = in.read(chunk);
            if (read < 0) {
                return buffer.toByteArray();
            }
            total += read;
            if (total > maxInboundBytes) {
                throw inboundLimitExceeded(total, maxInboundBytes);
            }
            buffer.write(chunk, 0, read);
        }
    }

    private static byte[] readChunkedBody(Socket socket, InputStream in,
                                          long deadlineNanos, int maxInboundBytes)
            throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        HeaderCounter framingBudget = new HeaderCounter(MAX_HEADER_BLOCK_BYTES);
        long total = 0;
        while (true) {
            socket.setSoTimeout(remainingMillis(deadlineNanos));
            String sizeLine = readLine(in, framingBudget);
            if (sizeLine == null) {
                throw new EOFException("Unexpected EOF while reading HTTP chunk size");
            }
            int semi = sizeLine.indexOf(';');
            String hex = (semi >= 0 ? sizeLine.substring(0, semi) : sizeLine).trim();
            long chunkSize;
            try {
                chunkSize = Long.parseLong(hex, 16);
            } catch (NumberFormatException e) {
                throw new IOException("Invalid HTTP chunk size line", e);
            }
            if (chunkSize < 0) {
                throw new IOException("Negative HTTP chunk size");
            }
            if (chunkSize == 0) {
                readHeaders(in, framingBudget);
                return buffer.toByteArray();
            }
            if (chunkSize > maxInboundBytes - total) {
                throw inboundLimitExceeded(total + chunkSize, maxInboundBytes);
            }
            byte[] part = readExactBytes(socket, in, (int) chunkSize, deadlineNanos);
            buffer.write(part);
            total += chunkSize;
            expectCrLf(socket, in, deadlineNanos);
        }
    }

    private static void expectCrLf(Socket socket, InputStream in, long deadlineNanos)
            throws IOException {
        socket.setSoTimeout(remainingMillis(deadlineNanos));
        int first = in.read();
        if (first == '\r') {
            int second = in.read();
            if (second == '\n') {
                return;
            }
        } else if (first == '\n') {
            return;
        }
        throw new IOException("Malformed HTTP chunk terminator");
    }

    static Map<String, List<String>> readHeaders(InputStream in, HeaderCounter budget)
            throws IOException {
        Map<String, List<String>> map = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        while (true) {
            String line = readLine(in, budget);
            if (line == null) {
                throw new EOFException("Unexpected EOF while reading HTTP headers");
            }
            if (line.isEmpty()) {
                Map<String, List<String>> frozen = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
                for (Map.Entry<String, List<String>> entry : map.entrySet()) {
                    frozen.put(entry.getKey(), Collections.unmodifiableList(entry.getValue()));
                }
                return Collections.unmodifiableMap(frozen);
            }
            int colon = line.indexOf(':');
            if (colon <= 0) {
                throw new IOException("Malformed HTTP response header line");
            }
            String name = line.substring(0, colon).trim();
            String value = line.substring(colon + 1).trim();
            map.computeIfAbsent(name, ignored -> new ArrayList<>()).add(value);
        }
    }

    private static StatusLine parseStatusLine(String line) throws IOException {
        if (!line.startsWith("HTTP/1.")) {
            throw new IOException("Unsupported HTTP status line");
        }
        int firstSpace = line.indexOf(' ');
        if (firstSpace < 0 || firstSpace + 4 > line.length()) {
            throw new IOException("Malformed HTTP status line");
        }
        int secondSpace = line.indexOf(' ', firstSpace + 1);
        String codeText = secondSpace < 0
                ? line.substring(firstSpace + 1).trim()
                : line.substring(firstSpace + 1, secondSpace);
        int code;
        try {
            code = Integer.parseInt(codeText);
        } catch (NumberFormatException e) {
            throw new IOException("Invalid HTTP status code", e);
        }
        if (code < 100 || code > 999) {
            throw new IOException("HTTP status code out of range: " + code);
        }
        String reason = secondSpace < 0 ? "" : line.substring(secondSpace + 1).trim();
        return new StatusLine(code, reason);
    }

    static String readLine(InputStream in, HeaderCounter budget) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream(64);
        while (true) {
            int b = in.read();
            if (b < 0) {
                if (line.size() == 0) {
                    return null;
                }
                throw new EOFException("Unexpected EOF inside HTTP header line");
            }
            budget.consume(1);
            if (b == '\n') {
                byte[] bytes = line.toByteArray();
                int len = bytes.length;
                if (len > 0 && bytes[len - 1] == '\r') {
                    len--;
                }
                return new String(bytes, 0, len, StandardCharsets.ISO_8859_1);
            }
            line.write(b);
        }
    }

    static int remainingMillis(long deadlineNanos) throws IOException {
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            throw new SocketTimeoutException("outbound HTTP request deadline exceeded");
        }
        long millis = TimeUnit.NANOSECONDS.toMillis(remainingNanos);
        if (millis <= 0) {
            return 1;
        }
        return millis > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) millis;
    }

    static OutboundChannelPolicyException inboundLimitExceeded(long actualOrDeclared, int limit) {
        return new OutboundChannelPolicyException("inbound HTTP payload of " + actualOrDeclared
                + " bytes exceeds outbound policy maximum of " + limit + " bytes");
    }

    private static void requireCleanToken(String token, String what) {
        if (token == null || token.isEmpty()) {
            throw new IllegalArgumentException(what + " must not be empty");
        }
        requireNoCrLf(token, what);
        for (int i = 0; i < token.length(); i++) {
            char c = token.charAt(i);
            if (c <= ' ' || c >= 0x7F) {
                throw new IllegalArgumentException(what + " contains illegal ASCII character");
            }
        }
    }

    private static void requireNoCrLf(String value, String what) {
        if (value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) {
            throw new IllegalArgumentException(what + " must not contain CR or LF");
        }
    }

    static Map<String, List<String>> copyHeaders(Map<String, List<String>> headers) {
        if (headers == null || headers.isEmpty()) {
            return Map.of();
        }
        Map<String, List<String>> copy = new LinkedHashMap<>();
        for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
            copy.put(entry.getKey().toLowerCase(Locale.ROOT), List.copyOf(entry.getValue()));
        }
        return Collections.unmodifiableMap(copy);
    }

    static boolean sameOrigin(URI a, URI b) {
        boolean aTls = "https".equalsIgnoreCase(a.getScheme());
        boolean bTls = "https".equalsIgnoreCase(b.getScheme());
        int aPort = a.getPort() > 0 ? a.getPort() : (aTls ? 443 : 80);
        int bPort = b.getPort() > 0 ? b.getPort() : (bTls ? 443 : 80);
        return aTls == bTls
                && aPort == bPort
                && a.getHost() != null
                && a.getHost().equalsIgnoreCase(b.getHost());
    }

    static Map<String, List<String>> stripSensitiveHeaders(Map<String, List<String>> headers) {
        Map<String, List<String>> kept = new LinkedHashMap<>();
        for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
            if (!SENSITIVE_REDIRECT_HEADERS.contains(entry.getKey().toLowerCase(Locale.ROOT))) {
                kept.put(entry.getKey(), entry.getValue());
            }
        }
        return Collections.unmodifiableMap(kept);
    }

    static Map<String, List<String>> stripHeader(
            Map<String, List<String>> headers, String excludedLower) {
        Map<String, List<String>> kept = new LinkedHashMap<>();
        for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
            if (!entry.getKey().equalsIgnoreCase(excludedLower)) {
                kept.put(entry.getKey(), entry.getValue());
            }
        }
        return Collections.unmodifiableMap(kept);
    }

    static String requestTarget(URI uri) {
        URI ascii = URI.create(uri.toASCIIString());
        String path = ascii.getRawPath();
        if (path == null || path.isEmpty()) {
            path = "/";
        }
        String query = ascii.getRawQuery();
        return query == null ? path : path + "?" + query;
    }

    static String hostHeaderValue(OutboundChannelPolicy.ValidatedTarget target) {
        String host = target.scheme().equals("ipv6") ? "[" + target.host() + "]" : target.host();
        int defaultPort = target.tls() ? 443 : 80;
        return target.port() == defaultPort ? host : host + ":" + target.port();
    }

    private record StatusLine(int code, String reason) {
    }

    static final class HeaderCounter {
        private final int limit;
        private int used;

        HeaderCounter(int limit) {
            this.limit = limit;
        }

        void consume(int bytes) throws IOException {
            used += bytes;
            if (used > limit) {
                throw new IOException("HTTP response headers exceed " + limit + " bytes");
            }
        }
    }
}
