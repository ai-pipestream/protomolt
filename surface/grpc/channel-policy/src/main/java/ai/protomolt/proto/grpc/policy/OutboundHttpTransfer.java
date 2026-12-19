package ai.protomolt.proto.grpc.policy;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Response of {@link OutboundHttpClient#executeTransfer}: the status and headers of the final
 * hop and a body that streams from the socket under the {@link OutboundTransferLimits}.
 *
 * <p>Read {@link #body()} to its end or {@link #close()} this transfer: either closes the socket
 * and gives back the policy's channel slot. A response outside 2xx (an error page, or a redirect
 * that was not followed) was already read whole under the policy's message cap, and its body is
 * served from memory.</p>
 */
public final class OutboundHttpTransfer implements AutoCloseable {

    private final int statusCode;
    private final String reasonPhrase;
    private final URI uri;
    private final Map<String, List<String>> headers;
    private final boolean proxied;
    private final InputStream body;
    private final long contentLength;
    private final boolean streamed;

    OutboundHttpTransfer(int statusCode, String reasonPhrase, URI uri,
                         Map<String, List<String>> headers, boolean proxied,
                         InputStream body, long contentLength, boolean streamed) {
        this.statusCode = statusCode;
        this.reasonPhrase = Objects.requireNonNull(reasonPhrase, "reasonPhrase");
        this.uri = Objects.requireNonNull(uri, "uri");
        this.headers = Objects.requireNonNull(headers, "headers");
        this.proxied = proxied;
        this.body = Objects.requireNonNull(body, "body");
        this.contentLength = contentLength;
        this.streamed = streamed;
    }

    public int statusCode() { return statusCode; }
    public String reasonPhrase() { return reasonPhrase; }
    /** The URI of the final hop, after any followed redirects. */
    public URI uri() { return uri; }
    public Map<String, List<String>> headers() { return headers; }
    public boolean proxied() { return proxied; }

    public String firstHeader(String name) {
        List<String> values = headers.get(name);
        return values == null || values.isEmpty() ? null : values.getFirst();
    }

    /** The body; the same stream on every call. */
    public InputStream body() {
        return body;
    }

    /** The declared {@code Content-Length}, or -1 for a chunked or close-delimited body. */
    public long contentLength() {
        return contentLength;
    }

    /** True when the body streams from the socket (a 2xx response). */
    boolean streamed() {
        return streamed;
    }

    /** Closes the body; an unread streamed body aborts the connection. */
    @Override
    public void close() {
        try {
            body.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
