package ai.protomolt.proto.grpc.policy;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongFunction;

/**
 * Response body read straight from the socket of one exchange, with a running byte count
 * against a ceiling and the exchange's {@link OutboundHttpWire.ReadClock} armed before every
 * read. It handles {@code Content-Length}, {@code Transfer-Encoding: chunked} and
 * close-delimited bodies. Reaching the end of the body, a failure or {@link #close()} closes
 * the socket and runs the release action once, which gives back the channel slot.
 */
final class OutboundTransferBody extends InputStream {

    private static final int MAX_CHUNK_LINE_BYTES = 4 * 1024;
    private static final int BUFFER_BYTES = 64 * 1024;

    private enum Framing { EMPTY, FIXED, CHUNKED, UNTIL_CLOSE }

    private final Socket socket;
    private final InputStream in;
    private final OutboundHttpWire.ReadClock clock;
    private final long maxBytes;
    private final LongFunction<RuntimeException> overLimit;
    private final Runnable release;
    private final Framing framing;
    private final long declaredLength;
    private final AtomicBoolean closed = new AtomicBoolean();
    private long remaining;
    private long total;
    private boolean finished;

    private OutboundTransferBody(Socket socket, InputStream in, OutboundHttpWire.ReadClock clock,
                                 long maxBytes, LongFunction<RuntimeException> overLimit,
                                 Runnable release, Framing framing, long declaredLength) {
        this.socket = socket;
        this.in = in;
        this.clock = clock;
        this.maxBytes = maxBytes;
        this.overLimit = overLimit;
        this.release = release;
        this.framing = framing;
        this.declaredLength = declaredLength;
        this.remaining = framing == Framing.FIXED ? declaredLength : 0;
    }

    /**
     * Opens the body that follows {@code head}. A declared {@code Content-Length} above
     * {@code maxBytes} is refused before any body byte is read. On any failure here the socket
     * is closed and {@code release} has run.
     */
    static OutboundTransferBody open(Socket socket, InputStream in, String method,
                                     OutboundHttpWire.Head head, OutboundHttpWire.ReadClock clock,
                                     long maxBytes, LongFunction<RuntimeException> overLimit,
                                     Runnable release) throws IOException {
        try {
            int status = head.statusCode();
            if (method.equalsIgnoreCase("HEAD") || status == 204 || status == 304) {
                return finishedEarly(socket, in, clock, maxBytes, overLimit, release, Framing.EMPTY, 0);
            }
            if (OutboundHttpWire.isChunked(head.headers())) {
                return new OutboundTransferBody(socket, in, clock, maxBytes, overLimit, release,
                        Framing.CHUNKED, -1);
            }
            Long contentLength = OutboundHttpWire.parseContentLength(head.headers());
            if (contentLength == null) {
                return new OutboundTransferBody(socket, in, clock, maxBytes, overLimit, release,
                        Framing.UNTIL_CLOSE, -1);
            }
            if (contentLength > maxBytes) {
                throw overLimit.apply(contentLength);
            }
            return contentLength == 0
                    ? finishedEarly(socket, in, clock, maxBytes, overLimit, release, Framing.FIXED, 0)
                    : new OutboundTransferBody(socket, in, clock, maxBytes, overLimit, release,
                            Framing.FIXED, contentLength);
        } catch (IOException | RuntimeException e) {
            OutboundHttpClient.closeQuietly(socket);
            release.run();
            throw e;
        }
    }

    private static OutboundTransferBody finishedEarly(
            Socket socket, InputStream in, OutboundHttpWire.ReadClock clock, long maxBytes,
            LongFunction<RuntimeException> overLimit, Runnable release, Framing framing, long length) {
        OutboundTransferBody body = new OutboundTransferBody(
                socket, in, clock, maxBytes, overLimit, release, framing, length);
        body.finish();
        return body;
    }

    /** The declared {@code Content-Length}, or -1 for a chunked or close-delimited body. */
    long declaredLength() {
        return declaredLength;
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        int n = read(one, 0, 1);
        return n < 0 ? -1 : one[0] & 0xFF;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, buffer.length);
        if (closed.get() && !finished) {
            throw new IOException("outbound transfer body is closed");
        }
        if (finished) {
            return -1;
        }
        if (length == 0) {
            return 0;
        }
        try {
            return switch (framing) {
                case EMPTY -> endOfBody();
                case FIXED -> readFixed(buffer, offset, length);
                case CHUNKED -> readChunked(buffer, offset, length);
                case UNTIL_CLOSE -> readUntilClose(buffer, offset, length);
            };
        } catch (SocketTimeoutException e) {
            abort();
            throw clock.timedOut(e);
        } catch (IOException | RuntimeException e) {
            abort();
            throw e;
        }
    }

    private int readFixed(byte[] buffer, int offset, int length) throws IOException {
        int n = readSome(buffer, offset, (int) Math.min(length, remaining));
        if (n < 0) {
            throw new EOFException("HTTP response ended after " + (declaredLength - remaining)
                    + " of " + declaredLength + " Content-Length bytes");
        }
        remaining -= n;
        count(n);
        if (remaining == 0) {
            finish();
        }
        return n;
    }

    private int readChunked(byte[] buffer, int offset, int length) throws IOException {
        if (remaining == 0 && !nextChunk()) {
            return endOfBody();
        }
        int n = readSome(buffer, offset, (int) Math.min(length, remaining));
        if (n < 0) {
            throw new EOFException("Unexpected EOF inside HTTP chunk");
        }
        remaining -= n;
        count(n);
        if (remaining == 0) {
            expectCrLf();
        }
        return n;
    }

    private int readUntilClose(byte[] buffer, int offset, int length) throws IOException {
        int n = readSome(buffer, offset, length);
        if (n < 0) {
            return endOfBody();
        }
        count(n);
        return n;
    }

    private boolean nextChunk() throws IOException {
        clock.arm(socket);
        String sizeLine = OutboundHttpWire.readLine(
                in, new OutboundHttpWire.HeaderCounter(MAX_CHUNK_LINE_BYTES));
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
            clock.arm(socket);
            OutboundHttpWire.readHeaders(
                    in, new OutboundHttpWire.HeaderCounter(OutboundHttpWire.MAX_HEADER_BLOCK_BYTES));
            return false;
        }
        if (chunkSize > maxBytes - total) {
            throw overLimit.apply(total + chunkSize);
        }
        remaining = chunkSize;
        return true;
    }

    private void expectCrLf() throws IOException {
        clock.arm(socket);
        int first = in.read();
        if (first == '\r' && in.read() == '\n') {
            return;
        }
        if (first == '\n') {
            return;
        }
        throw new IOException("Malformed HTTP chunk terminator");
    }

    private int readSome(byte[] buffer, int offset, int length) throws IOException {
        clock.arm(socket);
        return in.read(buffer, offset, length);
    }

    private void count(int n) {
        total += n;
        if (total > maxBytes) {
            throw overLimit.apply(total);
        }
    }

    private int endOfBody() {
        finish();
        return -1;
    }

    private void finish() {
        finished = true;
        abort();
    }

    private void abort() {
        if (closed.compareAndSet(false, true)) {
            OutboundHttpClient.closeQuietly(socket);
            release.run();
        }
    }

    @Override
    public void close() {
        abort();
    }

    /** The streamed outcome of one transfer hop: a 2xx body streams, anything else is read whole. */
    static final class TransferHop implements OutboundHttpHop<OutboundHttpTransfer> {
        private final Socket socket;
        private final InputStream in;
        private final String method;
        private final OutboundHttpWire.Head head;
        private final OutboundHttpWire.ReadClock clock;
        private final OutboundTransferLimits limits;
        private final int messageCap;
        private final Runnable release;

        TransferHop(Socket socket, InputStream in, String method, OutboundHttpWire.Head head,
                    OutboundHttpWire.ReadClock clock, OutboundTransferLimits limits, int messageCap,
                    Runnable release) {
            this.socket = socket;
            this.in = in;
            this.method = method;
            this.head = head;
            this.clock = clock;
            this.limits = limits;
            this.messageCap = messageCap;
            this.release = release;
        }

        @Override
        public int statusCode() {
            return head.statusCode();
        }

        @Override
        public Map<String, List<String>> headers() {
            return head.headers();
        }

        @Override
        public OutboundHttpTransfer result(URI uri, boolean proxied) throws IOException {
            int status = head.statusCode();
            if (status >= 200 && status < 300) {
                OutboundTransferBody body = open(socket, in, method, head, clock, limits.maxBytes(),
                        total -> transferLimitExceeded(total, limits.maxBytes()), release);
                return new OutboundHttpTransfer(status, head.reasonPhrase(), uri, head.headers(),
                        proxied, body, body.declaredLength(), true);
            }
            // An error page or an unfollowed redirect is a message, not a transfer: it is read
            // whole under the policy's message cap and the socket is closed at once.
            byte[] bytes;
            try (OutboundTransferBody small = open(socket, in, method, head, clock, messageCap,
                    total -> OutboundHttpWire.inboundLimitExceeded(total, messageCap), () -> { })) {
                bytes = small.readAllBytes();
            }
            return new OutboundHttpTransfer(status, head.reasonPhrase(), uri, head.headers(),
                    proxied, new ByteArrayInputStream(bytes), bytes.length, false);
        }

        @Override
        public void discard() {
            OutboundHttpClient.closeQuietly(socket);
        }
    }

    /** Reads the head of one transfer hop from {@code active}, which it closes on failure. */
    static TransferHop hop(Socket active, OutboundHttpWire.WireRequest wire,
                           OutboundHttpWire.ReadClock clock, OutboundTransferLimits limits,
                           int messageCap, Runnable release) throws IOException {
        try {
            InputStream in = new BufferedInputStream(active.getInputStream(), BUFFER_BYTES);
            OutboundHttpWire.Head head = OutboundHttpWire.sendAndReadHead(active, in, wire, clock);
            return new TransferHop(active, in, wire.method(), head, clock, limits, messageCap, release);
        } catch (IOException | RuntimeException e) {
            OutboundHttpClient.closeQuietly(active);
            throw e;
        }
    }

    static OutboundChannelPolicyException transferLimitExceeded(long actualOrDeclared, long limit) {
        return new OutboundChannelPolicyException("outbound transfer of " + actualOrDeclared
                + " bytes exceeds the transfer maximum of " + limit + " bytes ("
                + OutboundTransferLimits.MAX_BYTES_VARIABLE + ")");
    }
}
