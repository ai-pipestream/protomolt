package ai.protomolt.proto.http.client;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

/**
 * An HTTP engine that accepts the cleartext upgrade to HTTP/2 and then closes the connection in
 * the middle of the answer: the client has the response headers and part of the body, and reads
 * the end of the stream. A request that does not ask for the upgrade gets its whole answer over
 * HTTP/1.1.
 *
 * <p>Callers of Solr saw the same when Java's client dropped the end of an upgraded answer and
 * Solr closed the connection at its idle timeout. This server does not wait for a timeout.
 */
public final class UpgradeThenCloseServer extends RawHttpServer {

    private static final int DATA = 0;
    private static final int HEADERS = 1;
    private static final int SETTINGS = 4;
    private static final int END_HEADERS = 4;
    /** {@code :status 200} in the static HPACK table. */
    private static final byte[] STATUS_200 = {(byte) 0x88};
    /** Length of the {@code PRI * HTTP/2.0} preface, the first bytes of a client that has switched. */
    private static final int PREFACE_LENGTH = 24;
    /** A client that stays silent after the upgrade does not hold its connection longer than this. */
    private static final int SILENT_CLIENT_MILLIS = 10_000;

    /**
     * Starts the server on a free loopback port.
     *
     * @param answer JSON body of every answer, at most one HTTP/2 frame of 16 KB
     */
    public UpgradeThenCloseServer(String answer) throws IOException {
        super(answer);
        start();
    }

    @Override
    boolean answer(String head, Socket socket) throws IOException {
        InputStream in = socket.getInputStream();
        OutputStream out = socket.getOutputStream();
        if (!head.toLowerCase(Locale.ROOT).contains("\r\nupgrade: h2c\r\n")) {
            out.write(headers());
            out.write(answer);
            return true;
        }
        socket.setSoTimeout(SILENT_CLIENT_MILLIS);
        out.write(upgradeAndHalfTheAnswer());
        // Java's client reports a closed channel, not the end of the stream, when the stream ends
        // before it has sent its preface.
        in.readNBytes(PREFACE_LENGTH);
        socket.shutdownOutput();
        // Read what the client still sends, so that it sees an orderly close, not a reset.
        in.transferTo(OutputStream.nullOutputStream());
        return false;
    }

    private byte[] upgradeAndHalfTheAnswer() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.writeBytes(("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: h2c\r\n\r\n")
                .getBytes(StandardCharsets.US_ASCII));
        frameHeader(bytes, 0, SETTINGS, 0, 0);
        frameHeader(bytes, STATUS_200.length, HEADERS, END_HEADERS, 1);
        bytes.writeBytes(STATUS_200);
        frameHeader(bytes, answer.length, DATA, 0, 1);
        bytes.write(answer, 0, answer.length / 2);
        return bytes.toByteArray();
    }

    private static void frameHeader(
            ByteArrayOutputStream out, int length, int type, int flags, int streamId) {
        out.write(length >>> 16);
        out.write(length >>> 8);
        out.write(length);
        out.write(type);
        out.write(flags);
        out.writeBytes(new byte[] {0, 0, 0, (byte) streamId});
    }
}
