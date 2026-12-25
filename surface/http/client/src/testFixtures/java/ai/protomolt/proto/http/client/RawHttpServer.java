package ai.protomolt.proto.http.client;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;

/** A server on a free loopback port that writes its answers to the socket itself, so that it can break them off. */
abstract class RawHttpServer implements AutoCloseable {

    final byte[] answer;
    private final ServerSocket listener;
    private final List<Socket> connections = new CopyOnWriteArrayList<>();
    private final List<String> requestLines = new CopyOnWriteArrayList<>();

    /** @param answer JSON body of every answer */
    RawHttpServer(String answer) throws IOException {
        this.answer = answer.getBytes(StandardCharsets.UTF_8);
        this.listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    }

    /** Begins to take connections; the last step of each constructor. */
    final void start() {
        Thread.ofVirtual().start(this::accept);
    }

    /**
     * Answers one request.
     *
     * @param head the request line and the headers; the body has been read
     * @return whether the connection can take another request
     */
    abstract boolean answer(String head, Socket socket) throws IOException;

    /** Base URL without a trailing slash. */
    public String baseUrl() {
        return "http://" + listener.getInetAddress().getHostAddress() + ":" + listener.getLocalPort();
    }

    /** Request lines without the version, in the order they arrived. */
    public List<String> requestLines() {
        return List.copyOf(requestLines);
    }

    /** Also closes the connections, so that a caller that still waits for an answer is let go. */
    @Override
    public void close() throws IOException {
        listener.close();
        for (Socket socket : connections) {
            socket.close();
        }
    }

    /** The status line and the headers of an answer over HTTP/1.1 with the whole body still to come. */
    final byte[] headers() {
        return ("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
                + answer.length + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII);
    }

    private void accept() {
        while (!listener.isClosed()) {
            try {
                Socket socket = listener.accept();
                connections.add(socket);
                Thread.ofVirtual().start(() -> serve(socket));
            } catch (IOException e) {
                if (!listener.isClosed()) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }

    private void serve(Socket socket) {
        try (socket) {
            InputStream in = socket.getInputStream();
            String head;
            do {
                head = readHead(in);
                if (head.isEmpty()) {
                    return;
                }
                String requestLine = head.substring(0, head.indexOf("\r\n"));
                requestLines.add(requestLine.substring(0, requestLine.lastIndexOf(' ')));
                in.readNBytes(contentLength(head));
            } while (answer(head, socket));
        } catch (IOException e) {
            if (!listener.isClosed()) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** The request head including its blank line, or an empty string at the end of the stream. */
    private static String readHead(InputStream in) throws IOException {
        StringBuilder head = new StringBuilder();
        while (head.indexOf("\r\n\r\n") < 0) {
            int next = in.read();
            if (next < 0) {
                return "";
            }
            head.append((char) next);
        }
        return head.toString();
    }

    private static int contentLength(String head) {
        for (String line : head.split("\r\n")) {
            if (line.toLowerCase(Locale.ROOT).startsWith("content-length:")) {
                return Integer.parseInt(line.substring(line.indexOf(':') + 1).trim());
            }
        }
        return 0;
    }
}
