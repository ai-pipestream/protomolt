package ai.protomolt.proto.http.client;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.time.Duration;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * An HTTP server that sends the headers and half of the body, and then nothing more. It keeps the
 * connection open until the client closes it, as a server does that hangs or whose host has lost
 * the network.
 */
public final class StallingServer extends RawHttpServer {

    private final Semaphore givenUp = new Semaphore(0);

    /**
     * Starts the server on a free loopback port.
     *
     * @param answer JSON body of every answer, of which the first half is sent
     */
    public StallingServer(String answer) throws IOException {
        super(answer);
        start();
    }

    /** Waits until a client has closed the connection of an answer, once for each such answer. */
    public boolean isGivenUpWithin(Duration time) throws InterruptedException {
        return givenUp.tryAcquire(time.toNanos(), TimeUnit.NANOSECONDS);
    }

    @Override
    boolean answer(String head, Socket socket) throws IOException {
        OutputStream out = socket.getOutputStream();
        out.write(headers());
        out.write(answer, 0, answer.length / 2);
        try {
            // Nothing comes until the client closes: it has no other request for this connection.
            socket.getInputStream().transferTo(OutputStream.nullOutputStream());
        } finally {
            givenUp.release();
        }
        return false;
    }
}
