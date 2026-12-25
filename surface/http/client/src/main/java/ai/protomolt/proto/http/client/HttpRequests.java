package ai.protomolt.proto.http.client;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandler;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;

/**
 * Starts every request that ProtoMolt sends with Java's HTTP client, and reads its answer.
 *
 * <p>A request to an {@code http} URL is sent as HTTP/1.1, whatever the client prefers. By
 * default Java's client asks the server to upgrade such a connection to HTTP/2, and that goes
 * wrong in two ways:
 *
 * <ul>
 *   <li>With a server that accepts, the client can drop the bytes that arrive while it switches
 *       over. The caller usually has the response headers by then, so the request timeout no
 *       longer applies: it waits until the server closes the idle connection (Solr after 120
 *       seconds) and gets {@code EOF reached while reading}.
 *   <li>uvicorn, which serves vLLM and other Python services, passes such a request on without its
 *       body.
 * </ul>
 *
 * <p>A request to an {@code https} URL keeps the client's version. TLS settles the version while
 * the connection is opened, so there is no switch during an answer.
 *
 * <p>In Java 25 the timeout of a request ends with the headers of the answer. A server that stops in
 * the middle of the body then holds the caller for as long as the connection stays open. So whoever
 * needs the whole answer reads it with {@link #sendForString} or {@link #sendForBytes}.
 *
 * <p>{@code scripts/check-http-requests.sh} refuses {@link HttpRequest#newBuilder(URI)}, and
 * {@code ofString} and {@code ofByteArray} of {@link BodyHandlers} and
 * {@link java.net.http.HttpResponse.BodySubscribers}, everywhere else in product code.
 */
public final class HttpRequests {

    private HttpRequests() {
    }

    /**
     * Returns a builder for a request.
     *
     * @param uri absolute {@code http} or {@code https} URI
     * @return a new builder with the URI set, and the version for an {@code http} URI
     */
    public static HttpRequest.Builder newBuilder(URI uri) {
        HttpRequest.Builder request = HttpRequest.newBuilder(uri);
        return "http".equalsIgnoreCase(uri.getScheme())
                ? request.version(HttpClient.Version.HTTP_1_1)
                : request;
    }

    /**
     * Sends a request and returns its whole answer as text, in the character set that the answer names.
     *
     * @param client the client to send it with
     * @param request a request with a timeout. It limits the wait for the headers, as always, and
     *        then each pause in the body. An answer that keeps arriving may take longer.
     * @return the whole answer
     * @throws java.net.http.HttpTimeoutException when the timeout passes and nothing more has arrived
     * @throws IOException when the request or the answer fails in another way
     * @throws InterruptedException when the calling thread is interrupted
     */
    public static HttpResponse<String> sendForString(HttpClient client, HttpRequest request)
            throws IOException, InterruptedException {
        return send(client, request, BodyHandlers.ofString());
    }

    /** Same as {@link #sendForString}, with the bytes of the answer. */
    public static HttpResponse<byte[]> sendForBytes(HttpClient client, HttpRequest request)
            throws IOException, InterruptedException {
        return send(client, request, BodyHandlers.ofByteArray());
    }

    private static <T> HttpResponse<T> send(HttpClient client, HttpRequest request, BodyHandler<T> whole)
            throws IOException, InterruptedException {
        Duration limit = request.timeout().orElseThrow(() ->
                new IllegalArgumentException("a request for a whole answer needs a timeout"));
        return client.send(request, answer -> new StallLimit<>(whole.apply(answer), limit));
    }
}
