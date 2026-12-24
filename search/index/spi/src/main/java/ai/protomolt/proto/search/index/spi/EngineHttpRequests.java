package ai.protomolt.proto.search.index.spi;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;

/**
 * Starts the HTTP requests that the sinks and searches of the engine modules send.
 *
 * <p>A request to an {@code http} URL is sent as HTTP/1.1, whatever the client prefers. By
 * default Java's client asks the server to upgrade such a connection to HTTP/2, and it can drop
 * the bytes that arrive while it switches over. The caller usually has the response headers by
 * then, so the request timeout no longer applies: it waits until the server closes the idle
 * connection (Solr after 120 seconds) and gets {@code EOF reached while reading}.
 *
 * <p>A request to an {@code https} URL keeps the client's version. TLS settles the version while
 * the connection is opened, so there is no switch during an answer.
 */
public final class EngineHttpRequests {

    private EngineHttpRequests() {
    }

    /**
     * Returns a builder for a request to an engine.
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
}
