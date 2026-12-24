package ai.protomolt.proto.serve;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.http.client.UpgradeThenCloseServer;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The console's bridge in front of a service whose answer breaks off. */
class ApiProxyHandlerTest {

    private static final String ANSWER = "{\"subjects\":[\"demo\"]}";

    private final HttpClient browser = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    private HttpServer console;

    @AfterEach
    void stop() {
        browser.close();
        if (console != null) {
            console.stop(0);
        }
    }

    @Test
    void theAnswerArrivesWholeWhereAnUpgradedOneIsCutOff() throws Exception {
        try (var registry = new UpgradeThenCloseServer(ANSWER)) {
            HttpResponse<String> answer = throughTheBridge(URI.create(registry.baseUrl()).getPort());
            assertThat(answer.statusCode()).as(answer.body()).isEqualTo(200);
            assertThat(answer.body()).isEqualTo(ANSWER);
            assertThat(registry.requestLines()).containsExactly("GET /subjects");
        }
    }

    private HttpResponse<String> throughTheBridge(int port) throws Exception {
        console = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        console.createContext("/api/protomolt", new ApiProxyHandler("/api/protomolt", () -> port, "not running"));
        console.start();
        return browser.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"
                + console.getAddress().getPort() + "/api/protomolt/subjects")).build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
