package ai.protomolt.proto.search.index.spi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class EngineHttpRequestsTest {

    private static final String ANSWER = "{\"fields\":[]}";

    @Test
    void aClientThatPrefersHttp2StillReceivesTheWholeAnswer() throws Exception {
        try (var engine = new UpgradeThenCloseServer(ANSWER);
                HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_2).build()) {
            URI fields = URI.create(engine.baseUrl() + "/schema/fields");

            // The same request without the builder fails, so this server does close upgraded connections.
            assertThatThrownBy(() -> client.send(
                    HttpRequest.newBuilder(fields).build(), HttpResponse.BodyHandlers.ofString()))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("EOF reached while reading");

            HttpResponse<String> response = client.send(
                    EngineHttpRequests.newBuilder(fields).build(), HttpResponse.BodyHandlers.ofString());
            assertThat(response.body()).isEqualTo(ANSWER);
            assertThat(response.version()).isEqualTo(HttpClient.Version.HTTP_1_1);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://localhost:8983/solr", "HTTP://localhost:9200"})
    void cleartextRequestsAreHttp11(String uri) {
        assertThat(EngineHttpRequests.newBuilder(URI.create(uri)).build().version())
                .contains(HttpClient.Version.HTTP_1_1);
    }

    @Test
    void tlsRequestsKeepTheVersionOfTheClient() {
        assertThat(EngineHttpRequests.newBuilder(URI.create("https://localhost:9200")).build().version())
                .isEmpty();
    }
}
