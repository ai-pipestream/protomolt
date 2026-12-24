package ai.protomolt.proto.repo.stack;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * How {@link RustFsStackContractIT} prepares its bucket while RustFS is still starting: the
 * store answers {@code /health}, but refuses S3 requests with 503. Needs no container.
 */
class RustFsStackStartupTest {
    /** More refusals than the attempts the SDK makes for one call. */
    private static final int PENDING_ANSWERS = 5;

    private final List<String> requests = new CopyOnWriteArrayList<>();
    private volatile int refusal = 503;
    private volatile int refusals = PENDING_ANSWERS;
    private HttpServer store;

    @BeforeEach
    void start() throws IOException {
        store = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        store.createContext("/", this::answer);
        store.start();
    }

    @AfterEach
    void stop() {
        store.stop(0);
    }

    @Test
    void theBucketIsCreatedOnceTheStoreServesS3() throws Exception {
        RustFsStackContractIT.clientWithBucket(endpoint()).close();
        assertThat(requests).hasSizeGreaterThan(PENDING_ANSWERS);
        assertThat(requests).filteredOn("PUT /stack-contract"::equals).as("the bucket is asked for once").hasSize(1);
    }

    @Test
    void aRefusalThatIsNotAboutStartupFailsAtOnce() {
        refusal = 403;
        refusals = Integer.MAX_VALUE;
        assertThatThrownBy(() -> RustFsStackContractIT.clientWithBucket(endpoint()).close())
                .isInstanceOfSatisfying(S3Exception.class, denied -> assertThat(denied.statusCode()).isEqualTo(403));
        assertThat(requests).hasSize(1);
    }

    private String endpoint() {
        return "http://127.0.0.1:" + store.getAddress().getPort();
    }

    private void answer(HttpExchange exchange) throws IOException {
        try (exchange) {
            exchange.getRequestBody().readAllBytes();
            requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
            if (requests.size() <= refusals) {
                exchange.getResponseHeaders().set("x-rustfs-readiness-pending", "storage_quorum");
                exchange.sendResponseHeaders(refusal, -1);
                return;
            }
            byte[] body = "GET".equals(exchange.getRequestMethod())
                    ? "<ListAllMyBucketsResult><Buckets/></ListAllMyBucketsResult>".getBytes(StandardCharsets.UTF_8)
                    : new byte[0];
            exchange.sendResponseHeaders(200, body.length == 0 ? -1 : body.length);
            if (body.length > 0) {
                exchange.getResponseBody().write(body);
            }
        }
    }
}
