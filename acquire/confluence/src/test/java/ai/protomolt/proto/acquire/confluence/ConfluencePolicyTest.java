package ai.protomolt.proto.acquire.confluence;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfluencePolicyTest {
    private FakeConfluenceServer tenant;

    @BeforeEach
    void start() throws IOException {
        tenant = FakeConfluenceServer.start();
    }

    @AfterEach
    void stop() {
        tenant.close();
    }

    private ConfluenceClient client(OutboundHttpClient http) {
        return new ConfluenceClient(tenant.baseUrl(), "bot", "secret", Duration.ZERO, http);
    }

    @Test
    void deniesLoopbackAndPrivateDnsAnswersBeforeSending() {
        var http = new OutboundHttpClient(OutboundChannelPolicy.defaults(),
                host -> new InetAddress[]{InetAddress.ofLiteral("10.1.2.3")}).withProxySelector(null);
        assertThatThrownBy(() -> client(http).get("/pages"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("loopback");
        var dns = new ConfluenceClient("https://tenant.example/wiki", "bot", "secret", Duration.ZERO, http);
        assertThatThrownBy(() -> dns.get("/pages"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("private");
        assertThat(tenant.requests()).isEmpty();
    }

    @Test
    void rechecksDnsWhenFollowingASameOriginHeader() throws Exception {
        AtomicInteger resolutions = new AtomicInteger();
        var http = new OutboundHttpClient(OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32").build(), host -> new InetAddress[]{
                        InetAddress.ofLiteral(resolutions.incrementAndGet() == 1 ? "127.0.0.1" : "10.1.2.3")
                }).withProxySelector(null);
        String base = tenant.baseUrl().replace("127.0.0.1", "tenant.example");
        var client = new ConfluenceClient(base, "bot", "secret", Duration.ZERO, http);
        String next = base.replace("tenant.example", "TENANT.example") + "/pages?cursor=c2";
        tenant.stub("/wiki/pages", new FakeConfluenceServer.Stub(200, "{}",
                Map.of("Link", "<" + next + ">; rel=\"next\"")));

        var page = client.getPage("/pages", Map.of());
        assertThat(page.nextUrl()).isEqualTo(next);
        assertThatThrownBy(() -> client.getPage(page.nextUrl(), Map.of()))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("private");
        assertThat(tenant.requests()).hasSize(1);
        assertThat(resolutions.get()).isEqualTo(2);
    }

    @Test
    void refusesAnotherPortInBothPaginationFormatsAndAttachmentLinks() throws IOException {
        var client = client(FakeConfluenceServer.loopbackHttp());
        try (var other = FakeConfluenceServer.start()) {
            String url = other.baseUrl() + "/secret";
            tenant.stub("/wiki/body", "{\"_links\":{\"next\":\"" + url + "\"}}");
            tenant.stub("/wiki/header", new FakeConfluenceServer.Stub(200, "{}",
                    Map.of("Link", "<" + url + ">; rel=\"next\"")));
            for (String path : new String[]{"/body", "/header"}) {
                assertThatThrownBy(() -> client.getPage(path, Map.of()))
                        .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("cross-origin");
            }
            assertThatThrownBy(() -> client.downloadAttachmentBytes(url))
                    .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("cross-origin");
            assertThat(other.requests()).isEmpty();
        }
    }

    @Test
    void refusesChangesOfSchemeOrHostAndEmbeddedCredentials() {
        var client = client(FakeConfluenceServer.loopbackHttp());
        String base = tenant.baseUrl();
        for (String url : new String[]{base.replace("http:", "https:"),
                base.replace("http://127.0.0.1", "//localhost"), base.replace("://", "://user@")}) {
            assertThatThrownBy(() -> client.get(url)).isInstanceOf(OutboundChannelPolicyException.class);
        }
        assertThat(tenant.requests()).isEmpty();
    }

    @Test
    void appliesResponseLimitToJsonAndAttachmentBytes() throws Exception {
        var client = client(new OutboundHttpClient(OutboundChannelPolicy.builder()
                .allowCidr("127.0.0.1/32").maxInboundMessageBytes(4).build()));
        tenant.stub("/wiki/pages", "{\"ok\":true}");
        tenant.stub("/wiki/file", "12345");
        assertThatThrownBy(() -> client.get("/pages"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("4 bytes");
        assertThatThrownBy(() -> client.downloadAttachmentBytes("/file"))
                .isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("4 bytes");
        tenant.stub("/wiki/file", "1234");
        assertThat(client.downloadAttachmentBytes("/file")).containsExactly(49, 50, 51, 52);
    }
}
