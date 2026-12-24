package ai.protomolt.proto.search.index.solr;

import ai.protomolt.proto.search.index.spi.EngineHttpRequests;
import com.github.dockerjava.api.command.InspectContainerResponse;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.solr.SolrContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * The Solr both live suites boot, in SolrCloud mode with one collection. Testcontainers
 * 2.0.5 passes a bare {@code -DzkRun}, which Solr 10.1 rejects as an empty boolean, so this
 * sets the embedded ZooKeeper property explicitly. It waits for Solr health rather than
 * Jetty's listener, because the collection is created as soon as the wait ends (#724).
 */
final class SolrCloudContainer extends SolrContainer {

    private final String collection;

    SolrCloudContainer(String collection) {
        super(DockerImageName.parse(image()));
        this.collection = collection;
        waitingFor(Wait.forHttp("/solr/admin/info/health?wt=json")
                .forPort(SOLR_PORT).forStatusCode(200));
    }

    @Override
    protected void configure() {
        super.configure();
        setCommand("-Dsolr.zookeeper.server.enabled=true", "--host", "localhost");
    }

    /**
     * Creates the collection here instead of through {@code withCollection}, whose HTTP client
     * gives up after ten seconds and cannot be configured. Solr needs longer than that on a
     * busy host. Three minutes is Solr's own limit for a collection request.
     */
    @Override
    protected void containerIsStarted(InspectContainerResponse containerInfo) {
        URI create = URI.create("http://" + getHost() + ":" + getSolrPort()
                + "/solr/admin/collections?action=CREATE&name=" + collection
                + "&numShards=1&replicationFactor=1&wt=json");
        try (HttpClient http = HttpClient.newHttpClient()) {
            HttpResponse<String> response = http.send(
                    EngineHttpRequests.newBuilder(create).timeout(Duration.ofMinutes(3)).build(),
                    HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new IllegalStateException("creating collection " + collection + " returned "
                        + response.statusCode() + ": " + response.body());
            }
        } catch (IOException e) {
            throw new IllegalStateException("creating collection " + collection + " failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted creating collection " + collection, e);
        }
    }

    /**
     * The image to boot, which the root build supplies from {@code solr-image} in the
     * version catalog. There is no fallback, so a run without it cannot test some other
     * Solr; set the property by hand when running outside Gradle.
     */
    static String image() {
        String image = System.getProperty("protomolt.test.solr.image");
        if (image == null || image.isBlank()) {
            throw new IllegalStateException("system property protomolt.test.solr.image is not set; "
                    + "it is solr:<solr-image in gradle/libs.versions.toml>");
        }
        return image;
    }
}
