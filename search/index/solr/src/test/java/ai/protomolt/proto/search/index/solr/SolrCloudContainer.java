package ai.protomolt.proto.search.index.solr;

import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.solr.SolrContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * The Solr both live suites boot, in SolrCloud mode with one collection. Testcontainers
 * 2.0.5 passes a bare {@code -DzkRun}, which Solr 10.1 rejects as an empty boolean, so this
 * sets the embedded ZooKeeper property explicitly. It waits for Solr health rather than
 * Jetty's listener, because the collection is created as soon as the wait ends (#724).
 */
final class SolrCloudContainer extends SolrContainer {

    SolrCloudContainer(String collection) {
        super(DockerImageName.parse(image()));
        withCollection(collection);
        waitingFor(Wait.forHttp("/solr/admin/info/health?wt=json")
                .forPort(SOLR_PORT).forStatusCode(200));
    }

    @Override
    protected void configure() {
        super.configure();
        setCommand("-Dsolr.zookeeper.server.enabled=true", "--host", "localhost");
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
