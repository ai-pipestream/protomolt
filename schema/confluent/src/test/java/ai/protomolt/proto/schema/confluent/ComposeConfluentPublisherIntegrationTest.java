package ai.protomolt.proto.schema.confluent;

/** Exercises the Confluent Schema Registry image pinned in docker-compose.integration.yml. */
class ComposeConfluentPublisherIntegrationTest extends AbstractConfluentPublisherIntegrationTest {

    @Override
    String registryBaseUrl() {
        return "http://127.0.0.1:18781";
    }
}
