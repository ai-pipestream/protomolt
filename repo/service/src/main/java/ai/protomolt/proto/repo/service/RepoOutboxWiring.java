package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.iggy.IggyTransportChoice;
import ai.protomolt.proto.repo.accession.OutboxRelay;
import ai.protomolt.proto.repo.catalog.PostgresCatalog;

/**
 * Wires the v2 {@link OutboxRelay} against either {@link KafkaOutboxPublisher} or
 * {@link IggyOutboxPublisher} according to {@link RepoServiceConfig#outbox()}.
 */
final class RepoOutboxWiring {

    private RepoOutboxWiring() {
    }

    static OutboxRelay wire(
            PostgresCatalog catalog, RepoServiceConfig config, OwnedResources owned) {
        return switch (config.outbox().choice()) {
            case IggyTransportChoice.Off() -> null;
            case IggyTransportChoice.Kafka() -> new OutboxRelay(
                    catalog,
                    owned.add(new KafkaOutboxPublisher(
                            config.kafkaBootstrapServers(),
                            config.kafkaTopic(),
                            config.schemaRegistryUrl())));
            case IggyTransportChoice.Iggy(var endpoint, var topic) -> new OutboxRelay(
                    catalog, owned.add(new IggyOutboxPublisher(endpoint, topic)));
        };
    }
}
