package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** External publication host config is all-or-nothing: partial config fails the boot. */
class ExternalPublicationHostConfigTest {

    private static Map<String, String> complete() {
        Map<String, String> env = new HashMap<>();
        env.put(ExternalPublicationHostConfig.ENV_DRIVE, "ext-drive");
        env.put(ExternalPublicationHostConfig.ENV_BINDINGS_DATASOURCE_ID, "ds-bindings");
        env.put(ExternalPublicationHostConfig.ENV_PUBLICATIONS_DATASOURCE_ID, "ds-publications");
        env.put(ExternalPublicationHostConfig.ENV_BINDING_WRITERS,
                "service:external-admin, user:alice@example.com");
        env.put(ExternalPublicationHostConfig.ENV_VERIFIER, "unsigned");
        return env;
    }

    @Test
    void absentConfigDisablesTheFeature() {
        assertThat(ExternalPublicationHostConfig.fromEnvironment(Map.of())).isEmpty();
    }

    @Test
    void blankConfiguredValueIsRefusedEvenWhenEveryOtherKeyIsAbsent() {
        Map<String, String> env = Map.of(ExternalPublicationHostConfig.ENV_DRIVE, " ");
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ExternalPublicationHostConfig.ENV_DRIVE);
    }

    @Test
    void completeConfigParsesWriters() {
        ExternalPublicationHostConfig config =
                ExternalPublicationHostConfig.fromEnvironment(complete()).orElseThrow();
        assertThat(config.drive()).isEqualTo("ext-drive");
        assertThat(config.bindingsDatasourceId()).isEqualTo("ds-bindings");
        assertThat(config.publicationsDatasourceId()).isEqualTo("ds-publications");
        assertThat(config.bindingWriters())
                .extracting(p -> p.getIdentityType() + ":" + p.getIdentity())
                .containsExactlyInAnyOrder("service:external-admin", "user:alice@example.com");
    }

    @Test
    void partialConfigFailsNamingEveryMissingKey() {
        Map<String, String> env = complete();
        env.remove(ExternalPublicationHostConfig.ENV_BINDING_WRITERS);
        env.remove(ExternalPublicationHostConfig.ENV_VERIFIER);
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ExternalPublicationHostConfig.ENV_BINDING_WRITERS)
                .hasMessageContaining(ExternalPublicationHostConfig.ENV_VERIFIER);
    }

    @Test
    void malformedWriterAndUnsupportedVerifierAreRefused() {
        Map<String, String> badWriter = complete();
        badWriter.put(ExternalPublicationHostConfig.ENV_BINDING_WRITERS, "no-colon-here");
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(badWriter))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("type:id");

        Map<String, String> badVerifier = complete();
        badVerifier.put(ExternalPublicationHostConfig.ENV_VERIFIER, "signed");
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(badVerifier))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("verifier mode");
    }

    @Test
    void repoServiceModuleDeclaresRegistryRequirementForWireOrdering() {
        var ledger = new ai.protomolt.proto.repo.container.ledger.LedgerConfig(
                "jdbc:postgresql://localhost:5432/documents", "documents", "documents");
        var repoConfig = new RepoServiceConfig(
                0, ledger, "http://127.0.0.1:9000", "us-east-1", "ak", "sk",
                "bucket", 0, null, null, 0, 0L);
        assertThat(new RepoServiceModule(repoConfig).requires())
                .containsExactly("registry");
    }
}
