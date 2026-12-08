package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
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

    @Test
    void parsesHexAndBase64SharedCursorKeyAndRejectsMalformedKeysWithoutLeakingSecrets() {
        byte[] rawKey = new byte[32];
        for (int i = 0; i < rawKey.length; i++) {
            rawKey[i] = (byte) (0x50 + i);
        }
        String hexKey = HexFormat.of().formatHex(rawKey);
        String b64Key = Base64.getEncoder().encodeToString(rawKey);
        String b64UrlKey = Base64.getUrlEncoder().withoutPadding().encodeToString(rawKey);

        Map<String, String> hexEnv = complete();
        hexEnv.put(ExternalPublicationHostConfig.ENV_CURSOR_KEY, "  " + hexKey + "  ");
        ExternalPublicationHostConfig fromHex =
                ExternalPublicationHostConfig.fromEnvironment(hexEnv).orElseThrow();

        Map<String, String> b64Env = complete();
        b64Env.put(ExternalPublicationHostConfig.ENV_CURSOR_KEY, b64Key);
        ExternalPublicationHostConfig fromB64 =
                ExternalPublicationHostConfig.fromEnvironment(b64Env).orElseThrow();

        Map<String, String> b64UrlEnv = complete();
        b64UrlEnv.put(ExternalPublicationHostConfig.ENV_CURSOR_KEY, b64UrlKey);
        ExternalPublicationHostConfig fromB64Url =
                ExternalPublicationHostConfig.fromEnvironment(b64UrlEnv).orElseThrow();

        assertThat(fromHex.cursorKey().getEncoded()).isEqualTo(rawKey);
        assertThat(fromB64.cursorKey()).isEqualTo(fromHex.cursorKey());
        assertThat(fromB64Url.cursorKey()).isEqualTo(fromHex.cursorKey());
        assertThat(fromHex.toString())
                .contains("cursorKey=REDACTED")
                .doesNotContain(hexKey)
                .doesNotContain(b64Key);

        // Standalone PROTOMOLT_EXTERNAL_CURSOR_KEY without the five required base keys fails fast.
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(
                        Map.of(ExternalPublicationHostConfig.ENV_CURSOR_KEY, hexKey)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ExternalPublicationHostConfig.ENV_DRIVE);

        // Blank, wrong-length, and malformed encodings fail fast without echoing secret values.
        String wrongLenSecret = Base64.getEncoder().encodeToString("short-secret-key".getBytes());
        String badCharsSecret = "not-valid-key-material-secret-value!!!";
        for (String invalid : new String[] {"", "   ", wrongLenSecret, badCharsSecret}) {
            Map<String, String> badEnv = complete();
            badEnv.put(ExternalPublicationHostConfig.ENV_CURSOR_KEY, invalid);
            assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(badEnv))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(ExternalPublicationHostConfig.ENV_CURSOR_KEY)
                    .satisfies(err -> {
                        if (!invalid.isBlank()) {
                            assertThat(err.getMessage()).doesNotContain(invalid);
                        }
                    });
        }
    }
}
