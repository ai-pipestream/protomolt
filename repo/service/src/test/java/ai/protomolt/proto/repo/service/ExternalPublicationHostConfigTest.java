package ai.protomolt.proto.repo.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.receipt.KeyState;
import ai.protomolt.proto.receipt.RecordKeys;
import ai.protomolt.proto.receipt.SignatureAlgorithm;
import ai.protomolt.proto.receipt.TrustSnapshot;
import ai.protomolt.proto.receipt.TrustedIssuer;
import ai.protomolt.proto.receipt.TrustedKey;
import com.google.protobuf.ByteString;
import com.google.protobuf.util.JsonFormat;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** External publication host config is all-or-nothing and never downgrades signed verification. */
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

    private static TrustSnapshot sampleTrustSnapshot() {
        KeyPair pair = RecordKeys.generate();
        return TrustSnapshot.newBuilder()
                .addIssuers(TrustedIssuer.newBuilder()
                        .setIssuer("managed-search-provider")
                        .addSubjectKinds("workflow-run")
                        .addKeys(TrustedKey.newBuilder()
                                .setKeyId("provider-key-1")
                                .setAlgorithm(SignatureAlgorithm.SIGNATURE_ALGORITHM_ED25519)
                                .setPublicKey(ByteString.copyFrom(
                                        RecordKeys.rawPublicKey(pair.getPublic())))
                                .setState(KeyState.KEY_STATE_ACTIVE)))
                .build();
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

        Map<String, String> trustOnly =
                Map.of(ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT, "/tmp/trust.binpb");
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(trustOnly))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ExternalPublicationHostConfig.ENV_DRIVE);
    }

    @Test
    void completeUnsignedConfigParsesWritersAndCidrs() {
        Map<String, String> env = complete();
        env.put(OutboundAllowedCidrs.ENVIRONMENT_VARIABLE, "127.0.0.0/8, ::1/128");
        ExternalPublicationHostConfig config =
                ExternalPublicationHostConfig.fromEnvironment(env).orElseThrow();
        assertThat(config.drive()).isEqualTo("ext-drive");
        assertThat(config.bindingsDatasourceId()).isEqualTo("ds-bindings");
        assertThat(config.publicationsDatasourceId()).isEqualTo("ds-publications");
        assertThat(config.verifierMode()).isEqualTo("unsigned");
        assertThat(config.trustSnapshot()).isEmpty();
        assertThat(config.outboundPolicy().allowedCidrs())
                .containsExactly("127.0.0.0/8", "::1/128");
        assertThat(config.bindingWriters())
                .extracting(p -> p.getIdentityType() + ":" + p.getIdentity())
                .containsExactlyInAnyOrder("service:external-admin", "user:alice@example.com");
    }

    @Test
    void signedModeRequiresValidTrustSnapshotAndLoadsBinaryAndJsonSnapshots(@TempDir Path tempDir)
            throws Exception {
        Map<String, String> missingTrust = complete();
        missingTrust.put(ExternalPublicationHostConfig.ENV_VERIFIER, "signed");
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(missingTrust))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT);

        assertThatThrownBy(() -> new ExternalPublicationHostConfig(
                        "ext-drive",
                        "ds-bindings",
                        "ds-publications",
                        ExternalPublicationHostConfig.fromEnvironment(complete())
                                .orElseThrow()
                                .bindingWriters(),
                        "signed"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT);

        TrustSnapshot snapshot = sampleTrustSnapshot();
        Path binpb = tempDir.resolve("trust.binpb");
        Files.write(binpb, snapshot.toByteArray());
        Map<String, String> signedBin = complete();
        signedBin.put(ExternalPublicationHostConfig.ENV_VERIFIER, "signed");
        signedBin.put(ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT, binpb.toString());
        ExternalPublicationHostConfig loadedBin =
                ExternalPublicationHostConfig.fromEnvironment(signedBin).orElseThrow();
        assertThat(loadedBin.verifierMode()).isEqualTo("signed");
        assertThat(loadedBin.trustSnapshot()).contains(snapshot);

        Path json = tempDir.resolve("trust.json");
        Files.writeString(json, JsonFormat.printer().print(snapshot));
        Map<String, String> signedJson = complete();
        signedJson.put(ExternalPublicationHostConfig.ENV_VERIFIER, "signed");
        signedJson.put(ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT, json.toString());
        ExternalPublicationHostConfig loadedJson =
                ExternalPublicationHostConfig.fromEnvironment(signedJson).orElseThrow();
        assertThat(loadedJson.trustSnapshot()).contains(snapshot);

        Path malformed = tempDir.resolve("corrupt.binpb");
        Files.write(malformed, new byte[] {0x0a, 0x7f, 0x01});
        Map<String, String> badFile = complete();
        badFile.put(ExternalPublicationHostConfig.ENV_VERIFIER, "signed");
        badFile.put(ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT, malformed.toString());
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(badFile))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not parse");

        Map<String, String> missingFile = complete();
        missingFile.put(ExternalPublicationHostConfig.ENV_VERIFIER, "signed");
        missingFile.put(
                ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT,
                tempDir.resolve("missing.binpb").toString());
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(missingFile))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT);

        Map<String, String> blankTrustInUnsigned = complete();
        blankTrustInUnsigned.put(ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT, "  ");
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(blankTrustInUnsigned))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(ExternalPublicationHostConfig.ENV_TRUST_SNAPSHOT);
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
    void malformedWriterUnsupportedVerifierAndMalformedCidrsAreRefused() {
        Map<String, String> badWriter = complete();
        badWriter.put(ExternalPublicationHostConfig.ENV_BINDING_WRITERS, "no-colon-here");
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(badWriter))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("type:id");

        Map<String, String> badVerifier = complete();
        badVerifier.put(ExternalPublicationHostConfig.ENV_VERIFIER, "bogus");
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(badVerifier))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("verifier mode");

        Map<String, String> badCidr = complete();
        badCidr.put(OutboundAllowedCidrs.ENVIRONMENT_VARIABLE, "not-a-cidr");
        assertThatThrownBy(() -> ExternalPublicationHostConfig.fromEnvironment(badCidr))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(OutboundAllowedCidrs.ENVIRONMENT_VARIABLE);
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
