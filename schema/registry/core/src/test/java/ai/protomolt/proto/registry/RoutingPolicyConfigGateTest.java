package ai.protomolt.proto.registry;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that {@link ConfigSupport#gate} validates {@code ModelProfile} work-tag constraints
 * and compile-time CEL type checks {@code RoutingPolicy} predicates against the typed
 * {@code RoutingOffer} and {@code ModelProfile} protobuf descriptors when written to the
 * registry.
 */
class RoutingPolicyConfigGateTest {

    private static final String VALIDATE_SUBJECT = "ai/protomolt/proto/validate/v1/validate.proto";
    private static final String BUF_VALIDATE_SUBJECT = "buf/validate/validate.proto";
    private static final String RULES_SUBJECT =
            "ai/protomolt/proto/delegation/v1/validation_rules.proto";
    private static final String ROUTING_SUBJECT =
            "ai/protomolt/proto/delegation/v1/routing.proto";

    @Test
    void validModelProfileAndTypedRoutingPolicyPassRegistryWriteGate() throws Exception {
        try (var store = new InMemorySchemaRegistryStore()) {
            registerRoutingSchemas(store);

            ConfigSupport.Gated gatedProfile = ConfigSupport.gate(store, """
                    {
                      "messageType": "ai.protomolt.proto.delegation.v1.ModelProfile",
                      "config": {
                        "profileId": "cursor-auto",
                        "provider": "cursor",
                        "modelId": "auto",
                        "tierTags": ["tier-0", "tier-1", "tier-2"],
                        "skillTags": ["java-gradle", "proto-buf", "git-forgejo"],
                        "structuredOutput": "STRUCTURED_OUTPUT_PROMPTED",
                        "toolUse": true,
                        "contextWindow": 200000,
                        "latencyClass": "LATENCY_CLASS_STANDARD",
                        "maxTurn": "1800s",
                        "costInput": 3.0,
                        "costOutput": 15.0,
                        "currency": "USD",
                        "providerSelected": true
                      }
                    }""");
            assertThat(gatedProfile.messageType())
                    .isEqualTo("ai.protomolt.proto.delegation.v1.ModelProfile");

            ConfigSupport.Gated gatedPolicy = ConfigSupport.gate(store, """
                    {
                      "messageType": "ai.protomolt.proto.delegation.v1.RoutingPolicy",
                      "config": {
                        "policyId": "poster-default",
                        "rules": [
                          {
                            "id": "contract-needs-enforced-schema",
                            "when": "!has(offer.spec.contract) || profile.structured_output == ENFORCED",
                            "action": "ROUTING_ACTION_REQUIRE",
                            "message": "deliverable contract requires structured_output == ENFORCED"
                          },
                          {
                            "id": "exclude-high-failure-rate",
                            "when": "('java-gradle' in profile.score) && profile.score['java-gradle'].failed >= 3",
                            "action": "ROUTING_ACTION_EXCLUDE",
                            "message": "profile failed java-gradle tasks three or more times"
                          },
                          {
                            "id": "prefer-proven-java",
                            "when": "('java-gradle' in profile.score) && profile.score['java-gradle'].accepted >= 2",
                            "action": "ROUTING_ACTION_PREFER",
                            "weight": 12.5
                          }
                        ]
                      }
                    }""");
            assertThat(gatedPolicy.messageType())
                    .isEqualTo("ai.protomolt.proto.delegation.v1.RoutingPolicy");
        }
    }

    @Test
    void modelProfileWithUnknownWorkTagFailsRegistryWriteGate() throws Exception {
        try (var store = new InMemorySchemaRegistryStore()) {
            registerRoutingSchemas(store);

            assertThatThrownBy(() -> ConfigSupport.gate(store, """
                    {
                      "messageType": "ai.protomolt.proto.delegation.v1.ModelProfile",
                      "config": {
                        "profileId": "bad-tags",
                        "provider": "openai",
                        "modelId": "gpt-4.1",
                        "tierTags": ["tier-1"],
                        "skillTags": ["invented-skill-tag"]
                      }
                    }"""))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining("skill_tags");

            assertThatThrownBy(() -> ConfigSupport.gate(store, """
                    {
                      "messageType": "ai.protomolt.proto.delegation.v1.ModelProfile",
                      "config": {
                        "profileId": "bad-tier",
                        "provider": "openai",
                        "modelId": "gpt-4.1",
                        "tierTags": ["tier-99"]
                      }
                    }"""))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining("tier_tags");
        }
    }

    @Test
    void routingPolicyReferencingUnknownOfferOrProfileFieldFailsAtWriteTime() throws Exception {
        try (var store = new InMemorySchemaRegistryStore()) {
            registerRoutingSchemas(store);

            assertThatThrownBy(() -> ConfigSupport.gate(store, """
                    {
                      "messageType": "ai.protomolt.proto.delegation.v1.RoutingPolicy",
                      "config": {
                        "policyId": "bad-offer-field",
                        "rules": [
                          {
                            "id": "unknown-offer-field",
                            "when": "offer.nonexistent_field == 'x'",
                            "action": "ROUTING_ACTION_REQUIRE"
                          }
                        ]
                      }
                    }"""))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining("unknown-offer-field")
                    .hasMessageContaining("nonexistent_field");

            assertThatThrownBy(() -> ConfigSupport.gate(store, """
                    {
                      "messageType": "ai.protomolt.proto.delegation.v1.RoutingPolicy",
                      "config": {
                        "policyId": "bad-profile-field",
                        "rules": [
                          {
                            "id": "unknown-profile-field",
                            "when": "profile.magic_knob > 10",
                            "action": "ROUTING_ACTION_EXCLUDE"
                          }
                        ]
                      }
                    }"""))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining("unknown-profile-field")
                    .hasMessageContaining("magic_knob");
        }
    }

    @Test
    void routingPolicyReturningNonBooleanTypeFailsAtWriteTime() throws Exception {
        try (var store = new InMemorySchemaRegistryStore()) {
            registerRoutingSchemas(store);

            assertThatThrownBy(() -> ConfigSupport.gate(store, """
                    {
                      "messageType": "ai.protomolt.proto.delegation.v1.RoutingPolicy",
                      "config": {
                        "policyId": "non-bool-double",
                        "rules": [
                          {
                            "id": "returns-double",
                            "when": "profile.cost_input + profile.cost_output",
                            "action": "ROUTING_ACTION_PREFER",
                            "weight": 5.0
                          }
                        ]
                      }
                    }"""))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining("returns-double")
                    .hasMessageContaining("must return bool");

            assertThatThrownBy(() -> ConfigSupport.gate(store, """
                    {
                      "messageType": "ai.protomolt.proto.delegation.v1.RoutingPolicy",
                      "config": {
                        "policyId": "non-bool-string",
                        "rules": [
                          {
                            "id": "returns-string",
                            "when": "profile.provider",
                            "action": "ROUTING_ACTION_REQUIRE"
                          }
                        ]
                      }
                    }"""))
                    .isInstanceOf(InvalidConfigException.class)
                    .hasMessageContaining("returns-string")
                    .hasMessageContaining("must return bool");
        }
    }

    private static void registerRoutingSchemas(SchemaRegistryStore store) throws IOException {
        Path repoRoot = findRepoRoot();
        String validateText = Files.readString(repoRoot.resolve(
                "protobuf/validation/src/main/proto/" + VALIDATE_SUBJECT));
        String bufValidateText = Files.readString(repoRoot.resolve(
                "protobuf/validation-protovalidate/src/main/proto/" + BUF_VALIDATE_SUBJECT));
        String rulesText = Files.readString(repoRoot.resolve(
                "transform/delegation/proto/src/main/proto/" + RULES_SUBJECT));
        String routingText = Files.readString(repoRoot.resolve(
                "transform/delegation/proto/src/main/proto/" + ROUTING_SUBJECT));

        store.register(VALIDATE_SUBJECT, validateText, List.of());
        store.register(BUF_VALIDATE_SUBJECT, bufValidateText, List.of());
        var bufReference = new SchemaReference(BUF_VALIDATE_SUBJECT, BUF_VALIDATE_SUBJECT, 1);
        store.register(RULES_SUBJECT, rulesText, List.of(bufReference));
        store.register(ROUTING_SUBJECT, routingText, List.of(
                new SchemaReference(RULES_SUBJECT, RULES_SUBJECT, 1),
                new SchemaReference(VALIDATE_SUBJECT, VALIDATE_SUBJECT, 1),
                bufReference));
    }

    private static Path findRepoRoot() {
        Path cursor = Path.of("").toAbsolutePath().normalize();
        while (cursor != null) {
            if (Files.isRegularFile(cursor.resolve("settings.gradle"))) {
                return cursor;
            }
            cursor = cursor.getParent();
        }
        throw new IllegalStateException("Could not locate repository root settings.gradle");
    }
}
