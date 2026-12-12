package ai.protomolt.proto.registry;

import ai.protomolt.proto.cel.CelEnvironmentFactory;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import dev.cel.bundle.Cel;
import dev.cel.common.CelContainer;
import dev.cel.common.CelValidationResult;
import dev.cel.common.types.CelType;
import dev.cel.common.types.SimpleType;

/**
 * Compile-time CEL type check applied when a {@code RoutingPolicy} config document is gated
 * into the schema registry. Ensures every rule's {@code when} expression compiles cleanly
 * against the typed {@code offer} and {@code profile} descriptors and statically returns
 * {@code bool}.
 */
final class RoutingPolicyConfigGate {

    static final String ROUTING_POLICY_TYPE = "ai.protomolt.proto.delegation.v1.RoutingPolicy";
    private static final String ROUTING_OFFER_TYPE = "ai.protomolt.proto.delegation.v1.RoutingOffer";
    private static final String MODEL_PROFILE_TYPE = "ai.protomolt.proto.delegation.v1.ModelProfile";
    private static final String DELEGATION_PACKAGE = "ai.protomolt.proto.delegation.v1";

    private RoutingPolicyConfigGate() {
    }

    static void checkIfRoutingPolicy(SchemaRegistryStore store, Descriptor descriptor,
                                     DynamicMessage message) throws InvalidConfigException {
        if (!ROUTING_POLICY_TYPE.equals(descriptor.getFullName())) {
            return;
        }
        Descriptor offerDescriptor = findSiblingOrRegistered(store, descriptor, ROUTING_OFFER_TYPE);
        Descriptor profileDescriptor = findSiblingOrRegistered(
                store, descriptor, MODEL_PROFILE_TYPE);
        Cel cel = CelEnvironmentFactory.builder()
                .addMessageVar("offer", offerDescriptor)
                .addMessageVar("profile", profileDescriptor)
                .addVar("NONE", SimpleType.INT)
                .addVar("PROMPTED", SimpleType.INT)
                .addVar("ENFORCED", SimpleType.INT)
                .addVar("FAST", SimpleType.INT)
                .addVar("STANDARD", SimpleType.INT)
                .addVar("DEEP", SimpleType.INT)
                .advisoryBuilder()
                .setContainer(CelContainer.ofName(DELEGATION_PACKAGE))
                .build();
        FieldDescriptor rulesField = descriptor.findFieldByName("rules");
        if (rulesField == null || !rulesField.isRepeated()) {
            throw new InvalidConfigException(ROUTING_POLICY_TYPE + " declares no repeated rules");
        }
        int count = message.getRepeatedFieldCount(rulesField);
        for (int i = 0; i < count; i++) {
            Message rule = (Message) message.getRepeatedField(rulesField, i);
            Descriptor ruleDescriptor = rule.getDescriptorForType();
            FieldDescriptor idField = ruleDescriptor.findFieldByName("id");
            FieldDescriptor whenField = ruleDescriptor.findFieldByName("when");
            String ruleId = idField == null ? String.valueOf(i)
                    : String.valueOf(rule.getField(idField));
            String expression = whenField == null ? ""
                    : String.valueOf(rule.getField(whenField));
            checkPredicate(cel, ruleId, i, expression);
        }
    }

    private static void checkPredicate(Cel cel, String ruleId, int index, String expression)
            throws InvalidConfigException {
        if (expression.isBlank()) {
            throw new InvalidConfigException("rules[" + index + "] (" + ruleId
                    + "): CEL predicate must not be blank");
        }
        CelValidationResult compiled = cel.compile(expression);
        if (compiled.hasError()) {
            throw new InvalidConfigException("rules[" + index + "] (" + ruleId
                    + "): invalid CEL predicate: " + compiled.getErrorString());
        }
        CelType resultType;
        try {
            resultType = compiled.getAst().getResultType();
        } catch (Exception e) {
            throw new InvalidConfigException("rules[" + index + "] (" + ruleId
                    + "): could not inspect CEL AST: " + e.getMessage(), e);
        }
        if (!SimpleType.BOOL.equals(resultType)) {
            throw new InvalidConfigException("rules[" + index + "] (" + ruleId
                    + "): CEL predicate must return bool, got " + resultType);
        }
    }

    private static Descriptor findSiblingOrRegistered(SchemaRegistryStore store,
                                                      Descriptor policyDescriptor,
                                                      String fullName)
            throws InvalidConfigException {
        for (Descriptor message : policyDescriptor.getFile().getMessageTypes()) {
            if (fullName.equals(message.getFullName())) {
                return message;
            }
        }
        return ConfigSupport.resolveType(store, fullName)
                .orElseThrow(() -> new InvalidConfigException(
                        "routing policy requires registered message type '" + fullName + "'"));
    }
}
