package ai.protomolt.proto.delegation.contract;

/**
 * A routing rule compiled but has no value for one offer and profile, for example because it
 * divides by zero or reads an absent map key. The fault lies in the policy's rule, not in the
 * coordinator that evaluates it.
 */
public final class RoutingRuleException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    RoutingRuleException(String message, Throwable cause) {
        super(message, cause);
    }
}
