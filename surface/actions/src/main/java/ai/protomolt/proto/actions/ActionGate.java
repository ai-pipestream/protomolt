package ai.protomolt.proto.actions;

import java.util.Optional;

/**
 * A host's own check on a scoped caller, asked by the catalog after the action's declared scope
 * and before anything runs. A host adds one when a scope alone is too coarse, such as a registry
 * that binds a principal to one branch.
 *
 * @see ActionCatalog#addGate(ActionGate)
 */
@FunctionalInterface
public interface ActionGate {

    /**
     * Evaluates whether {@code caller} may run {@code action}. Must decide without side effects:
     * the catalog also asks it while listing.
     *
     * @param caller a scoped caller that holds the action's required scope
     * @param action the action about to run or to be listed
     * @return empty when admitted, or a refusal message that is safe to show the caller
     */
    Optional<String> refuse(Caller caller, ProtoAction action);
}
