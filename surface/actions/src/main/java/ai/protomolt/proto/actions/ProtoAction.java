package ai.protomolt.proto.actions;

import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.ApiStabilityResolver;
import ai.protomolt.proto.descriptors.StabilityTier;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

/**
 * One verb over the toolkit: a named operation a UI form, an HTTP endpoint, or a tool-using
 * LLM can drive blind.
 *
 * <p>A verb describes itself by naming the protobuf messages it accepts and answers with, not
 * by writing a schema. The catalog derives the published schema from the request message and
 * enforces it before dispatch, so the bounds a caller reads are the bounds the verb applies
 * and neither can drift from the other.
 *
 * <p>A verb runs on messages, not on JSON. The service definition is the one description of
 * the surface, so the descriptors it declares are what a verb reads and writes; a front that
 * speaks JSON converts at its own edge and every verb sees the same typed request whichever
 * surface the call arrived on. That is what lets an action be registered live against any
 * service the runtime can describe, whether or not stubs were ever generated for it.
 *
 * <p>An action is stateless; everything it needs beyond the request comes from the
 * {@link ActionContext}. Failures are structured {@link ActionException}s with a stable
 * kebab-case code, so callers can branch on machine-readable errors instead of parsing
 * messages.</p>
 */
@ApiStability(StabilityTier.STABLE)
public interface ProtoAction {

    /** Kebab-case, verb-first action name, e.g. {@code "validate-message"}. */
    String name();

    /** One sentence describing the action, written for a tool-using LLM. */
    String description();

    /**
     * Stability tier of this action's envelope contract. Defaults to the {@link ApiStability}
     * annotation on the implementing class, or {@link StabilityTier#STABLE} when unannotated.
     */
    default StabilityTier stability() {
        return ApiStabilityResolver.resolve(getClass(), StabilityTier.STABLE);
    }

    /**
     * The scope this action requires, from {@link Scopes#VOCABULARY}. An action that keeps
     * the blank default is served normally by an unrestricted caller and refused by name for
     * a scoped one — a plugin that has not declared authorization never grants silently.
     */
    default String requiredScope() {
        return "";
    }

    /**
     * Whether this action can commit caller-chosen content to the main branch of the mounted
     * schema registry. A registry that restricts who writes main refuses such an action to a
     * caller without that grant, on every surface.
     *
     * <p>The default covers the actions that name registry mutation as their scope. An action
     * that writes the registry under another scope, such as one that promotes a workflow, must
     * override this, or the restriction does not reach it.
     */
    default boolean writesRegistryMain() {
        return Scopes.SCHEMA_WRITE.equals(requiredScope());
    }

    /** The request message this verb accepts. */
    Descriptor requestType();

    /**
     * The response message this verb answers with.
     *
     * <p>Declared rather than inferred from what a run happens to produce: the reply has a
     * contract of its own, and a verb that answers with something else has broken it whether
     * or not any caller reads the missing part.
     */
    Descriptor responseType();

    /**
     * JSON Schema (draft 2020-12) for the input envelope, derived from {@link #requestType()}.
     *
     * <p>Override only where the contract genuinely depends on how the node is configured
     * rather than on the message, which is rare: the same message being correct with and
     * without a field is the only reason to publish something the message does not say.
     */
    default ObjectNode inputSchema() {
        return CatalogContract.schemaFor(requestType());
    }

    /**
     * The types this verb can resolve inside a packed {@code google.protobuf.Any} on the
     * JSON path, in either direction.
     *
     * <p>Empty for almost every verb: a message with no {@code Any} in it needs nothing, and
     * a payload of a type the process was compiled against already resolves. Override where
     * the payload type is declared by the caller rather than by the build — the type is not
     * on this process's classpath, so without a registry the {@code "@type"} URL names
     * nothing and the envelope is refused as unparseable.
     *
     * <p>Called once per JSON call, so an implementation may answer from live state.
     */
    default com.google.protobuf.util.JsonFormat.TypeRegistry typeRegistry() {
        return com.google.protobuf.util.JsonFormat.TypeRegistry.getEmptyTypeRegistry();
    }

    /**
     * Resolves caller-owned Any types for this JSON request after scope authorization.
     *
     * @throws ActionException when it cannot tell the types now, so the request is not judged either
     */
    default com.google.protobuf.util.JsonFormat.TypeRegistry typeRegistry(ObjectNode input)
            throws ActionException {
        return typeRegistry();
    }

    /** Renders a JSON reply; actions with contextual Any fields can specialize this edge. */
    default ObjectNode renderJsonReply(Message reply,
            com.google.protobuf.util.JsonFormat.TypeRegistry registry)
            throws ActionException {
        return CatalogContract.toReply(reply, name(), registry);
    }

    /**
     * Executes the action.
     *
     * @param request a {@link #requestType()} message, already checked against its rules
     * @param context type resolution and JSON machinery shared across actions
     * @return a {@link #responseType()} message
     * @throws ActionException with a stable code on any failure
     */
    Message execute(Message request, ActionContext context) throws ActionException;

    /**
     * Executes with the caller authenticated by the transport and authorized by the catalog.
     * Existing actions keep their behavior through the legacy overload. Actions that bind
     * effects to a principal may override this method and fail closed in the legacy one.
     */
    default Message execute(Message request, ActionContext context, Caller caller)
            throws ActionException {
        return execute(request, context);
    }
}
