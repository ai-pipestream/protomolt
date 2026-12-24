package ai.protomolt.proto.actions;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.Message;

import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A framework-agnostic catalog of {@link ProtoAction}s: one registry of JSON-in/JSON-out verbs,
 * mountable as HTTP endpoints or MCP tools. {@link #list()} is the machine-readable tool
 * manifest; {@link #execute(String, ObjectNode)} is the single dispatch point. Registration,
 * replacement, and manifest snapshots are synchronized so a host that installs a plugin while
 * serving requests cannot corrupt iteration order or expose a partial catalog update. Action
 * execution itself runs outside that catalog monitor.
 *
 * <p>Optional actions are discovered from the thread context class loader through
 * {@link ActionProvider}. Only installed providers are advertised. Add
 * {@code protomolt-actions-toolkit} for toolkit verbs and {@code protomolt-actions-index}
 * for index rendering; the full launchers include both explicitly. Provider loading failures abort
 * construction rather than silently returning a partially populated catalog.
 *
 * <p>Successful results must match the declared response descriptor and its validation
 * rules before they reach a caller, including each streaming emission. A provider
 * contract failure is {@code invalid-response} (server INTERNAL), not a client request
 * error. This post-execution check cannot undo side effects already performed by the
 * action or retract earlier valid stream emissions.
 */
public final class ActionCatalog {

    private final ReentrantLock lock = new ReentrantLock();
    private final ActionContext context;
    private final Map<String, ProtoAction> actions = new LinkedHashMap<>();
    private final ScopeBudgets budgets;
    /** Shared with every fork, so a gate added late still covers a session that forked early. */
    private final List<ActionGate> gates;

    private ActionCatalog(ActionContext context, ScopeBudgets budgets) {
        this(context, budgets, new CopyOnWriteArrayList<>());
    }

    private ActionCatalog(ActionContext context, ScopeBudgets budgets, List<ActionGate> gates) {
        this.context = Objects.requireNonNull(context, "context");
        this.budgets = Objects.requireNonNull(budgets, "budgets");
        this.gates = gates;
    }

    /**
     * A catalog with the installed action providers registered,
     * spending on its own ledger, for the node's only enforcement point. A node that also serves another
     * enforcement point passes one shared ledger through
     * {@link #defaults(ActionContext, ScopeBudgets)}, or a principal gets a separate
     * allowance per surface.
     *
     * @param context the shared action execution context
     * @return a catalog populated with discovered action providers
     */
    public static ActionCatalog defaults(ActionContext context) {
        return defaults(context, new ScopeBudgets());
    }

    /**
     * A catalog with the installed action providers registered,
     * spending on {@code budgets}. The node's other enforcement points take the same ledger, so a principal's per-scope
     * budget is one allowance however it reaches the node.
     *
     * @param context the shared action execution context
     * @param budgets the shared spending ledger
     * @return a catalog populated with discovered action providers
     */
    public static ActionCatalog defaults(ActionContext context, ScopeBudgets budgets) {
        ActionCatalog catalog = new ActionCatalog(context, budgets);
        for (ActionProvider provider : ServiceLoader.load(ActionProvider.class).stream()
                .sorted(Comparator.comparing(p -> p.type().getName()))
                .map(ServiceLoader.Provider::get).toList()) {
            for (ProtoAction action : provider.actions()) {
                catalog.register(action);
            }
        }
        return catalog;
    }

    /**
     * An empty catalog with the same authorization, budgets and contract checks as defaults.
     *
     * @param context the shared action execution context
     * @param budgets the shared spending ledger
     * @return an empty catalog
     */
    public static ActionCatalog empty(ActionContext context, ScopeBudgets budgets) {
        return new ActionCatalog(context, budgets);
    }

    /**
     * An empty catalog with a private budget ledger.
     *
     * @param context the shared action execution context
     * @return an empty catalog
     */
    public static ActionCatalog empty(ActionContext context) {
        return empty(context, new ScopeBudgets());
    }

    /**
     * Registers an action under its {@link ProtoAction#name()}.
     *
     * @param action the action to register
     * @return this catalog
     * @throws IllegalStateException when the name is taken — a plugin or built-in silently
     *         shadowing another action would change behavior by registration order; use
     *         {@link #replace} when overriding is the intent
     */
    public ActionCatalog register(ProtoAction action) {
        lock.lock();
        try {
            String name = checkedName(action);
            ProtoAction existing = actions.putIfAbsent(name, action);
            if (existing != null) {
                throw new IllegalStateException("Action '" + name + "' is already registered ("
                        + existing.getClass().getName() + "); use replace() to override it");
            }
            return this;
        } finally {
            lock.unlock();
        }
    }

    private static String checkedName(ProtoAction action) {
        Objects.requireNonNull(action, "action");
        String name = Objects.requireNonNull(action.name(), "action name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("Action name must not be blank");
        }
        Objects.requireNonNull(action.requestType(), "request contract for " + name);
        Objects.requireNonNull(action.responseType(), "response contract for " + name);
        return name;
    }

    /**
     * Deliberately replaces (or adds) an action — the explicit override path.
     *
     * @param action the replacement action
     * @return this catalog
     */
    public ActionCatalog replace(ProtoAction action) {
        lock.lock();
        try {
            actions.put(checkedName(action), action);
            return this;
        } finally {
            lock.unlock();
        }
    }

    /**
     * The action registered under {@code name}.
     *
     * @param name the registered action name
     * @return the registered action
     * @throws ActionException {@code unknown-action} listing the available names
     */
    public ProtoAction get(String name) throws ActionException {
        lock.lock();
        try {
            ProtoAction action = actions.get(name);
            if (action == null) {
                ObjectNode details = JsonNodeFactory.instance.objectNode();
                details.put("action", String.valueOf(name));
                ArrayNode available = details.putArray("available");
                actions.keySet().forEach(available::add);
                throw new ActionException("unknown-action",
                        "Unknown action '" + name + "'. Available actions: "
                                + String.join(", ", actions.keySet()),
                        details);
            }
            return action;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Registered action names, in registration order.
     *
     * @return an immutable snapshot of registered action names
     */
    public List<String> names() {
        lock.lock();
        try {
            return List.copyOf(actions.keySet());
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns an independent catalog with the same context, action references, and registration
     * order. Subsequent registration or replacement on either catalog does not mutate the other.
     * The fork spends on the same ledger and asks the same gates, including gates added to
     * either catalog later: a fork per session or per plugin set is one more way into the same
     * node, not a second allowance.
     *
     * @return an independent copy of this catalog sharing the same context, ledger and gates
     */
    public ActionCatalog fork() {
        lock.lock();
        try {
            ActionCatalog fork = new ActionCatalog(context, budgets, gates);
            fork.actions.putAll(actions);
            return fork;
        } finally {
            lock.unlock();
        }
    }

    /**
     * The ledger this catalog spends on, for a host wiring another enforcement point over
     * the same node.
     *
     * @return the budget ledger backing this catalog
     */
    public ScopeBudgets budgets() {
        return budgets;
    }

    /**
     * Adds a gate that every scoped call must pass from now on, through this catalog and all
     * its forks. A gate can only refuse; it never grants what the declared scope does not. The
     * operator is not asked.
     *
     * @param gate the additional check
     * @return this catalog
     */
    public ActionCatalog addGate(ActionGate gate) {
        gates.add(Objects.requireNonNull(gate, "gate"));
        return this;
    }

    /** The first gate's refusal of {@code caller}, or empty when every gate admits it. */
    private Optional<String> gateRefusal(ProtoAction action, Caller caller) {
        for (ActionGate gate : gates) {
            Optional<String> refusal = gate.refuse(caller, action);
            if (refusal.isPresent()) {
                return refusal;
            }
        }
        return Optional.empty();
    }

    /**
     * The tool manifest: {@code [{name, description, inputSchema}, ...]}.
     *
     * @return the tool manifest for an unrestricted operator caller
     */
    public ArrayNode list() {
        return list(Caller.operator());
    }

    /**
     * The tool manifest as {@code caller} sees it: only actions whose required scope the
     * caller holds and that every gate admits. An action with no declared scope is invisible
     * to a scoped caller for the same reason {@link #execute(String, ObjectNode, Caller)}
     * refuses it.
     *
     * @param caller the caller whose visible tool manifest is requested
     * @return the filtered tool manifest
     */
    public ArrayNode list(Caller caller) {
        lock.lock();
        try {
            ArrayNode manifest = context.objectMapper().createArrayNode();
            for (ProtoAction action : actions.values()) {
                if (!caller.unrestricted()) {
                    String scope = action.requiredScope();
                    if (scope.isBlank() || !caller.holds(scope)
                            || gateRefusal(action, caller).isPresent()) {
                        continue;
                    }
                }
                ObjectNode entry = manifest.addObject();
                entry.put("name", action.name());
                entry.put("description", action.description());
                entry.set("inputSchema", action.inputSchema());
            }
            return manifest;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Dispatches a JSON envelope to the named action with process authority, answering with
     * the result as JSON.
     */
    public ObjectNode execute(String name, ObjectNode input) throws ActionException {
        return execute(name, input, Caller.operator());
    }

    /**
     * Dispatches a JSON envelope to the named action as {@code caller}, refusing before
     * dispatch when the caller does not hold the action's required scope or a gate refuses it.
     *
     * <p>This is the JSON edge, not a second dispatch path: the envelope is parsed into the
     * action's request message and the reply is rendered back from its response message, so a
     * JSON caller reaches the same verb, under the same contract, as a typed one.
     */
    public ObjectNode execute(String name, ObjectNode input, Caller caller)
            throws ActionException {
        // get() takes the catalog monitor only long enough to resolve a stable action reference.
        ProtoAction action = get(name);
        // Before the envelope is looked at: a caller who may not run the verb learns only
        // that, not whether the request they sent would have been accepted.
        requireAdmission(action, caller);
        ObjectNode envelope = Inputs.requireEnvelope(input);
        // Before the types are asked for: an action may read its store to find them.
        requireRate(action, caller);
        com.google.protobuf.util.JsonFormat.TypeRegistry registry =
                action.typeRegistry(envelope);
        Message request = CatalogContract.toRequest(
                envelope, action.requestType(), name, registry);
        requirePayload(action, caller, request);
        return action.renderJsonReply(run(action, name, request, caller), registry);
    }

    /** Dispatches a typed request to the named action with process authority. */
    public Message execute(String name, Message request) throws ActionException {
        return execute(name, request, Caller.operator());
    }

    /**
     * Dispatches a typed request to the named action as {@code caller} — the path every
     * surface converges on.
     *
     * <p>The request is checked against the message's own rules here rather than at each
     * front. A verb is reachable over gRPC, over the JSON gateway, as a REST method and as an
     * MCP tool; enforcing the contract at the one point they share is what stops the same
     * request from being refused on one surface and accepted on another.
     */
    public Message execute(String name, Message request, Caller caller) throws ActionException {
        ProtoAction action = get(name);
        requireAdmission(action, caller);
        requirePayload(action, caller, request);
        requireRate(action, caller);
        return run(action, name, request, caller);
    }

    /** Runs an action for a caller that is admitted and has spent its budget. */
    private Message run(ProtoAction action, String name, Message request, Caller caller)
            throws ActionException {
        request = CatalogContract.checkedRequest(request, action.requestType(), name);
        return CatalogContract.checkedResponse(action.execute(request, context, caller), action.responseType(), name);
    }

    /**
     * Dispatches like {@link #execute}, but lets a {@link StreamingAction} emit results
     * incrementally. Unary actions emit their single result, so fronts that stream get one
     * contract for every verb.
     */
    public void executeStreaming(String name, Message request, StreamEmitter emitter)
            throws ActionException {
        executeStreaming(name, request, Caller.operator(), emitter);
    }

    /** Dispatches like {@link #executeStreaming}, refusing first when {@code caller} lacks the scope. */
    public void executeStreaming(String name, Message request, Caller caller,
            StreamEmitter emitter) throws ActionException {
        ProtoAction action = get(name);
        requireAdmission(action, caller);
        requirePayload(action, caller, request);
        requireRate(action, caller);
        stream(action, name, request, caller, emitter);
    }

    /** Streams an action for a caller that is admitted and has spent its budget. */
    private void stream(ProtoAction action, String name, Message request, Caller caller,
            StreamEmitter emitter) throws ActionException {
        request = CatalogContract.checkedRequest(request, action.requestType(), name);
        var checked = new ContractStreamEmitter(emitter, action.responseType(), name);
        try {
            if (action instanceof StreamingAction streaming) {
                streaming.executeStreaming(request, context, caller, checked);
            } else {
                checked.emit(action.execute(request, context, caller));
            }
            checked.complete();
        } finally {
            checked.finish();
        }
    }

    /**
     * Dispatches a JSON envelope like {@link #executeStreaming(String, Message, StreamEmitter)},
     * rendering each emission back as JSON — the streaming half of the JSON edge.
     */
    public void executeStreaming(String name, ObjectNode input, JsonStreamEmitter emitter)
            throws ActionException {
        executeStreaming(name, input, Caller.operator(), emitter);
    }

    /** Dispatches like {@link #executeStreaming(String, ObjectNode, JsonStreamEmitter)}, as {@code caller}. */
    public void executeStreaming(String name, ObjectNode input, Caller caller,
            JsonStreamEmitter emitter) throws ActionException {
        ProtoAction action = get(name);
        requireAdmission(action, caller);
        ObjectNode envelope = Inputs.requireEnvelope(input);
        requireRate(action, caller);
        com.google.protobuf.util.JsonFormat.TypeRegistry registry =
                action.typeRegistry(envelope);
        Message request = CatalogContract.toRequest(
                envelope, action.requestType(), name, registry);
        requirePayload(action, caller, request);
        stream(action, name, request, caller,
                message -> emitter.emit(action.renderJsonReply(message, registry)));
    }

    /**
     * Refuses a request over the caller's payload cap with {@code request-too-large}: it never
     * passes. A typed request is checked before it spends anything. The size of a JSON request is
     * known only once it has been read, so there the refusal has cost one request of the rate.
     */
    private void requirePayload(ProtoAction action, Caller caller, Message request)
            throws ActionException {
        Caller.Budget budget = caller.budgets().get(action.requiredScope());
        if (budget == null || budget.maxPayloadBytes() <= 0 || request == null) {
            return;
        }
        Optional<String> oversize = budgets.refuseOversize(
                caller, action.requiredScope(), request.getSerializedSize());
        if (oversize.isPresent()) {
            throw new ActionException("request-too-large", oversize.get(),
                    budgetDetails(action, caller)
                            .put("maxPayloadBytes", budget.maxPayloadBytes()));
        }
    }

    /**
     * Spends one request of the caller's rate for the action's scope, once for each call. A used-up
     * rate is {@code resource-exhausted}, and the same request passes once the rate is renewed.
     */
    private void requireRate(ProtoAction action, Caller caller) throws ActionException {
        Optional<String> exhausted = budgets.refuse(caller, action.requiredScope(), -1);
        if (exhausted.isPresent()) {
            throw new ActionException("resource-exhausted", exhausted.get(),
                    budgetDetails(action, caller));
        }
    }

    private static ObjectNode budgetDetails(ProtoAction action, Caller caller) {
        ObjectNode details = JsonNodeFactory.instance.objectNode();
        details.put("action", action.name());
        details.put("caller", caller.name());
        details.put("requiredScope", action.requiredScope());
        return details;
    }

    /** Refuses a scoped caller that lacks the action's scope or that a gate turns away. */
    private void requireAdmission(ProtoAction action, Caller caller) throws ActionException {
        if (caller.unrestricted()) {
            return;
        }
        ObjectNode details = JsonNodeFactory.instance.objectNode();
        details.put("action", action.name());
        details.put("caller", caller.name());
        String scope = action.requiredScope();
        if (scope.isBlank()) {
            throw new ActionException("permission-denied",
                    "Action '" + action.name() + "' declares no required scope; "
                            + "a scoped caller cannot execute it", details);
        }
        details.put("requiredScope", scope);
        if (!caller.holds(scope)) {
            throw new ActionException("permission-denied",
                    "caller '" + caller.name() + "' does not hold '" + scope + "', which "
                            + action.name() + " requires", details);
        }
        Optional<String> refusal = gateRefusal(action, caller);
        if (refusal.isPresent()) {
            throw new ActionException("permission-denied", refusal.get(), details);
        }
    }
}
