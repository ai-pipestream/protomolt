package ai.protomolt.proto.actions;

import ai.protomolt.proto.actions.Caller.Budget;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * The spending ledger behind {@link Caller.Budget}: one per node, shared by every
 * enforcement point that checks scopes (the action catalog, the scope interceptor, the
 * registry's route table, the search console's login boundary), so a principal's budget
 * is one allowance across the node's transports rather than one per surface. The ledger
 * is pure mechanism — the limits ride the resolved caller, so a re-scoped policy changes
 * budgets with no rewiring, and a caller without a budget on the scope passes untouched.
 *
 * <p>Rate is a fixed one-minute window per principal and scope: admitted requests count,
 * refused ones do not, and the window resets sixty seconds after its first admitted
 * request. Payload is checked before rate, and an oversize refusal spends nothing.
 * Refusals name the principal, the scope, and the exhausted limit — never a credential.
 *
 * <p>Thread-safe. The ledger holds one small entry per (principal, scope) pair that has
 * actually spent, pruned as windows expire.
 */
public final class ScopeBudgets {

    private static final long WINDOW_MILLIS = 60_000L;

    private record Window(long startMillis, int admitted) {
    }

    private final Map<String, Window> windows = new ConcurrentHashMap<>();
    private final LongSupplier clock;

    /** Creates a budget ledger backed by {@link System#currentTimeMillis()}. */
    public ScopeBudgets() {
        this(System::currentTimeMillis);
    }

    ScopeBudgets(LongSupplier clock) {
        this.clock = clock;
    }

    /**
     * Spends one request by {@code caller} on {@code scope}, answering empty when the
     * caller is within budget and the named refusal when it is not.
     *
     * @param caller the resolved caller
     * @param scope the scope the operation requires
     * @param payloadBytes the request payload size, or a negative value on a surface
     *        that does not know it (payload caps do not apply there)
     * @return empty when admitted; the refusal message otherwise
     */
    public Optional<String> refuse(Caller caller, String scope, long payloadBytes) {
        Budget budget = caller.budgets().get(scope);
        if (budget == null) {
            return Optional.empty();
        }
        Optional<String> oversize = refuseOversize(caller, scope, payloadBytes);
        if (oversize.isPresent()) {
            return oversize;
        }
        int limit = budget.requestsPerMinute();
        if (limit == 0) {
            return Optional.empty();
        }
        long now = clock.getAsLong();
        boolean[] exhausted = new boolean[1];
        windows.compute(caller.name() + "\0" + scope, (key, window) -> {
            boolean expired = window == null || now - window.startMillis() >= WINDOW_MILLIS;
            long start = expired ? now : window.startMillis();
            int admitted = expired ? 0 : window.admitted();
            if (admitted >= limit) {
                exhausted[0] = true;
                return new Window(start, admitted);
            }
            exhausted[0] = false;
            return new Window(start, admitted + 1);
        });
        if (exhausted[0]) {
            return Optional.of("caller '" + caller.name() + "' exhausted its "
                    + limit + "-per-minute budget for '"
                    + scope + "'");
        }
        pruneExpired(now);
        return Optional.empty();
    }

    /**
     * Refuses a payload over {@code scope}'s cap, and spends nothing. The cap is not renewed
     * like the rate, so the same request is refused every time. {@link #refuse} checks the cap
     * too; a surface asks here first to tell its caller which of the two limits it met.
     *
     * @param caller the resolved caller
     * @param scope the scope the operation requires
     * @param payloadBytes the request payload size, or a negative value when it is not known
     * @return the refusal message, or empty when the payload is within the cap or has none
     */
    public Optional<String> refuseOversize(Caller caller, String scope, long payloadBytes) {
        Budget budget = caller.budgets().get(scope);
        if (budget == null || budget.maxPayloadBytes() <= 0
                || payloadBytes <= budget.maxPayloadBytes()) {
            return Optional.empty();
        }
        return Optional.of(payloadRefusal(caller, scope, String.valueOf(payloadBytes), budget));
    }

    /**
     * Refuses a payload that a surface stopped reading once it passed {@code scope}'s
     * cap, so only a lower bound on its size is known. Like a payload-cap refusal from
     * {@link #refuse}, it spends nothing.
     *
     * @param caller the resolved caller
     * @param scope the scope the operation requires
     * @return the refusal message, or empty when {@code scope} has no payload cap for
     *         {@code caller}
     */
    public Optional<String> refuseOverCap(Caller caller, String scope) {
        Budget budget = caller.budgets().get(scope);
        if (budget == null || budget.maxPayloadBytes() <= 0) {
            return Optional.empty();
        }
        return Optional.of(payloadRefusal(caller, scope, "more than " + budget.maxPayloadBytes(), budget));
    }

    private static String payloadRefusal(Caller caller, String scope, String size, Budget budget) {
        return "caller '" + caller.name() + "' payload of " + size
                + " bytes exceeds its " + budget.maxPayloadBytes()
                + "-byte budget for '" + scope + "'";
    }

    private void pruneExpired(long now) {
        for (String key : windows.keySet()) {
            windows.computeIfPresent(key, (k, window) ->
                    now - window.startMillis() >= WINDOW_MILLIS ? null : window);
        }
    }
}
