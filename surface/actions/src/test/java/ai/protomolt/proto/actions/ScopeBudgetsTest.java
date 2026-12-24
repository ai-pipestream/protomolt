package ai.protomolt.proto.actions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.actions.Caller.Budget;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * The spending ledger: rate is a fixed one-minute window per principal and scope where
 * admitted requests count and refused ones do not, payload refusals spend nothing, an
 * unbudgeted scope passes untouched, and refusals name the principal, scope, and limit.
 */
class ScopeBudgetsTest {

    private static final Caller BUDGETED = Caller.scoped("meterme",
            Set.of(Scopes.SCHEMA_READ, Scopes.SEARCH_QUERY),
            Map.of(Scopes.SCHEMA_READ, new Budget(2, 100)));

    @Test
    void admittedRequestsCountAndTheWindowRefusesByName() {
        AtomicLong now = new AtomicLong(0);
        ScopeBudgets budgets = new ScopeBudgets(now::get);
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 10)).isEmpty();
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 10)).isEmpty();
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 10).orElseThrow())
                .contains("meterme").contains("2-per-minute").contains(Scopes.SCHEMA_READ);
        // The refusal spent nothing, and the window resets after a minute.
        now.set(60_000);
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 10)).isEmpty();
    }

    @Test
    void anUnbudgetedScopeAndTheOperatorPassUntouched() {
        ScopeBudgets budgets = new ScopeBudgets(() -> 0);
        for (int i = 0; i < 10; i++) {
            assertThat(budgets.refuse(BUDGETED, Scopes.SEARCH_QUERY, 1_000_000)).isEmpty();
            assertThat(budgets.refuse(Caller.operator(), Scopes.SCHEMA_READ, 1_000_000))
                    .isEmpty();
        }
    }

    @Test
    void anOversizePayloadRefusesWithoutSpendingTheRate() {
        ScopeBudgets budgets = new ScopeBudgets(() -> 0);
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 101).orElseThrow())
                .contains("meterme").contains("101").contains("100-byte")
                .contains(Scopes.SCHEMA_READ);
        // Two admissions remain: the oversize refusal did not count.
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 100)).isEmpty();
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, -1)).isEmpty();
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 10)).isPresent();
    }

    @Test
    void theCapCanBeAskedOnItsOwnWhateverTheRateAndSpendsNothing() {
        ScopeBudgets budgets = new ScopeBudgets(() -> 0);
        assertThat(budgets.refuseOversize(BUDGETED, Scopes.SCHEMA_READ, 101))
                .isEqualTo(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 101)).isPresent();
        assertThat(budgets.refuseOversize(BUDGETED, Scopes.SCHEMA_READ, 100)).isEmpty();
        assertThat(budgets.refuseOversize(BUDGETED, Scopes.SCHEMA_READ, -1)).isEmpty();
        assertThat(budgets.refuseOversize(BUDGETED, Scopes.SEARCH_QUERY, 1_000_000)).isEmpty();
        assertThat(budgets.refuseOversize(Caller.operator(), Scopes.SCHEMA_READ, 1_000_000)).isEmpty();
        // Both admissions are still there, and once they are used up the cap answers as before.
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 100)).isEmpty();
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 100)).isEmpty();
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 100)).isPresent();
        assertThat(budgets.refuseOversize(BUDGETED, Scopes.SCHEMA_READ, 100)).isEmpty();
        assertThat(budgets.refuseOversize(BUDGETED, Scopes.SCHEMA_READ, 101)).isPresent();
    }

    @Test
    void aPayloadKnownOnlyToPassTheCapRefusesWithoutSpendingTheRate() {
        ScopeBudgets budgets = new ScopeBudgets(() -> 0);
        assertThat(budgets.refuseOverCap(BUDGETED, Scopes.SCHEMA_READ).orElseThrow())
                .contains("meterme").contains("more than 100 bytes").contains("100-byte")
                .contains(Scopes.SCHEMA_READ);
        assertThat(budgets.refuseOverCap(BUDGETED, Scopes.SEARCH_QUERY)).isEmpty();
        assertThat(budgets.refuseOverCap(Caller.operator(), Scopes.SCHEMA_READ)).isEmpty();
        assertThat(budgets.refuseOverCap(Caller.scoped("rate-only", Set.of(Scopes.SCHEMA_READ),
                Map.of(Scopes.SCHEMA_READ, new Budget(1, 0))), Scopes.SCHEMA_READ)).isEmpty();
        // Two admissions remain: the refusal did not count.
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 100)).isEmpty();
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, -1)).isEmpty();
        assertThat(budgets.refuse(BUDGETED, Scopes.SCHEMA_READ, 10)).isPresent();
    }

    @Test
    void aPayloadOnlyBudgetNeverRateLimits() {
        Caller capped = Caller.scoped("capped", Set.of(Scopes.SCHEMA_READ),
                Map.of(Scopes.SCHEMA_READ, new Budget(0, 50)));
        ScopeBudgets budgets = new ScopeBudgets(() -> 0);
        for (int i = 0; i < 10; i++) {
            assertThat(budgets.refuse(capped, Scopes.SCHEMA_READ, 50)).isEmpty();
        }
        assertThat(budgets.refuse(capped, Scopes.SCHEMA_READ, 51)).isPresent();
    }

    @Test
    void everyPrincipalAndScopePairGetsItsOwnWindow() {
        // The key joins the principal name and the scope over a NUL separator. Both halves
        // are load-bearing: two principals on one scope, and one principal on two scopes,
        // are four windows, not one shared allowance and not two.
        Map<String, Budget> two = Map.of(
                Scopes.SCHEMA_READ, new Budget(1, 0),
                Scopes.SEARCH_QUERY, new Budget(1, 0));
        Caller first = Caller.scoped("alice",
                Set.of(Scopes.SCHEMA_READ, Scopes.SEARCH_QUERY), two);
        Caller second = Caller.scoped("alicia",
                Set.of(Scopes.SCHEMA_READ, Scopes.SEARCH_QUERY), two);
        ScopeBudgets budgets = new ScopeBudgets(() -> 0);

        assertThat(budgets.refuse(first, Scopes.SCHEMA_READ, -1)).isEmpty();
        assertThat(budgets.refuse(first, Scopes.SEARCH_QUERY, -1)).isEmpty();
        assertThat(budgets.refuse(second, Scopes.SCHEMA_READ, -1)).isEmpty();
        assertThat(budgets.refuse(second, Scopes.SEARCH_QUERY, -1)).isEmpty();

        // Each of the four is now exhausted on its own.
        assertThat(budgets.refuse(first, Scopes.SCHEMA_READ, -1)).isPresent();
        assertThat(budgets.refuse(first, Scopes.SEARCH_QUERY, -1)).isPresent();
        assertThat(budgets.refuse(second, Scopes.SCHEMA_READ, -1)).isPresent();
        assertThat(budgets.refuse(second, Scopes.SEARCH_QUERY, -1)).isPresent();
    }

    @Test
    void budgetsValidateAtConstruction() {
        assertThatThrownBy(() -> new Budget(0, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must cap something");
        assertThatThrownBy(() -> new Budget(-1, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Caller.scoped("who", Set.of(Scopes.SCHEMA_READ),
                Map.of(Scopes.SEARCH_QUERY, new Budget(1, 0))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not one the caller holds");
        assertThatThrownBy(() -> new Caller("op", Set.of(), true,
                Map.of(Scopes.SCHEMA_READ, new Budget(1, 0))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("never budgeted");
    }

    @Test
    void concurrentAdmissionsAndExpiryPruningNeverOrphanWindowsOrBypassLimit() throws Exception {
        int limit = 50;
        int workers = 16;
        int attemptsPerWorker = 20;
        AtomicLong now = new AtomicLong(100_000L);
        ScopeBudgets budgets = new ScopeBudgets(now::get);

        // Seed expired windows so concurrent pruneExpired calls actively remove entries.
        for (int i = 0; i < 32; i++) {
            Caller stale = Caller.scoped("stale-" + i, Set.of(Scopes.SCHEMA_READ),
                    Map.of(Scopes.SCHEMA_READ, new Budget(10, 0)));
            assertThat(budgets.refuse(stale, Scopes.SCHEMA_READ, -1)).isEmpty();
        }
        now.addAndGet(60_000L);

        Caller target = Caller.scoped("contended", Set.of(Scopes.SCHEMA_READ),
                Map.of(Scopes.SCHEMA_READ, new Budget(limit, 0)));
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger admitted = new AtomicInteger();

        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < workers; w++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    for (int i = 0; i < attemptsPerWorker; i++) {
                        if (budgets.refuse(target, Scopes.SCHEMA_READ, -1).isEmpty()) {
                            admitted.incrementAndGet();
                        }
                    }
                    return null;
                }));
            }
            ready.await();
            start.countDown();
            for (Future<?> future : futures) {
                future.get();
            }
        }
        assertThat(admitted.get()).isEqualTo(limit);
    }
}
