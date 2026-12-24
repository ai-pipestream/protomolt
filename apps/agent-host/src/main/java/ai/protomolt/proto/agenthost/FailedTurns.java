package ai.protomolt.proto.agenthost;

import java.time.Duration;

/**
 * Counts model turns in a row that led to nothing. No event limits these turns, so they get rarer, and
 * after a number of them the host stops.
 */
final class FailedTurns {

    private final AgentHost.Sleeper time;
    private final int limit;
    private int count;
    private long next;

    FailedTurns(AgentHost.Sleeper time, int limit) {
        this.time = time;
        this.limit = limit;
    }

    void reset() {
        count = 0;
    }

    int count() {
        return count;
    }

    /** Counts one more, after which the next turn has to wait for this pause. */
    Duration add() {
        count++;
        Duration pause = pauseAfter(count);
        next = time.nanoTime() + pause.toNanos();
        return pause;
    }

    boolean areTooMany() {
        return count >= limit;
    }

    /** How long the next turn has to wait. */
    Duration untilNext() {
        long wait = count == 0 ? 0 : next - time.nanoTime();
        return wait > 0 ? Duration.ofNanos(wait) : Duration.ZERO;
    }

    /** The pause after this many turns: 1, 2, 4, 8, and then 15 minutes. */
    static Duration pauseAfter(int failures) {
        return Duration.ofMinutes(failures <= 4 ? 1L << (failures - 1) : 15);
    }
}
