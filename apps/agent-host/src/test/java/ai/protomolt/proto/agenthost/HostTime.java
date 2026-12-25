package ai.protomolt.proto.agenthost;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** A clock for the pauses of a host. It moves only when a test moves it, or when the host sleeps. */
final class HostTime implements AgentHost.Sleeper {

    final List<Duration> slept = new ArrayList<>();
    /** How far the clock moves each time the host reads it. */
    Duration each = Duration.ZERO;
    /** What happens while the host sleeps. */
    Runnable meanwhile = () -> { };
    private long now;

    void pass(Duration duration) {
        now += duration.toNanos();
    }

    Duration passed() {
        return Duration.ofNanos(now);
    }

    @Override
    public void sleep(Duration duration) {
        slept.add(duration);
        meanwhile.run();
        pass(duration);
    }

    @Override
    public long nanoTime() {
        pass(each);
        return now;
    }
}
