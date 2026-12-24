package ai.protomolt.proto.agenthost;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Shows a test what the host reports on the error output while it runs. */
final class HostReports {

    private HostReports() {
    }

    /** Runs {@code body} with a view of everything that was reported since it started. */
    static void during(Consumer<Supplier<String>> body) {
        ByteArrayOutputStream reported = new ByteArrayOutputStream();
        PrintStream original = System.err;
        System.setErr(new PrintStream(reported, true, StandardCharsets.UTF_8));
        try {
            body.accept(() -> reported.toString(StandardCharsets.UTF_8));
        } finally {
            System.setErr(original);
        }
    }
}
