import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;

/**
 * A cache from before a mirror upgrade holds the old jar. start.sh must fetch the pinned one instead of
 * failing on its checksum, and must still refuse a download that does not match.
 */
class StaleMirrorJarTest {
    private static final Path SCRIPT = Path.of(".github", "actions", "public-maven-cache", "start.sh");

    public static void main(String[] args) throws Exception {
        check("a jar from an older mirror version");
        check(null);
    }

    private static void check(String restored) throws Exception {
        var directory = Files.createTempDirectory("stale-mirror-jar-test");
        try {
            var data = Files.createDirectories(directory.resolve("public-maven"));
            var jar = data.resolve("reposilite.jar");
            if (restored != null) {
                Files.writeString(jar, restored);
            }
            var calls = directory.resolve("curl-calls");
            var bin = Files.createDirectories(directory.resolve("bin"));
            // Stands in for the network: records the request and delivers a wrong file.
            var curl = Files.writeString(bin.resolve("curl"), """
                    #!/usr/bin/env bash
                    printf '%s\\n' "$*" >> "$CURL_CALLS"
                    printf 'wrong download' > "${@: -1}"
                    """);
            if (!curl.toFile().setExecutable(true)) {
                throw new AssertionError("Could not make the curl stand-in executable");
            }

            var script = startScript();
            var builder = new ProcessBuilder("bash", script.toString()).inheritIO();
            builder.environment().put("RUNNER_TEMP", directory.toString());
            builder.environment().put("GITHUB_ACTION_PATH", script.getParent().toString());
            builder.environment().put("CURL_CALLS", calls.toString());
            builder.environment().merge("PATH", bin.toString(), (path, first) -> first + ":" + path);
            int exit = builder.start().waitFor();

            List<String> requests = Files.exists(calls) ? Files.readAllLines(calls) : List.of();
            if (requests.size() != 1 || !requests.getFirst().contains("https://maven.reposilite.com/releases/")) {
                throw new AssertionError("Expected one download of the pinned jar but saw " + requests);
            }
            if (!"wrong download".equals(Files.readString(jar))) {
                throw new AssertionError("The download did not replace " + jar);
            }
            if (exit == 0) {
                throw new AssertionError("A download with the wrong checksum was accepted");
            }
            if (Files.exists(data.resolve("server.log"))) {
                throw new AssertionError("The mirror was started with an unverified jar");
            }
        } finally {
            try (var files = Files.walk(directory)) {
                for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(file);
                }
            }
        }
    }

    /** Finds the script from the working directory or any parent, so the check runs from anywhere in the checkout. */
    private static Path startScript() {
        Path start = Path.of("").toAbsolutePath();
        for (Path dir = start; dir != null; dir = dir.getParent()) {
            Path candidate = dir.resolve(SCRIPT);
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
        }
        throw new AssertionError("No " + SCRIPT + " in " + start + " or any parent; run this check inside the repository");
    }
}
