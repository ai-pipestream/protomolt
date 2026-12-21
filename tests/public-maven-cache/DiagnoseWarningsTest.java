import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;

class DiagnoseWarningsTest {
    private static final Path SCRIPT = Path.of(".github", "actions", "public-maven-cache", "diagnose.sh");
    private static final String CENTRAL = "https://repo.maven.apache.org/maven2";
    private static final String PORTAL = "https://plugins.gradle.org/m2";
    private static final String WARNING = "::warning title=Not served by any Maven upstream::";

    public static void main(String[] args) throws Exception {
        expect(List.of(), response(CENTRAL, "a/a.jar", 200));
        // The second upstream answered, so nothing is missing.
        expect(List.of(), response(CENTRAL, "p/p.pom", 404), response(PORTAL, "p/p.pom", 200));
        // Throttled until a retry succeeded.
        expect(List.of(), response(CENTRAL, "r/r.pom", 429), response(CENTRAL, "r/r.pom", 200));
        // The Portal redirected to a host with another layout, so only the store shows the path was served.
        expectWithStored(List.of("q/1+b/q.jar"), List.of(),
                response(CENTRAL, "q/1%2Bb/q.jar", 404),
                response("https://plugins-artifacts.gradle.org", "q/1%2Bb/0a1b/q.jar", 200));
        expect(List.of(
                        WARNING + "m/m%252B1.jar (3 upstream answers: 429 from " + CENTRAL + ", 404 from " + PORTAL + ")",
                        WARNING + "n/n.module (1 upstream answers: 404 from " + CENTRAL + ")"),
                response(CENTRAL, "n/n.module", 404),
                response(CENTRAL, "m/m%2B1.jar", 429),
                response(PORTAL, "m/m%2B1.jar", 404),
                response(CENTRAL, "m/m%2B1.jar", 429));
    }

    private static String response(String upstream, String path, int status) {
        return "15:19:13.154 DEBUG | HttpRemoteClient | " + upstream + "/" + path
                + " responded with " + status + " (Content-Type: null)";
    }

    private static void expect(List<String> expected, String... log) throws Exception {
        expectWithStored(List.of(), expected, log);
    }

    private static void expectWithStored(List<String> stored, List<String> expected, String... log) throws Exception {
        var directory = Files.createTempDirectory("maven-diagnose-test");
        var serverLog = directory.resolve("server.log");
        try {
            Files.write(serverLog, List.of(log));
            for (String path : stored) {
                var file = directory.resolve("repositories/releases").resolve(path);
                Files.createDirectories(file.getParent());
                Files.createFile(file);
            }
            var process = new ProcessBuilder("bash", diagnoseScript().toString(), directory.toString())
                    .redirectError(ProcessBuilder.Redirect.INHERIT).start();
            var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            if (process.waitFor() != 0) {
                throw new AssertionError("diagnose.sh failed:\n" + output);
            }
            var warnings = output.lines().filter(line -> line.startsWith("::warning")).toList();
            if (!warnings.equals(expected)) {
                throw new AssertionError("expected " + expected + " but diagnose.sh printed " + warnings);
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
    private static Path diagnoseScript() {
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
