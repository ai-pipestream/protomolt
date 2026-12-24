import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Collectors;

/**
 * start.sh must move the releases restored from another key aside, for the mirror to copy back what the build uses,
 * and must keep the releases of the exact key where they are.
 */
class CarryOverTest {
    private static final Path SCRIPT = Path.of(".github", "actions", "public-maven-cache", "start.sh");
    private static final String POM = "a/b/1.0/b-1.0.pom";
    private static final String METADATA = "a/b/maven-metadata.xml";

    public static void main(String[] args) throws Exception {
        check("false", "previous/" + POM, "gradle-9.9.3-all");
        check("", "previous/" + POM, "gradle-9.9.3-all");
        check("true", "releases/" + POM + " releases/" + METADATA, "gradle-9.1.0-all gradle-9.9.3-all");
    }

    private static void check(String hit, String expectedFiles, String expectedDists) throws Exception {
        var directory = Files.createTempDirectory("carry-over-test");
        try {
            var repositories = directory.resolve("public-maven").resolve("repositories");
            write(repositories.resolve("releases").resolve(POM), "pom");
            write(repositories.resolve("releases").resolve(METADATA), "metadata");
            write(repositories.resolve("releases").resolve(".missing-paths"), "/releases/a/b/1.0/b-1.0.jar\n");
            write(directory.resolve("public-maven").resolve("reposilite.jar"), "jar");
            var dists = directory.resolve("toolkit-gradle-home").resolve("wrapper").resolve("dists");
            write(dists.resolve("gradle-9.1.0-all").resolve("used"), "old");
            write(dists.resolve("gradle-9.9.3-all").resolve("used"), "current");
            write(
                    directory.resolve("workspace").resolve("gradle").resolve("wrapper").resolve("gradle-wrapper.properties"),
                    "distributionUrl=https\\://services.gradle.org/distributions/gradle-9.9.3-all.zip\n");

            // Stand-ins: the jar passes its checksum, the servers only stay alive, and the mirror answers.
            var bin = Files.createDirectories(directory.resolve("bin"));
            tool(bin, "sha256sum", "exit 0");
            tool(bin, "curl", "exit 0");
            tool(bin, "java", "mkdir -p \"$RUNNER_TEMP/public-maven/.local\"\n"
                    + "touch \"$RUNNER_TEMP/public-maven/.local/reposilite.address\"\n"
                    + "exec sleep 5");

            var script = startScript();
            var builder = new ProcessBuilder("bash", script.toString()).inheritIO();
            builder.environment().put("RUNNER_TEMP", directory.toString());
            builder.environment().put("GITHUB_WORKSPACE", directory.resolve("workspace").toString());
            builder.environment().put("GITHUB_ACTION_PATH", script.getParent().toString());
            builder.environment().put("GITHUB_ENV", directory.resolve("env").toString());
            builder.environment().put("PUBLIC_MAVEN_CACHE_HIT", hit);
            builder.environment().merge("PATH", bin.toString(), (path, first) -> first + ":" + path);
            int exit = builder.start().waitFor();
            if (exit != 0) {
                throw new AssertionError("start.sh ended with " + exit);
            }

            expect(expectedFiles, repositories, 9);
            try (var kept = Files.list(dists)) {
                String names = kept.map(path -> path.getFileName().toString()).sorted().collect(Collectors.joining(" "));
                if (!names.equals(expectedDists)) {
                    throw new AssertionError("Expected the distributions " + expectedDists + " but found " + names);
                }
            }
            String known = Files.readString(directory.resolve("public-maven").resolve("known-missing-paths"));
            if (!known.equals("/releases/a/b/1.0/b-1.0.jar\n")) {
                throw new AssertionError("The known missing paths were not kept: " + known);
            }
        } finally {
            try (var files = Files.walk(directory)) {
                for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(file);
                }
            }
        }
    }

    private static void expect(String expected, Path root, int depth) throws Exception {
        try (var files = Files.walk(root, depth)) {
            String found = files.filter(Files::isRegularFile)
                    .map(file -> root.relativize(file).toString())
                    .filter(file -> !file.endsWith(".missing-paths"))
                    .sorted()
                    .collect(Collectors.joining(" "));
            if (!found.equals(expected)) {
                throw new AssertionError("Expected the files " + expected + " but found " + found);
            }
        }
    }

    private static void write(Path file, String content) throws Exception {
        Files.createDirectories(file.getParent());
        Files.writeString(file, content);
    }

    private static void tool(Path bin, String name, String body) throws Exception {
        var file = Files.writeString(bin.resolve(name), "#!/usr/bin/env bash\n" + body + "\n");
        if (!file.toFile().setExecutable(true)) {
            throw new AssertionError("Could not make the " + name + " stand-in executable");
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
