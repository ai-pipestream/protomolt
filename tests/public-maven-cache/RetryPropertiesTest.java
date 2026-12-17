import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

class RetryPropertiesTest {
    private static final Path SCRIPT = Path.of(".github", "actions", "public-maven-cache", "configure-gradle.sh");

    public static void main(String[] args) throws Exception {
        check(null);
        check("org.gradle.caching=true\n");
        check("org.gradle.caching=true");
        check("org.gradle.caching=true\\");
    }

    private static void check(String existing) throws Exception {
        var directory = Files.createTempDirectory("gradle-retry-test");
        var settings = directory.resolve("gradle.properties");
        try {
            if (existing != null) {
                Files.writeString(settings, existing);
            }
            var configure = new ProcessBuilder("bash", configureScript().toString(),
                    directory.toString()).inheritIO().start();
            if (configure.waitFor() != 0) {
                throw new AssertionError("Could not configure the Gradle user home");
            }
            var properties = new Properties();
            try (var reader = Files.newBufferedReader(settings)) {
                properties.load(reader);
            }
            require(properties, "systemProp.org.gradle.internal.repository.max.tentatives", "6");
            require(properties, "systemProp.org.gradle.internal.repository.initial.backoff", "2000");
            if (existing != null) {
                require(properties, "org.gradle.caching", "true");
            }
        } finally {
            Files.deleteIfExists(settings);
            Files.delete(directory);
        }
    }

    /** Finds the script from the working directory or any parent, so the check runs from anywhere in the checkout. */
    private static Path configureScript() {
        Path start = Path.of("").toAbsolutePath();
        for (Path dir = start; dir != null; dir = dir.getParent()) {
            Path candidate = dir.resolve(SCRIPT);
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
        }
        throw new AssertionError("No " + SCRIPT + " in " + start + " or any parent; run this check inside the repository");
    }

    private static void require(Properties properties, String key, String expected) {
        if (!expected.equals(properties.getProperty(key))) {
            throw new AssertionError(key + " expected " + expected + " but read " + properties.getProperty(key));
        }
    }
}
